/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.engine.Bucket;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The bucket maps are marked stale by a plain write that does not wait for a rebuild in flight on another thread, and the
 * rebuild resets the mark only when none arrived while it was reading the types (issue #13736). These are the fast companions
 * of {@link ReclaimExternalBucketsConcurrentSchemaChangeTest}, which reproduces the lost mark itself and needs half a minute
 * of racing to do it: here the lookups are checked to stay right while marks keep landing on the rebuilds that serve them, and
 * the reclaim is checked on the pair it finds already half undone.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class BucketMapsStaleMarkTest extends TestHelper {

  private static final int PADDING_TYPES  = 200;
  private static final int RACED_REBUILDS = 50;
  private static final int MAX_LOOKUPS    = 500_000;

  @Test
  void lookupsStayRightWhileMarksLandOnTheRebuildsThatServeThem() throws Exception {
    // more types make each rebuild of the bucket maps longer, so a mark of the other thread lands inside it
    for (int i = 0; i < PADDING_TYPES; i++)
      database.getSchema().createDocumentType("Padding" + i, 1);

    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("Doc", 1);
    final Property blob = type.createProperty("blob", Type.STRING);
    blob.setExternal(true);
    final int primaryId = type.getBuckets(false).getFirst().getFileId();
    final int externalId = type.getExternalBucketIdFor(primaryId);

    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicLong marks = new AtomicLong();
    final Thread marker = new Thread(() -> {
      // what an unpairing does to the maps, without the change of the types: the maps the rebuilds compute stay the same
      while (!stop.get()) {
        schema.bucketMembershipChanged();
        marks.incrementAndGet();
      }
    }, "stale-marker");

    int racedRebuilds = 0;
    int lookups = 0;
    marker.start();
    try {
      for (; lookups < MAX_LOOKUPS && racedRebuilds < RACED_REBUILDS; lookups++) {
        final long marksBefore = marks.get();
        final long rebuildsBefore = schema.getBucketTypeMapRebuilds();

        // a lookup that finds the mark rebuilds the maps on this thread and answers from what it built
        assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the paired bucket, lookup %d", lookups).isSameAs(type);
        assertThat(schema.getBucketOwner(primaryId)).as("owner of the primary bucket, lookup %d", lookups).isSameAs(type);

        if (schema.getBucketTypeMapRebuilds() > rebuildsBefore && marks.get() > marksBefore)
          ++racedRebuilds;
      }
    } finally {
      stop.set(true);
      marker.join(30_000L);
    }
    assertThat(marker.isAlive()).as("the marking thread ended after the loop").isFalse();
    // fewer than this means the marks never met a rebuild, and the lookups above proved nothing about one
    assertThat(racedRebuilds).as("rebuilds a mark landed on, over %d lookups and %d marks", lookups, marks.get())
        .isEqualTo(RACED_REBUILDS);

    // whatever the last mark left behind, a change of the types made now is the one every lookup answers
    blob.setExternal(false);
    type.reclaimEmptyExternalBuckets();

    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the reclaimed bucket").isNull();
    assertThat(database.getSchema().getInvolvedTypeByBucketId(externalId)).as("published type of the reclaimed bucket").isNull();
    assertThat(database.getSchema().getTypeByBucketId(primaryId)).as("published owner of the primary bucket").isSameAs(type);
  }

  @Test
  void theTypesSerialMovesAgainOnceTheRebuiltMapsArePublished() {
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("Doc", 1);
    final int bucketId = type.getBuckets(false).getFirst().getFileId();

    schema.bucketMembershipChanged();
    final long serial = schema.getTypesChangeSerial();
    final long rebuilds = schema.getBucketTypeMapRebuilds();
    assertThat(schema.getBucketOwner(bucketId)).isSameAs(type);

    // once before the maps are built and once after they are published: what a reader derived from the previous maps in
    // between carries a serial that is no longer the current one
    assertThat(schema.getBucketTypeMapRebuilds()).isEqualTo(rebuilds + 1);
    assertThat(schema.getTypesChangeSerial()).isEqualTo(serial + 2);
  }

  @Test
  void reclaimUnpairsAnExternalBucketThatIsAlreadyGone() {
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("Doc", 2);
    final Property blob = type.createProperty("blob", Type.STRING);
    blob.setExternal(true);

    final int firstPrimaryId = type.getBuckets(false).get(0).getFileId();
    final int secondPrimaryId = type.getBuckets(false).get(1).getFileId();
    final int firstExternalId = type.getExternalBucketIdFor(firstPrimaryId);
    final int secondExternalId = type.getExternalBucketIdFor(secondPrimaryId);
    blob.setExternal(false);

    // the paired bucket answers to no owner, so nothing refuses to drop it by name: the pair is left naming a missing file
    schema.dropBucket(schema.getBucketById(firstExternalId).getName());
    assertThat(type.getExternalBucketIdFor(firstPrimaryId)).as("pair left behind by the drop").isEqualTo(firstExternalId);

    type.reclaimEmptyExternalBuckets();

    assertThat(type.getExternalBucketIdFor(firstPrimaryId)).as("pair of the bucket dropped by name").isNull();
    assertThat(type.getExternalBucketIdFor(secondPrimaryId)).as("pair of the bucket the reclaim dropped").isNull();
    assertThat(schema.getBucketById(secondExternalId, false)).as("bucket the reclaim dropped").isNull();
    assertThat(database.getSchema().getInvolvedTypeByBucketId(firstExternalId)).isNull();
    assertThat(database.getSchema().getInvolvedTypeByBucketId(secondExternalId)).isNull();
    assertThat(type.getInvolvedBuckets().stream().map(Bucket::getFileId)).as("buckets the type still involves")
        .contains(firstPrimaryId, secondPrimaryId).doesNotContain(firstExternalId, secondExternalId);

    // nothing left to reclaim: the call only saves the schema
    type.reclaimEmptyExternalBuckets();
    assertThat(type.getExternalBucketIdFor(firstPrimaryId)).isNull();
  }
}
