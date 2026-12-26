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

import java.util.List;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The bucket maps are marked stale by a plain write that does not wait for a rebuild in flight on another thread, and the
 * rebuild resets the mark only when none arrived while it was reading the types (issue #13736). These are the fast companions
 * of {@link ReclaimExternalBucketsConcurrentSchemaChangeTest}, which races whole schema changes for half a minute: here
 * {@link MarkedWhileReadType} makes the mark of another thread land inside a rebuild on purpose, so nothing depends on how the
 * threads are scheduled (issue #15995), and the reclaim is checked on the pair it finds already half undone.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class BucketMapsStaleMarkTest extends TestHelper {

  @Test
  void aMarkThatLandsInsideARebuildSurvivesIt() {
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final MarkedWhileReadType type = createMarkedWhileReadType(schema);
    final int primaryId = type.getBuckets(false).getFirst().getFileId();
    final int externalId = type.getExternalBucketIdFor(primaryId);

    // what an unpairing does to the maps, without the change of the types: the maps the rebuilds compute stay the same
    schema.bucketMembershipChanged();
    final long rebuilds = schema.getBucketTypeMapRebuilds();

    type.onceWhileRead(schema::bucketMembershipChanged);
    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the paired bucket").isSameAs(type);
    type.assertMarkLanded();
    assertThat(schema.getBucketTypeMapRebuilds()).as("the first lookup rebuilt the maps").isEqualTo(rebuilds + 1);

    // the mark is still there, so this lookup rebuilds too, and meets another one
    type.onceWhileRead(schema::bucketMembershipChanged);
    assertThat(schema.getBucketOwner(primaryId)).as("owner of the primary bucket").isSameAs(type);
    type.assertMarkLanded();
    assertThat(schema.getBucketTypeMapRebuilds()).as("the mark made the second lookup rebuild").isEqualTo(rebuilds + 2);

    // no mark lands on the third rebuild: it resets the one the second left, and the maps are served as published from here on
    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the paired bucket").isSameAs(type);
    assertThat(schema.getBucketTypeMapRebuilds()).as("the mark made the third lookup rebuild").isEqualTo(rebuilds + 3);
    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the paired bucket").isSameAs(type);
    assertThat(schema.getBucketOwner(primaryId)).as("owner of the primary bucket").isSameAs(type);
    assertThat(schema.getBucketTypeMapRebuilds()).as("no mark left, no rebuild").isEqualTo(rebuilds + 3);
  }

  @Test
  void aChangeOfTheTypesMadeInsideARebuildIsWhatTheNextLookupAnswers() {
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final MarkedWhileReadType type = createMarkedWhileReadType(schema);
    final int primaryId = type.getBuckets(false).getFirst().getFileId();
    final int externalId = type.getExternalBucketIdFor(primaryId);

    schema.bucketMembershipChanged();
    type.onceWhileRead(() -> {
      type.externalBucketIdByPrimaryBucketId.remove(primaryId);
      schema.bucketMembershipChanged();
    });
    // the rebuild had read the pair before it was undone: this lookup began before the change and may answer without it
    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the bucket when the lookup began").isSameAs(type);
    type.assertMarkLanded();

    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the unpaired bucket").isNull();
    assertThat(database.getSchema().getInvolvedTypeByBucketId(externalId)).as("published type of the unpaired bucket").isNull();

    // the pair comes back, and a change of the types made by a reclaim is the one every lookup answers
    type.externalBucketIdByPrimaryBucketId.put(primaryId, externalId);
    schema.bucketMembershipChanged();
    assertThat(schema.getBucketInvolvedBy(externalId)).as("type involving the bucket paired again").isSameAs(type);

    type.getProperty("blob").setExternal(false);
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

  private MarkedWhileReadType createMarkedWhileReadType(final LocalSchema schema) {
    final MarkedWhileReadType type = new MarkedWhileReadType(schema, "Doc");
    schema.registerType(type);
    type.addBucket(schema.createBucket("Doc_0"));
    type.createProperty("blob", Type.STRING).setExternal(true);
    return type;
  }

  /**
   * A document type that, once armed, runs a change on another thread right after a rebuild of the bucket maps has read the
   * buckets it involves, and holds the rebuild until the change is made: the change is always inside the rebuild, and always
   * too late for the maps it computes.
   */
  private static final class MarkedWhileReadType extends LocalDocumentType {
    private static final long HANG_MS = 60_000L;

    private Runnable change;
    private Thread   changer;

    private MarkedWhileReadType(final LocalSchema schema, final String name) {
      super(schema, name);
    }

    private void onceWhileRead(final Runnable change) {
      this.change = change;
      this.changer = null;
    }

    private void assertMarkLanded() {
      assertThat(changer).as("a rebuild read the type, and the change was made inside it").isNotNull();
      assertThat(changer.isAlive()).as("the change waits for the rebuild in flight on another thread").isFalse();
    }

    @Override
    List<Bucket> getInvolvedBuckets(final IntPredicate ownedByAType) {
      final List<Bucket> involved = super.getInvolvedBuckets(ownedByAType);
      if (change != null) {
        changer = new Thread(change, "stale-marker");
        change = null;
        changer.start();
        try {
          // a hang detector: a change that waited for the rebuild would never end while the rebuild waits here
          changer.join(HANG_MS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return involved;
    }
  }
}
