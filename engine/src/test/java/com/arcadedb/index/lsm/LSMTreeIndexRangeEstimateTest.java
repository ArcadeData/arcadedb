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
package com.arcadedb.index.lsm;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link TypeIndex#estimateRange} against the entries a walk of the same range counts (issue #16307), on mutable pages, on compacted
 * series and on both, for every shape of the bounds.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LSMTreeIndexRangeEstimateTest extends TestHelper {
  private static final int SIZE = 20_000;

  @Test
  void theEstimateFollowsTheEntriesOfTheRange() throws Exception {
    // the test decides when an index is compacted: the background compaction these small pages trigger would run between two steps
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
    final DocumentType type = database.getSchema().createDocumentType("D", 2);
    type.createProperty("u", Type.INTEGER);
    type.createProperty("dup", Type.INTEGER);
    type.createProperty("s", Type.STRING);
    // small pages, so a range spans many of them
    final int pageSize = 8 * 1024;
    final TypeIndex unique = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "D", new String[] { "u" }, pageSize);
    final TypeIndex dup = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", new String[] { "dup" }, pageSize);
    final TypeIndex string = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", new String[] { "s" }, pageSize);
    final TypeIndex composite = database.getSchema()
        .createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", new String[] { "dup", "u" }, pageSize);
    final List<TypeIndex> indexes = List.of(unique, dup, string, composite);

    insert(0);
    check(unique, dup, string, composite, 1);

    compact(indexes);
    check(unique, dup, string, composite, 1);

    // a second series, and mutable pages above the two
    insert(1);
    compact(indexes);
    insert(2);
    check(unique, dup, string, composite, 3);
  }

  @Test
  void anEmptyIndexHoldsNoEntry() {
    database.getSchema().createDocumentType("D").createProperty("u", Type.INTEGER);
    final TypeIndex index = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", "u");
    database.transaction(() -> {
      assertThat(index.estimateRange(null, true, null, true)).isZero();
      assertThat(index.estimateRange(new Object[] { 5 }, true, new Object[] { 7 }, true)).isZero();
    });
  }

  @Test
  void aFractionalBoundOfAnIntegerKeyBoundsTheSameEntriesAsTheRange() {
    database.getSchema().createDocumentType("D").createProperty("u", Type.INTEGER);
    final TypeIndex index = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", "u");
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newDocument("D").set("u", i).save();
    });
    database.transaction(() -> {
      // 0..4, 5..9 and none
      assertThat(index.estimateRange(null, true, new Object[] { 4.5 }, false)).isEqualTo(5L);
      assertThat(index.estimateRange(new Object[] { 4.5 }, true, null, true)).isEqualTo(5L);
      assertThat(index.estimateRange(new Object[] { 4.2 }, true, new Object[] { 4.8 }, true)).isZero();
    });
  }

  @Test
  void theRecordsOfANullKeyAreCountedApart() {
    final DocumentType type = database.getSchema().createDocumentType("D");
    type.createProperty("u", Type.INTEGER);
    type.createProperty("n", Type.INTEGER);
    final TypeIndex unique = type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, new String[] { "u" }, 262_144,
        LSMTreeIndexAbstract.NULL_STRATEGY.INDEX, null);
    final TypeIndex plain = type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, new String[] { "n" }, 262_144,
        LSMTreeIndexAbstract.NULL_STRATEGY.INDEX, null);
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.newDocument("D").save();
      for (int i = 0; i < 1_000; i++)
        database.newDocument("D").set("u", i, "n", i).save();
    });
    database.transaction(() -> {
      for (final TypeIndex index : List.of(unique, plain)) {
        assertThat(index.estimateRange(null, true, null, true)).as(index.getName()).isEqualTo(1_100L);
        assertThat(index.estimateRange(new Object[] { 500 }, true, null, true)).as(index.getName()).isEqualTo(500L);
      }
    });
  }

  @Test
  void aHashIndexCannotTell() {
    database.getSchema().createDocumentType("D").createProperty("u", Type.INTEGER);
    final TypeIndex index = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.HASH, false, "D", "u");
    database.transaction(() -> assertThat(index.estimateRange(null, true, null, true)).isEqualTo(-1L));
  }

  /** Round r holds the keys r, r + 3, r + 6...: the rounds interleave, so every series covers the whole key space. */
  private void insert(final int round) {
    for (int batch = 0; batch < 10; batch++) {
      final int from = batch * SIZE / 10;
      database.transaction(() -> {
        for (int i = from; i < from + SIZE / 10; i++) {
          // every page gets keys of the whole key space
          final int u = (int) ((i * 7919L) % SIZE) * 3 + round;
          database.newDocument("D").set("u", u, "dup", u / 300, "s", "k%06d".formatted(u)).save();
        }
      });
    }
  }

  private void compact(final List<TypeIndex> indexes) throws Exception {
    for (final TypeIndex index : indexes)
      for (final IndexInternal bucketIndex : index.getIndexesOnBuckets()) {
        assertThat(bucketIndex.scheduleCompaction()).isTrue();
        assertThat(bucketIndex.compact()).isTrue();
      }
  }

  private void check(final TypeIndex unique, final TypeIndex dup, final TypeIndex string, final TypeIndex composite, final int rounds) {
    database.transaction(() -> {
      final int max = SIZE * 3;
      for (final int[] range : new int[][] { { 0, max }, { 300, 330 }, { 300, 3_000 }, { max / 2, max }, { max - 30, max }, { 0, 90 },
          { 10_000, 50_000 }, { -500, -1 }, { max + 1, max + 500 } })
        for (int sides = 0; sides < 4; sides++)
          for (final boolean inclusive : new boolean[] { true, false }) {
            final boolean lower = (sides & 1) == 0;
            final boolean upper = (sides & 2) == 0;
            compare(unique, lower ? range[0] : null, upper ? range[1] : null, inclusive, 1);
            compare(string, lower ? key(range[0]) : null, upper ? key(range[1]) : null, inclusive, 1);
            compare(dup, lower ? range[0] / 300 : null, upper ? range[1] / 300 : null, inclusive, 100 * rounds);
            compare(composite, lower ? range[0] / 300 : null, upper ? range[1] / 300 : null, inclusive, 100 * rounds);
          }
    });
  }

  private static String key(final int u) {
    return u < 0 ? "a" + u : "k%06d".formatted(u);
  }

  private static void compare(final TypeIndex index, final Object lower, final Object upper, final boolean inclusive,
      final int entriesPerKey) {
    final Object[] from = lower != null ? new Object[] { lower } : null;
    final Object[] to = upper != null ? new Object[] { upper } : null;
    long actual = 0L;
    try (final IndexCursor cursor = index.range(true, from, inclusive, to, inclusive)) {
      while (cursor.hasNext()) {
        cursor.next();
        ++actual;
      }
    }
    final long estimate = index.estimateRange(from, inclusive, to, inclusive);
    final String label = "%s %s..%s inclusive=%s actual=%d".formatted(index.getName(), lower, upper, inclusive, actual);
    if (actual == 0)
      assertThat(estimate).as(label).isLessThanOrEqualTo(entriesPerKey);
    else
      // half to double, give or take a key: the leaves of a series are not all as full as the two read
      assertThat(estimate).as(label).isBetween(actual / 2 - entriesPerKey, actual * 2 + entriesPerKey);
  }
}
