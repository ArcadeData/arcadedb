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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A lookup by a key with a fraction finds nothing on an integral property, as the SQL predicate does: the key used to be truncated
 * to the type of the property (5.9 read as 5) and the lookup answered the records of 5. A whole number given as a floating point or a
 * decimal is still the key it names. A range bound with a fraction bounds the same keys as the SQL predicate (issue #14393).
 */
class LookupByKeyFractionalProbeTest extends TestHelper {
  private static final Object[] FRACTIONS = { 5.5d, 5.9f, new BigDecimal("5.5"), 4.9999d, Double.NaN, Double.POSITIVE_INFINITY };
  private static final Object[] WHOLES    = { 5, 5L, 5.0d, 5.0f, new BigDecimal("5.00") };

  private static int count(final IndexCursor cursor) {
    int count = 0;
    while (cursor.hasNext()) {
      cursor.next();
      ++count;
    }
    return count;
  }

  private static List<Integer> keys(final IndexCursor cursor) {
    final List<Integer> keys = new ArrayList<>();
    while (cursor.hasNext())
      keys.add(((Number) cursor.next().asDocument().get("k")).intValue());
    return keys;
  }

  @ParameterizedTest
  @CsvSource({ "INTEGER,false,LSM_TREE", "INTEGER,true,LSM_TREE", "LONG,false,LSM_TREE", "LONG,true,LSM_TREE", "SHORT,false,LSM_TREE",
      "BYTE,false,LSM_TREE", "INTEGER,false,HASH", "INTEGER,true,HASH", "LONG,true,HASH", "SHORT,false,HASH", "BYTE,true,HASH" })
  void aFractionIsNoKeyOfAnIntegralProperty(final String typeName, final boolean unique, final Schema.INDEX_TYPE indexType) {
    final String name = "T" + typeName + unique + indexType;
    database.getSchema().createDocumentType(name).createProperty("k", Type.valueOf(typeName));
    database.getSchema().createTypeIndex(indexType, unique, name, "k");
    database.transaction(() -> database.newDocument(name).set("k", 5).save());
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getType(name).getAllIndexes(false).iterator().next();

    for (final Object fraction : FRACTIONS) {
      assertThat(count(database.lookupByKey(name, "k", fraction))).as("lookupByKey with %s", fraction).isZero();
      assertThat(count(typeIndex.get(new Object[] { fraction }))).as("type index get with %s", fraction).isZero();
      for (final Index bucketIndex : typeIndex.getIndexesOnBuckets())
        assertThat(count(bucketIndex.get(new Object[] { fraction }))).as("bucket index get with %s", fraction).isZero();
      try (var rs = database.query("sql", "select from " + name + " where k = ?", fraction)) {
        assertThat(rs.hasNext()).as("the same predicate in SQL").isFalse();
      }
    }
    for (final Object whole : WHOLES) {
      assertThat(count(database.lookupByKey(name, "k", whole))).as("lookupByKey with %s", whole).isEqualTo(1);
      assertThat(count(typeIndex.get(new Object[] { whole }))).as("type index get with %s", whole).isEqualTo(1);
    }

    // while the transaction holds the key it added, a fraction is no key of it either
    database.transaction(() -> {
      database.newDocument(name).set("k", 7).save();
      assertThat(count(database.lookupByKey(name, "k", 7.5d))).as("lookupByKey of a pending key with 7.5").isZero();
      assertThat(count(database.lookupByKey(name, "k", 7.0d))).as("lookupByKey of a pending key with 7.0").isEqualTo(1);
    });
  }

  /**
   * A range bound with a fraction bounds the keys the same predicate bounds: the smallest key above it for a lower bound, the largest
   * below it for an upper one. The bound used to be truncated (4.5 read as 4, so {@code >= 4.5} answered the 4), and refusing the
   * bound answered no key at all.
   */
  @Test
  void aFractionalRangeBoundBoundsTheKeysThePredicateBounds() {
    database.getSchema().createDocumentType("R").createProperty("k", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "R", "k");
    database.transaction(() -> {
      for (int i = 3; i <= 7; i++)
        database.newDocument("R").set("k", i).save();
    });
    final TypeIndex index = (TypeIndex) database.getSchema().getType("R").getAllIndexes(false).iterator().next();

    assertThat(keys(index.range(true, new Object[] { 4.5d }, true, new Object[] { 5.5d }, true))).containsExactly(5);
    assertThat(keys(index.range(true, new Object[] { 4.5d }, false, new Object[] { 6 }, true))).containsExactly(5, 6);
    assertThat(keys(index.range(true, new Object[] { 4 }, false, new Object[] { 6.5f }, false))).containsExactly(5, 6);
    assertThat(keys(index.range(true, new Object[] { new BigDecimal("3.5") }, true, new Object[] { 4.9999d }, true))).containsExactly(4);
    assertThat(keys(index.range(false, new Object[] { 6.5d }, true, new Object[] { 4.5d }, true))).containsExactly(6, 5);
    assertThat(keys(index.range(true, new Object[] { 5.5d }, true, new Object[] { 5.9d }, true))).isEmpty();
    // a range from a key to itself is how several callers look up one key
    assertThat(keys(index.range(true, new Object[] { 5.5d }, true, new Object[] { 5.5d }, true))).isEmpty();
    assertThat(keys(index.range(true, new Object[] { 5.0d }, true, new Object[] { 5.0d }, true))).containsExactly(5);
    // a bound past every key of the type
    assertThat(keys(index.range(true, new Object[] { Double.NEGATIVE_INFINITY }, true, new Object[] { 4.5d }, true))).containsExactly(3, 4);
    assertThat(keys(index.range(true, new Object[] { 6.5d }, true, new Object[] { Double.POSITIVE_INFINITY }, true))).containsExactly(7);
    assertThat(keys(index.range(true, new Object[] { Double.POSITIVE_INFINITY }, true, null, true))).isEmpty();
    // an open end on either side, in both directions
    assertThat(keys(index.range(true, new Object[] { 4.5d }, true, null, true))).containsExactly(5, 6, 7);
    assertThat(keys(index.range(true, null, true, new Object[] { 5.5d }, true))).containsExactly(3, 4, 5);
    assertThat(keys(index.range(false, new Object[] { 5.5d }, true, null, true))).containsExactly(5, 4, 3);
    assertThat(keys(index.range(false, null, true, new Object[] { 4.5d }, false))).containsExactly(7, 6, 5);

    assertThat(keys(index.iterator(true, new Object[] { 5.5d }, true))).containsExactly(6, 7);
    assertThat(keys(index.iterator(true, new Object[] { 5.5d }, false))).containsExactly(6, 7);
    assertThat(keys(index.iterator(false, new Object[] { 5.5d }, true))).containsExactly(5, 4, 3);
    assertThat(keys(index.iterator(false, new Object[] { 5.5d }, false))).containsExactly(5, 4, 3);
    assertThat(keys(index.iterator(true, new Object[] { 5 }, false))).containsExactly(6, 7);

    // each bucket index maps the bound itself: the records are spread over the buckets, so their answers are read together
    final List<Integer> fromBuckets = new ArrayList<>();
    for (final Index bucketIndex : index.getIndexesOnBuckets())
      fromBuckets.addAll(keys(((RangeIndex) bucketIndex).range(true, new Object[] { 4.5d }, true, new Object[] { 5.5d }, true)));
    assertThat(fromBuckets).containsExactly(5);

    // the same bounds in SQL, which maps them before the index sees them
    try (var rs = database.query("sql", "select from R where k >= ? and k <= ? order by k", 4.5d, 5.5d)) {
      assertThat(rs.stream().map(r -> r.<Integer>getProperty("k")).toList()).containsExactly(5);
    }
  }
}
