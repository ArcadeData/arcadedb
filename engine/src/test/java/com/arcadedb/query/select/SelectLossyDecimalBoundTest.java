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
package com.arcadedb.query.select;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexCompacted;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15881: a DOUBLE or FLOAT is equal to every decimal of at most 17 digits that narrows to it, but the native select looked up
 * the one decimal it converts to in an index on a DECIMAL property and missed the others. Every type here holds the same rows and
 * differs in its index only, so each select has to answer as the one on {@code NONE}, which has no index.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SelectLossyDecimalBoundTest extends TestHelper {
  // 0.29999999999999999 and 0.30000000000000001 narrow to the double 0.3 as 0.3 does. The decimals of the doubles next to 0.3 are the ends
  // of the range read around it, and are not equal to it. 0.10000000001 narrows to the float 0.1f as 0.1 does
  private static final BigDecimal[] DECIMALS = { new BigDecimal(Math.nextDown(0.3d)), new BigDecimal("0.29999999999999999"),
      new BigDecimal("0.3"), new BigDecimal("0.30000000000000001"), new BigDecimal(Math.nextUp(0.3d)), new BigDecimal("0.5"),
      new BigDecimal("0.1"), new BigDecimal("0.10000000001"), new BigDecimal("0.2"), new BigDecimal("1e30"), null };

  private static final String   NONE    = "NoIndex";
  private static final String[] INDEXED = { "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" };

  private static final Object[] BOUNDS = { 0.3d, 0.1f, 0.3f, 0.5d, 1e30d, 0.0d, Double.MAX_VALUE, new BigDecimal("0.3"),
      Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN };

  @Override
  protected void beginTest() {
    for (final String name : new String[] { NONE, "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" }) {
      final DocumentType type = database.getSchema().createDocumentType(name);
      type.createProperty("id", Type.INTEGER);
      type.createProperty("m", Type.DECIMAL);
      type.createProperty("k", Type.INTEGER);
      type.createProperty("n", Type.INTEGER);
      switch (name) {
      case "Lsm" -> type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "m");
      case "Hash" -> type.createTypeIndex(Schema.INDEX_TYPE.HASH, false, "m");
      case "LeadingOfTwo" -> type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "m", "k");
      case "TrailingOfTwo" -> type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k", "m");
      default -> {
      }
      }
      if (name.equals("Lsm") || name.equals("Hash"))
        type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "n");
    }
    database.transaction(() -> {
      for (final String name : new String[] { NONE, "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" })
        for (int i = 0; i < DECIMALS.length * 2; i++)
          // k falls while m grows, so that an ORDER BY k that was left out shows
          database.newDocument(name).set("id", i, "m", DECIMALS[i % DECIMALS.length], "k", i < DECIMALS.length ? 1 : 50 - i, "n", i).save();
    });
  }

  private static List<Integer> ids(final SelectIterator<Document> iterator) {
    final List<Integer> result = new ArrayList<>();
    while (iterator.hasNext())
      result.add(iterator.next().getInteger("id"));
    return result;
  }

  /** The rows of the select on every indexed type are those of the one with no index, each of them once. */
  private void assertAnswersAsTheScan(final String what, final Function<Select, SelectWhereAfterBlock> where) {
    final List<Integer> expected = ids(where.apply(database.select().fromType(NONE)).documents());
    for (final String type : INDEXED) {
      assertThat(ids(where.apply(database.select().fromType(type)).documents())).as(type + ": " + what)
          .containsExactlyInAnyOrderElementsOf(expected);
      assertThat(where.apply(database.select().fromType(type)).count()).as(type + ", count: " + what).isEqualTo(expected.size());
      for (int limit = 1; limit <= expected.size(); limit++)
        assertThat(ids(where.apply(database.select().fromType(type)).limit(limit).documents())).as(type + ", limit " + limit + ": " + what)
            .hasSize(limit).isSubsetOf(expected);
      if (expected.size() > 1)
        assertThat(ids(where.apply(database.select().fromType(type)).skip(1).limit(expected.size()).documents())).as(
            type + ", skip: " + what).hasSize(expected.size() - 1).isSubsetOf(expected);
    }
  }

  @Test
  void theReportedLookupFindsEveryEqualDecimal() {
    for (final String type : new String[] { NONE, "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" })
      assertThat(ids(database.select().fromType(type).where().property("m").eq().value(0.3d).documents())).as(type)
          .containsExactlyInAnyOrder(1, 2, 3, 12, 13, 14);
  }

  @Test
  void everyOperatorAnswersAsTheScan() {
    for (final Object bound : BOUNDS) {
      assertAnswersAsTheScan("= " + bound, s -> s.where().property("m").eq().value(bound));
      assertAnswersAsTheScan("> " + bound, s -> s.where().property("m").gt().value(bound));
      assertAnswersAsTheScan(">= " + bound, s -> s.where().property("m").ge().value(bound));
      assertAnswersAsTheScan("< " + bound, s -> s.where().property("m").lt().value(bound));
      assertAnswersAsTheScan("<= " + bound, s -> s.where().property("m").le().value(bound));
      for (final Object other : BOUNDS) {
        assertAnswersAsTheScan("between " + bound + " and " + other, s -> s.where().property("m").between().values(bound, other));
        // the values of the list can be equal to the same decimals
        assertAnswersAsTheScan("in " + bound + ", " + other, s -> s.where().property("m").in().value(List.of(bound, other)));
      }
    }
  }

  @Test
  void aConditionOnTwoPropertiesAnswersAsTheScan() {
    for (final Object bound : BOUNDS) {
      assertAnswersAsTheScan("m = and k =", s -> s.where().property("m").eq().value(bound).and().property("k").eq().value(1));
      assertAnswersAsTheScan("m = and n <", s -> s.where().property("m").eq().value(bound).and().property("n").lt().value(5));
      assertAnswersAsTheScan("n < and m =", s -> s.where().property("n").lt().value(5).and().property("m").eq().value(bound));
      assertAnswersAsTheScan("m = or n =", s -> s.where().property("m").eq().value(bound).or().property("n").eq().value(8));
      assertAnswersAsTheScan("n = or m in", s -> s.where().property("n").eq().value(8).or().property("m").in().value(List.of(bound)));
      assertAnswersAsTheScan("m = or m =", s -> s.where().property("m").eq().value(bound).or().property("m").eq().value(0.3d));
    }
  }

  @Test
  void anOrderByIsAnsweredInOrder() {
    for (final String type : INDEXED)
      for (final boolean ascending : new boolean[] { true, false })
        for (final int limit : new int[] { 2, 100 }) {
          final List<Integer> byK = new ArrayList<>();
          final SelectIterator<Document> onK = database.select().fromType(type).where().property("m").eq().value(0.3d)
              .orderBy("k", ascending).limit(limit).documents();
          while (onK.hasNext())
            byK.add(onK.next().getInteger("k"));
          assertThat(byK).as(type + " by k, " + ascending).containsExactlyElementsOf((ascending ?
              List.of(1, 1, 1, 36, 37, 38) :
              List.of(38, 37, 36, 1, 1, 1)).subList(0, Math.min(limit, 6)));

          final List<BigDecimal> byM = new ArrayList<>();
          final SelectIterator<Document> onM = database.select().fromType(type).where().property("k").eq().value(1).and().property("m")
              .eq().value(0.3d).orderBy("m", ascending).limit(limit).documents();
          while (onM.hasNext())
            byM.add(onM.next().getDecimal("m"));
          assertThat(byM).as(type + " by m, " + ascending).containsExactlyElementsOf(
              (ascending ? List.of(DECIMALS[1], DECIMALS[2], DECIMALS[3]) : List.of(DECIMALS[3], DECIMALS[2], DECIMALS[1])).subList(0,
                  Math.min(limit, 3)));
        }
  }

  /** The value decides whether a hash index can answer, so a compiled select must decide again on each run. */
  @Test
  void aCompiledSelectDecidesOnTheValueOfEachRun() {
    for (final String type : INDEXED) {
      final SelectCompiled eq = database.select().fromType(type).where().property("m").eq().parameter("v").compile();
      final SelectCompiled in = database.select().fromType(type).where().property("m").in().parameter("v").compile();
      final SelectCompiled or = database.select().fromType(type).where().property("n").eq().value(8).or().property("m").eq()
          .parameter("v").compile();
      for (int run = 0; run < 2; run++) {
        assertThat(ids(eq.parameter("v", new BigDecimal("0.3")).documents())).as(type).containsExactlyInAnyOrder(2, 13);
        assertThat(ids(eq.parameter("v", 0.3d).documents())).as(type).containsExactlyInAnyOrder(1, 2, 3, 12, 13, 14);
        assertThat(ids(in.parameter("v", List.of(new BigDecimal("0.3"))).documents())).as(type).containsExactlyInAnyOrder(2, 13);
        assertThat(ids(in.parameter("v", List.of(new BigDecimal("0.3"), 0.3d)).documents())).as(type)
            .containsExactlyInAnyOrder(1, 2, 3, 12, 13, 14);
        assertThat(ids(or.parameter("v", new BigDecimal("0.3")).documents())).as(type).containsExactlyInAnyOrder(2, 8, 13);
        assertThat(ids(or.parameter("v", 0.3d).documents())).as(type).containsExactlyInAnyOrder(1, 2, 3, 8, 12, 13, 14);
      }
    }
  }

  @Test
  void theIndexIsStillUsedWhereItCanAnswer() {
    assertThat(usedIndexes("Lsm", 0.3d)).isEqualTo(1);
    assertThat(usedIndexes("LeadingOfTwo", 0.3d)).isEqualTo(1);
    assertThat(usedIndexes("Hash", new BigDecimal("0.3"))).isEqualTo(1);
    // it finds one key at a time: the scan answers
    assertThat(usedIndexes("Hash", 0.3d)).isEqualTo(0);
  }

  private Object usedIndexes(final String type, final Object value) {
    final SelectIterator<Document> iterator = database.select().fromType(type).where().property("m").eq().value(value).documents();
    ids(iterator);
    return iterator.getMetrics().get("usedIndexes");
  }

  @Test
  void aUniqueIndexFindsEveryEqualDecimal() {
    for (final Schema.INDEX_TYPE indexType : new Schema.INDEX_TYPE[] { Schema.INDEX_TYPE.LSM_TREE, Schema.INDEX_TYPE.HASH }) {
      final String name = "Unique" + indexType;
      final DocumentType type = database.getSchema().createDocumentType(name);
      type.createProperty("m", Type.DECIMAL);
      type.createTypeIndex(indexType, true, "m");
      database.transaction(() -> {
        for (int i = 0; i < DECIMALS.length - 1; i++)
          database.newDocument(name).set("id", i, "m", DECIMALS[i]).save();
      });
      assertThat(ids(database.select().fromType(name).where().property("m").eq().value(0.3d).documents())).as(name)
          .containsExactlyInAnyOrder(1, 2, 3);
      assertThat(ids(database.select().fromType(name).where().property("m").in().value(List.of(0.3d, 0.1f)).documents())).as(name)
          .containsExactlyInAnyOrder(1, 2, 3, 6, 7);
    }
  }

  /** The range around a value reads lazily: the one a unique index on the other side of an AND makes useless has to be closed. */
  @Test
  void theCursorAnotherIndexReplacesIsClosed() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
    final DocumentType type = database.getSchema().buildDocumentType().withName("Compacted").withTotalBuckets(1).create();
    type.createProperty("m", Type.DECIMAL);
    type.createProperty("id", Type.INTEGER);
    // small pages, for the compacted index to span several
    final TypeIndex onDecimal = database.getSchema().buildTypeIndex("Compacted", new String[] { "m" })
        .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).withPageSize(1024).create();
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    database.transaction(() -> {
      for (int i = 0; i < 600; i++)
        database.newDocument("Compacted").set("id", i, "m", new BigDecimal("0.3000000000000000" + i % 2)).save();
    });
    final LSMTreeIndex index = (LSMTreeIndex) onDecimal.getIndexesOnBuckets()[0];
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
    final LSMTreeIndexCompacted compacted = index.getMutableIndex().getSubIndex();

    try (final SelectIterator<Document> open = database.select().fromType("Compacted").where().property("m").eq().value(0.3d)
        .documents()) {
      assertThat(open.hasNext()).isTrue();
      assertThat(compacted.countActiveCursors()).as("the range is read lazily").isPositive();
    }
    assertThat(compacted.countActiveCursors()).isZero();

    final SelectIterator<Document> eq = database.select().fromType("Compacted").where().property("m").eq().value(0.3d).and()
        .property("id").eq().value(7).documents();
    assertThat(ids(eq)).containsExactly(7);
    assertThat(compacted.countActiveCursors()).isZero();

    final SelectIterator<Document> in = database.select().fromType("Compacted").where().property("m").in().value(List.of(0.3d, 0.5d))
        .and().property("id").eq().value(7).documents();
    assertThat(ids(in)).containsExactly(7);
    assertThat(compacted.countActiveCursors()).isZero();
  }

  /** The seek spans several values of the first decimal, so the second one is in order within each of them only. */
  @Test
  void anOrderByTheSecondDecimalOfAKeyIsSorted() {
    final DocumentType type = database.getSchema().createDocumentType("TwoDecimals");
    type.createProperty("a", Type.DECIMAL);
    type.createProperty("b", Type.DECIMAL);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "a", "b");
    database.transaction(() -> {
      database.newDocument("TwoDecimals").set("id", 0, "a", DECIMALS[2], "b", DECIMALS[3]).save();
      database.newDocument("TwoDecimals").set("id", 1, "a", DECIMALS[3], "b", DECIMALS[2]).save();
    });
    final Function<Select, SelectWhereAfterBlock> where = s -> s.where().property("a").eq().value(0.3d).and().property("b").eq()
        .value(0.3d);
    assertThat(ids(where.apply(database.select().fromType("TwoDecimals")).orderBy("b", true).documents())).containsExactly(1, 0);
    assertThat(ids(where.apply(database.select().fromType("TwoDecimals")).orderBy("a", true).documents())).containsExactly(0, 1);
    assertThat(ids(where.apply(database.select().fromType("TwoDecimals")).orderBy("b", true).limit(1).documents())).containsExactly(1);
  }

  /** A DOUBLE key rounds an integer past 2^53 and a decimal: a range lost the key the bound was rounded to. */
  @Test
  void aBoundADoubleKeyCannotHoldAnswersAsTheScan() {
    final long limit = 1L << 53;
    for (final String name : new String[] { "DoubleNoIndex", "DoubleLsm", "DoubleHash" }) {
      final DocumentType type = database.getSchema().createDocumentType(name);
      type.createProperty("d", Type.DOUBLE);
      if (!name.equals("DoubleNoIndex"))
        type.createTypeIndex(name.equals("DoubleLsm") ? Schema.INDEX_TYPE.LSM_TREE : Schema.INDEX_TYPE.HASH, false, "d");
      database.transaction(() -> {
        final double[] values = { limit - 1, limit, limit, limit + 2, limit + 4, 0.1d, 0.3d };
        for (int i = 0; i < values.length; i++)
          database.newDocument(name).set("id", i, "d", values[i]).save();
      });
    }
    for (final Object bound : new Object[] { limit + 1, limit + 3, limit, new BigDecimal("0.30000000000000000001"),
        new BigDecimal("0.29999999999999999999") }) {
      final List<Function<Select, SelectWhereAfterBlock>> selects = List.of( //
          s -> s.where().property("d").eq().value(bound), //
          s -> s.where().property("d").gt().value(bound), //
          s -> s.where().property("d").ge().value(bound), //
          s -> s.where().property("d").lt().value(bound), //
          s -> s.where().property("d").le().value(bound), //
          s -> s.where().property("d").between().values(bound, bound), //
          s -> s.where().property("d").between().values(0, bound), //
          s -> s.where().property("d").in().value(List.of(bound, (double) limit + 4)));
      for (int i = 0; i < selects.size(); i++) {
        final List<Integer> expected = ids(selects.get(i).apply(database.select().fromType("DoubleNoIndex")).documents());
        for (final String type : new String[] { "DoubleLsm", "DoubleHash" }) {
          assertThat(ids(selects.get(i).apply(database.select().fromType(type)).documents())).as(type + " " + i + " " + bound)
              .containsExactlyInAnyOrderElementsOf(expected);
          if (!expected.isEmpty())
            assertThat(ids(selects.get(i).apply(database.select().fromType(type)).limit(expected.size()).documents())).as(
                type + " " + i + " " + bound + ", limit").containsExactlyInAnyOrderElementsOf(expected);
        }
      }
    }
  }
}
