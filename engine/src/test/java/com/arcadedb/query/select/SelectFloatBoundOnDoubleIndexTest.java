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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15884: a FLOAT is equal to every double that narrows to it, each a key of its own in an index on a DOUBLE property. Every type
 * holds the same rows and differs in its index only, so each native select has to answer as the one on {@code NONE}, which has no index.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SelectFloatBoundOnDoubleIndexTest extends TestHelper {
  private static final double WIDENED = 0.1f;

  // the ids are the positions from 0: 0 to 3 narrow to 0.1f, 4 and 5 are the floats on each side of it
  private static final Double[] DOUBLES = { 0.1d, WIDENED, Math.nextUp(WIDENED), Math.nextDown(WIDENED), (double) Math.nextUp(0.1f),
      (double) Math.nextDown(0.1f), 0.5d, 0d, 1e-50d, -1e-50d, (double) Float.MAX_VALUE, Float.MAX_VALUE + 0x1p102, 1e300d,
      Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.1d, null };

  private static final Object[] BOUNDS = { 0.1f, -0.1f, 0.5f, 0.7f, 0f, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY,
      Float.NaN, 0.1d, WIDENED };

  private static final String   NONE    = "NoIndex";
  private static final String[] INDEXED = { "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" };

  @Override
  protected void beginTest() {
    for (final String name : new String[] { NONE, "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" }) {
      final DocumentType type = database.getSchema().createDocumentType(name);
      type.createProperty("id", Type.INTEGER);
      type.createProperty("m", Type.DOUBLE);
      type.createProperty("k", Type.INTEGER);
      switch (name) {
      case "Lsm" -> type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "m");
      case "Hash" -> type.createTypeIndex(Schema.INDEX_TYPE.HASH, false, "m");
      case "LeadingOfTwo" -> type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "m", "k");
      case "TrailingOfTwo" -> type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k", "m");
      default -> {
      }
      }
    }
    database.transaction(() -> {
      for (final String name : new String[] { NONE, "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" })
        for (int i = 0; i < DOUBLES.length; i++)
          database.newDocument(name).set("id", i, "m", DOUBLES[i], "k", i % 2).save();
    });
  }

  // Regression: #15884
  @Test
  void aFloatFindsEveryDoubleThatNarrowsToIt() {
    for (final String type : new String[] { NONE, "Lsm", "Hash", "LeadingOfTwo", "TrailingOfTwo" }) {
      assertThat(ids(database.select().fromType(type).where().property("m").eq().value(0.1f).documents())).as(type)
          .containsExactlyInAnyOrder(0, 1, 2, 3);
      // the ranges read around the two overlap, and a record comes back once
      assertThat(ids(database.select().fromType(type).where().property("m").in().value(List.of(0.1f, 0.1d, Math.nextUp(0.1f))).documents()))
          .as(type + " IN").containsExactlyInAnyOrder(0, 1, 2, 3, 4);
    }
  }

  // Regression: #15884
  @Test
  void everyOperatorAnswersAsTheScan() {
    for (final Object bound : BOUNDS) {
      assertAnswersAsTheScan("= " + bound, s -> s.where().property("m").eq().value(bound));
      assertAnswersAsTheScan("> " + bound, s -> s.where().property("m").gt().value(bound));
      assertAnswersAsTheScan(">= " + bound, s -> s.where().property("m").ge().value(bound));
      assertAnswersAsTheScan("< " + bound, s -> s.where().property("m").lt().value(bound));
      assertAnswersAsTheScan("<= " + bound, s -> s.where().property("m").le().value(bound));
      assertAnswersAsTheScan("= and k = " + bound, s -> s.where().property("m").eq().value(bound).and().property("k").eq().value(1));
      for (final Object other : BOUNDS) {
        assertAnswersAsTheScan("between " + bound + " and " + other, s -> s.where().property("m").between().values(bound, other));
        assertAnswersAsTheScan("in " + bound + ", " + other, s -> s.where().property("m").in().value(List.of(bound, other)));
      }
    }
  }

  // Regression: #15884
  @Test
  void anOrderByThePropertyAfterAFloatIsAnsweredInOrder() {
    for (final String type : INDEXED)
      for (final boolean ascending : new boolean[] { true, false })
        for (final int limit : new int[] { 2, 100 }) {
          final List<Integer> order = new ArrayList<>();
          final SelectIterator<Document> iterator = database.select().fromType(type).where().property("m").eq().value(0.1f)
              .orderBy("k", ascending).limit(limit).documents();
          while (iterator.hasNext())
            order.add(iterator.next().getInteger("k"));
          assertThat(order).as(type + " " + ascending).isEqualTo((ascending ? List.of(0, 0, 1, 1) : List.of(1, 1, 0, 0)).subList(0,
              Math.min(limit, 4)));
        }
  }

  // Regression: #15884
  @Test
  void aCompiledSelectDecidesOnTheValueOfEachRun() {
    for (final String type : INDEXED) {
      final SelectCompiled eq = database.select().fromType(type).where().property("m").eq().parameter("v").compile();
      final SelectCompiled in = database.select().fromType(type).where().property("m").in().parameter("v").compile();
      for (int run = 0; run < 2; run++) {
        assertThat(ids(eq.parameter("v", 0.1d).documents())).as(type).containsExactly(0);
        assertThat(ids(eq.parameter("v", 0.1f).documents())).as(type).containsExactlyInAnyOrder(0, 1, 2, 3);
        assertThat(ids(in.parameter("v", List.of(0.1d)).documents())).as(type).containsExactly(0);
        assertThat(ids(in.parameter("v", List.of(0.1f)).documents())).as(type).containsExactlyInAnyOrder(0, 1, 2, 3);
      }
    }
  }

  // Regression: #15884
  @Test
  void theIndexIsReadAroundTheFloatOnly() {
    for (final String type : new String[] { "Lsm", "LeadingOfTwo" }) {
      final SelectIterator<Document> iterator = database.select().fromType(type).where().property("m").eq().value(0.1f).documents();
      assertThat(ids(iterator)).hasSize(4);
      assertThat(iterator.getMetrics()).as(type).containsEntry("usedIndexes", 1);
      // the four equal keys and the floats on each side of them, out of all the rows
      assertThat(((Number) iterator.getMetrics().get("evaluatedRecords")).longValue()).as(type).isEqualTo(6L);
    }
    // a hash index finds one key at a time: it answers for a DOUBLE, and the scan for a FLOAT
    assertThat(usedIndexes("Hash", 0.1d)).isEqualTo(1);
    assertThat(usedIndexes("Hash", 0.1f)).isEqualTo(0);
  }

  private Object usedIndexes(final String type, final Object value) {
    final SelectIterator<Document> iterator = database.select().fromType(type).where().property("m").eq().value(value).documents();
    ids(iterator);
    return iterator.getMetrics().get("usedIndexes");
  }

  /** The rows of the select on every indexed type are those of the one with no index, each of them once. */
  private void assertAnswersAsTheScan(final String what, final Function<Select, SelectWhereAfterBlock> where) {
    final List<Integer> expected = ids(where.apply(database.select().fromType(NONE)).documents());
    for (final String type : INDEXED) {
      assertThat(ids(where.apply(database.select().fromType(type)).documents())).as(type + ": " + what)
          .containsExactlyInAnyOrderElementsOf(expected);
      // a limit caps the candidates read from the index: not when some of them are no match
      if (!expected.isEmpty())
        assertThat(ids(where.apply(database.select().fromType(type)).limit(expected.size()).documents())).as(type + ", limit: " + what)
            .containsExactlyInAnyOrderElementsOf(expected);
    }
  }

  private static List<Integer> ids(final SelectIterator<Document> iterator) {
    final List<Integer> result = new ArrayList<>();
    while (iterator.hasNext())
      result.add(iterator.next().getInteger("id"));
    return result;
  }
}
