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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The values a sub-query row hands to {@code IN} and {@code =}: maps, binaries, lists and rows of several columns, with and
 * without an index on the tested property.
 */
class InSubqueryRowValueTest {

  /**
   * {@code x IN (SELECT m FROM Q)} where the column {@code m} holds a MAP matched every scalar equal to one of the map's values. A map
   * is one value, as in the literal list and LET forms; a LIST column is still matched item by item.
   */
  @Nested
  class MapValueRows extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.command("sql", "CREATE DOCUMENT TYPE Q");
      database.command("sql", "CREATE DOCUMENT TYPE I");
      database.command("sql", "CREATE PROPERTY I.x INTEGER");
      database.command("sql", "CREATE INDEX ON I (x) NOTUNIQUE");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"x\":1},{\"k\":2,\"x\":5},{\"k\":3,\"x\":{\"a\":5,\"b\":1}},"
            + "{\"k\":4,\"x\":\"a\"},{\"k\":5,\"x\":[5,1]}]");
        database.command("sql", "INSERT INTO Q CONTENT [{\"m\":{\"a\":5,\"b\":1},\"l\":[5,1]}]");
        database.command("sql", "INSERT INTO I CONTENT [{\"k\":1,\"x\":1},{\"k\":2,\"x\":5},{\"k\":3,\"x\":7}]");
      });
    }

    // Regression: #14729
    @Test
    void mapRowMatchesOnlyTheMap() {
      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT m FROM Q) ORDER BY k")).containsExactly(3);
      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT {'a':5,'b':1} AS m) ORDER BY k")).containsExactly(3);
      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT m FROM Q WHERE m.a = 5) ORDER BY k")).containsExactly(3);
    }

    // Regression: #14729
    @Test
    void sameAnswerAsTheListAndLetForms() {
      final List<Integer> expected = keys("SELECT k FROM P WHERE x IN [{\"a\":5,\"b\":1}] ORDER BY k");
      assertThat(expected).containsExactly(3);
      assertThat(keys("SELECT k FROM P LET $l = (SELECT m FROM Q) WHERE x IN $l.m ORDER BY k")).isEqualTo(expected);
      assertThat(keys("SELECT k FROM P WHERE x = (SELECT m FROM Q)[0].m ORDER BY k")).isEqualTo(expected);
      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT m FROM Q) ORDER BY k")).isEqualTo(expected);
    }

    // Regression: #14729
    @Test
    void notInKeepsTheScalarsEqualToAMapValue() {
      assertThat(keys("SELECT k FROM P WHERE x NOT IN (SELECT m FROM Q) ORDER BY k")).containsExactly(1, 2, 4, 5);
    }

    // Regression: #14729
    @Test
    void indexedPropertyIsNotMatchedByAMapValue() {
      assertThat(keys("SELECT k FROM I WHERE x IN (SELECT m FROM Q) ORDER BY k")).isEmpty();
      assertThat(keys("SELECT k FROM I WHERE x NOT IN (SELECT m FROM Q) ORDER BY k")).containsExactly(1, 2, 3);
    }

    // Regression: #14729
    @Test
    void listRowIsStillMatchedItemByItem() {
      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT l FROM Q) ORDER BY k")).containsExactly(1, 2, 5);
    }

    // Regression: #14729
    /** {@code =} against one sub-query row compares its first property the same way: a map is one value there too. */
    @Test
    void equalityWithAMapRowMatchesOnlyTheMap() {
      assertThat(keys("SELECT k FROM P WHERE x = (SELECT m FROM Q)[0] ORDER BY k")).containsExactly(3);
      assertThat(keys("SELECT k FROM P WHERE x <> (SELECT m FROM Q)[0] ORDER BY k")).containsExactly(1, 2, 4, 5);
    }

    // Regression: #14729
    /** A BINARY value is one value too, not a sequence of bytes: a scalar equal to one of its bytes is no match. */
    @Test
    void binaryRowIsOneValue() {
      database.command("sql", "CREATE DOCUMENT TYPE B");
      database.command("sql", "CREATE PROPERTY B.b BINARY");
      database.transaction(() -> {
        database.newDocument("B").set("b", new byte[] { 5, 1 }).save();
        // distinct arrays: an equal content matches, a different content does not
        database.newDocument("P").set("k", 6).set("x", new byte[] { 5, 1 }).save();
        database.newDocument("P").set("k", 7).set("x", new byte[] { 5, 2 }).save();
      });

      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT b FROM B) ORDER BY k")).contains(6).doesNotContain(1, 2, 7);
      assertThat(keys("SELECT k FROM P WHERE x = (SELECT b FROM B)[0] ORDER BY k")).contains(6).doesNotContain(1, 2, 7);
      assertThat(keys("SELECT k FROM P WHERE x NOT IN (SELECT b FROM B) ORDER BY k")).contains(1, 2, 7).doesNotContain(6);
      assertThat(keys("SELECT k FROM I WHERE x IN (SELECT b FROM B) ORDER BY k")).isEmpty();
      assertThat(keys("SELECT k FROM P WHERE x IN (SELECT b FROM B) ORDER BY k")).isEqualTo(
          keys("SELECT k FROM P WHERE x IN ? ORDER BY k", List.of(new byte[] { 5, 1 })));
    }

    private List<Integer> keys(final String sql, final Object... args) {
      final List<Integer> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, args)) {
        while (rs.hasNext())
          out.add(rs.next().<Number>getProperty("k").intValue());
      }
      return out;
    }
  }

  /**
   * {@code x IN (SELECT ...)} answered from an index on {@code x} looked a sub-query row holding a list up as one key, and a row of
   * several columns as the row itself, so neither matched anything. The scan matches a list row item by item and reads a row of
   * several columns through its first column ({@code QueryOperatorEquals.comparesValues}). I is indexed (NOTUNIQUE), U is indexed
   * (UNIQUE), J is not.
   */
  @Nested
  class ListAndMultiColumnRows extends TestHelper {
    private static final String[] TYPES = { "I", "U", "J" };

    @Override
    protected void beginTest() {
      database.command("sqlscript", """
          create document type I; create property I.x integer; create index on I(x) notunique;
          create document type U; create property U.x integer; create index on U(x) unique;
          create document type J; create property J.x integer;
          create document type Q;
          create document type LB; create property LB.t list; create index on LB(t by item) notunique;
          create document type LN; create property LN.t list;
          """);
      database.transaction(() -> {
        for (final String type : TYPES)
          database.command("sql", "insert into " + type + " content [{'k':1,'x':1},{'k':2,'x':5},{'k':3,'x':7},{'k':4,'x':9}]");
        database.command("sql", "insert into I set k = 5");
        database.command("sql", "insert into J set k = 5");
        for (final String type : new String[] { "LB", "LN" })
          database.command("sql", "insert into " + type + " content [{'k':1,'t':[5,1]},{'k':2,'t':[5]},{'k':3,'t':[7]}]");
        database.command("sql", "insert into Q set tag = 'list', l = [5,1], s = 9");
        database.command("sql", "insert into Q set tag = 'scalar', l = 7, s = 1");
        database.command("sql", "insert into Q set tag = 'nul', l = [5,null]");
        database.command("sql", "insert into Q set tag = 'dup', l = [5,5]");
        database.command("sql", "insert into Q set tag = 'five', l = 5");
        database.command("sql", "insert into Q set tag = 'empty', l = []");
        database.command("sql", "insert into Q set tag = 'map', l = {'a':5}");
      });
    }

    // Regression: #14743
    @Test
    void listRowMatchesItemByItem() {
      assertEveryType("x in (select l from Q where tag = 'list')", 1, 2);
    }

    // Regression: #14743
    @Test
    void listRowAndScalarRow() {
      assertEveryType("x in (select l from Q where tag in ['list', 'scalar'])", 1, 2, 3);
    }

    // Regression: #14743
    @Test
    void rowOfSeveralColumnsIsReadThroughItsFirstColumn() {
      assertEveryType("x in (select l, s from Q where tag = 'list')", 1, 2);
      assertEveryType("x in (select s, l from Q where tag = 'list')", 4);
    }

    // Regression: #14743
    @Test
    void listRowWithAnotherCondition() {
      assertEveryType("x in (select l from Q where tag = 'list') and k > 0", 1, 2);
    }

    // Regression: #14743
    @Test
    void listRowAgreesWithExpand() {
      assertEveryType("x in (select expand(l) from Q where tag = 'list')", 1, 2);
    }

    // Regression: #14743
    @Test
    void nullItemMatchesNothing() {
      assertEveryType("x in (select l from Q where tag = 'nul')", 2);
    }

    // Regression: #14743
    @Test
    void nullFirstColumnMatchesNothing() {
      // the scan reads a row whose first column is null as no value at all: it must not look the null key up and return the
      // records without x
      assertEveryType("x in (select s from Q where tag = 'nul')");
      assertEveryType("x in (select s, l from Q where tag = 'nul')");
    }

    // Regression: #14743
    @Test
    void indexTargetReadsTheRowLikeTheTypeTarget() {
      // `select from index:` takes another path (FetchFromIndexStep.processInCondition) that must read the rows the same way
      assertThat(indexKeys("key in (select l from Q where tag = 'list')")).containsExactlyInAnyOrder(1, 2);
      assertThat(indexKeys("key in (select l, s from Q where tag = 'list')")).containsExactlyInAnyOrder(1, 2);
      assertThat(indexKeys("key in (select l from Q where tag in ['list', 'scalar'])")).containsExactlyInAnyOrder(1, 2, 3);
      assertThat(indexKeys("key in (select s from Q where tag = 'nul')")).isEmpty();
      assertThat(indexKeys("key in (select l from Q where tag = 'nul')")).containsExactly(2);
    }

    // Regression: #14743
    @Test
    void repeatedValueReturnsTheRecordOnce() {
      assertEveryType("x in (select l from Q where tag in ['dup', 'five'])", 2);
      for (final String type : TYPES)
        try (final ResultSet rs = database.query("sql",
            "select count(*) as c from " + type + " where x in (select l from Q where tag in ['dup', 'five'])")) {
          assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
        }
    }

    // Regression: #14743
    @Test
    void emptyListRowMatchesNothing() {
      assertEveryType("x in (select l from Q where tag = 'empty')");
    }

    // Regression: #14743
    @Test
    void notInAgrees() {
      assertThat(keys("I", "x not in (select l from Q where tag = 'list')")).isEqualTo(keys("J",
          "x not in (select l from Q where tag = 'list')"));
    }

    // Regression: #14743
    @Test
    void mapRowIsOneValue() {
      // A map is one value, not a collection of its values (#14729): the index does not look its values up. The scan still matches
      // it by its values until #14729 is fixed, so only the indexed types are asserted here
      for (final String type : new String[] { "I", "U" })
        assertThat(keys(type, "x in (select l from Q where tag = 'map')")).isEmpty();
    }

    // Regression: #14743
    @Test
    void byItemIndexOnListProperty() {
      // a BY ITEM index declines an IN whose values are not known to be items when the plan is made (#15219), so this pins only
      // that the answer is the one of the type without an index
      final String condition = "t in (select l from Q where tag = 'list')";
      assertThat(keys("LB", condition)).isEqualTo(keys("LN", condition)).containsExactly(1, 2);
    }

    private void assertEveryType(final String condition, final Integer... expected) {
      for (final String type : TYPES)
        assertThat(keys(type, condition)).as(type + ": " + condition).containsExactly(expected);
      assertThat(plan("I", condition)).contains("FETCH FROM INDEX");
      assertThat(plan("U", condition)).contains("FETCH FROM INDEX");
      assertThat(plan("J", condition)).doesNotContain("FETCH FROM INDEX");
    }

    private List<Integer> keys(final String type, final String condition) {
      final List<Integer> keys = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "select k from " + type + " where " + condition + " order by k")) {
        while (rs.hasNext())
          keys.add(rs.next().getProperty("k"));
      }
      return keys;
    }

    private List<Integer> indexKeys(final String condition) {
      final List<Integer> keys = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "select from index:`I[x]` where " + condition)) {
        while (rs.hasNext())
          keys.add(rs.next().<Identifiable>getProperty("rid").asDocument().getInteger("k"));
      }
      return keys;
    }

    private String plan(final String type, final String condition) {
      try (final ResultSet rs = database.query("sql", "explain select k from " + type + " where " + condition)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }
}
