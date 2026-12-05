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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14743: {@code x IN (SELECT ...)} answered from an index on {@code x} looked a sub-query row holding a
 * list up as one key, and a row of several columns as the row itself, so neither matched anything. The scan matches a list row
 * item by item and reads a row of several columns through its first column ({@code QueryOperatorEquals.comparesValues}). I is
 * indexed (NOTUNIQUE), U is indexed (UNIQUE), J is not.
 */
class Issue14743InSubqueryIndexListRowTest extends TestHelper {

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

  @Test
  void listRowMatchesItemByItem() {
    assertEveryType("x in (select l from Q where tag = 'list')", 1, 2);
  }

  @Test
  void listRowAndScalarRow() {
    assertEveryType("x in (select l from Q where tag in ['list', 'scalar'])", 1, 2, 3);
  }

  @Test
  void rowOfSeveralColumnsIsReadThroughItsFirstColumn() {
    assertEveryType("x in (select l, s from Q where tag = 'list')", 1, 2);
    assertEveryType("x in (select s, l from Q where tag = 'list')", 4);
  }

  @Test
  void listRowWithAnotherCondition() {
    assertEveryType("x in (select l from Q where tag = 'list') and k > 0", 1, 2);
  }

  @Test
  void listRowAgreesWithExpand() {
    assertEveryType("x in (select expand(l) from Q where tag = 'list')", 1, 2);
  }

  @Test
  void nullItemMatchesNothing() {
    assertEveryType("x in (select l from Q where tag = 'nul')", 2);
  }

  @Test
  void repeatedValueReturnsTheRecordOnce() {
    assertEveryType("x in (select l from Q where tag in ['dup', 'five'])", 2);
    for (final String type : TYPES)
      try (final ResultSet rs = database.query("sql",
          "select count(*) as c from " + type + " where x in (select l from Q where tag in ['dup', 'five'])")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
      }
  }

  @Test
  void emptyListRowMatchesNothing() {
    assertEveryType("x in (select l from Q where tag = 'empty')");
  }

  @Test
  void notInAgrees() {
    assertThat(keys("I", "x not in (select l from Q where tag = 'list')")).isEqualTo(keys("J",
        "x not in (select l from Q where tag = 'list')"));
  }

  @Test
  void mapRowIsOneValue() {
    // A map is one value, not a collection of its values (#14729): the index does not look its values up. The scan still matches
    // it by its values until #14729 is fixed, so only the indexed types are asserted here
    for (final String type : new String[] { "I", "U" })
      assertThat(keys(type, "x in (select l from Q where tag = 'map')")).isEmpty();
  }

  @Test
  void byItemIndexOnListProperty() {
    final String condition = "t in (select l from Q where tag = 'list')";
    assertThat(plan("LB", condition)).contains("FETCH FROM INDEX");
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

  private String plan(final String type, final String condition) {
    try (final ResultSet rs = database.query("sql", "explain select k from " + type + " where " + condition)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
