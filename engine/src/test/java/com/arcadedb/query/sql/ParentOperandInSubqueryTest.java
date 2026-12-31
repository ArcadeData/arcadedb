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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.InternalExecutionPlan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.LocalResultSet;
import com.arcadedb.query.sql.parser.Statement;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A subquery condition whose operand is read from the outer row through {@code $parent}: when it may be an index key (and so served
 * by the index without keeping the first outer row's choice for the next ones), and how it compares with the values it is tested
 * against.
 */
class ParentOperandInSubqueryTest extends TestHelper {

  private static final int    RECORDS = 500;
  private static final String INNER   = "SELECT name FROM T WHERE id = $parent.$current.id + 1";

  @Override
  protected void beginTest() {
    createParentKeyFixture();
    createContainsAllFixture();
    createPropertyComparisonFixture();
  }

  // Regression: #12286
  @Test
  void theSubqueryIsPlannedOnTheIndex() {
    final Map<String, Object> outer = new HashMap<>();
    outer.put("id", 41);
    assertThat(planAndRun(INNER, outer)).as("planned under a parent").startsWith("FETCH FROM INDEX T[id]").endsWith("|n42");

    outer.put("id", 499);
    assertThat(planAndRun(INNER, outer)).as("no next record").endsWith("|");
    outer.put("id", null);
    assertThat(planAndRun(INNER, outer)).as("a null key finds nothing").endsWith("|");
  }

  // Regression: #12286
  @Test
  void aProjectionSubqueryReadsTheRecordOfEachOuterRow() {
    final String sql = "SELECT id, (" + INNER + ") AS nxt FROM T WHERE id < 40 OR name = 'no-id'";
    assertThat(rows(sql)).containsExactlyInAnyOrderElementsOf(expected(40, true));
  }

  // Regression: #12286
  @Test
  void aLetSubqueryReadsTheRecordOfEachOuterRow() {
    // the outer filter is kept off the index: a LET after an index fetch reads the index entry as $current (issue #12301)
    final String sql = "SELECT id, $n AS nxt FROM T LET $n = (" + INNER + ") WHERE id + 0 < 40 OR name = 'no-id'";
    assertThat(rows(sql)).containsExactlyInAnyOrderElementsOf(expected(40, true));
  }

  // Regression: #12286
  @Test
  void uncommittedChangesAreSeen() {
    database.begin();
    try {
      database.command("sql", "UPDATE T SET name = 'renamed' WHERE id = 6");
      database.newDocument("T").set("id", 11).set("name", "fresh").save();
      final List<String> rows = rows("SELECT id, (" + INNER + ") AS nxt FROM T WHERE id IN [5, 10]");
      assertThat(rows).containsExactlyInAnyOrder("5->renamed", "10->fresh");
    } finally {
      database.rollback();
    }
  }

  // Regression: #12286
  @Test
  void aContainsAllOverTheParentListAnswersEveryRow() {
    // the outer row 1 asks for the list [1], the outer row 2 for the empty list: an empty operand is satisfied by
    // every collection, so both inner records answer it
    final String sql = "SELECT id, $n.name AS names FROM Outer2 LET $n = (SELECT name FROM Inner2 WHERE nums CONTAINSALL $parent.$current.list) ORDER BY id";
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final Object names = r.getProperty("names");
        final List<String> list = names == null ? List.of() : ((List<?>) names).stream().map(String::valueOf).sorted().toList();
        rows.add(r.getProperty("id") + "->" + String.join(",", list));
      }
    }
    assertThat(rows).as("the outer rows").containsExactly("1->one", "2->one,two");
  }

  // Regression: #12286
  @Test
  void aParentPropertyIsNotConvertedToTheItemTypeOfTheList() {
    // the string "01" is not the integer 1
    final String sql = "SELECT (SELECT key FROM InnerRec WHERE $parent.$current.key IN [1]) AS m FROM OuterRec";
    final List<List<String>> rows = innerKeysPerOuterRow(sql);
    assertThat(rows).as("one outer row").hasSize(1);
    assertThat(rows.getFirst()).as("the string '01' is not the integer 1").isEmpty();
  }

  // Regression: #12286
  @Test
  void aParentPropertyOfTheSameTypeStillMatches() {
    // the integer 1 is the integer 1
    final String sql = "SELECT (SELECT key FROM InnerRec WHERE $parent.$current.num IN [1]) AS m FROM OuterRec";
    final List<List<String>> rows = innerKeysPerOuterRow(sql);
    assertThat(rows).as("one outer row").hasSize(1);
    assertThat(rows.getFirst()).as("the integer 1 is the integer 1").containsExactly("1");
  }

  private void createParentKeyFixture() {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 4");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE S EXTENDS T");
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(i % 5 == 4 ? "S" : "T").set("id", i).set("name", "n" + i).save();
      // an outer row with no id: its key is null and finds nothing
      database.newDocument("T").set("name", "no-id").save();
    });
    database.transaction(() -> database.command("sql", "DELETE FROM T WHERE id = 11"));
  }

  private void createContainsAllFixture() {
    database.command("sql", "CREATE DOCUMENT TYPE Inner2");
    database.command("sql", "CREATE PROPERTY Inner2.nums LIST OF INTEGER");
    database.command("sql", "CREATE PROPERTY Inner2.name STRING");
    database.command("sql", "CREATE INDEX ON Inner2 (nums BY ITEM) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Outer2");
    database.command("sql", "CREATE PROPERTY Outer2.id INTEGER");
    database.command("sql", "CREATE PROPERTY Outer2.list LIST OF INTEGER");
    database.transaction(() -> {
      database.newDocument("Inner2").set("nums", List.of(1)).set("name", "one").save();
      database.newDocument("Inner2").set("nums", List.of(2)).set("name", "two").save();
      database.newDocument("Outer2").set("id", 1).set("list", List.of(1)).save();
      database.newDocument("Outer2").set("id", 2).set("list", List.of()).save();
    });
  }

  private void createPropertyComparisonFixture() {
    database.command("sql", "CREATE DOCUMENT TYPE OuterRec");
    database.command("sql", "CREATE PROPERTY OuterRec.key STRING");
    database.command("sql", "CREATE PROPERTY OuterRec.num INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE InnerRec");
    database.command("sql", "CREATE PROPERTY InnerRec.key INTEGER");
    database.transaction(() -> {
      database.newDocument("OuterRec").set("key", "01").set("num", 1).save();
      database.newDocument("InnerRec").set("key", 1).save();
    });
  }

  /** Plans {@code sql} the way a subquery is planned, under a context whose parent holds the outer row, and runs it. */
  private String planAndRun(final String sql, final Map<String, Object> outerRow) {
    final BasicCommandContext parent = new BasicCommandContext();
    parent.setDatabase(database);
    parent.setVariable("current", new ResultInternal(outerRow));
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setParent(parent);

    final Statement statement = ((DatabaseInternal) database).getStatementCache().get(sql);
    final InternalExecutionPlan plan = statement.createExecutionPlan(context);
    final String firstStep = plan.prettyPrint(0, 2).lines().filter(l -> l.contains("FETCH FROM")).findFirst().orElse("").trim()
        .replaceFirst("^\\+ ", "");
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = new LocalResultSet(plan)) {
      rs.forEachRemaining(r -> names.add(r.getProperty("name")));
    }
    return firstStep + "|" + String.join(",", names);
  }

  private List<String> rows(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.stream().map(r -> r.getProperty("id") + "->" + nameOf(r.getProperty("nxt"))).toList();
    }
  }

  private static String nameOf(final Object nxt) {
    if (!(nxt instanceof List<?> list) || list.isEmpty())
      return "";
    return ((Result) list.getFirst()).getProperty("name");
  }

  private static List<String> expected(final int below, final boolean withNoId) {
    final List<String> rows = new ArrayList<>();
    for (int i = 0; i < below; i++)
      if (i != 11)
        rows.add(i + "->" + (i + 1 == 11 ? "" : "n" + (i + 1)));
    if (withNoId)
      rows.add("null->");
    return rows;
  }

  private List<List<String>> innerKeysPerOuterRow(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.stream().map(r -> {
        final Object m = r.getProperty("m");
        if (m == null)
          return List.<String>of();
        return ((List<?>) m).stream().map(o -> o instanceof Result result ? String.valueOf((Object) result.getProperty("key")) : String.valueOf(o)).toList();
      }).toList();
    }
  }
}
