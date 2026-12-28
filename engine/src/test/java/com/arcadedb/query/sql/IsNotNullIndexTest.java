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
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code p IS NOT NULL} on the only property of an index that skips null keys is the whole iteration of that index: the index holds
 * one entry for each record whose p is not null and none for the others. SQL and openCypher used to scan the type. Every other index
 * shape keeps the scan, because its iteration is not that set: one that stores null keys, a composite one (it holds records whose
 * first property is null), and one over the items of a list (an entry per item, none for an empty list).
 */
class IsNotNullIndexTest extends TestHelper {
  private static final int RECORDS = 3_000;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V BUCKETS 4");
    database.command("sql", "CREATE PROPERTY V.k INTEGER (mandatory true, notnull true)");
    database.command("sql", "CREATE PROPERTY V.sp INTEGER");
    database.command("sql", "CREATE PROPERTY V.ni STRING");
    database.command("sql", "CREATE PROPERTY V.c1 STRING");
    database.command("sql", "CREATE PROPERTY V.c2 STRING");
    database.command("sql", "CREATE PROPERTY V.tags LIST OF STRING");
    database.command("sql", "CREATE PROPERTY V.dp INTEGER");
    database.command("sql", "CREATE PROPERTY V.mp INTEGER");
    database.command("sql", "CREATE PROPERTY V.ns STRING");
    database.command("sql", "CREATE INDEX ON V (k) UNIQUE");
    database.command("sql", "CREATE INDEX ON V (sp) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON V (ni) NOTUNIQUE NULL_STRATEGY INDEX");
    database.command("sql", "CREATE INDEX ON V (c1, c2) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON V (tags BY ITEM) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON V (dp) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON V (mp) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON V (ns) NOTUNIQUE NULL_STRATEGY SKIP");
    // the subtype inherits the indexes, and a polymorphic query reads its records through them
    database.command("sql", "CREATE VERTEX TYPE W EXTENDS V");

    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++) {
        final var v = database.newVertex(i % 7 == 6 ? "W" : "V").set("k", i);
        if (i % 50 == 0)
          v.set("sp", i % 3);
        if (i % 40 == 0)
          v.set("ni", "n" + (i % 5));
        if (i % 30 == 0)
          v.set("c1", "a" + (i % 4));
        if (i % 20 == 0)
          v.set("c2", "b" + (i % 4));
        if (i % 25 == 0)
          v.set("tags", i % 2 == 0 ? List.of("x", "y") : List.of());
        // dense: on 9 records in 10
        if (i % 10 != 0)
          v.set("dp", i % 9);
        // one record in 5: under a quarter of the type, but too many for a page of 10 sorted on k
        if (i % 5 == 0)
          v.set("mp", i % 11);
        if (i % 60 == 0)
          v.set("ns", "s" + (i % 13));
        v.save();
      }
    });
    // deleted records must stay out of the answer whatever serves it
    database.transaction(() -> database.command("sql", "DELETE FROM V WHERE k = 100 OR k = 1200"));
  }

  // Regression: #12285
  @Test
  void sqlReadsTheIndexThatSkipsNulls() {
    final Predicate<Document> spSet = d -> d.get("sp") != null;
    assertSql("SELECT k FROM V WHERE sp IS NOT NULL", "FETCH FROM INDEX V[sp]", spSet);
    assertSql("SELECT k FROM V WHERE sp IS NOT NULL AND k < 1500", null, d -> spSet.test(d) && d.getInteger("k") < 1500);
    assertSql("SELECT k FROM V WHERE sp IS NOT NULL AND k % 3 = 0", "FETCH FROM INDEX V[sp]",
        d -> spSet.test(d) && d.getInteger("k") % 3 == 0);
    // the subtype alone, through the index it inherits
    assertSql("SELECT k FROM W WHERE sp IS NOT NULL", null, d -> spSet.test(d) && d.getType().getName().equals("W"));
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM V WHERE sp IS NOT NULL")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(expected(spSet).size());
    }
  }

  // Regression: #12285
  @Test
  void sqlReadsAStringIndexThatSkipsNulls() {
    assertSql("SELECT k FROM V WHERE ns IS NOT NULL", "FETCH FROM INDEX V[ns]", d -> d.get("ns") != null);
  }

  // Regression: #12285
  @Test
  void sqlKeepsTheScanWhenMostRecordsHaveTheProperty() {
    // walking an index that holds 9 records in 10 loads them in key order: the scan reads the same records in physical order
    assertSql("SELECT k FROM V WHERE dp IS NOT NULL", "FETCH FROM TYPE V", d -> d.get("dp") != null);
  }

  // Regression: #12285
  @Test
  void sqlBoundOnTheSamePropertyWins() {
    assertSql("SELECT k FROM V WHERE sp IS NOT NULL AND sp > 0", "FETCH FROM INDEX V[sp]",
        d -> d.get("sp") != null && d.getInteger("sp") > 0);
    assertSql("SELECT k FROM V WHERE sp > 0 AND sp IS NOT NULL", "FETCH FROM INDEX V[sp]",
        d -> d.get("sp") != null && d.getInteger("sp") > 0);
  }

  // Regression: #12285
  @Test
  void sqlOrderByTheIndexedProperty() {
    for (final String direction : List.of("ASC", "DESC")) {
      final String sql = "SELECT k, sp FROM V WHERE sp IS NOT NULL ORDER BY sp " + direction;
      try (final ResultSet rs = database.query("sql", sql)) {
        final List<Integer> values = rs.stream().map(r -> r.<Integer>getProperty("sp")).toList();
        final List<Integer> sorted = new ArrayList<>(values);
        sorted.sort(direction.equals("ASC") ? Comparator.naturalOrder() : Comparator.reverseOrder());
        assertThat(values).as(sql).hasSize(expected(d -> d.get("sp") != null).size()).containsExactlyElementsOf(sorted);
      }
    }
  }

  // Regression: #12285
  @Test
  void sqlPageSortedOnAnotherIndexStillWalksThatIndex() {
    // 600 records have mp: reading them all to keep the first 10 by k costs more than walking the index of k, which cannot be null,
    // in order and stopping at the 10th record that has mp
    final String sql = "SELECT k FROM V WHERE mp IS NOT NULL ORDER BY k LIMIT 10";
    try (final ResultSet rs = database.query("sql", sql)) {
      final List<Integer> keys = rs.stream().map(r -> r.<Integer>getProperty("k")).toList();
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("%s (issue #12285):%n%s", sql, plan).doesNotContain("FETCH FROM INDEX V[mp]");
      final List<Integer> expected = new ArrayList<>(keysOf(expected(d -> d.get("mp") != null)));
      expected.sort(Comparator.naturalOrder());
      assertThat(keys).containsExactlyElementsOf(expected.subList(0, 10));
    }
  }

  // Regression: #12285
  @Test
  void sqlUpdateAndDeleteThroughTheIndex() {
    final List<Document> withSp = expected(d -> d.get("sp") != null);
    database.begin();
    try {
      try (final ResultSet rs = database.command("sql", "UPDATE V SET sp = sp + 10 WHERE sp IS NOT NULL")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(withSp.size());
      }
      // every record moved once, not again when its new key came up later in the walk
      assertThat(expected(d -> d.get("sp") != null && d.getInteger("sp") >= 10 && d.getInteger("sp") < 13)).hasSize(withSp.size());
      try (final ResultSet rs = database.command("sql", "DELETE FROM V WHERE sp IS NOT NULL")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(withSp.size());
      }
      assertThat(expected(d -> d.get("sp") != null)).isEmpty();
    } finally {
      database.rollback();
    }
  }

  // Regression: #12285
  @Test
  void sqlKeepsTheScanForEveryOtherIndexShape() {
    assertSql("SELECT k FROM V WHERE ni IS NOT NULL", "FETCH FROM TYPE V", d -> d.get("ni") != null);
    assertSql("SELECT k FROM V WHERE c1 IS NOT NULL", "FETCH FROM TYPE V", d -> d.get("c1") != null);
    assertSql("SELECT k FROM V WHERE c2 IS NOT NULL", "FETCH FROM TYPE V", d -> d.get("c2") != null);
    assertSql("SELECT k FROM V WHERE tags IS NOT NULL", "FETCH FROM TYPE V", d -> d.get("tags") != null);
  }

  // Regression: #12285
  @Test
  void anEqualityStillWinsOverTheWholeIndex() {
    assertSql("SELECT k FROM V WHERE sp IS NOT NULL AND k = 500", "FETCH FROM INDEX V[k]", d -> d.getInteger("k") == 500);
  }

  // Regression: #12285
  @Test
  void uncommittedChangesAreSeen() {
    database.begin();
    try {
      database.command("sql", "UPDATE V SET sp = 9 WHERE k = 7");
      database.command("sql", "UPDATE V SET sp = null WHERE k = 50");
      database.newVertex("V").set("k", 99_999).set("sp", 1).save();
      final List<Integer> sql = keys("sql", "SELECT k FROM V WHERE sp IS NOT NULL");
      assertThat(sql).contains(7, 99_999).doesNotContain(50).containsExactlyInAnyOrderElementsOf(keysOf(expected(d -> d.get("sp") != null)));
      final List<Integer> cypher = keys("opencypher", "MATCH (n:V) WHERE n.sp IS NOT NULL RETURN n.k AS k");
      assertThat(cypher).containsExactlyInAnyOrderElementsOf(sql);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12285
  @Test
  void cypherReadsTheIndexThatSkipsNulls() {
    final Predicate<Document> spSet = d -> d.get("sp") != null;
    assertCypher("MATCH (n:V) WHERE n.sp IS NOT NULL RETURN n.k AS k", "NodeIndexRangeScan", spSet);
    assertCypher("MATCH (n:V) WHERE n.sp IS NOT NULL AND n.k % 3 = 0 RETURN n.k AS k", "NodeIndexRangeScan",
        d -> spSet.test(d) && d.getInteger("k") % 3 == 0);
    assertCypher("MATCH (n:W) WHERE n.sp IS NOT NULL RETURN n.k AS k", null, d -> spSet.test(d) && d.getType().getName().equals("W"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:V) WHERE n.sp IS NOT NULL RETURN count(n) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(expected(spSet).size());
    }
  }

  // Regression: #12285
  @Test
  void cypherBoundOnTheSamePropertyWins() {
    final Predicate<Document> positive = d -> d.get("sp") != null && d.getInteger("sp") > 0;
    assertCypher("MATCH (n:V) WHERE n.sp IS NOT NULL AND n.sp > 0 RETURN n.k AS k", "NodeIndexRangeScan", positive);
    assertCypher("MATCH (n:V) WHERE n.sp > 0 AND n.sp IS NOT NULL RETURN n.k AS k", "NodeIndexRangeScan", positive);
  }

  // Regression: #12285
  /**
   * The walk of the index that answers {@code IS NOT NULL} also gives the ORDER BY its order: nothing is left to test on the
   * vertices it passes over, so a SKIP or a LIMIT does not load them (CypherSkipLimitRegressionTest counts the loads). The rows
   * are still exactly the vertices with the property, in the transaction that changed them too.
   */
  @Test
  void anOrderedWalkOfTheIndexAnswersTheRowsWithTheProperty() {
    final String query = "MATCH (n:V) WHERE n.sp IS NOT NULL RETURN n.k AS k, n.sp AS sp ORDER BY n.sp DESC LIMIT 1000";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("the walk answers the filter (issue #12285):%n%s", plan).contains("NodeIndexRangeScan").doesNotContain("Filter");
    }
    assertOrderedRowsWithTheProperty(query);

    database.begin();
    try {
      database.command("sql", "UPDATE V SET sp = 9 WHERE k = 7");
      database.command("sql", "UPDATE V SET sp = null WHERE k = 50");
      database.newVertex("V").set("k", 99_999).set("sp", 1).save();
      assertOrderedRowsWithTheProperty(query);
      assertThat(keys("opencypher", query)).contains(7, 99_999).doesNotContain(50);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12285
  @Test
  void cypherKeepsTheScanForEveryOtherIndexShape() {
    assertCypher("MATCH (n:V) WHERE n.ni IS NOT NULL RETURN n.k AS k", "NodeByLabelScan", d -> d.get("ni") != null);
    assertCypher("MATCH (n:V) WHERE n.c1 IS NOT NULL RETURN n.k AS k", "NodeByLabelScan", d -> d.get("c1") != null);
    assertCypher("MATCH (n:V) WHERE n.c2 IS NOT NULL RETURN n.k AS k", "NodeByLabelScan", d -> d.get("c2") != null);
    assertCypher("MATCH (n:V) WHERE n.tags IS NOT NULL RETURN n.k AS k", "NodeByLabelScan", d -> d.get("tags") != null);
    // IS NULL is the complement of the index: still a scan
    assertCypher("MATCH (n:V) WHERE n.sp IS NULL RETURN n.k AS k", "NodeByLabelScan", d -> d.get("sp") == null);
  }

  private void assertSql(final String sql, final String firstStep, final Predicate<Document> filter) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final List<Integer> keys = rs.stream().map(r -> r.<Integer>getProperty("k")).toList();
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      if (firstStep != null)
        assertThat(plan).as("%s (issue #12285):%n%s", sql, plan).contains(firstStep);
      assertThat(keys).as(sql).containsExactlyInAnyOrderElementsOf(keysOf(expected(filter)));
    }
  }

  private void assertCypher(final String cypher, final String operator, final Predicate<Document> filter) {
    if (operator != null)
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher)) {
        final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
        assertThat(plan).as("%s (issue #12285):%n%s", cypher, plan).contains(operator);
      }
    assertThat(keys("opencypher", cypher)).as(cypher).containsExactlyInAnyOrderElementsOf(keysOf(expected(filter)));
  }

  /** The rows of {@code query} (k, sp) come in descending sp, and are the records a scan finds with sp set. */
  private void assertOrderedRowsWithTheProperty(final String query) {
    final List<Integer> keys = new ArrayList<>();
    int previous = Integer.MAX_VALUE;
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final int sp = row.<Number>getProperty("sp").intValue();
        assertThat(sp).as(query).isLessThanOrEqualTo(previous);
        previous = sp;
        keys.add(row.<Number>getProperty("k").intValue());
      }
    }
    assertThat(keys).as(query).containsExactlyInAnyOrderElementsOf(keysOf(expected(d -> d.get("sp") != null)));
  }

  private List<Integer> keys(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      return rs.stream().map(r -> r.<Integer>getProperty("k")).toList();
    }
  }

  /** The records of V and its subtype a scan finds with {@code filter}: what any plan must return. */
  private List<Document> expected(final Predicate<Document> filter) {
    final List<Document> documents = new ArrayList<>();
    final Iterator<?> it = database.iterateType("V", true);
    while (it.hasNext()) {
      final Document document = ((Record) it.next()).asDocument();
      if (filter.test(document))
        documents.add(document);
    }
    return documents;
  }

  private static List<Integer> keysOf(final List<Document> documents) {
    return documents.stream().map(d -> d.getInteger("k")).toList();
  }
}
