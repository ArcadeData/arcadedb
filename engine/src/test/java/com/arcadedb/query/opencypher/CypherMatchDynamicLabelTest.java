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
package com.arcadedb.query.opencypher;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.opencypher.planner.OptimizerFailures;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A MATCH with a dynamic label, {@code (n:$($label))}, or with a nameless node that has a property map is planned by the optimizer
 * (#15593): it answers, and leaves the graph, as the steps do.
 */
class CypherMatchDynamicLabelTest extends TestHelper {
  private static final Map<String, Object> PARAMETERS = new HashMap<>();

  static {
    PARAMETERS.put("a", "A");
    PARAMETERS.put("b", "B");
    PARAMETERS.put("none", "Nope");
    PARAMETERS.put("ls", List.of("A", "B"));
    PARAMETERS.put("e", List.of());
    PARAMETERS.put("k", 3);
  }

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  /** 40 nodes: A, B and C are of one supertype, S extends A, C has no index, and one node is both A and B. */
  private static void createGraph(final Database database) {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.id INTEGER");
    for (final String type : new String[] { "A", "B", "C" })
      database.command("sql", "CREATE VERTEX TYPE " + type + " EXTENDS V");
    database.command("sql", "CREATE VERTEX TYPE S EXTENDS A");
    database.command("sql", "CREATE INDEX ON A (id) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON B (id) NOTUNIQUE");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE T");
    final String[] types = { "A", "B", "C", "S" };
    database.transaction(() -> {
      for (int i = 0; i < 40; i++)
        database.newVertex(types[i % 4]).set("id", i % 20).set("x", i % 3).set("lab", types[i * 7 / 5 % 4]).save();
      run(database, "CREATE (:A:B {id: 1, x: 1, lab: 'B'})");
      run(database, "MATCH (a:V), (b:V) WHERE (a.id * 7 + a.x + b.id) % 11 = 0 CREATE (a)-[:R]->(b)");
      run(database, "MATCH (a:V), (b:V) WHERE (a.id + b.id * 5 + b.x) % 13 = 0 CREATE (a)-[:T]->(b)");
    });
  }

  private static void createView(final Database database) {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C, S) EDGE TYPES (R, T) PROPERTIES (id, x, lab) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
  }

  private static void run(final Database database, final String command) {
    try (final ResultSet rows = database.command("opencypher", command)) {
      while (rows.hasNext())
        rows.next();
    }
  }

  /** Labels that read no row, with every filter and tail: planned as if they were written. */
  @ParameterizedTest
  @ValueSource(strings = { "$($a)", "$('S')", "$($none)", "$($ls)", "$any($ls)", "$all($ls)", "$($e)", "$any($e)", "A|$($b)", "A&$($b)",
      "A:$($b)", "C|$($none)", "!$($a)", "$($a)|$($b)", "$(toUpper('b'))", "$(CASE WHEN toUpper('b') IS NULL THEN 'A' ELSE 'B' END)", "A&$($a)" })
  void aLabelKnownBeforeTheStatementReads(final String label) {
    final List<String> queries = new ArrayList<>();
    for (final String[] filter : new String[][] { { "", "" }, { " {id: $k}", "" }, { "", " WHERE n.id > 5" },
        { "", " WHERE n.x = 1 AND n.id IN [1, 2, 3]" } })
      for (final String query : new String[] { "MATCH (n:%s%s)%s RETURN n.id AS i, n.x AS x",
          "MATCH (n:%s%s)-[:R]->(m)%s RETURN n.id AS i, m.id AS j", "MATCH (a:A)-[:R]->(n:%s%s)%s RETURN a.id AS i, n.id AS j",
          "MATCH (a:A {id: 3}), (n:%s%s)%s RETURN a.x AS i, n.id AS j",
          "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(n:%s%s)%s RETURN a.id AS i, n.id AS j",
          "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(n:%s%s)%s RETURN count(n) AS c } RETURN a.id AS i, c",
          "MATCH p = (a)-[:R*1..2]->(n:%s%s)%s RETURN a.id AS i, length(p) AS j",
          "MATCH (n)-[:T]->(b) MATCH (n:%s%s)-[:R]->(c)%s RETURN n.id AS i, b.id AS j, c.id AS k",
          "UNWIND [1, 2, 2] AS u MATCH (n:%s%s)%s RETURN u, n.id AS i" })
        queries.add(query.formatted(label, filter[0], filter[1]));
    assertAgree(queries);
  }

  /** Labels a node of the pattern gives. */
  @ParameterizedTest
  @ValueSource(strings = { "$(a.lab)", "$any([a.lab, 'C'])", "C|$(a.lab)", "A&$(a.lab)", "$([a.lab])" })
  void aLabelReadFromANode(final String label) {
    final List<String> queries = new ArrayList<>();
    for (final String[] filter : new String[][] { { "", "" }, { " {id: $k}", "" }, { " {id: a.id}", "" }, { " {x: a.x}", "" },
        { "", " WHERE n.id > a.id" } })
      for (final String query : new String[] { "MATCH (a:A)-[:R]->(n:%s%s)%s RETURN a.id AS i, n.id AS j",
          "MATCH (a:A), (n:%s%s)%s RETURN a.id AS i, n.id AS j", "MATCH (n:%s%s), (a:B)%s RETURN a.id AS i, n.id AS j",
          "MATCH (a:A) MATCH (n:%s%s)-[:R]->(c)%s RETURN a.id AS i, n.id AS j, c.id AS k",
          "MATCH (a:A) WITH a MATCH (n:%s%s)%s RETURN a.id AS i, n.id AS j",
          "MATCH (a:A) OPTIONAL MATCH (n:%s%s)%s RETURN a.id AS i, n.id AS j",
          "MATCH (a:A) CALL (a) { MATCH (n:%s%s)%s RETURN count(n) AS c } RETURN a.id AS i, c",
          "MATCH (n:%s%s)-[:R]->(a)%s RETURN a.id AS i, n.id AS j" })
        queries.add(query.formatted(label, filter[0], filter[1]));
    assertAgree(queries);
  }

  private static final String ROWS = "UNWIND [{l: 'A', k: 3}, {l: 'B', k: 2}, {l: 'A', k: 3}, {l: 'Nope', k: 1}, {l: 'S', k: 7}] AS r "
      + "WITH r.l AS l, r.k AS k ";

  /** Labels the input row gives. */
  @ParameterizedTest
  @ValueSource(strings = { "$(l)", "$any([l, 'C'])", "C|$(l)", "A&$(l)" })
  void aLabelReadFromTheInputRow(final String label) {
    final List<String> queries = new ArrayList<>();
    for (final String[] filter : new String[][] { { "", "" }, { " {id: $k}", "" }, { " {id: k}", "" }, { " {id: k, x: 1}", "" },
        { "", " WHERE n.id > k" }, { "", " WHERE n.id IN [k, k + 1]" }, { "", " WHERE n.id = k AND n.x > 0" } })
      for (final String query : new String[] { "MATCH (n:%s%s)%s RETURN k, n.id AS i", "OPTIONAL MATCH (n:%s%s)%s RETURN k, n.id AS i",
          "MATCH (n:%s%s)-[:R]->(m)%s RETURN k, n.id AS i, m.id AS j", "MATCH (m)-[:R]->(n:%s%s)%s RETURN k, n.id AS i, m.id AS j",
          "MATCH (n:%s%s), (o:C)%s RETURN k, n.id AS i, o.id AS j", "CALL (l, k) { MATCH (n:%s%s)%s RETURN count(n) AS c } RETURN k, c" })
        queries.add(ROWS + query.formatted(label, filter[0], filter[1]));
    assertAgree(queries);
  }

  /** More lists of labels than the join keeps plans for, and a node written twice, once with labels known and once with the row's. */
  @Test
  void manyLabelsAndTwoOccurrences() {
    assertAgree(List.of("UNWIND range(1, 300) AS k WITH k, CASE k % 3 WHEN 0 THEN 'A' ELSE 'L' + k END AS l MATCH (n:$(l) {id: k % 20}) RETURN k, n.x AS x",
        "UNWIND range(1, 300) AS k WITH k, ['L' + k, 'B'] AS l MATCH (n:$any(l) {x: 1}) RETURN k, n.id AS i",
        "UNWIND ['A', 'B', 'S'] AS l MATCH (n:A|C), (n:$(l)) RETURN l, n.id AS i",
        "UNWIND ['A', 'B', 'S'] AS l MATCH (n:$(l)) MATCH (n:A|B {x: 1}) RETURN l, n.id AS i",
        "UNWIND ['A', 'B', 'S'] AS l MATCH (n:$(l)), (n:$($a)) RETURN l, n.id AS i"));
  }

  /** The graph a statement that writes leaves. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (n:$($a)) SET n.z = 1 RETURN count(*) AS c", "MATCH (n:$($a) {id: $k}) SET n:C RETURN count(*) AS c",
      "MATCH (n:$($a)) CREATE (:A {id: 99}) RETURN count(*) AS c", "MATCH (n:$($a)) WHERE n.id < 20 SET n.id = n.id + 1",
      "UNWIND [{l: 'A', k: 3}, {l: 'B', k: 2}] AS r MATCH (n:$(r.l) {id: r.k}) SET n.z = r.k",
      "UNWIND [{l: 'A', k: 3}, {l: 'B', k: 2}] AS r MATCH (n:$(r.l) {id: r.k}) DETACH DELETE n",
      "UNWIND ['A', 'B'] AS l MATCH (n:$(l)) CREATE (:A {id: 99})", "MATCH (a:A) MATCH (n:$(a.lab) {id: a.id}) MERGE (a)-[:R]->(n)",
      "MATCH ({x: 1}) CREATE (:C {id: 77}) RETURN count(*) AS c", "UNWIND [1, 2] AS k MATCH (:A {id: k}) CREATE (:A {id: k})" })
  void writes(final String query) {
    assertPlanned(query);
    final Outcome outcome = BothPaths.compareWrites(CypherMatchDynamicLabelTest::createGraph, query, parametersOf(query));
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  /** A property map filters a node with no name as well. */
  @Test
  void aNamelessNodeWithProperties() {
    assertAgree(List.of("MATCH ({x: 1}) RETURN count(*) AS c", "MATCH (:A {x: 1}) RETURN 1 AS c", "MATCH p = ({x: 1}) RETURN nodes(p) AS c",
        "MATCH ({x: 1}), (:B {x: 2}) RETURN 1 AS c", "MATCH (a:A) MATCH ({x: a.x}) RETURN a.id AS c",
        "MATCH (a:A) OPTIONAL MATCH ({x: a.x + 1}) RETURN a.id AS c", "UNWIND [1, 2, 99] AS k MATCH ({id: k}) RETURN k",
        "UNWIND [1, 2, 99] AS k MATCH (:A {id: k}) RETURN k", "UNWIND [1, 2, 99] AS k MATCH p = (:A|B {id: k, x: 1}) RETURN p",
        "MATCH (a:A), ({x: a.x}) RETURN *", "MATCH ({id: $k}), ({id: $k}) RETURN 1 AS c", "MATCH (:$($a) {id: $k}) RETURN 1 AS c",
        "MATCH ({x: 1}) WITH count(*) AS c MATCH ({x: 2}) RETURN c, count(*) AS d"));
  }

  /** What the plan reads: the types of the label, by their index when a value pins it, and not every node. */
  @Test
  void thePlanFindsTheNodeByTheLabel() {
    assertThat(plan("MATCH (n:$($a)) RETURN n.x")).contains("NodeByLabelScan(n:A)").doesNotContain("AllNodesScan");
    assertThat(plan("MATCH (n:$($a) {id: $k}) RETURN n.x")).contains("[index=A[id]");
    assertThat(plan("MATCH (n:$($a)) WHERE n.id > 5 RETURN n.x")).contains("NodeIndexRangeScan");
    assertThat(plan("MATCH (n)-[:R]->(m:$($b) {id: $k}) RETURN n.x")).contains("[index=B[id]");
    assertThat(plan("MATCH (n:$('A') {id: $k}) RETURN n.x")).contains("[index=A[id]");
    assertThat(plan("UNWIND ['A'] AS l MATCH (n:$(l) {id: 3}) RETURN n.x")).contains("MultiTypeIndexNestedLoopJoin(n:$(l)")
        .doesNotContain("AllNodesScan");
    assertThat(plan("UNWIND ['A'] AS l MATCH (n:$(l)) RETURN n.x")).doesNotContain("AllNodesScan");
    assertThat(plan("MATCH (a:A {id: 3}) MATCH (n:$(a.lab)) RETURN n.x")).doesNotContain("AllNodesScan");
  }

  /** A plan is kept for the labels it was made for: the next execution may bring others. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (n:$($l)) RETURN count(n) AS c", "UNWIND [1] AS k MATCH (n:$($l)) RETURN count(n) AS c",
      "CALL () { MATCH (n:$($l)) RETURN count(n) AS c } RETURN c", "RETURN COUNT { MATCH (n:$($l)) } AS c",
      "MATCH (x:A {id: 0}) WITH x LIMIT 1 CALL (x) { MATCH (n:$($l)) WHERE n.x >= 0 RETURN count(n) AS c } RETURN c",
      "MATCH (n:$($l)) RETURN count(n) AS c UNION MATCH (n:$($l)) RETURN count(n) AS c",
      "CALL () { MATCH (n:$($l)) RETURN count(n) AS c UNION MATCH (n:$($l)) RETURN count(n) AS c } RETURN c",
      "CALL () { CALL () { MATCH (n:$($l)) RETURN count(n) AS c } RETURN c } RETURN c",
      "MATCH (n:$($l)) RETURN sum(COUNT { MATCH (n:$($l)) }) AS c" })
  void theLabelChangesBetweenExecutions(final String query) {
    final Object[] labels = { "A", "B", "Nope", List.of("A", "B"), "A", "Other", List.of(), "C", "B" };
    final int[] counts = { 21, 11, 0, 1, 21, 0, 41, 10, 11 };
    for (int round = 0; round < 3; round++)
      for (int i = 0; i < labels.length; i++)
        assertThat(count(query, labels[i])).as("%s with %s", query, labels[i]).isEqualTo(counts[i]);
  }

  @Test
  void aTypeCreatedAfterThePlanIsFound() {
    final String query = "MATCH (n:$($l)) RETURN count(n) AS c";
    assertThat(count(query, "Late")).isZero();
    assertThat(count(query, "Late")).isZero();
    database.command("sql", "CREATE VERTEX TYPE Late");
    database.transaction(() -> database.newVertex("Late").save());
    assertThat(count(query, "Late")).isEqualTo(1);
    assertThat(count(query, "Later")).isZero();
  }

  /** The plan is made before the statement creates the type, so the plan of another label without a type is no plan for this one. */
  @Test
  void aTypeTheStatementItselfCreates() {
    final String query = "UNWIND $rows AS r CREATE (:$($l)) WITH count(*) AS c MATCH (n:$($l)) RETURN count(n) AS c";
    final String body = "UNWIND $rows AS r CREATE (:$($l)) WITH count(*) AS x CALL () { MATCH (n:$($l)) RETURN count(n) AS c } RETURN c";
    for (final String each : List.of(query, body)) {
      final String prefix = each.equals(query) ? "Q" : "B";
      assertThat(created(each, prefix + 1, List.of())).as(each).isZero();
      assertThat(created(each, prefix + 2, List.of(1, 2))).as(each).isEqualTo(2);
      assertThat(created(each, prefix + 3, List.of(1, 2, 3))).as(each).isEqualTo(3);
    }
  }

  private int created(final String query, final String label, final List<Integer> rows) {
    try (final ResultSet result = database.command("opencypher", query, Map.of("l", label, "rows", rows))) {
      return result.next().<Number>getProperty("c").intValue();
    }
  }

  /** A virtual node carries labels that name no type. */
  @Test
  void aVirtualNode() {
    final String query = "CALL create.vNode(['P'], {}) YIELD node AS n MATCH (n:$($l)) RETURN count(*) AS c";
    assertThat(count(query, "X")).isZero();
    assertThat(count(query, "P")).isEqualTo(1);
    assertThat(count(query, "Y")).isZero();
  }

  /** Labels that name no type are planned each time: they are the caller's to make up. */
  @Test
  void labelsOfNoTypeDoNotFillThePlanCache() {
    final int before = ((DatabaseInternal) database).getCypherPlanCache().size();
    for (int i = 0; i < 50; i++) {
      assertThat(count("MATCH (n:$($l)) RETURN count(n) AS c", "NoType" + i)).isZero();
      assertThat(count("CALL () { MATCH (n:$($l)) RETURN count(n) AS c } RETURN c", "NoType" + i)).isZero();
    }
    assertThat(((DatabaseInternal) database).getCypherPlanCache().size() - before).isLessThanOrEqualTo(4);
  }

  /** A value that is no label is an error once a row reaches the pattern, and not before. */
  @Test
  void aValueThatIsNoLabel() {
    assertThatThrownBy(() -> count("MATCH (n:$($l)) RETURN count(n) AS c", 5)).hasStackTraceContaining("TypeError");
    assertThatThrownBy(() -> count("MATCH (n:$($l)) RETURN count(n) AS c", null)).hasStackTraceContaining("TypeError");
    assertThatThrownBy(() -> count("UNWIND [1] AS l MATCH (n:$(l)) RETURN count(n) AS c", "A")).hasStackTraceContaining("TypeError");
    // no vertex is read to find it out
    run(database, "MATCH (n) DETACH DELETE n");
    assertThatThrownBy(() -> count("MATCH (n:$($l)) RETURN count(n) AS c", 5)).hasStackTraceContaining("TypeError");
    for (final String query : List.of("MATCH (n:$($l) {id: 9999}) RETURN count(n) AS c", "MATCH (n:$($l) {id: 9999}) SET n.x = 1",
        "MATCH (n:$($l) {id: 9999}) DETACH DELETE n", "MATCH (n:$($l) {id: 9999})-[:R]->(m) RETURN count(n) AS c",
        "CALL () { MATCH (n:$($l) {id: 9999}) RETURN count(n) AS c } RETURN c"))
      for (final Object label : new Object[] { 5, null })
        assertThatThrownBy(() -> count(query, label)).as(query).hasStackTraceContaining("TypeError");
    assertThat(count("MATCH (a:A) WHERE a.id < 0 MATCH (n:$($l)) RETURN count(n) AS c", 5)).isZero();
    assertThatThrownBy(() -> run(database, "MATCH (n:$($missing)) RETURN n")).hasStackTraceContaining("missing");
  }

  /** Nodes that tell each other's labels: none of them can wait for the others. */
  @Test
  void labelsThatReadEachOther() {
    final List<String> queries = new ArrayList<>();
    for (final String input : List.of("", "UNWIND [1, 2] AS k ", "MATCH (z:A {id: 3}) WITH z.id AS k "))
      for (final String query : List.of("MATCH (n:$(m.lab))-[:R]->(m:$(n.lab)) RETURN n.id AS i, m.id AS j",
          "MATCH (n:$(m.lab)), (m:$(n.lab)) WHERE n.id = 3 RETURN n.id AS i, m.id AS j",
          "MATCH (n:$(m.lab) {id: 3})-[:R]->(m:$(n.lab))-[:R]->(o:$(m.lab)) RETURN n.id AS i, m.id AS j, o.id AS l",
          "MATCH (n:$(o.lab))-[:R]->(m:$(n.lab))-[:R]->(o:$(m.lab)) RETURN n.id AS i, m.id AS j, o.id AS l"))
        queries.add(input + query);
    queries.add("MATCH (a:A {id: 3}) OPTIONAL MATCH (n:$(m.lab))-[:R]->(m:$(n.lab)) WHERE n.id = a.id RETURN n.id AS i, m.id AS j");
    queries.add("MATCH (a:A) CALL (a) { MATCH (n:$(m.lab))-[:R]->(m:$(n.lab)) WHERE n.id = a.id RETURN count(*) AS c } RETURN a.id AS i, c");
    assertAgree(queries);
  }

  /** The label of the row is resolved before its record id is looked up, whatever the id is. */
  @Test
  void aLabelOfTheRowWithARecordId() {
    final List<String> queries = new ArrayList<>();
    for (final String label : List.of("$(r.l)", "C|$(r.l)", "A&$(r.l)", "$any([r.l, 'C'])", "$([])"))
      queries.add("MATCH (x:V) WITH elementId(x) AS e UNWIND ['A', 'B', 'S', 'Nope'] AS l WITH {l: l, e: e} AS r MATCH (n:" + label
          + ") WHERE elementId(n) = r.e RETURN r.l AS l, n.id AS i, n.x AS x");
    assertRowsAgree(queries);

    for (final String id : List.of("'bad-id'", "'#1:999999'", "e"))
      for (final String label : List.of("5", "null"))
        assertThatThrownBy(() -> count("MATCH (x:A {id: 4}) WITH elementId(x) AS e LIMIT 1 UNWIND [{l: " + label + ", id: " + id
            + "}] AS r MATCH (n:$(r.l)) WHERE elementId(n) = r.id RETURN count(n) AS c", "")).as(id + " " + label)
            .hasStackTraceContaining("TypeError");
    assertThat(count("UNWIND [{l: 5, id: null}] AS r MATCH (n:$(r.l)) WHERE elementId(n) = r.id RETURN count(n) AS c", "")).isZero();
  }

  /** The clock the plan is made by is not the one the statement runs by: the label is told as the statement runs. */
  @ParameterizedTest
  @ValueSource(strings = { "date()", "datetime()", "localdatetime()", "time()", "localtime()", "date.truncate('day', date())", "toString(date())", "timestamp()",
      "date.transaction()", "rand()", "date({timezone: 'Europe/Rome'})" })
  void aLabelReadFromTheClock(final String clock) {
    final String label = "$(CASE WHEN " + clock + " IS NULL THEN 'B' ELSE 'A' END)";
    for (final String query : List.of("MATCH (n:%s) RETURN count(n) AS c", "UNWIND [1] AS k MATCH (n:%s) RETURN count(n) AS c")) {
      final String statement = query.formatted(label);
      assertThat(count(statement, "")).as(statement).isEqualTo(count(query.formatted("A"), ""));
      assertThat(plan(statement)).as(statement).contains("MATCH NODE");
    }
  }

  /** The name a comprehension binds is none of the row's: the label is known when the statement is planned, unless it reads the clock. */
  @Test
  void aLabelThatBindsItsOwnName() {
    assertAgree(List.of("MATCH (n:$(head([x IN [$a] | x]))) RETURN n.id AS i", "MATCH (n:$([x IN $ls WHERE x <> 'A' | x])) RETURN n.id AS i",
        "MATCH (a:A)-[:R]->(n:$(reduce(s = '', x IN ['A'] | s + x))) RETURN a.id AS i, n.id AS j"));
    assertThat(plan("MATCH (n:$(head([x IN ['A'] | x])) {id: 3}) RETURN n")).contains("NodeIndexSeek");

    final String clock = "MATCH (n:$(head([x IN [toString(date())] | CASE WHEN x IS NULL THEN 'B' ELSE 'A' END]))) RETURN count(n) AS c";
    assertThat(count(clock, "")).isEqualTo(count("MATCH (n:A) RETURN count(n) AS c", ""));
    assertThat(plan(clock)).contains("MATCH NODE");
  }

  /** The file and the line of a LOAD CSV belong to the row, though the functions that give them name no variable. */
  @ParameterizedTest
  @ValueSource(strings = { "linenumber()", "file()" })
  void aLabelReadFromTheLineOfACsv(final String function, @TempDir final Path directory) throws IOException {
    final Path csv = Files.writeString(directory.resolve("rows.csv"), "x\ny\n");
    final String load = "LOAD CSV FROM '" + csv.toUri() + "' AS row ";
    final String label = "$(CASE WHEN " + function + " IS NULL THEN 'Nope' ELSE 'B' END)";
    final int expected = 2 * count("MATCH (n:B) RETURN count(n) AS c", "");
    for (final String query : List.of("MATCH (n:%s) RETURN count(n) AS c", "MATCH (n:%s) WHERE n.id >= 0 RETURN count(n) AS c",
        "OPTIONAL MATCH (n:%s) RETURN count(n) AS c",
        "WITH row MATCH (n:%s) RETURN count(n) AS c", "MATCH (n) WITH row, n MATCH (n:%s) RETURN count(n) AS c")) {
      final String statement = load + query.formatted(label);
      assertThat(count(statement, "")).as(statement).isEqualTo(expected);
    }
  }

  /** Each line of the file has a label of its own, after a WITH that hands its number on too. */
  @Test
  void aLabelThatDiffersPerLineOfACsv(@TempDir final Path directory) throws IOException {
    final Path csv = Files.writeString(directory.resolve("rows.csv"), "x\ny\n");
    final String query = "LOAD CSV FROM '" + csv.toUri() + "' AS row WITH row, linenumber() AS line "
        + "MATCH (n:$(CASE WHEN linenumber() = 1 THEN 'A' ELSE 'B' END)) RETURN line, count(n) AS c ORDER BY line";
    final List<List<Object>> lines = new ArrayList<>();
    try (final ResultSet rows = database.query("opencypher", query)) {
      while (rows.hasNext()) {
        final Result row = rows.next();
        lines.add(List.of(row.<Number>getProperty("line").intValue(), row.<Number>getProperty("c").intValue()));
      }
    }
    assertThat(lines).containsExactly(List.of(1, count("MATCH (n:A) RETURN count(n) AS c", "")),
        List.of(2, count("MATCH (n:B) RETURN count(n) AS c", "")));
  }

  @ParameterizedTest
  @ValueSource(strings = { "MATCH (n:$($l)) RETURN count(n) AS c", "WITH $l AS l MATCH (n:$(l)) RETURN count(n) AS c",
      "UNWIND [$l] AS l MATCH (n:$(l) {id: 1}) RETURN count(n) AS c", "CALL () { MATCH (n:$($l)) RETURN count(n) AS c } RETURN c" })
  void aTimeSeriesType(final String query) {
    database.command("sql", "CREATE TIMESERIES TYPE Ev TIMESTAMP ts PRECISION MILLISECOND TAGS (k STRING) FIELDS (v DOUBLE)");
    for (int i = 0; i < 2; i++)
      assertThatThrownBy(() -> count(query, "Ev")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("TIMESERIES");

    // refused by EXPLAIN too where the parameter tells it, and no failure of the optimizer
    if (query.contains(":$($l))")) {
      final long failures = OptimizerFailures.getCount();
      GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.setValue(false);
      try {
        assertThatThrownBy(() -> database.command("opencypher", "EXPLAIN MATCH (n:$($l)) RETURN n", Map.of("l", "Ev")))
            .isInstanceOf(CommandSemanticException.class);
      } finally {
        GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.setValue(true);
      }
      assertThat(OptimizerFailures.getCount()).isEqualTo(failures);
    }
  }

  /** The parser refuses a parameter as the property map of a MATCH, so the planner has no route for it. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (n $p) RETURN n", "MATCH (:A $p) RETURN 1", "MATCH ()-[r:R $p]->() RETURN r",
      "UNWIND [1] AS k OPTIONAL MATCH (n $p) RETURN n", "RETURN EXISTS { MATCH (n $p) } AS e", "RETURN COUNT { (n $p) } AS e" })
  void aParameterIsNoPropertyMapOfAMatch(final String query) {
    assertThatThrownBy(() -> database.query("opencypher", query, Map.of("p", Map.of("id", 1))))
        .hasStackTraceContaining("InvalidParameterUse");
  }

  /** Milliseconds of each shape on each path: the median of 200 executions. */
  @Test
  @Tag("benchmark")
  void speedOfBothPaths() {
    database.transaction(() -> {
      for (int i = 0; i < 20_000; i++)
        database.newVertex(i % 2 == 0 ? "A" : "B").set("id", 1_000 + i).set("x", i % 50).set("lab", "B").save();
    });
    for (final String query : List.of("MATCH (n:$($a)) RETURN count(n) AS c", "MATCH (n:$($a) {id: 1400}) RETURN count(n) AS c",
        "MATCH (n:C|$($a) {id: 1400}) RETURN count(n) AS c", "MATCH (b:$(a.lab)), (a:A {id: 1400}) RETURN count(b) AS c",
        "UNWIND range(1000, 1999) AS k MATCH (n:$(CASE k % 2 WHEN 0 THEN 'A' ELSE 'B' END) {id: k}) RETURN count(n) AS c")) {
      final double optimizer = medianMillis(() -> database.query("opencypher", query, parametersOf(query)));
      final double steps = medianMillis(() -> LegacySteps.query(database, query, parametersOf(query)));
      LogManager.instance().log(this, Level.INFO, "%s: steps %.3f ms, optimizer %.3f ms", query, steps, optimizer);
    }
  }

  private static double medianMillis(final Supplier<ResultSet> statement) {
    final long[] nanos = new long[200];
    for (int i = -nanos.length; i < nanos.length; i++) {
      final long start = System.nanoTime();
      try (final ResultSet rows = statement.get()) {
        while (rows.hasNext())
          rows.next();
      }
      if (i >= 0)
        nanos[i] = System.nanoTime() - start;
    }
    Arrays.sort(nanos);
    return nanos[nanos.length / 2] / 1e6;
  }

  private void assertAgree(final List<String> queries) {
    for (final String query : queries)
      assertPlanned(query);
    assertRowsAgree(queries);
    createView(database);
    assertRowsAgree(queries);
  }

  private void assertRowsAgree(final List<String> queries) {
    for (final String query : queries) {
      final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, parametersOf(query));
      assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
    }
  }

  private static Map<String, Object> parametersOf(final String query) {
    final Map<String, Object> parameters = new HashMap<>(PARAMETERS);
    parameters.keySet().removeIf(name -> !query.contains("$" + name));
    return parameters;
  }

  private void assertPlanned(final String query) {
    // The body of a subquery is planned when it runs: that it was is what the AGREE of both paths says
    assertThat(plan(query)).as(query).doesNotContain("MATCH NODE", "MATCH RELATIONSHIP", "+ OPTIONAL MATCH");
  }

  private int count(final String query, final Object label) {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("l", label);
    try (final ResultSet rows = database.command("opencypher", query, parameters)) {
      final Result row = rows.next();
      return row.<Number>getProperty("c").intValue();
    }
  }

  private String plan(final String query) {
    try (final ResultSet rows = database.command("opencypher", "EXPLAIN " + query, PARAMETERS)) {
      return rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
