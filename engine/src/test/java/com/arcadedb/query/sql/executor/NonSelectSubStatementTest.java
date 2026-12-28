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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement other than SELECT used as a sub-statement: {@code x IN (TRAVERSE ...)}, {@code x IN (MATCH ...)}, and a write or a
 * schema statement between parentheses in a projection, a WHERE or a LET. The AST builder cast the right side of IN to
 * SelectStatement (a ClassCastException reported as a parse error), and {@code Statement.refersToParent()} threw an
 * UnsupportedOperationException for every kind that did not override it. A CREATE VERTEX and a CREATE EDGE now run there as
 * the INSERT already did, and a statement whose plan does not run as a sub-query is refused with an error that says so.
 */
class NonSelectSubStatementTest extends TestHelper {

  @BeforeEach
  void graph() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
    database.getSchema().createDocumentType("Log");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      final MutableVertex c = database.newVertex("Person").set("name", "c").save();
      database.newVertex("Person").set("name", "d").save();
      a.newEdge("Knows", b).save();
      b.newEdge("Knows", c).save();
    });
  }

  private List<String> names(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.stream().map(r -> r.<String>getProperty("name")).toList();
    }
  }

  /** Runs the statement to its end: the sub-statement of a projection or a LET runs while the rows are pulled. */
  private void run(final String sql) {
    try (final ResultSet rs = database.command("sql", sql)) {
      rs.stream().count();
    }
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  @Test
  void inTakesATraverseSubquery() {
    final String start = database.query("sql", "SELECT @rid AS r FROM Person WHERE name = 'a'").next().getProperty("r").toString();

    assertThat(names("SELECT name FROM Person WHERE @rid IN (TRAVERSE out('Knows') FROM " + start + " MAXDEPTH 2) ORDER BY name"))
        .containsExactly("a", "b", "c");
    assertThat(names("SELECT name FROM Person WHERE @rid NOT IN (TRAVERSE out('Knows') FROM " + start + " MAXDEPTH 2) ORDER BY name"))
        .containsExactly("d");
  }

  @Test
  void inTakesAMatchSubquery() {
    assertThat(names("SELECT name FROM Person WHERE name IN (MATCH {type: Person, as: p, where: (name = 'a')}.out('Knows'){as: f} RETURN f.name)"))
        .containsExactly("b");
    assertThat(names("SELECT name FROM Person WHERE @rid IN (MATCH {type: Person, as: p, where: (name = 'b')}.out('Knows'){as: f} RETURN f.@rid)"))
        .containsExactly("c");
  }

  @Test
  void inRefusesASubStatementThatReturnsNoRowsToProbe() {
    assertThatThrownBy(() -> database.transaction(() -> database.query("sql", "SELECT name FROM Person WHERE name IN (INSERT INTO Person SET name = 'z')").close()))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("SELECT, MATCH or TRAVERSE");
    assertThat(count("SELECT count(*) AS c FROM Person")).isEqualTo(4);
  }

  @Test
  void aCreateBetweenParenthesesInAProjectionRuns() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT expand((CREATE VERTEX Person SET name = 'made'))")) {
        assertThat(rs.next().<String>getProperty("name")).isEqualTo("made");
      }
      try (final ResultSet rs = database.command("sql",
          "SELECT expand((CREATE EDGE Knows FROM (SELECT FROM Person WHERE name = 'c') TO (SELECT FROM Person WHERE name = 'd')))")) {
        assertThat(rs.hasNext()).isTrue();
      }
    });

    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'made'")).isEqualTo(1);
    assertThat(count("SELECT count(*) AS c FROM Person")).isEqualTo(5);
    assertThat(count("SELECT count(*) AS c FROM Knows")).isEqualTo(3);
    assertThat(names("SELECT expand(out('Knows')) FROM Person WHERE name = 'c'")).containsExactly("d");
  }

  @Test
  void aCreateInALetRuns() {
    database.transaction(() -> run("SELECT $v AS v FROM Person LET $v = (CREATE VERTEX Person SET name = 'let') LIMIT 1"));

    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'let'")).isEqualTo(1);
  }

  /** A write that reads nothing of the outer row is planned like the nested INSERT: it runs once, whatever the number of rows. */
  @Test
  void aCreateThatDoesNotNameTheParentRunsOnce() {
    database.transaction(() -> run("SELECT (CREATE VERTEX Person SET name = 'once') AS v FROM Person"));

    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'once'")).isEqualTo(1);
  }

  /** A write that names the outer row runs for each of them, with that row. */
  @Test
  void aWriteThatNamesTheParentRunsForEachOuterRow() {
    database.transaction(() -> {
      run("SELECT (CREATE VERTEX Person SET name = 'copy', of = $parent.$current.name) AS v FROM Person WHERE name IN ['a', 'b']");
      run("SELECT (CREATE EDGE Knows FROM $parent.$current TO (SELECT FROM Person WHERE name = 'a')) AS e FROM Person WHERE name IN ['c', 'd']");
    });

    try (final ResultSet rs = database.query("sql", "SELECT of FROM Person WHERE name = 'copy' ORDER BY of")) {
      assertThat(rs.stream().map(r -> r.<String>getProperty("of")).toList()).containsExactly("a", "b");
    }
    assertThat(names("SELECT expand(in('Knows')) FROM Person WHERE name = 'a' ORDER BY name")).containsExactly("c", "d");
  }

  /**
   * The plan of an UPDATE, a DELETE or a schema statement runs only through its own executeInternal(): pulled as a sub-query
   * it answers no row and writes nothing. It is refused, and nothing of it is applied.
   */
  @Test
  void aStatementWhosePlanDoesNotRunAsASubQueryIsRefused() {
    for (final String sql : new String[] { "SELECT (UPDATE Person SET name = 'd2' WHERE name = 'd') AS u FROM Person LIMIT 1",
        "SELECT (DELETE FROM Person WHERE name = 'd') AS x FROM Person LIMIT 1",
        "SELECT $x AS x FROM Person LET $x = (DELETE FROM Person WHERE name = 'd') LIMIT 1",
        "SELECT $x AS x FROM Person LET $x = (UPDATE Person SET name = $parent.$current.name) LIMIT 1",
        "SELECT name FROM Person WHERE (UPDATE Person SET name = 'd2' WHERE name = 'd') IS NOT NULL",
        "SELECT (CREATE DOCUMENT TYPE Made) AS t FROM Person", "SELECT (DROP TYPE Log) AS t FROM Person",
        "SELECT $x AS x LET $x = (EXPLAIN UPDATE Person SET name = 'd2')" })
      assertThatThrownBy(() -> database.transaction(() -> run(sql))).as(sql).isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("cannot be used as a sub-query").hasMessageContaining("CREATE VERTEX");

    assertThat(names("SELECT name FROM Person ORDER BY name")).containsExactly("a", "b", "c", "d");
    assertThat(database.getSchema().existsType("Made")).isFalse();
    assertThat(database.getSchema().existsType("Log")).isTrue();
  }

  /** An EXPLAIN of a nested CREATE VERTEX answers the plan and writes nothing, as the one of a nested INSERT. */
  @Test
  void anExplainOfANestedCreateDoesNotWrite() {
    database.transaction(() -> run("SELECT $e AS e LET $e = (EXPLAIN CREATE VERTEX Person SET name = 'explained')"));

    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'explained'")).isZero();
  }

  @Test
  void aStatementThatNamesTheParentIsCorrelated() {
    final DatabaseInternal db = (DatabaseInternal) database;
    for (final String sql : new String[] { "CREATE VERTEX Person SET name = $parent.$current.name", "CREATE EDGE Knows FROM $parent.$current TO #1:1",
        "CREATE VERTEX Person SET name = $PARENT.$current.name", "CREATE VERTEX Person SET note = 'it\\'s', name = $parent.$current.name",
        "CREATE VERTEX Person CONTENT {\"note\": $parent.$current.name}", "CREATE VERTEX Person SET tag = tags[$parent.$current.i]",
        "CREATE VERTEX Person SET `a b` = 1, name = $parent.$current.name",
        "MATCH {type: Person, as: p, where: (name = $parent.$current.name)} RETURN p" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isTrue();
    for (final String sql : new String[] { "CREATE VERTEX Person SET name = 'x'", "CREATE EDGE Knows FROM #1:0 TO #1:1", "INSERT INTO Log SET who = 'x'",
        "MATCH {type: Person, as: p} RETURN p" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isFalse();
  }

  /** The parent variable inside a string literal is text: it must not turn one write into one write per outer row. */
  @Test
  void theParentVariableInAStringLiteralIsNotAReference() {
    final DatabaseInternal db = (DatabaseInternal) database;
    for (final String sql : new String[] { "CREATE VERTEX Person SET name = 'see $parent'", "CREATE VERTEX Person SET note = \"see $parent.name\"",
        "CREATE VERTEX Person SET name = 'it\\'s $parent'", "CREATE VERTEX Person SET name = $parentId", "CREATE VERTEX Person SET who = '$PARENT'",
        "CREATE VERTEX Person SET `see $parent` = 'x'", "CREATE VERTEX Person SET `it's $parent` = 'x'",
        "CREATE VERTEX Person CONTENT {\"note\": \"$parent\"}", "MATCH {type: Person, as: p, where: (name = '$parent')} RETURN p" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isFalse();

    database.transaction(() -> run("SELECT (CREATE VERTEX Person SET name = 'see $parent') AS v FROM Person"));
    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'see $parent'")).isEqualTo(1);
  }

  /**
   * A MATCH that reads the outer row is evaluated for each row. MatchStatement.refersToParent() answered a constant false, so
   * the right side of IN was computed once, before the first row, and every row was probed against that one result.
   */
  @Test
  void aMatchSubqueryThatNamesTheParentIsEvaluatedForEachRow() {
    assertThat(names(
        "SELECT name FROM Person WHERE 'c' IN (MATCH {type: Person, as: p, where: (name = $parent.$current.name)}.out('Knows'){as: f} RETURN f.name) ORDER BY name"))
        .containsExactly("b");
    assertThat(names(
        "SELECT name FROM Person LET $f = (MATCH {type: Person, as: p, where: (name = $parent.$current.name)}.out('Knows'){as: f} RETURN f.name AS n) WHERE $f.size() > 0 ORDER BY name"))
        .containsExactly("a", "b");
  }

  private List<String> logs(final String property) {
    try (final ResultSet rs = database.query("sql", "SELECT " + property + " AS v FROM Log ORDER BY v")) {
      return rs.stream().map(r -> String.valueOf(r.<Object>getProperty("v"))).toList();
    }
  }

  /**
   * Issue #15255: a nested INSERT that reads the outer row runs for each row, with that row. InsertStatement.refersToParent()
   * answered a constant false, so the INSERT was planned as a global LET: it ran once, before the first row, and wrote one
   * record whose value was null.
   */
  @Test
  void aNestedInsertThatNamesTheParentRunsForEachOuterRow() {
    for (final String insert : new String[] { "INSERT INTO Log SET who = $parent.$current.name",
        "INSERT INTO Log CONTENT {\"who\": $parent.$current.name}", "INSERT INTO Log (who) VALUES ($parent.$current.name)",
        "INSERT INTO Log SELECT $parent.$current.name AS who" }) {
      database.transaction(() -> run("SELECT (" + insert + ") AS l FROM Person"));
      assertThat(logs("who")).as(insert).containsExactly("a", "b", "c", "d");
      database.transaction(() -> database.command("sql", "DELETE FROM Log").close());

      database.transaction(() -> run("SELECT $l AS l FROM Person LET $l = (" + insert + ")"));
      assertThat(logs("who")).as("LET " + insert).containsExactly("a", "b", "c", "d");
      database.transaction(() -> database.command("sql", "DELETE FROM Log").close());
    }
  }

  /** A nested INSERT that reads nothing of the outer row still runs once, whatever the number of rows. */
  @Test
  void aNestedInsertThatDoesNotNameTheParentRunsOnce() {
    database.transaction(() -> run("SELECT (INSERT INTO Log SET who = 'see $parent') AS l FROM Person"));

    assertThat(logs("who")).containsExactly("see $parent");
  }

  /**
   * The $parent of a sub-query of the INSERT's own source SELECT binds to the row of that SELECT, not to the outer one: the
   * INSERT still runs once, and writes one record per row of its source.
   */
  @Test
  void aParentReadInsideTheSourceQueryOfANestedInsertDoesNotCorrelateIt() {
    database.transaction(() -> run("SELECT (INSERT INTO Log SELECT name AS who, (SELECT $parent.$current.name AS n) AS nested FROM Person) AS l FROM Person"));

    assertThat(logs("who")).containsExactly("a", "b", "c", "d");
    assertThat(logs("nested[0].n")).containsExactly("a", "b", "c", "d");
  }

  /** Two steps up from a sub-query of the source SELECT is the outer row again: the INSERT runs for each of them. */
  @Test
  void aParentChainThatLeavesTheSourceQueryOfANestedInsertCorrelatesIt() {
    database.transaction(() -> run(
        "SELECT (INSERT INTO Log SELECT (SELECT $parent.$parent.$current.name AS n) AS nested FROM Person WHERE name = 'a') AS l FROM Person"));

    assertThat(logs("nested[0].n")).containsExactly("a", "b", "c", "d");
  }

  /**
   * A sub-query of the INSERT body runs in a context of the INSERT, which holds no row of its own: one $parent from there
   * reads the outer row, and the INSERT runs for each of them.
   */
  @Test
  void aParentReadInASubQueryOfTheBodyOfANestedInsertCorrelatesIt() {
    database.transaction(() -> run("SELECT (INSERT INTO Log SET who = (SELECT $parent.$current.name AS n)[0].n) AS l FROM Person"));

    assertThat(logs("who")).containsExactly("a", "b", "c", "d");
  }

  /**
   * A source SELECT with no FROM still holds a row, the empty one it projects: one $parent from a sub-query of it reads that
   * row, not the outer one, and the INSERT runs once.
   */
  @Test
  void aParentReadInASubQueryOfASourceQueryWithoutTargetDoesNotCorrelateIt() {
    database.transaction(() -> run("SELECT (INSERT INTO Log SELECT (SELECT $parent.$current.name AS n)[0].n AS who) AS l FROM Person"));

    assertThat(count("SELECT count(*) AS c FROM Log")).isEqualTo(1);
  }

  /** One level deeper, $parent reads the row of the body's own sub-query: the INSERT runs once. */
  @Test
  void aParentReadInsideASubQueryOfTheBodyOfANestedInsertDoesNotCorrelateIt() {
    database.transaction(() -> run(
        "SELECT (INSERT INTO Log SET names = (SELECT (SELECT $parent.$current.name AS n)[0].n AS m FROM Person)) AS l FROM Person"));

    assertThat(count("SELECT count(*) AS c FROM Log")).isEqualTo(1);
  }

  @Test
  void anInsertIsCorrelatedOnlyWhenItReadsTheOuterRow() {
    final DatabaseInternal db = (DatabaseInternal) database;
    for (final String sql : new String[] { "INSERT INTO Log SET who = $parent.$current.name", "INSERT INTO Log SET who = $PARENT.$current.name",
        "INSERT INTO Log CONTENT {\"who\": $parent.$current.name}", "INSERT INTO Log (who) VALUES ($parent.$current.name)",
        "INSERT INTO Log SET who = 'x' RETURN $parent.$current.name", "INSERT INTO Log SELECT $parent.$current.name AS who",
        "INSERT INTO Log SELECT name AS who FROM Person WHERE name = $parent.$current.name",
        "INSERT INTO Log SELECT (SELECT $parent.$parent.$current.name AS n) AS nested FROM Person",
        "INSERT INTO Log SELECT FROM (SELECT FROM Person WHERE name = $parent.$parent.$current.name)",
        "INSERT INTO Log SELECT ($parent.$current.name) AS who FROM Person", "INSERT INTO Log SET who = (SELECT $parent.$current.name AS n)",
        "INSERT INTO Log SET who = (SELECT name FROM Person WHERE name = $parent.$current.name)",
        "INSERT INTO Log SET who = (INSERT INTO Log SET n = $parent.$current.name)",
        "INSERT INTO Log SET who = (SELECT (SELECT $parent.$parent.$current.name AS n) AS m FROM Person)" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isTrue();
    for (final String sql : new String[] { "INSERT INTO Log SET who = 'x'", "INSERT INTO Log SET who = '$parent'", "INSERT INTO Log SET who = $parentId",
        "INSERT INTO Log SET `see $parent` = 1", "INSERT INTO Log SELECT name AS who FROM Person",
        "INSERT INTO Log SELECT '$parent' AS who FROM Person", "INSERT INTO Log SELECT (SELECT $parent.$current.name AS n) AS nested FROM Person",
        "INSERT INTO Log SELECT name AS who FROM Person LET $n = (SELECT $parent.$current.name AS n)",
        "INSERT INTO Log SET names = (SELECT (SELECT $parent.$current.name AS n) AS m FROM Person)",
        "INSERT INTO Log SELECT (INSERT INTO Log SET n = $parent.$current.name) AS who FROM Person" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isFalse();
  }
}
