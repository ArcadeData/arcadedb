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
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement other than SELECT used as a sub-statement: {@code x IN (TRAVERSE ...)}, {@code x IN (MATCH ...)}, and a write or a
 * schema statement between parentheses in a projection or a LET. The AST builder cast the right side of IN to SelectStatement
 * (a ClassCastException reported as a parse error), and {@code Statement.refersToParent()} threw an UnsupportedOperationException
 * for every kind that did not override it.
 */
class NonSelectSubStatementTest extends TestHelper {

  @BeforeEach
  void graph() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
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
  void aWriteBetweenParenthesesInAProjectionRuns() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT expand((CREATE VERTEX Person SET name = 'made'))")) {
        assertThat(rs.next().<String>getProperty("name")).isEqualTo("made");
      }
      try (final ResultSet rs = database.command("sql",
          "SELECT expand((CREATE EDGE Knows FROM (SELECT FROM Person WHERE name = 'c') TO (SELECT FROM Person WHERE name = 'd')))")) {
        assertThat(rs.hasNext()).isTrue();
      }
      run("SELECT (UPDATE Person SET name = 'd2' WHERE name = 'd') AS u FROM Person LIMIT 1");
      run("SELECT (DELETE FROM Person WHERE name = 'nobody') AS x FROM Person LIMIT 1");
    });

    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'made'")).isEqualTo(1);
    assertThat(count("SELECT count(*) AS c FROM Knows")).isEqualTo(3);
  }

  @Test
  void aWriteInALetRuns() {
    database.transaction(() -> run("SELECT $v AS v FROM Person LET $v = (CREATE VERTEX Person SET name = 'let') LIMIT 1"));

    assertThat(count("SELECT count(*) AS c FROM Person WHERE name = 'let'")).isEqualTo(1);
  }

  @Test
  void aStatementThatNamesTheParentIsCorrelated() {
    final DatabaseInternal db = (DatabaseInternal) database;
    for (final String sql : new String[] { "UPDATE Person SET name = $parent.$current.name", "DELETE FROM Person WHERE name = $parent.name",
        "CREATE EDGE Knows FROM $parent.$current TO #1:1" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isTrue();
    for (final String sql : new String[] { "UPDATE Person SET name = 'x'", "DELETE FROM Person WHERE name = 'x'", "CREATE VERTEX Person SET name = 'x'",
        "CREATE EDGE Knows FROM #1:0 TO #1:1", "DROP TYPE Nothing", "BEGIN" })
      assertThat(db.getStatementCache().get(sql).refersToParent()).as(sql).isFalse();
  }
}
