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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code shortestPath()} and {@code allShortestPaths()} in a {@code MATCH}, on both execution paths (#15593).
 * <p>
 * The graph: 16 nodes {@code id} 0 to 15, {@code A} when even and {@code B} when odd, with {@code x = id % 3}, and 32 relationships
 * between random ones, {@code R} and one in three {@code T}, with {@code w} 0 to 4. Among them are self-loops and parallel ones.
 */
class CypherMatchShortestPathTest extends TestHelper {
  private static final int NODES = 16;

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  private static void createGraph(final Database database) {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.id INTEGER");
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type + " EXTENDS V");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    for (final String type : new String[] { "R", "T" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.transaction(() -> {
      final Random random = new Random(1);
      final MutableVertex[] nodes = new MutableVertex[NODES];
      for (int i = 0; i < NODES; i++)
        nodes[i] = database.newVertex(i % 2 == 0 ? "A" : "B").set("id", i).set("x", i % 3).save();
      for (int i = 0; i < 2 * NODES; i++)
        nodes[random.nextInt(NODES)].newEdge(i % 3 == 0 ? "T" : "R", nodes[random.nextInt(NODES)]).set("w", i % 5).save();
      nodes[4].newEdge("R", nodes[4]).set("w", 1).save();
      nodes[4].newEdge("R", nodes[5]).set("w", 2).save();
      nodes[4].newEdge("R", nodes[5]).set("w", 3).save();
    });
  }

  /** What the pattern asks of an end counts as well when the end is bound already (#15593): it was not looked at. */
  @ParameterizedTest
  @ValueSource(strings = { "shortestPath", "allShortestPaths" })
  void whatThePatternAsksOfABoundEnd(final String function) {
    for (final String before : new String[] { "MATCH (a:A {id: 4}), (b:B {id: 5}) MATCH", "MATCH (a:A {id: 4}), (b:B {id: 5}),",
        "MATCH (a:A {id: 4}) MATCH (b:B {id: 5}),", "MATCH (a:A {id: 4}), (b:B {id: 5}) WITH a, b, 'A' AS t MATCH" }) {
      for (final String ends : new String[] { "(a:A)%s(b:B)", "(a {id: 4})%s(b)", "(a)%s(b {id: 5, x: 2})", "(a:A|B)%s(b:B|A)",
          "(a:V)%s(b WHERE b.id = 5)", "(a:$('A'))%s(b)", "(a {id: b.id - 1})%s(b)" })
        assertBoth(before + " p = " + function + "(" + ends.formatted("-[:R*]->") + ") RETURN length(p) AS l", function.equals("shortestPath") ?
            List.of("l=1 ") : List.of("l=1 ", "l=1 "));
      for (final String ends : new String[] { "(a:B)%s(b)", "(a)%s(b:A)", "(a {id: 3})%s(b)", "(a)%s(b {id: 5, x: 1})", "(a:A&B)%s(b)",
          "(a:!A)%s(b)", "(a WHERE a.id = 3)%s(b)", "(a:$('B'))%s(b)", "(a)%s(b:$('A'))", "(a {id: b.id})%s(b)" })
        assertBoth(before + " p = " + function + "(" + ends.formatted("-[:R*]->") + ") RETURN length(p) AS l", List.of());
    }
    assertBoth("MATCH (a:A {id: 4}), (b:B {id: 5}) OPTIONAL MATCH p = " + function + "((a:B)-[:R*]->(b)) RETURN length(p) AS l", List.of("l=null "));
    assertBoth("MATCH (a:A {id: 4}), (b:B {id: 5}) OPTIONAL MATCH p = " + function + "((a)-[:R*]->(b {id: 6})) RETURN a.id AS i, length(p) AS l",
        List.of("i=4 l=null "));
    assertBoth("MATCH (a:A {id: 4}), (b:B {id: 5}) RETURN EXISTS { MATCH p = " + function + "((a:B)-[:R*]->(b)) } AS l", List.of("l=false "));
    assertBoth("MATCH (a:A {id: 4}), (b:B {id: 5}) RETURN " + function + "((a {id: 3})-[:R*]->(b)) IS NULL AS l, "
        + function + "((a {id: 4})-[:R*]->(b {x: 2})) IS NULL AS m", List.of("l=true m=false "));
  }

  /** The end an OPTIONAL MATCH left null has no path, with conditions on it or not. */
  @Test
  void anEndThatIsNull() {
    for (final String end : new String[] { "(b)", "(b:B)", "(b {id: 5})" })
      assertBoth("MATCH (a:A {id: 4}) OPTIONAL MATCH (b:B {id: 99}) MATCH p = shortestPath((a)-[:R*]->" + end + ") RETURN length(p) AS l", List.of());
  }

  /** Only the first relationship of the pattern was looked at. Neo4j refuses the others. */
  @ParameterizedTest
  @ValueSource(strings = { "(a:A {id: 4})-[:R]->()-[:T]->(b)", "(a:A {id: 4})-[:R*]->(c)-[:T]->(b:B)", "(a:A {id: 4})<-[:R]-()-[:R*]->(b)",
      "(a:A {id: 4})", "(a:A {id: 4})((m)-[:R]->(n)){1,2}(b)", "(a)--()--(b)" })
  void aPatternOfOtherThanOneRelationshipIsRefused(final String pattern) {
    for (final String function : new String[] { "shortestPath", "allShortestPaths" })
      for (final String query : new String[] { "MATCH p = %s(%s) RETURN p", "MATCH %s(%s) RETURN 1 AS x", "MATCH (a), (b) RETURN %s(%s) AS p",
          "MATCH (a), (b) RETURN EXISTS { MATCH p = %s(%s) } AS p" })
        assertThatThrownBy(() -> rows(database.query("opencypher", query.formatted(function, pattern)))).as(query.formatted(function, pattern))
            .isInstanceOf(CommandParsingException.class).hasMessageContaining("single relationship");
  }

  /** The variable of a relationship that is no list binds the one of the path: it was null. */
  @Test
  void theVariableOfAFixedRelationship() {
    for (final String function : new String[] { "shortestPath", "allShortestPaths" }) {
      for (final String pattern : new String[] { "(a:A {id: 4})-[r:R]->(b)", "(b)<-[r:R]-(a:A {id: 4})", "(a:A {id: 4})-[r]-(b:B)",
          "(a:A {id: 4})-[r:R {w: 2}]->(b)", "(a:A {id: 4})-[r:R WHERE r.w > 1]->(b)" }) {
        final String match = "MATCH p = " + function + "(" + pattern + ") ";
        assertSame(match + "RETURN a, b, r", match + "RETURN a, b, relationships(p)[0] AS r");
        assertSame(match + "RETURN type(r) AS t, r.w AS w", match + "RETURN type(relationships(p)[0]) AS t, relationships(p)[0].w AS w");
      }
      // A condition on it limits the search, as one on the path does
      assertSame("MATCH p = " + function + "((a:A {id: 4})-[r:R]->(b:B {id: 5})) WHERE r.w = 3 RETURN r.w AS w", "RETURN 3 AS w");
      assertThatThrownBy(() -> rows(database.query("opencypher",
          "MATCH (a)-[r:R]->(b) MATCH p = " + function + "((a)-[r:R]->(b)) RETURN p"))).hasMessageContaining("VariableAlreadyBound");
    }
  }

  private void assertBoth(final String query, final List<String> expected) {
    assertThat(rows(database.query("opencypher", query))).as(query).isEqualTo(expected);
    assertThat(rows(LegacySteps.query(database, query))).as("%s on the steps", query).isEqualTo(expected);
  }

  /** The two statements have the same rows, each on both paths. */
  private void assertSame(final String query, final String other) {
    final List<String> expected = rows(database.query("opencypher", other));
    assertThat(expected).as(other).isNotEmpty();
    assertBoth(query, expected);
  }

  private static List<String> rows(final ResultSet resultSet) {
    final List<String> rows = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        final StringBuilder text = new StringBuilder();
        for (final String name : new TreeSet<>(row.getPropertyNames()))
          text.append(name).append('=').append(text((Object) row.getProperty(name))).append(' ');
        rows.add(text.toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }

  /** A record by its identity: whether it is loaded is no part of the answer. */
  private static String text(final Object value) {
    if (value instanceof Identifiable record)
      return record.getIdentity().toString();
    return value instanceof List<?> list ? list.stream().map(CypherMatchShortestPathTest::text).toList().toString() : String.valueOf(value);
  }
}
