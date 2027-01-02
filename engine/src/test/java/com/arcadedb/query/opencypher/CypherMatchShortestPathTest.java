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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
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

  /** Ends found and bound in every way, with the conditions a search takes. */
  @ParameterizedTest
  @ValueSource(strings = { "shortestPath", "allShortestPaths" })
  void isPlannedAsTheStepsAnswer(final String function) {
    for (final String relationship : new String[] { "-[:R*]->", "<-[:R*]-", "-[*]-", "-[:R]->", "-[r:R|T*..3]-", "-[:R*2..]->", "-[r*0..2]-",
        "-[:R* {w: 2}]-", "-[r:R* WHERE r.w > 0]->" })
      for (final String query : new String[] { "MATCH p = %s((a:A {id: 4})%s(b:B {id: 5})) RETURN p", "MATCH p = %s((a:A {id: 4})%s(b)) RETURN p, b.id AS i",
          "MATCH p = %s((a:A {id: 4})%s(:B)) RETURN length(p) AS l", "MATCH p = %s(({id: 4})%s(:B {x: 2})) RETURN p",
          "MATCH (a:A {id: 4}), (b:B) MATCH p = %s((a)%s(b)) RETURN p", "MATCH (a:A {id: 4}), p = %s((a)%s(b)), (b:B {x: 1}) RETURN p",
          "MATCH (a:A {id: 4})-[:R]->(c), p = %s((a)%s(b:A)) RETURN c.id AS c, p", "MATCH (c:A {id: 4})-[:R]->(a), p = %s((a)%s(b:A)) RETURN c.id AS c, p",
          "MATCH (a:A {id: 4})-[:R]->(b), p = %s((a)%s(b)) RETURN b.id AS i, p", "MATCH p = %s((a:A {id: 4})%s(b:A)) MATCH (b)-[:T]->(c) RETURN c.id AS c, p",
          "MATCH p = %s((a:A {id: 4})%s(b)), (b)-[:T]->(c)-[:R]->(d:B) RETURN d.id AS d, p", "UNWIND [4, 6, 99] AS i MATCH p = %s((a:A {id: i})%s(b:B)) RETURN i, p",
          "MATCH (a:A) OPTIONAL MATCH p = %s((a)%s(b:B {id: 5})) RETURN a.id AS i, length(p) AS l", "MATCH p = %s((a:A {id: 4})%s(b)) RETURN count(*) AS n",
          "MATCH (a:A) WHERE EXISTS { MATCH q = %s((a)%s(:B {id: 5})) WHERE length(q) > 1 } RETURN a.id AS i", "MATCH p = %s((a:A {id: 4})%s(a)) RETURN p",
          "MATCH (a:A) RETURN a.id AS i, COUNT { MATCH %s((a)%s(:B)) } AS n" })
        assertPlannedAlike(query.formatted(function, relationship));
  }

  /** A condition on the path limits the search, with what else it reads bound first, wherever the clause writes it. */
  @ParameterizedTest
  @ValueSource(strings = { "shortestPath", "allShortestPaths" })
  void aConditionOnThePathLimitsTheSearch(final String function) {
    final String search = function + "((a:A {id: 4})-[r:R*..5]-(b:B {id: 5}))";
    for (final String condition : new String[] { "length(p) > 2", "size(r) = 3", "all(e IN r WHERE e.w > 0)", "length(p) > 2 AND a.x = 1",
        "none(n IN nodes(p) WHERE n.id = 8)", "length(p) = 99" })
      for (final String query : new String[] { "MATCH p = %s WHERE %s RETURN p", "MATCH (a:A {id: 4}) MATCH p = %s WHERE %s RETURN p",
          "MATCH p = %s WHERE %s MATCH (b)-[:R]->(c) RETURN p, c", "UNWIND [1, 2] AS k MATCH p = %s WHERE %s RETURN k, p" })
        assertPlannedAlike(query.formatted(search, condition));

    // The other node written before the path or after it, on both paths
    for (final String condition : new String[] { "length(p) > c.x", "length(p) = c.x + 1", "all(e IN r WHERE e.w >= c.x)", "c.x < size(r)" }) {
      final String expected = "MATCH (c:B {id: 11}) MATCH p = " + search + " WHERE " + condition + " RETURN p";
      assertSame("MATCH p = " + search + ", (c:B {id: 11}) WHERE " + condition + " RETURN p", expected);
      assertSame("MATCH (c:B {id: 11}), p = " + search + " WHERE " + condition + " RETURN p", expected);
      assertPlannedAlike("MATCH p = " + search + ", (c:B)-[:T]->(d) WHERE " + condition + " AND d.id > 3 RETURN p, c");
      assertPlannedAlike("MATCH p = " + search + ", q = (c:B)-[:T]->(d) WHERE " + condition + " AND length(q) = 1 RETURN p, c");
      // The named path the condition reads is made before the search
      assertPlannedAlike("MATCH p = " + search + ", q = (a)-[:R]->(c) WHERE " + condition + " AND length(p) > length(q) RETURN p, c");
    }
    // A later clause filters the path that was found
    assertSame("MATCH p = " + search + " MATCH (c:B {id: 11}) WHERE length(p) > 2 RETURN p",
        "MATCH p = " + search + " WITH p WHERE length(p) > 2 RETURN p", true);
  }

  /** The hops a graph analytical view answers load a node only when it is read, which the search of a path between two of them does. */
  @ParameterizedTest
  @ValueSource(strings = { "shortestPath", "allShortestPaths" })
  void theEndsOfAPathComeFromAView(final String function) throws Exception {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R, T) PROPERTIES (id, x)");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    for (final String query : new String[] { "MATCH (a:A)-[:R]->(b), p = %s((a)-[:T|R*]-(b)) RETURN length(p) AS l",
        "MATCH (a:A)-[:T]->(c)-[:R]->(b), p = %s((a)-[:R*]-(b)) RETURN length(p) AS l",
        "MATCH (a:A)-[:T]->(c)-[:R]->(b) MATCH p = %s((c)-[:R*..4]-(b)) RETURN count(p) AS n",
        "MATCH (a:A)-[:T]->(c)-[:R]->(b), p = %s((a)-[:R*..4]-(b)) WHERE length(p) > c.x RETURN length(p) AS l",
        "MATCH (a:A {id: 4})-[:R]->(b)-[:T]->(c), p = %s((a)-[:R*]-(b)) RETURN c.id AS c, length(p) AS l",
        "MATCH (a:A {id: 4})-[:R]->(b)-[:T]->(c), p = %s((a)-[:R*]-(b)) RETURN length(p) AS l",
        // two hops after the search run as one operator over the view, whose rows do not hold the path
        "MATCH p = %s((a:A {id: 4})-[:R*]-(b:B {id: 5})), (b)-[:T]->(c)-[:R]->(d) RETURN length(p) AS l",
        "MATCH p = %s((a:A {id: 4})-[:R*]-(b:B {id: 5})), (b)-[:T]->(c)-[:R]->(d) RETURN count(p) AS n",
        "MATCH p = %s((a:A {id: 4})-[r:R*]-(b:B {id: 5})), (b)-[:T]->(c)-[:R]->(d) RETURN size(r) AS l, d.id AS d" })
      assertPlannedAlike(query.formatted(function));
    assertThat(rows(database.query("opencypher", "MATCH (a:A)-[:R]->(b), p = " + function + "((a)-[:R*]-(b)) RETURN length(p) AS l"))).isNotEmpty();
  }

  /** What another part of the pattern reads of the path is known where that part is matched, a quantified group too. */
  @ParameterizedTest
  @ValueSource(strings = { "shortestPath", "allShortestPaths" })
  void anotherPartReadsThePath(final String function) {
    final String search = "p = " + function + "((a:A {id: 4})-[r:R*]-(b:B {id: 5}))";
    for (final String part : new String[] { "(b)((m)-[:R]->(n WHERE n.x < length(p) + 5))+(d)", "(b)((m)-[:R]->(n) WHERE n.x <= size(r)){1,2}(d)",
        "(d)((m)-[:R]->(n) WHERE n.x <= size(r)){1,2}(b)", "(b)-[:T]->(c)((m)-[:R]->(n) WHERE n.x <= size(r)){1,2}(d)",
        "(d:A)((m)-[:R]->(n) WHERE n.x <= length(p)){1,2}(e {id: 5})", "(a)((m)-[:R]->(n) WHERE n.x <= length(p)){1,2}(b), (b)--(d)" }) {
      final String later = "MATCH " + search + " WITH * MATCH " + part + " RETURN d.id AS d, length(p) AS l";
      assertSame("MATCH " + search + ", " + part + " RETURN d.id AS d, length(p) AS l", later, true);
      assertSame("MATCH " + part + ", " + search + " RETURN d.id AS d, length(p) AS l", later, true);
      assertSame("MATCH (b:B {id: 5}) WITH b MATCH " + part + ", " + search + " RETURN d.id AS d, length(p) AS l", later, true);
    }
    // a property map is a WHERE on the path as well
    assertSame("MATCH " + search + ", (b)-[t:T {w: length(p)}]-(d) RETURN p, d", "MATCH " + search + ", (b)-[t:T]-(d) WHERE t.w = length(p) RETURN p, d");
    assertSame("MATCH " + search + ", (b)-[:T]-(d {x: length(p)}) RETURN p, d", "MATCH " + search + ", (b)-[:T]-(d) WHERE d.x = length(p) RETURN p, d",
        true);
    // the walk of the group is pruned by the path, which is searched for first
    assertThat(plan("MATCH " + search + ", (b)((m)-[:R]->(n) WHERE n.x < length(p))+(d) RETURN d"))
        .containsPattern("(?s)QuantifiedExpand.*ShortestPathJoin");
  }

  /** A part that says which node an end is comes before the search, which runs once for each pair of ends otherwise. */
  @Test
  void whatLimitsAnEndComesFirst() {
    for (final String query : new String[] { "MATCH (z:B {id: 1}), p = shortestPath((a:A)-[:R*]-(b:B {id: 5})) WHERE a.id = z.x + 3 RETURN p",
        "MATCH (z:B {id: 1}), p = shortestPath((a:A {id: z.x + 3})-[:R*]-(b:B {id: 5})) RETURN p",
        "MATCH p = shortestPath((a:A {id: z.x + 3})-[:R*]-(b:B {id: 5})), (z:B {id: 1}) RETURN p",
        "MATCH (z:B), p = shortestPath((a:A {id: z.x + 3})-[:R*]-(b:B {id: 5})) RETURN z, p",
        "MATCH p = shortestPath((a:A {id: z.x + 3})-[:R*]-(b:B {id: 5})), (z:B) RETURN z, p" }) {
      assertThat(plan(query)).as(query).containsPattern("(?s)ShortestPathJoin.*\\(z:B").containsPattern("IndexNestedLoopJoin|IndexSeek\\(a");
      assertPlannedAlike(query);
    }
  }

  /** A search is done before the ends of the next one are found, which would only repeat it. */
  @Test
  void eachSearchRunsOnItsOwnEnds() {
    final String first = "q = shortestPath((c:A)-[:R*..3]-(d:B))", second = "p = shortestPath((a:A)-[:R*..3]-(b:B))";
    final String order = "(?s)ShortestPathJoin \\(a\\).*ShortestPathJoin \\(c\\).*Scan\\(c:.*Scan\\(d:.*Scan\\(a:.*Scan\\(b:";
    assertThat(plan("MATCH " + first + ", " + second + " RETURN p, q")).containsPattern(order);
    // the one that reads what another finds after it
    assertThat(plan("MATCH " + second + ", " + first + " WHERE length(p) > c.x RETURN p, q")).containsPattern(order);
    // two that wait for each other: the first one is not kept for the ends of the other
    assertThat(plan("MATCH " + first + ", " + second + " WHERE length(p) <> length(q) RETURN p, q")).containsPattern(order);
    assertPlannedAlike("MATCH " + first + ", " + second + " WHERE length(p) <> length(q) RETURN count(p) AS n, sum(length(q)) AS l");
    // but after the ends of the other that its condition reads, on both paths: they say how long a path it needs
    for (final String end : new String[] { "(d:B)", "(d:B {id: 5})", "(d:B {id: c.id + 3})" }) {
      final String statement = "MATCH p = shortestPath((a:A)-[:R*..4]-(b:B)), q = shortestPath((c:A)-[:R*..3]-" + end
          + ") WHERE length(p) > d.x AND length(p) <> length(q) RETURN p, c, d";
      assertPlannedAlike(statement);
      assertSame(statement, "MATCH (c:A), " + end + " WITH * MATCH p = shortestPath((a:A)-[:R*..4]-(b:B)) WHERE length(p) > d.x "
          + "WITH * MATCH q = shortestPath((c)-[:R*..3]-(d)) WHERE length(p) <> length(q) RETURN p, c, d");
    }
    // what an index finds and is written first may leave no row to search for
    assertThat(plan("MATCH (e:A)-[:T]->(:B {id: 11}), " + first + " RETURN e, q")).containsPattern("(?s)ShortestPathJoin \\(c\\).*Expand.*Scan\\(c:");
    assertPlannedAlike("MATCH " + second + ", " + first + " WHERE length(p) > c.x RETURN count(p) AS n, sum(length(q)) AS l");
  }

  /** A name is not unknown to a search because a pattern that comes after it writes it once more. */
  @Test
  void aLaterPatternWritesABoundNameAgain() {
    final String search = "p = shortestPath((a:A)-[:R*..4]-(b:B))", reader = "(c {x: length(p) % 3})-[:R*..3]-(d:B)", where = " WHERE length(p) >= c.x";
    for (final String later : new String[] { "q = shortestPath(" + reader + ")", "(c {x: length(p) % 3})-[:R]-(d:B)" }) {
      // the map of a node of an ordinary pattern is a WHERE on the path as well
      final String limit = later.startsWith("q") ? where : where + " AND c.x = length(p) % 3";
      final String split = "MATCH (c:A) WITH c MATCH " + search + limit + " WITH * MATCH " + later + " RETURN p, c, d";
      for (final String start : new String[] { "MATCH (c:A) WITH c MATCH ", "MATCH (c:A) MATCH ", "MATCH (c:A), " }) {
        for (final String patterns : new String[] { search + ", " + later, later + ", " + search }) {
          final String statement = start + patterns + where + " RETURN p, c, d";
          assertPlannedAlike(statement);
          assertSame(statement, split);
        }
      }
    }
  }

  /** The ends are found first, what only repeats a row goes after the search, and what may drop one before it. */
  @Test
  void whenTheSearchRuns() {
    final String search = "p = shortestPath((a)-[:R*]->(b:B {id: 5}))";
    for (final String query : new String[] { "MATCH (a:A {id: 4})-[:R]->(c), " + search + " RETURN c, p", "MATCH " + search + ", (a:A {id: 4})-[:R]->(c) RETURN c, p",
        "MATCH (a:A) WITH a MATCH " + search + ", (a)-[:R]->(c) RETURN c, p" })
      assertThat(plan(query)).as(query).containsPattern("(?s)Expand.*ShortestPathJoin").doesNotContainPattern("(?s)ShortestPathJoin.*Expand");
    for (final String query : new String[] { "MATCH (a:A) WITH a MATCH (a)-[:R]->(c), " + search + " RETURN c, p",
        "MATCH " + search + ", (a)-[:R]->(c:B {id: 11}) RETURN c, p", "MATCH " + search + ", (a:A)-[t:R]->(c) WHERE t.w = 1 RETURN c, p" })
      assertThat(plan(query)).as(query).containsPattern("(?s)ShortestPathJoin.*Expand").doesNotContainPattern("(?s)Expand.*ShortestPathJoin");
  }

  private String plan(final String query) {
    try (final ResultSet rows = database.query("opencypher", "EXPLAIN " + query)) {
      return rows.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  /** A relationship between two paths limits the one that is searched for last, the later one. */
  @Test
  void twoPathsInOneClause() {
    for (final String condition : new String[] { "length(p) < length(q)", "length(p) = length(q)", "length(p) + length(q) > 4" })
      for (final String query : new String[] {
          "MATCH p = shortestPath((a:A {id: 4})-[:R*..4]-(b:B {id: 5})), q = shortestPath((a)-[:R*..4]-(c:A {id: 6})) WHERE %s RETURN p, q",
          "MATCH p = shortestPath((a:A {id: 4})-[:R*..4]-(b:B)), q = allShortestPaths((b)-[*..4]-(c:A {id: 6})) WHERE %s RETURN p, q" })
        assertPlannedAlike(query.formatted(condition));
  }

  /** A lightweight relationship has no record: the search follows it, and hands it out, all the same. */
  @Test
  void lightweightRelationships() {
    database.command("sql", "CREATE EDGE TYPE L");
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[5];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("A").set("id", 100 + i).save();
      for (final int[] ends : new int[][] { { 0, 1 }, { 1, 2 }, { 2, 3 }, { 0, 4 }, { 4, 2 }, { 1, 1 } })
        nodes[ends[0]].newLightEdge("L", nodes[ends[1]]);
    });
    final String ends = "((a:A {id: 100})-[r:L*]->(b:A {id: 103}))";
    assertBoth("MATCH p = shortestPath" + ends + " RETURN length(p) AS l, size(r) AS s, type(r[0]) AS t", List.of("l=3 s=3 t=L "));
    assertBoth("MATCH p = allShortestPaths" + ends + " RETURN [n IN nodes(p) | n.id] AS i",
        List.of("i=[100, 101, 102, 103] ", "i=[100, 104, 102, 103] "));
    assertBoth("MATCH p = shortestPath" + ends + " WHERE none(n IN nodes(p) WHERE n.id = 101) RETURN [n IN nodes(p) | n.id] AS i",
        List.of("i=[100, 104, 102, 103] "));
    assertBoth("MATCH p = shortestPath((a:A {id: 103})-[:L|R*]->(b:A {id: 100})) RETURN p", List.of());
    for (final String function : new String[] { "shortestPath", "allShortestPaths" })
      for (final String hops : new String[] { "-[:L*]->", "<-[:L|T*]-", "-[r:L*..3]-", "-[*]-" })
        assertPlannedAlike("MATCH p = " + function + "((a:A)" + hops + "(b:A {id: 102})) WHERE a.id >= 100 AND a <> b RETURN p");
  }

  private void assertBoth(final String query, final List<String> expected) {
    assertThat(rows(database.query("opencypher", query))).as(query).isEqualTo(expected);
    assertThat(rows(LegacySteps.query(database, query))).as("%s on the steps", query).isEqualTo(expected);
  }

  /** The two statements have the same rows, each on both paths. */
  private void assertSame(final String query, final String other) {
    assertSame(query, other, false);
  }

  private void assertSame(final String query, final String other, final boolean mayBeEmpty) {
    final List<String> expected = rows(database.query("opencypher", other));
    if (!mayBeEmpty)
      assertThat(expected).as(other).isNotEmpty();
    assertBoth(query, expected);
  }

  /** The optimizer plans the statement and answers what the steps do: both search from the left end, so for the same path. */
  private void assertPlannedAlike(final String query) {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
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
