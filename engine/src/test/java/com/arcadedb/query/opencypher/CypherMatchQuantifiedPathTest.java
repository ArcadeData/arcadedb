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
import com.arcadedb.database.Identifiable;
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
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A quantified group in a {@code MATCH}, {@code (a)((m)-[r:R]->(n) WHERE r.w > 1){1,3}(b)}, on both execution paths (#15593): the same
 * rows and lists from whichever end it is walked, and a condition of the group answers as the same condition written outside of it.
 * <p>
 * The graph: 16 nodes {@code id} 0 to 15, {@code A} when even and {@code B} when odd, with {@code x = id % 3}, and 32 relationships
 * between random ones, {@code R} and one in three {@code T}, with {@code w} 0 to 4. Among them are self-loops and parallel ones.
 */
class CypherMatchQuantifiedPathTest extends TestHelper {
  private static final int      NODES       = 16;
  private static final String[] QUANTIFIERS = { "{1,2}", "{0,1}", "{2}" };
  /** Patterns around a group: walked from the left, from the right, from either, with one end or both on the row. */
  private static final String[] SHAPES      = {
      "MATCH (a)%s(b:A {id: 4}) RETURN a, b",
      "MATCH (a:A {id: 4})%s(b) RETURN a, b",
      "MATCH (a:A)%s(b:B) RETURN a, b",
      "MATCH (a)%s(b)-[:R]->(c:A {id: 4}) RETURN a, b, c",
      "MATCH (c:A {id: 4})-[:R]->(a)%s(b) RETURN a, b, c",
      "MATCH (a:A {id: 4}), (b:B {id: 5}) MATCH (a)%s(b) RETURN a, b",
      "MATCH (b:B {id: 5}) MATCH (a)%s(b) RETURN a, b",
      "MATCH (a:A) OPTIONAL MATCH (a)%s(b:A {id: 4}) RETURN a, b" };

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

  @ParameterizedTest
  @ValueSource(strings = { "((m)-[r:R]->(n))", "((m)-[r:R]-(n))", "((m)<-[r:R]-(n))", "((m:A)-[r]->(n))", "((m)-[r:R]->(n:B))",
      "((m {x: 1})-[r]->(n))", "((m)-[r {w: 2}]->(n))", "((m)-[r:R|T]->(n))", "((m)-[r:R]->(n)-[s:T]->(o))", "((m)-[r:R]->(n)<-[s]-(o))",
      "((m)-[r:R]->(n) WHERE m.id < n.id)", "((m)-[r:R]->(n) WHERE r.w > 1)", "((m)-[r:R]->(n) WHERE n.id >= a.id)",
      "((m)-[r:R]->(n) WHERE n.id <= b.id)", "((m)-[r:R WHERE r.w > 1]->(n))", "((m)-[r:R]->(n WHERE n.id > 3))" })
  void eachGroupFromEitherEnd(final String group) {
    for (final String shape : SHAPES)
      for (final String quantifier : QUANTIFIERS)
        assertPlannedAlike(shape.formatted(group + quantifier) + ", m, r, n");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // the path, alone and with other hops, and its mode
      "MATCH p = (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) RETURN p, length(p) AS l",
      "MATCH p = (c)-[:R]->(a)((m)-[r:R]->(n)-[s]->(o)){0,2}(b:A {id: 4}) RETURN p, m, o",
      "MATCH p = (a)((m)-[r:R]-(n)){1,2}(b)-[:T]->(c {x: 1}) RETURN p",
      "MATCH p = ACYCLIC (a)((m)-[r:R]->(n))+(b:B {id: 5}) RETURN p",
      "MATCH p = ACYCLIC (a:A {id: 4})((m)-[r:R]->(n))+(b)-[:R]->(c) RETURN p",
      "MATCH p = (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) WHERE length(p) = 2 RETURN nodes(p) AS k",
      "MATCH p = (a:A)((m)-[r:R]->(n) WHERE length(p) < 3){1,2}(b)-[:T|R]->(c) RETURN p",
      // a label and a predicate of the far end
      "MATCH (a:A {id: 4})((m)-[r:R|T]-(n)){1,2}(b:B) WHERE b.id > 2 RETURN b, n",
      // no two of its hops, nor one of them and a hop beside it, walk one relationship
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b)-[q:R]->(c:B {id: 5}) RETURN r, q",
      "MATCH (a)((m)-[:R]->(n)){1,2}(b)-[q:R]->(c:B {id: 5}) RETURN n, q",
      "MATCH (a)((m)-[:R]->(n)){1,2}(b)-[:R]->(c:B {id: 5}) RETURN n",
      "MATCH (c:A {id: 4})-[:R]-(a)((m)-[:R]-(n)){1,2}(b) RETURN n",
      "MATCH (a:A {id: 4})((m)-[:R]-(n)){1,2}(b)((u)-[:R]-(z)){1,2}(c) RETURN n, z",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b)((u)-[w:R]->(z)){1,2}(c:B {id: 5}) RETURN r, w",
      "MATCH (a:A {id: 4})((m)-[:R]->(n)){1,2}(b), (c)-[:R]->(b) RETURN n, c",
      "MATCH (a:A {id: 4})((m)-[:R]->(n)){1,2}(b) MATCH (c)-[:R]->(b) RETURN n, c",
      "MATCH (a:A {id: 4})((m)-[:R]->(n)){1,2}(b), (c:B {id: 5})<-[:R]-(d) RETURN n, d",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(a) RETURN a, n",
      "MATCH (a)((m)-[r:R]-(n)){2}(a) RETURN a, r",
      // conditions on its lists
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b:B) WHERE size(r) > 1 AND b.id > 3 RETURN a, b",
      "MATCH (a:A)((m)-[r:R]->(n)){1,2}(b) WHERE a.id = size(r) RETURN a, b, r",
      "MATCH (a:A) WHERE a.id < 8 MATCH (a)((m)-[r:R]->(n)){1,2}(b) WHERE a.x < size(n) RETURN a, b",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b) WHERE all(k IN n WHERE k.id > 2) AND a.x = 1 RETURN a, b",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b), (c:A) WHERE c.id = size(r) RETURN a, b, c",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b {x: size(r)}) RETURN a, b",
      // with the clauses around it
      "UNWIND [3, 5, 5] AS k MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: k}) RETURN k, a, n",
      "UNWIND [1, 2] AS k MATCH (a)((m)-[r:R {w: k}]->(n)){1,2}(b:B {id: 5}) RETURN k, a, n",
      "MATCH (a:A) CALL (a) { MATCH (a)((m)-[r:R]->(n)){1,2}(b) RETURN count(b) AS c } RETURN a, c",
      "MATCH (a:A) WHERE EXISTS { MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) } RETURN a",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) WITH a, n MATCH (a)-[:T]->(c) RETURN a, c, n",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) RETURN DISTINCT a",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) RETURN count(*) AS c, sum(size(r)) AS s",
      "MATCH (a:A)((m)-[r:R]->(n)){1,2}(b) RETURN a.id AS i, b.id AS j, size(r) AS s ORDER BY i, j, s",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b) WITH b, size(r) AS s MATCH (b)((m)-[r:R]->(n)){1,2}(c:B {id: 5}) RETURN b, c, s, r",
      "MATCH (a)((m)-[r:Nope]->(n)){0,2}(b:B {id: 5}) RETURN a, b, r",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b:Nope) RETURN a, b" })
  void aGroupInItsStatement(final String query) {
    assertPlannedAlike(query);
  }

  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) SET a.z = size(r)",
      "MATCH (a)((m)-[r:R]->(n)){1,2}(b:B {id: 5}) WITH DISTINCT a CREATE (a)-[:T]->(:A {id: 100 + a.id})",
      "MATCH (a:A {id: 4})((m)-[r:R]->(n)){1,2}(b) FOREACH (q IN r | DELETE q)" })
  void aGroupInAStatementThatWrites(final String query) {
    final Outcome outcome = BothPaths.compareWrites(CypherMatchQuantifiedPathTest::createGraph, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  /** Each condition of a group, and the same one on the lists the group binds. {@code i} is the repetition. */
  @ParameterizedTest
  @CsvSource(delimiter = '#', value = {
      // reads the other end
      "((m)-[r:R|T]->(n {x: b.x})) # n[i].x = b.x",
      "((m)-[r:R|T {w: b.x}]->(n)) # r[i].w = b.x",
      "((m)-[r:R|T WHERE r.w > b.x]->(n)) # r[i].w > b.x",
      "((m)-[r:R|T]->(n WHERE n.x = b.x)) # n[i].x = b.x",
      "((m)-[r:R|T]->(n) WHERE r.w >= b.x) # r[i].w >= b.x",
      "((m {x: a.x})-[r:R|T]->(n)) # m[i].x = a.x",
      "((m)-[r:R|T {w: a.x}]->(n)) # r[i].w = a.x",
      "((m)-[r:R|T WHERE r.w > a.x]->(n)) # r[i].w > a.x",
      "((m)-[r:R|T]->(n WHERE n.x >= a.x)) # n[i].x >= a.x",
      "((m)-[r:R|T]->(n) WHERE r.w >= a.x AND n.id <> b.id) # r[i].w >= a.x AND n[i].id <> b.id",
      // reads another name of the repetition, before or after it
      "((m)-[r:R|T {w: m.x}]->(n)) # r[i].w = m[i].x",
      "((m)-[r:R|T {w: n.x}]->(n)) # r[i].w = n[i].x",
      "((m)-[r:R|T WHERE r.w > m.x]->(n)) # r[i].w > m[i].x",
      "((m)-[r:R|T WHERE r.w > n.x]->(n)) # r[i].w > n[i].x",
      "((m)-[r:R|T]->(n {x: m.x})) # n[i].x = m[i].x",
      "((m {x: n.x})-[r:R|T]->(n)) # n[i].x = m[i].x",
      "((m WHERE m.id < n.id)-[r:R|T]->(n)) # m[i].id < n[i].id",
      "((m)-[r:R|T]->(n WHERE n.id > m.id AND n.x >= a.x)) # n[i].id > m[i].id AND n[i].x >= a.x",
      "((m)-[r:R|T]->(n WHERE n.x < r.w)) # n[i].x < r[i].w",
      // reads the other end and another name of the repetition, or both ends
      "((m)-[r:R|T]->(n WHERE n.x + b.x > m.x)) # n[i].x + b.x > m[i].x",
      "((m)-[r:R|T {w: a.x + b.x}]->(n)) # r[i].w = a.x + b.x",
      "((m)-[r:R|T WHERE r.w >= size([k IN [1, 2] WHERE k > b.x])]->(n)) # r[i].w >= size([k IN [1, 2] WHERE k > b.x])" })
  void aConditionOfTheGroupIsTheSameOneOnItsLists(final String group, final String outside) {
    for (final String shape : SHAPES)
      for (final String quantifier : QUANTIFIERS) {
        final String inside = shape.formatted(group + quantifier) + ", m, r, n";
        final String bare = shape.formatted("((m)-[r:R|T]->(n))" + quantifier) + ", m, r, n";
        assertSame(inside, where(bare, "all(i IN range(0, size(r) - 1) WHERE " + outside + ")"));
      }
  }

  /** A condition that reads a name of the pattern that is neither end of the group. */
  @ParameterizedTest
  @CsvSource(delimiter = '#', value = {
      "((m)-[r:R|T]->(n) WHERE r.w >= c.x) # r[i].w >= c.x",
      "((m)-[r:R|T {w: c.x}]->(n)) # r[i].w = c.x",
      "((m {x: c.x})-[r:R|T]->(n)) # m[i].x = c.x",
      "((m)-[r:R|T WHERE r.w > q.w]->(n)) # r[i].w > q.w",
      "((m)-[r:R|T]->(n WHERE n.x >= c.x AND n.id <> a.id)) # n[i].x >= c.x AND n[i].id <> a.id" })
  void aConditionThatReadsTheRestOfThePattern(final String group, final String outside) {
    for (final String shape : new String[] { "MATCH (c)-[q:R]->(a)%s(b:A {id: 4}) RETURN a, b, c",
        "MATCH (c:A {id: 4})-[q:R]->(a)%s(b) RETURN a, b, c", "MATCH (a)%s(b)-[q:R]->(c:A {id: 4}) RETURN a, b, c",
        "MATCH (a:A {id: 4})%s(b)-[q:R]->(c) RETURN a, b, c", "MATCH (a)%s(b:B {id: 5}), (c:A {id: 4})-[q:R]->(d) RETURN a, b, c",
        "MATCH (c:A {id: 4})-[q:R]->(d) MATCH (a)%s(b:B {id: 5}) RETURN a, b, c" })
      for (final String quantifier : QUANTIFIERS) {
        final String inside = shape.formatted(group + quantifier) + ", q, m, r, n";
        final String bare = shape.formatted("((m)-[r:R|T]->(n))" + quantifier) + ", q, m, r, n";
        assertSame(inside, where(bare, "all(i IN range(0, size(r) - 1) WHERE " + outside + ")"));
      }
  }

  /** The names of a group written again in a later clause: the WHERE of a clause reads the lists as they are at that clause. */
  @ParameterizedTest
  @ValueSource(strings = { "WHERE size(r) = 2", "WHERE all(k IN n WHERE k.id > 2)", "" })
  void aGroupWithTheNamesOfAnEarlierOne(final String where) {
    final String query = "MATCH (a)((m)-[r:R]->(n)){1,2}(b) " + where + " MATCH (b)((%s)-[%s:R]->(%s)){1}(d:B {id: 5}) RETURN a, b, d, size(%2$s) AS s";
    assertThat(rows(database.query("opencypher", query.formatted("m", "r", "n")))).isNotEmpty()
        .isEqualTo(rows(database.query("opencypher", query.formatted("m2", "r2", "n2"))));
  }

  /** A condition that can fail is not judged before the ones written before it, wherever those are judged. */
  @Test
  void aConditionGuardsTheOnesAfterIt() {
    for (final String shape : new String[] { "MATCH (a:A {id: 4})%s(b) RETURN a, b", "MATCH (a)%s(b:B {id: 5}) RETURN a, b",
        "UNWIND [4, 6] AS k MATCH (a:A {id: k})%s(b) RETURN a, b", "MATCH (c:A {id: 4})-[:R]->(a)%s(b) RETURN a, b, c",
        "MATCH (a:A {id: 4})%s(b)-[:R]->(c) RETURN a, b, c" })
      for (final String guard : shape.contains("(c") ? new String[] { "b.x = 0", "a.x = 0", "c.x = 0" } : new String[] { "b.x = 0", "a.x = 0" })
        for (final String quantifier : QUANTIFIERS) {
          // x is 0 for some n, and the end is one of them: only the guard keeps the division from it
          final String guarded = "((m)-[r:R]->(n) WHERE " + guard + " AND n.x <> 0 AND 6 / n.x > 2)" + quantifier;
          final String plain = "((m)-[r:R]->(n) WHERE " + guard + " AND n.x IN [1, 2] AND n.x < 3)" + quantifier;
          assertSame(shape.formatted(guarded), shape.formatted(plain));
        }
    assertPlannedAlike("MATCH (a:A)((m)-[r:R]->(n) WHERE b.x <> 0 AND n.id = b.id AND 6 / n.x > 1){1}(b) RETURN a, b");
  }

  /** The guard is false for each row, and what comes after it fails wherever it is judged first. */
  @ParameterizedTest
  @ValueSource(strings = {
      // both ends on the row: the guard is judged at the last node of the repetition, the division could be at the first
      "MATCH (a:A), (b) WITH a, b MATCH (a)((m)-[:R]->(n)-[:R]->(o) WHERE o.id + b.id < 0 AND 6 / m.x > 0){1}(b) RETURN a, b",
      "MATCH (a:A), (b) WITH a, b MATCH (a)((m)-[:R]->(n)-[:R]->(o) WHERE o.id + b.id < 0 AND m.id >= 0 AND 6 / m.x > 0 AND 6 / n.x > 0){1}(b) RETURN a, b",
      "MATCH (a:A), (b) WITH a, b MATCH (a)((m)-[:R]->(n)-[:R]->(o) WHERE o.id + b.id < 0 AND b.id >= 0 AND 6 / m.x > 0){1}(b) RETURN a, b",
      // a value of the row that has no properties
      "MATCH (a:A) WITH a, 0 AS v MATCH (a)((m)-[:R]->(n) WHERE b.id < 0 AND v.foo = 1){1,2}(b) RETURN a, b",
      "MATCH (a:A) WITH a, 0 AS v MATCH (a)((m)-[:R]->(n) WHERE c.id < 0 AND v.foo = 1){1,2}(b)-[:R]->(c) RETURN a, b" })
  void aGuardThatIsFalseKeepsTheRestFromFailing(final String query) {
    assertThat(rows(database.query("opencypher", query))).as("%s", query).isEmpty();
    assertThat(rows(LegacySteps.query(database, query))).as("%s on the steps", query).isEmpty();
  }

  /** The group lets no path through, and the WHERE of the clause fails on the node each of them ends at. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A {id: 4}) WITH a MATCH (a)((m)-[r:R]->(n) WHERE b.id < 0){1}(b)",
      "MATCH (a:A {id: 4})((m)-[r:R]->(n) WHERE b.id < 0){1}(b)", "MATCH (a:A {id: 4})((m)-[r:R {w: b.id + 9}]->(n)){1}(b)",
      "MATCH (a:A {id: 4})((m)-[r:R]->(n) WHERE b.id < 0){1}(b)-[:R]->(c)",
      "MATCH (a:A {id: 4})((m)-[r:R]->(n) WHERE c.id < 0){1}(b)-[:R]->(c)",
      "MATCH p = (a:A {id: 4})((m)-[r:R]->(n) WHERE length(p) > 9){1}(b)" })
  void theWhereOfTheClauseComesAfterTheConditionsOfTheGroup(final String match) {
    for (final String where : new String[] { "6 / (b.id - 4) > 0", "b.id >= 0 AND 6 / (b.id - 4) > 0" }) {
      final String query = match + " WHERE " + where + " RETURN a, b";
      assertThat(rows(database.query("opencypher", query))).as(query).isEmpty();
      assertThat(rows(LegacySteps.query(database, query))).as("%s on the steps", query).isEmpty();
    }
  }

  /** A node the pattern does not accept at the end of the group is not asked the conditions of the group. */
  @Test
  void theLabelOfTheEndGuardsTheConditionsOfTheGroup() {
    assertSame("MATCH (a:A {id: 4})((m)-[r:R]->(n) WHERE 6 / (b.id - 4) > 0){1}(b:B) RETURN a, b, r",
        "MATCH (a:A {id: 4})((m)-[r:R]->(n) WHERE b.id > 4){1}(b:B) RETURN a, b, r");
  }

  /** The WHERE of the clause sees the paths the group lets through, and no other. */
  @Test
  void aConditionOfTheGroupOnThePathComesBeforeTheWhereOfTheClause() {
    for (final String hop : new String[] { "", "-[:R]->(c)" }) {
      final int shortest = hop.isEmpty() ? 1 : 2;
      final String pattern = "MATCH p = (a:A)((m)-[r:R]->(n)%s){1,2}(b)" + hop + " WHERE %s RETURN a, b, r";
      assertSame(pattern.formatted(" WHERE length(p) = " + (shortest + 1), "6 / (length(p) - " + shortest + ") > 0"),
          pattern.formatted("", "size(r) = 2"));
    }
  }

  /** A group of one hop between bare nodes, which is read as a relationship of variable length unless its filter reads another name. */
  @ParameterizedTest
  @ValueSource(strings = { "{w: b.x}", "{w: a.x}", "{w: 1}", "WHERE r.w > b.x", "WHERE r.w > a.x", "WHERE r.w > 1" })
  void aHopBetweenBareNodes(final String filter) {
    for (final String shape : SHAPES)
      for (final String quantifier : QUANTIFIERS)
        assertSame(shape.formatted("(()-[r:R|T " + filter + "]->())" + quantifier) + ", r",
            shape.formatted("((m)-[r:R|T " + filter + "]->(n))" + quantifier) + ", r");
  }

  /** The lists of another group of the pattern, whichever of the two is walked first. */
  @Test
  void aConditionThatReadsAnotherGroup() {
    for (final String start : new String[] { "(a:A {id: 4})", "(a)" })
      for (final String end : new String[] { "(c)", "(c:B {id: 5})" })
        assertSame("MATCH " + start + "((m)-[r:R]->(n)){1,2}(b)((u)-[w:R|T]->(z) WHERE w.w >= size(r)){1,2}" + end + " RETURN a, b, c, r, w",
            "MATCH " + start + "((m)-[r:R]->(n)){1,2}(b)((u)-[w:R|T]->(z)){1,2}" + end
                + " WHERE all(i IN w WHERE i.w >= size(r)) RETURN a, b, c, r, w");
  }

  /** A name written twice in the group is one node in each repetition. */
  @ParameterizedTest
  @ValueSource(strings = { "((m)-[r:R|T]-(n)-[s:R|T]-(%s))", "((m)-[r:R|T]-(%s)-[s:R|T]-(o))", "((m)-[r:R|T]-(n {x: 1})-[s:R|T]-(%s))" })
  void aNameTwiceInTheGroupIsOneNode(final String group) {
    for (final String shape : SHAPES)
      for (final String quantifier : QUANTIFIERS) {
        final String twice = shape.formatted(group.formatted("m") + quantifier) + ", m, r, s";
        final String apart = shape.formatted(group.formatted("k") + quantifier) + ", m, r, s";
        assertSame(twice, where(apart, "all(i IN range(0, size(r) - 1) WHERE m[i] = k[i])"));
      }
  }

  /** What the group is asked for stays in the walk of one with no upper bound, or the walk would not end. */
  @Test
  void aGroupWithNoUpperBoundIsPrunedByItsConditions() {
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.id INTEGER");
    database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[40];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("P").set("id", i).set("x", i % 2).save();
      // 5 relationships from each node, one of which the condition lets through
      for (int i = 0; i < nodes.length; i++)
        for (int k = 0; k < 5; k++)
          nodes[i].newEdge("R", nodes[(i * 3 + k * 7 + 1) % nodes.length]).set("w", k == 0 ? i % 2 : 10 + k).save();
    });
    // Walked back from b without the condition, these are more trails than any run could make
    for (final String group : new String[] { "((m)-[r:R {w: a.x}]->(n))+", "((m)-[r:R]->(n) WHERE r.w = a.x)+", "((m)-[r:R WHERE r.w = a.x]->(n))*",
        "((m {x: a.x})-[r:R WHERE r.w < 5]->(n))+" })
      for (final String query : new String[] { "MATCH (a:P)" + group + "(b:P {id: 4}) RETURN a, r",
          "MATCH (b:P {id: 4}) MATCH (a:P)" + group + "(b) RETURN a, r", "UNWIND [4, 7] AS k MATCH (a:P)" + group + "(b:P {id: k}) RETURN a, r" })
        assertPlannedAlike(query);

    // The same from the left end, with a condition on b that lets one relationship of each node through. The steps, which always walk from
    // the left, would not end
    for (final String group : new String[] { "((m)-[r:R {w: %s}]->(n))+", "((m)-[r:R]->(n) WHERE r.w = %s)+", "(()-[r:R {w: %s}]->())+" })
      for (final String query : new String[] { "MATCH (a:P {id: 4})%s(b:P) RETURN a, b, r", "UNWIND [4, 7] AS k MATCH (a:P {id: k})%s(b:P) RETURN a, b, r",
          "MATCH (a:P {id: 4}) WITH a MATCH (a)%s(b:P) RETURN a, b, r", "MATCH (a:P {id: 4}) RETURN COUNT { (a)%s(b:P) } AS c" }) {
        final List<String> expected = new ArrayList<>();
        int count = 0;
        for (int x = 0; x < 2; x++) {
          final List<String> some = rows(database.query("opencypher",
              query.formatted(group.formatted(11 + x)).replace("(b:P)", "(b:P {x: " + x + "})")));
          expected.addAll(some);
          if (query.contains("COUNT"))
            count += Integer.parseInt(some.getFirst().replaceAll("\\D", ""));
        }
        Collections.sort(expected);
        assertThat(rows(database.query("opencypher", query.formatted(group.formatted("b.x + 11"))))).as(query + group).isNotEmpty()
            .isEqualTo(query.contains("COUNT") ? List.of("c=" + count + " ") : expected);
      }
  }

  /** A group that reads a part of the pattern no node joins it to: that part comes first, or a group with no upper bound would not end. */
  @Test
  void aGroupIsPrunedByAnotherPartOfThePattern() {
    for (final String type : new String[] { "P", "C", "D" })
      database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE EDGE TYPE Q");
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[40];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("P").set("id", i).save();
      for (int i = 0; i < nodes.length; i++)
        for (int k = 1; k < 5 && i + k < nodes.length; k++)
          nodes[i].newEdge("R", nodes[i + k]).set("w", k == 1 ? 0 : 5).save();
      database.newVertex("C").set("x", 1).save().newEdge("Q", database.newVertex("D").save()).set("w", 1).save();
    });
    // Every path of the graph is walked when nothing prunes the group: the statement is to fail then, and not to hang
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 20_000L);
    final String group = "(a:P)((m)-[r:R]->(n) WHERE r.w < %s)+(b:P)";
    final String expected = "MATCH " + group.formatted("1") + " RETURN a, b";
    final List<String> rows = rows(database.query("opencypher", expected));
    assertThat(rows).hasSize(40 * 39 / 2);
    for (final String read : new String[] { "q.w", "c.x" })
      for (final String query : new String[] { "MATCH (c:C)-[q:Q]->(d), %s", "MATCH %s, (c:C)-[q:Q]->(d)", "MATCH (c:C)-[q:Q]->(d) MATCH %s",
          "OPTIONAL MATCH (c:C)-[q:Q]->(d), %s",
          "UNWIND [1] AS k MATCH (c:C)-[q:Q]->(d), %s", "UNWIND [1] AS k MATCH %s, (c:C)-[q:Q]->(d)" }) {
        final String match = query.formatted(group.formatted(read));
        assertThat(rows(database.query("opencypher", match + " RETURN a, b"))).as(match).isEqualTo(rows);
        assertThat(rows(database.query("opencypher", match + " RETURN count(*) AS c"))).as(match).containsExactly("c=" + rows.size() + " ");
      }

    // The group starts from a node an earlier clause bound, or reads a path
    final String pathRead = group.formatted("length(p)");
    for (final String query : new String[] { "MATCH (a:P) WITH a MATCH (c:C)-[q:Q]->(d), " + group.formatted("q.w"),
        "MATCH (a:P) WITH a MATCH " + group.formatted("q.w") + ", (c:C)-[q:Q]->(d)",
        "MATCH (a:P), (c:C) WITH a, c MATCH " + group.formatted("q.w") + ", (c)-[q:Q]->(d)",
        "MATCH (a:P) WITH a MATCH (c:C)((u)-[q:Q]->(v) WHERE u.x + a.id >= 0){1}(d:D), " + group.formatted("size(q)"),
        "MATCH p = (c:C)-[q:Q]->(d), " + pathRead, "MATCH " + pathRead + ", p = (c:C)-[:Q]->(d)",
        "MATCH " + pathRead + ", p = (c:C)-[:Q*1..1]->(d)", "UNWIND [1] AS k MATCH " + pathRead + ", p = (c:C)-[q:Q]->(d)",
        "MATCH (a:P) WITH a MATCH " + pathRead + ", p = (c:C)-[q:Q]->(d)",
        "MATCH (a:P), (c:C) WITH a, c MATCH " + pathRead + ", p = (c)-[q:Q]->(d)",
        "MATCH " + group.formatted("q.w") + ", (c:C)-[q:Q]->(d), s = shortestPath((c)-[:Q]->(d))" }) {
      assertThat(rows(database.query("opencypher", query + " RETURN a, b"))).as(query).isEqualTo(rows);
      assertThat(rows(LegacySteps.query(database, query + " RETURN a, b"))).as("%s on the steps", query).isEqualTo(rows);
    }

    final String write = "MATCH (c:C)-[q:Q]->(d), " + group.formatted("q.w") + " SET b.seen = true RETURN count(*) AS c";
    database.transaction(() -> assertThat(rows(database.command("opencypher", write))).containsExactly("c=" + rows.size() + " "));
    assertThat(rows(database.query("opencypher", "MATCH (b:P {seen: true}) RETURN count(b) AS c"))).containsExactly("c=39 ");
  }

  /** Parts of the pattern no node joins are counted apart and multiplied, unless a group of one reads a name of the other. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (c:A)-[q:T]->(d) MATCH (a)((m)-[r:R]->(n) WHERE r.w < q.w){1,2}(b)",
      "MATCH (c:A)-[q:T]->(d) MATCH (a)((m)-[r:R {w: c.x}]->(n)){1,2}(b)", "MATCH (c:A)-[q:T]->(d) MATCH (a)((m)-[r:R]->(n {x: c.x})){1,2}(b)",
      "MATCH (c:A)-[q:T]->(d), (a)((m)-[r:R WHERE r.w < q.w]->(n)){1,2}(b)", "MATCH (c:A) MATCH (a)((m)-[r:R]->(n)){1,2}(b) WHERE size(n) = c.x",
      "MATCH (c:A)-[q:R]->(d), (a)((m)-[r:R]->(n)){1,2}(b)", "MATCH (c:A)-[q:R]->(d) MATCH (a)((m)-[r:R]->(n)){1,2}(b)" })
  void theCountOfPartsNoNodeJoins(final String match) {
    final int rows = rows(database.query("opencypher", match + " RETURN a, b, c, r")).size();
    assertThat(rows).isPositive();
    assertThat(rows(database.query("opencypher", match + " RETURN count(*) AS c"))).containsExactly("c=" + rows + " ");
  }

  /** The walk starts from the end an index finds, unless it would leave the conditions of a group with no upper bound to the other end. */
  @Test
  void theEndAGroupIsWalkedFrom() {
    assertThat(plan("MATCH (a)((m)-[r:R]->(n)){1,2}(b:A {id: 4}) RETURN a")).contains("QuantifiedExpand(b)<=", "NodeIndexSeek");
    assertThat(plan("MATCH (a:A {id: 4})((m)-[r:R]->(n)){1,2}(b) RETURN b")).contains("QuantifiedExpand(a)=", "NodeIndexSeek");
    assertThat(plan("MATCH (a:A)((m)-[r:R]->(n) WHERE r.w > 1)+(b:A {id: 4}) RETURN a")).contains("QuantifiedExpand(b)<=");
    assertThat(plan("MATCH (a:A)((m)-[r:R {w: a.x}]->(n))+(b:A {id: 4}) RETURN a")).contains("QuantifiedExpand(a)=");
    assertThat(plan("MATCH (b:A {id: 4}) MATCH (a:A)((m)-[r:R {w: a.x}]->(n))+(b) RETURN a")).contains("QuantifiedExpand(a)=");
    assertThat(plan("UNWIND [4] AS k MATCH (a:A {id: k})((m)-[r:R {w: b.x}]->(n))+(b:A) RETURN a")).contains("QuantifiedExpand(b)<=");
    // Both ends cost the same to find: from b the conditions prune the walk
    assertThat(plan("MATCH (a:A)((m)-[r:R]->(n) WHERE r.w > b.x AND n.x <> b.x){1,3}(b:B) RETURN a")).contains("QuantifiedExpand(b)<=");
    // The hops that lead to a are walked first, however little the group is taken to let through
    assertThat(plan("MATCH (b:A {id: 4}) WITH b LIMIT 1 MATCH (b)-[:T]->(c)<-[:R]-(a:B), "
        + "(a)((m {x: 1})-[r:R {w: a.x}]->(n {x: 1}) WHERE r.w > 0 AND m.id > 1)+(b) RETURN a"))
        .contains("QuantifiedExpand(a)=").doesNotContain("CartesianProduct");
  }

  /** The rows of a walk come in the order of the rows it starts from, so an index that has the order asked for spares the sort. */
  @Test
  void aWalkKeepsTheOrderOfItsStarts() {
    final String query = "MATCH (a:A)((m)-[r:R]->(n)){1,2}(b) WHERE a.id > 1 RETURN a.id AS i ORDER BY i LIMIT 5";
    assertThat(plan(query)).contains("QuantifiedExpand", "NodeIndexRangeScan").doesNotContain("+ ORDER BY");
    assertPlannedAlike(query);
  }

  /** A predicate on the lists of a group is tested before the hops that come after it. */
  @Test
  void aPredicateOnTheListsIsTestedBeforeTheNextHop() {
    assertThat(plan("WITH 1 AS one MATCH (a:A {id: 4})((m)-[r:R]->(n)){1,2}(b)-[:T]->(c:B) WHERE size(n) = 2 RETURN c"))
        .containsPattern("ExpandAll\\(b\\)[^+]*\\+ Filter[^\\n]*size\\(n\\)");
  }

  @Test
  void thePlanSaysWhatTheGroupAsks() {
    assertThat(plan("MATCH (a:A {id: 4})((m {x: 1})-[r:R {w: a.x} WHERE r.w > 0]->(n) WHERE m.id < n.id){1,2}(b) RETURN b"))
        .contains("((m {x: 1})-[r:R {w: a.x} WHERE r.w > 0]->(n) WHERE m.id < n.id){1,2}");
  }

  /** A predicate on the node a group goes to is tested before the lists of a row are made, one on the lists after. */
  @Test
  void aPredicateOnTheFarEndIsTestedByTheWalk() {
    assertThat(plan("MATCH (a:A {id: 4})((m)-[r:R]->(n)){1,2}(b:B) WHERE b.x = 1 AND size(r) = 2 RETURN n"))
        .containsPattern("\\(b:B WHERE b\\.x\\s*=\\s*1\\)").containsPattern("Filter[^\\n]*size\\(r\\)");
  }

  /** The hops around a group go through a graph analytical view, whose operators hold no relationship and load a node late. */
  @Test
  void aGroupBesideHopsThroughAView() {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R, T) PROPERTIES (id, x) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    for (final String group : new String[] { "((m)-[r:R]->(n)){1,2}", "((m)-[r:R {w: c.x}]->(n)){1,2}", "((m)-[:R]->(n) WHERE m.id < d.id){1,2}",
        "(()-[:R {w: d.x}]->()){1,2}", "((m)-[r:R]->(n) WHERE n.x >= c.x AND r.w > d.x){0,2}" })
      for (final String query : new String[] { "MATCH (a:A {id: 4})%s(b)-[:T]->(c)-[:R]->(d) RETURN a.id AS i, d.id AS j",
          "MATCH (c)-[:T]->(d)-[:R]->(a)%s(b:A {id: 4}) RETURN c.id AS i, b.id AS j", "MATCH (c:A)-[:T]->(d)-[:R]->(a)%s(b) RETURN b.id AS i",
          "MATCH (a:A {id: 4})%s(b)-[:T]->(c)-[:R]->(d) RETURN count(*) AS n" }) {
        final String statement = query.formatted(group);
        assertThat(rows(database.query("opencypher", statement))).as(statement).isEqualTo(rows(LegacySteps.query(database, statement)));
      }
  }

  private String plan(final String query) {
    try (final ResultSet rows = database.query("opencypher", "EXPLAIN " + query)) {
      return rows.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private static String where(final String query, final String condition) {
    final int end = query.lastIndexOf(" RETURN");
    return query.substring(0, end) + " WHERE " + condition + query.substring(end);
  }

  private void assertPlannedAlike(final String query) {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  /** The two statements have the same rows, each on both paths. */
  private void assertSame(final String query, final String other) {
    final List<String> expected = rows(database.query("opencypher", other));
    assertThat(rows(database.query("opencypher", query))).as("%s as %s", query, other).isEqualTo(expected);
    assertThat(rows(LegacySteps.query(database, query))).as("%s on the steps as %s", query, other).isEqualTo(expected);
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
    return value instanceof List<?> list ? list.stream().map(CypherMatchQuantifiedPathTest::text).toList().toString() : String.valueOf(value);
  }
}
