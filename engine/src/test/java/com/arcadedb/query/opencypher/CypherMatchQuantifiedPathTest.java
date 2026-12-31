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
    BothPaths.assertBothPathsWriteAlike(CypherMatchQuantifiedPathTest::createGraph, query, Map.of());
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
  }

  /** The walk starts from the end an index finds, unless it would leave the conditions of a group with no upper bound to the other end. */
  @Test
  void theEndAGroupIsWalkedFrom() {
    assertThat(plan("MATCH (a)((m)-[r:R]->(n)){1,2}(b:A {id: 4}) RETURN a")).contains("QuantifiedExpand(b)<=", "NodeIndexSeek");
    assertThat(plan("MATCH (a:A {id: 4})((m)-[r:R]->(n)){1,2}(b) RETURN b")).contains("QuantifiedExpand(a)=", "NodeIndexSeek");
    assertThat(plan("MATCH (a:A)((m)-[r:R]->(n) WHERE r.w > 1)+(b:A {id: 4}) RETURN a")).contains("QuantifiedExpand(b)<=");
    assertThat(plan("MATCH (a:A)((m)-[r:R {w: a.x}]->(n))+(b:A {id: 4}) RETURN a")).contains("QuantifiedExpand(a)=");
    assertThat(plan("MATCH (b:A {id: 4}) MATCH (a:A)((m)-[r:R {w: a.x}]->(n))+(b) RETURN a")).contains("QuantifiedExpand(a)=");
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
