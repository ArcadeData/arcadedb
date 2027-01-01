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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.optimizer.CypherOptimizer;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The runs of consecutive MATCH clauses of a statement (#15769): where each one starts and ends, which of its nodes the input row
 * binds, what the clauses after it read, and whether the optimizer plans it on its own.
 */
class MatchSegmentTest extends TestHelper {

  @BeforeEach
  void schema() {
    database.getSchema().createVertexType("A").createProperty("id", Type.INTEGER);
    database.getSchema().createVertexType("B");
    database.getSchema().createVertexType("C");
    database.getSchema().createEdgeType("R");
    database.getSchema().createEdgeType("S");
    database.getSchema().getType("A").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "id");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++) {
        final var a = database.newVertex("A").set("id", i).save();
        final var b = database.newVertex("B").save();
        a.newEdge("R", b).save();
      }
    });
  }

  /** One segment: where it starts and ends in the clauses of the statement, how many MATCH clauses it holds, its bound nodes. */
  private record Expected(int first, int last, int matches, Set<String> boundNodes, LegacyRoute route) {
  }

  private static Expected segment(final int first, final int last, final int matches, final Set<String> boundNodes,
      final LegacyRoute route) {
    return new Expected(first, last, matches, boundNodes, route);
  }

  static Stream<Arguments> segments() {
    return Stream.of(//
        Arguments.of("MATCH (a:A)-[:R]->(b) RETURN b", List.of(segment(0, 0, 1, Set.of(), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A) MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:S]->(c) RETURN c",
            List.of(segment(0, 1, 2, Set.of(), null), segment(3, 3, 1, Set.of("b"), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:S]->(c) RETURN c",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null), segment(4, 4, 1, Set.of("b"), null))),//
        // an alias binds the node under its new name
        Arguments.of("MATCH (a:A) WITH a AS x MATCH (x)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("x"), null))),//
        // b is dropped by the WITH, so the next MATCH binds it afresh
        Arguments.of("MATCH (a:A)-[:R]->(b:B) WITH a MATCH (a)-[:S]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A)-[:R]->(b) WITH * MATCH (b)-[:S]->(c) RETURN c",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("b"), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[:R*1..2]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a) RETURN a",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("UNWIND [1, 1] AS x MATCH (a:A) WITH x, a MATCH (a)-[:R]->(b) RETURN x, b",
            List.of(segment(1, 1, 1, Set.of(), null), segment(3, 3, 1, Set.of("a"), null))),//
        // two parts of the pattern, each with a node of the input
        Arguments.of("MATCH (a:A), (c:C) WITH a, c MATCH (a)-[:R]->(b), (c)-[:S]->(d) RETURN b, d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a", "c"), null))),//
        // a part of the pattern with no node of the input, joined onto the input rows (#15778)
        Arguments.of("UNWIND $rows AS r MATCH (n:A {id: r.id}) RETURN n",
            List.of(segment(1, 1, 1, Set.of(), null))),//
        Arguments.of("WITH 1 AS x MATCH (a:A) RETURN a, x", List.of(segment(1, 1, 1, Set.of(), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[:R]->(b), (c:C)-[:S]->(d) RETURN b, d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        // a range the input row bounds on a property an ordered index covers keeps the steps (#15778); a constant one does not
        Arguments.of("UNWIND [1] AS x MATCH (n:A) WHERE n.id > x RETURN n",
            List.of(segment(1, 1, 1, Set.of(), LegacyRoute.RANGE_FROM_THE_INPUT_ROW))),//
        Arguments.of("UNWIND ['a'] AS p MATCH (n:A) WHERE n.id STARTS WITH p RETURN n",
            List.of(segment(1, 1, 1, Set.of(), LegacyRoute.RANGE_FROM_THE_INPUT_ROW))),//
        // the line of a LOAD CSV belongs to the input row, though no variable names it; a later clause may read it
        Arguments.of("LOAD CSV FROM 'f' AS x MATCH (n:A {id: linenumber()}) RETURN n",
            List.of(segment(1, 1, 1, Set.of(), LegacyRoute.LINE_OF_A_CSV))),//
        Arguments.of("LOAD CSV FROM 'f' AS x MATCH (n:A) WHERE FILE() = 'f' RETURN n",
            List.of(segment(1, 1, 1, Set.of(), LegacyRoute.LINE_OF_A_CSV))),//
        Arguments.of("LOAD CSV FROM 'f' AS x MATCH (n:A {id: x[0]}) RETURN linenumber()", List.of(segment(1, 1, 1, Set.of(), null))),//
        Arguments.of("UNWIND [1] AS x MATCH (n:A) WHERE n.id > 3 RETURN n", List.of(segment(1, 1, 1, Set.of(), null))),//
        Arguments.of("UNWIND [1] AS x MATCH (n:B) WHERE n.id > x RETURN n", List.of(segment(1, 1, 1, Set.of(), null))),//
        // nor one on a node a relationship of the input row binds
        Arguments.of("MATCH (a:A)-[r:R]->(b) WITH r, a.id AS x MATCH (c:A)-[r]->(d) WHERE c.id > x RETURN d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of(), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[:R]->(b:A) WHERE b.id > a.id RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        // a statement that writes
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[:R]->(b) SET b.x = 1",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        // a relationship an earlier clause bound
        Arguments.of("MATCH (a:A)-[r:R]->(b) WITH r MATCH ()-[r]->(c) RETURN c",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of(), null))),//
        Arguments.of("MATCH (a:A)-[r:R*1..2]->(b) WITH r MATCH ()-[r*1..2]->(c) RETURN c",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of(), LegacyRoute.RELATIONSHIP_BOUND_BEFORE))),//
        // a relationship named again ends the run before the clause that does (#15593), a name of another clause does not
        Arguments.of("MATCH (a:A)-[r:R]->(b) MATCH (b)-[s:S]->(c) MATCH (c)-[r]-(d) RETURN d",
            List.of(segment(0, 1, 2, Set.of(), null), segment(2, 2, 1, Set.of("c"), null))),//
        // so does a pattern of several nodes that nothing in the run or after it joins to the clauses before it
        Arguments.of("MATCH (a:A)-[:R]->(b) MATCH (c:C)-[:S]->(d) MATCH (b)-[:S]->(e) RETURN d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(1, 1, 1, Set.of(), null),
                segment(2, 2, 1, Set.of("b"), null))),//
        Arguments.of("MATCH (a:A)-[:R]->(b) MATCH (b)-[:S]->(e), (c:C)-[:S]->(d) RETURN d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(1, 1, 1, Set.of("b"), null))),//
        Arguments.of("MATCH (a:A)-[:R]->(b) MATCH (c:C)-[:S]->(d) MATCH (b)-[:S]->(c) RETURN d",
            List.of(segment(0, 2, 3, Set.of(), null))),//
        // the clause that joins the second pattern comes after the one that joins the first to it
        Arguments.of("MATCH (a:A)-[:R]->(b) MATCH (c:C)-[:S]->(d) MATCH (b)-[:R]->(e) MATCH (e)-[:R]->(d) RETURN a",
            List.of(segment(0, 3, 4, Set.of(), null))),//
        // patterns of one clause, the first of its run, that a later clause goes on from
        Arguments.of("MATCH (a:A)-[:R]->(b), (c:C)-[:S]->(d) MATCH (b)-[:S]->(e) RETURN d",
            List.of(segment(0, 1, 2, Set.of(), LegacyRoute.DISCONNECTED_MULTI_HOP))),//
        Arguments.of("UNWIND [1] AS x MATCH (a:A)-[:R]->(b), (c:C)-[:S]->(d) MATCH (b)-[:S]->(e) RETURN d",
            List.of(segment(1, 2, 2, Set.of(), null))),//
        Arguments.of("MATCH (a:A)-[:R]->(b) MATCH (c:C) RETURN c", List.of(segment(0, 1, 2, Set.of(), null))),//
        // the shape of the pattern itself
        Arguments.of("MATCH (a:A) WITH a MATCH p = (a)-[:R]->(b) RETURN p",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[r:R {w: 1}]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        // the filter of a relationship reads the input row, or a name another hop binds
        Arguments.of("MATCH (a:A) WITH a, a.x AS x MATCH (a)-[r:R {w: x}]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (b)-[r:R WHERE r.w = a.x]->(c)-[:R]->(a) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-[r:R]->(b)-[s:R WHERE s.w = r.w]->(c) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN))),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a:A:B)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        Arguments.of("MATCH (a:A) WITH a OPTIONAL MATCH (a)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), null))),//
        // an OPTIONAL MATCH is a segment of its own, and so are the MATCH clauses on each side of it
        Arguments.of("MATCH (a:A) MATCH (a)-[:R]->(b) OPTIONAL MATCH (b)-[:R]->(c) OPTIONAL MATCH (c)-[:S]->(d) MATCH (a)-[:S]->(e) MATCH (e) RETURN e",
            List.of(segment(0, 1, 2, Set.of(), null), segment(2, 2, 1, Set.of("b"), null), segment(3, 3, 1, Set.of("c"), null),
                segment(4, 5, 2, Set.of("a"), null))),//
        Arguments.of("OPTIONAL MATCH (a:A) RETURN a", List.of(segment(0, 0, 1, Set.of(), null))),//
        // a path read by the WHERE of its clause, or by the pattern of a later one, ends the run before the next clause that has to wait
        Arguments.of("MATCH p = (a:A)-[:R]->(b) WHERE length(p) = 1 MATCH (b)-[:S]->(c) MATCH (c)-[:S]->(d) RETURN d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(1, 2, 2, Set.of("b"), null))),//
        Arguments.of("MATCH p = (a:A)-[:R]->(b) MATCH (b)-[:S]->(c) MATCH (d:B {x: length(p)}) RETURN d",
            List.of(segment(0, 1, 2, Set.of(), null), segment(2, 2, 1, Set.of(), null))),//
        Arguments.of("MATCH p = (a:A)-[:R]->(b) MATCH (b)-[:S]->(c) WHERE length(p) = 1 MATCH (c)-[:S]->(d) RETURN d",
            List.of(segment(0, 1, 2, Set.of(), null), segment(2, 2, 1, Set.of("c"), null))),//
        Arguments.of("MATCH ACYCLIC (a:A)-[:R]->(b)-[:R]->(c) MATCH (c)-[:S]->(d) RETURN d",
            List.of(segment(0, 0, 1, Set.of(), null), segment(1, 1, 1, Set.of("c"), null))),//
        // a path only a later clause of another kind reads does not, nor does one its only hop binds
        Arguments.of("MATCH p = (a:A)-[:R]->(b) MATCH (b)-[:S]->(c) RETURN p", List.of(segment(0, 1, 2, Set.of(), null))),//
        Arguments.of("MATCH p = (a:A)-[:R*1..2]->(b) WHERE length(p) = 1 MATCH (b)-[:S]->(c) RETURN p",
            List.of(segment(0, 1, 2, Set.of(), null))),//
        // a CALL that only reads: the names it leaves on the row are known
        Arguments.of("CALL { MATCH (a:A) RETURN a } MATCH (a)-[:R]->(b) RETURN b", List.of(segment(1, 1, 1, Set.of("a"), null))),//
        Arguments.of("CALL { MATCH (a:A)-[:R]->(b) RETURN * } MATCH (a)-[:R]->(b) RETURN b", List.of(segment(1, 1, 1, Set.of("a", "b"), null))),//
        Arguments.of("CALL { MATCH (a:A)-[:R]->(b) RETURN b UNION MATCH (b:B) RETURN b } MATCH (a)-[:R]->(b) RETURN b",
            List.of(segment(1, 1, 1, Set.of("b"), null))),//
        Arguments.of("MATCH (a:A) CALL path.subgraphNodes(a, {}) YIELD node AS b MATCH (a)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a", "b"), null))),//
        Arguments.of("MATCH (a:A) CALL path.subgraphNodes(a, {}) YIELD * MATCH (a)-[:R]->(node) RETURN node",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a", "node"), null))),//
        Arguments.of("MATCH (a:A) CALL (a) { RETURN 1 AS x } IN TRANSACTIONS ON ERROR CONTINUE REPORT STATUS AS b MATCH (a)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a", "b"), null))),//
        // of a function they are not, whatever comes after it
        Arguments.of("MATCH (a:A) CALL abs(1) YIELD * MATCH (a)-[:R]->(b) RETURN b",
            List.of(segment(0, 0, 1, Set.of(), null), segment(2, 2, 1, Set.of("a"), LegacyRoute.UNKNOWN_COLUMNS_OF_A_CALL))),//
        Arguments.of("CALL { CALL abs(1) YIELD * RETURN * } WITH 1 AS one MATCH (a:A) RETURN a",
            List.of(segment(2, 2, 1, Set.of(), LegacyRoute.UNKNOWN_COLUMNS_OF_A_CALL))));
  }

  @ParameterizedTest
  @MethodSource("segments")
  void segmentsOfAStatement(final String query, final List<Expected> expected) {
    final CypherStatement statement = parse(query);
    final List<MatchSegment> segments = MatchSegment.of(statement);
    final CypherExecutionPlanner planner = planner(statement, query);

    assertThat(segments).as(query).hasSize(expected.size());
    for (int i = 0; i < segments.size(); i++) {
      final MatchSegment segment = segments.get(i);
      final Expected wanted = expected.get(i);
      assertThat(segment.firstClause()).as(query + " first clause of segment " + i).isEqualTo(wanted.first());
      assertThat(segment.lastClause()).as(query + " last clause of segment " + i).isEqualTo(wanted.last());
      assertThat(segment.matches()).as(query + " MATCH clauses of segment " + i).hasSize(wanted.matches());
      assertThat(segment.boundNodes()).as(query + " bound nodes of segment " + i).containsExactlyInAnyOrderElementsOf(wanted.boundNodes());
      assertThat(planner.segmentRoute(segment)).as(query + " route of segment " + i).isEqualTo(wanted.route());
    }
  }

  /** The body of a subquery starts from a row of the enclosing statement, whose names its first MATCH finds bound (#15593). */
  @Test
  void aBodyStartsFromTheNamesOfItsSeed() {
    final CypherStatement body = parse("MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:S]->(a) RETURN a");

    final List<MatchSegment> global = MatchSegment.ofBody(body, Set.of("a", "x"), true);
    assertThat(global).hasSize(2).allMatch(MatchSegment::readsInputRows);
    assertThat(global.get(0).boundNodes()).containsExactly("a");
    assertThat(global.get(0).boundNames()).containsExactlyInAnyOrder("a", "x");
    // A WITH that does not list a global name leaves it readable, one after an importing WITH drops it
    assertThat(global.get(1).boundNames()).containsExactlyInAnyOrder("a", "x", "b");
    assertThat(global.get(1).boundNodes()).containsExactlyInAnyOrder("a", "b");
    assertThat(MatchSegment.ofBody(body, Set.of("a", "x"), false).get(1).boundNodes()).containsExactly("b");

    // With no name to read either, its rows still come from the seed row
    assertThat(MatchSegment.ofBody(parse("MATCH (a:A) RETURN a"), Set.of(), false).getFirst().readsInputRows()).isTrue();
    assertThat(MatchSegment.of(parse("MATCH (a:A) RETURN a")).getFirst().readsInputRows()).isFalse();
  }

  /** The route of the first segment of a statement that writes (#15799). */
  static Stream<Arguments> routesOfAWrite() {
    return Stream.of(//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) SET n.x = k", null),//
        Arguments.of("MATCH (a:A) WITH a SET a.x = 1", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) CREATE (n)-[:R]->(:B)", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) CALL (n) { MATCH (n)-[:R]->(b) RETURN count(b) AS c } SET n.x = c", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) CALL merge.node(['B'], {id: k}) YIELD node RETURN node", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) FOREACH (x IN [n] | DELETE x)", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) CALL (n) { SET n.x = 1 } RETURN k", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) SET n.x = my.own(k)", LegacyRoute.FUNCTION_THAT_MAY_WRITE),//
        // a DELETE waits for the rows after it, behind a WITH or not (#15817)
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n AS m, k DETACH DELETE m", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n, k UNWIND [1] AS x DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n LOAD CSV FROM 'f' AS x DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (a:A {id: k})-[r:R]->(b) WITH r DELETE r", null),//
        Arguments.of("UNWIND [1] AS k MATCH (a:A {id: k})-[r:R]->(b) WITH r, k MATCH (m:B {id: k}) DELETE r", null),//
        Arguments.of("MATCH (a:A) WITH a MATCH (b:B {id: a.id}) WITH a, b DELETE b", null),//
        Arguments.of("MATCH (a:A)-[r:R]->(b)-[:R]->(c) WITH r DELETE r", null),//
        Arguments.of("MATCH (n:A) WITH n DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n, k MATCH (m:B {id: k}) DELETE m", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n, count(*) AS c DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) WITH n ORDER BY n.id DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k})-[:R]->(b) WITH n DETACH DELETE n", null),//
        Arguments.of("UNWIND [1] AS k MATCH (n:A {id: k}) MERGE (:B {id: k}) MERGE (:C {id: k})", null),//
        // what keeps a segment of a statement that only reads on the steps keeps these too
        Arguments.of("UNWIND [1] AS k MATCH (n:A) WHERE n.id > k SET n.x = k", LegacyRoute.RANGE_FROM_THE_INPUT_ROW),//
        Arguments.of("UNWIND [1] AS k MATCH p = (n:A {id: k})-[:R]->(b) SET n.x = k", null),//
        Arguments.of("UNWIND [1] AS k CALL (k) { CREATE (:B {id: k}) } MATCH (n:A {id: k}) SET n.x = k", null),//
        Arguments.of("UNWIND [1] AS k CALL (k) { CREATE (:B {id: k}) } IN TRANSACTIONS MATCH (n:A {id: k}) RETURN n", LegacyRoute.MATCH_AFTER_COMMITTED_BATCHES),//
        Arguments.of("UNWIND [1] AS k CALL (k) { CALL (k) { CREATE (:B {id: k}) } IN TRANSACTIONS } MATCH (n:A {id: k}) RETURN n", LegacyRoute.MATCH_AFTER_COMMITTED_BATCHES),//
        Arguments.of("UNWIND [1] AS k CALL (k) { MATCH (b:B) RETURN b } IN TRANSACTIONS MATCH (n:A {id: k}) RETURN n", null),//
        Arguments.of("UNWIND [1] AS k CALL merge.node(['B'], {id: k}) YIELD node MATCH (n:A {id: k}) RETURN n", null),//
        Arguments.of("UNWIND [1] AS k FOREACH (x IN [k] | CREATE (:B {id: x})) WITH k MATCH (n:A {id: k}) RETURN n", null));
  }

  @ParameterizedTest
  @MethodSource("routesOfAWrite")
  void segmentsOfAStatementThatWrites(final String query, final LegacyRoute route) {
    final CypherStatement statement = parse(query);
    assertThat(planner(statement, query).segmentRoute(MatchSegment.of(statement).getFirst())).as(query).isEqualTo(route);
  }

  /** The write is done for every row where the segment may read what it wrote (#15593). */
  @ParameterizedTest
  @ValueSource(strings = { "CREATE (:B {id: a.id})", "MERGE (:B {id: a.id})", "SET a.x = 1", "REMOVE a.x", "DELETE a", "DETACH DELETE a" })
  void aSegmentAfterAWriteIsPlanned(final String write) {
    final String query = "UNWIND [1] AS k MATCH (a:A {id: k}) " + write + " WITH k MATCH (b:B {id: k}) RETURN b";
    final CypherStatement statement = parse(query);
    assertThat(MatchSegment.of(statement).stream().map(planner(statement, query)::segmentRoute).toList()).as(query)
        .containsExactly(null, null);
  }

  @Test
  void theInputRowHoldsWhatTheClausesBeforeBind() {
    assertThat(segment("UNWIND [1, 1] AS x MATCH (a:A) WITH x, a MATCH (a)-[:R]->(b) RETURN x, b", 1).boundNames())
        .containsExactlyInAnyOrder("x", "a");
    assertThat(segment("MATCH (a:A) WITH a AS x MATCH (x)-[:R]->(b) RETURN b", 1).boundNames()).containsExactly("x");
    assertThat(segment("MATCH (a:A)-[:R]->(b:B) WITH a MATCH (a)-[:S]->(b) RETURN b", 1).boundNames()).containsExactly("a");
    assertThat(segment("MATCH (a:A)-[r:R]->(b) WITH *, 1 AS k MATCH (b)-[:S]->(c) RETURN c", 1).boundNames())
        .containsExactlyInAnyOrder("a", "r", "b", "k");
    assertThat(segment("MATCH (a:A) RETURN a", 0).boundNames()).isEmpty();
    assertThat(segment("MATCH (a:A) CREATE p = (a)-[r:R]->(b:B) MATCH (c) RETURN c", 1).boundNames())
        .containsExactlyInAnyOrder("a", "p", "r", "b");
    assertThat(segment("MATCH (a:A) MERGE p = (a)-[r:R]->(b:B) MATCH (c) RETURN c", 1).boundNames())
        .containsExactlyInAnyOrder("a", "p", "r", "b");
  }

  @Test
  void readLaterIsWhatTheClausesAfterRead() {
    assertThat(segment("MATCH (a:A) WITH a MATCH (a)-[r:R]->(b) RETURN b", 1).readLater()).containsExactly("b");
    assertThat(segment("MATCH (a:A) WITH a, 200 AS x MATCH (a)-[r:R]->(b) WITH x, r WITH x, r RETURN x, r.w", 1).readLater())
        .containsExactlyInAnyOrder("x", "r");
    assertThat(segment("MATCH (a:A) WITH a MATCH (a)-[r:R]->(b) WITH b ORDER BY b.id LIMIT 3 RETURN 1", 1).readLater())
        .containsExactly("b");
    assertThat(segment("MATCH (a:A)-[r:R]->(b) WITH a MATCH (a)-[:S]->(c) RETURN c", 0).readLater()).contains("a")
        .doesNotContain("r");
  }

  @Test
  void aNameReadOnlyByALaterOrderByOrWhereIsReadLater() {
    assertThat(segment("MATCH (a:A) WITH a MATCH (a)-[r:R]->(b) WITH a ORDER BY b.id RETURN a", 1).readLater()).contains("b");
    assertThat(segment("MATCH (a:A) WITH a MATCH (a)-[r:R]->(b) UNWIND [1] AS k MATCH (c:C) WHERE c.id = b.id RETURN c", 1).readLater())
        .contains("b");
    assertThat(segment("MATCH (a:A) WITH a MATCH (a)-[r:R]->(b) RETURN a ORDER BY b.id", 1).readLater()).contains("b");
  }

  @Test
  void aSegmentAfterAnotherClauseStartsFromItsRows() {
    final String query = "MATCH (a:A) WITH a MATCH (a)-[:R]->(b:B) RETURN b";
    final CypherStatement statement = parse(query);
    final PhysicalPlan plan = CypherOptimizer.forSegment((DatabaseInternal) database, statement, MatchSegment.of(statement).get(1),
        Map.of()).optimize();
    final String explain = plan.explain();
    assertThat(explain).contains("InputRows(a)").doesNotContain("NodeByLabelScan").doesNotContain("AllNodesScan");
  }

  @Test
  void returnStarReadsEverything() {
    assertThat(segment("MATCH (a:A) WITH a, 1 AS k MATCH (a)-[r:R]->(b) RETURN *", 1).readLater())
        .containsExactlyInAnyOrder("a", "k", "r", "b");
  }

  @Test
  void aClauseWhoseReadsAreUnknownReadsEverything() {
    assertThat(segment("MATCH (a:A) WITH a, 1 AS k MATCH (a)-[r:R]->(b) CALL (*) { RETURN 1 AS one } RETURN b, one", 1).readLater())
        .containsExactlyInAnyOrder("a", "k", "r", "b");
  }

  /** A function the WHERE of a SEARCH calls may write, as one of any other WHERE. */
  @Test
  void aFunctionInTheWhereOfASearchMayWrite() {
    final String search = "MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR [0.0, 1.0] WHERE %s LIMIT 3) RETURN d";
    assertThat(parse(search.formatted("lib.unknown(d.i) = 1")).hasUnconfirmedFunctionCall()).isTrue();
    assertThat(parse(search.formatted("abs(d.i) = 1")).hasUnconfirmedFunctionCall()).isFalse();
  }

  @Test
  void aCallReadsItsArgumentsAndABodyWhatItImports() {
    final String match = "MATCH (a:A) WITH a, 1 AS k MATCH (a)-[r:R]->(b) ";
    assertThat(segment(match + "CALL db.labels() YIELD label WHERE label <> k RETURN label", 1).readLater()).containsExactly("k");
    assertThat(segment(match + "CALL algo.bfs(a, 'R', 'OUT', k) YIELD node RETURN node", 1).readLater()).containsExactlyInAnyOrder("a", "k");
    assertThat(segment(match + "CALL (r) { RETURN r.w AS w } RETURN w, b", 1).readLater()).containsExactlyInAnyOrder("r", "b");
    assertThat(segment(match + "CALL { WITH r RETURN r.w AS w } RETURN w", 1).readLater()).containsExactly("r");
  }

  @Test
  void aMovedSegmentIsPlannedOnItsOwn() {
    final String query = "MATCH (a:A) WITH a MATCH (a)-[:R]->(b:B) RETURN b";
    final CypherStatement statement = parse(query);
    final List<MatchSegment> segments = MatchSegment.of(statement);

    final PhysicalPlan first = CypherOptimizer.forSegment((DatabaseInternal) database, statement, segments.get(0), Map.of()).optimize();
    assertThat(first).isNotNull();
    assertThat(first.getLogicalPlan().getPatternNodes().keySet()).containsExactly("a");

    final PhysicalPlan second = CypherOptimizer.forSegment((DatabaseInternal) database, statement, segments.get(1), Map.of()).optimize();
    assertThat(second).isNotNull();
    assertThat(second.getLogicalPlan().getPatternNodes().keySet()).containsExactlyInAnyOrder("a", "b");
    assertThat(second.getLogicalPlan().getRelationships()).hasSize(1);

    final CypherExecutionPlanner planner = planner(statement, query);
    assertThat(planner.optimizeSegment(segments.get(1))).isNotNull();
  }

  @Test
  void aSegmentOnTheStepsHasNoPlan() {
    final String query = "MATCH (a:A) WITH a MATCH (a)-[:R {w: 1}]->(b:B), (c:A)-[:R]->(d:B) RETURN b, d";
    final CypherStatement statement = parse(query);
    final CypherExecutionPlanner planner = planner(statement, query);
    assertThat(planner.segmentRoute(MatchSegment.of(statement).get(1))).isEqualTo(LegacyRoute.DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE);
    // and the statement, refused for the shape of that clause, keeps the steps of its every run
    assertThat(planner.createExecutionPlan(database.getConfiguration()).getPhysicalPlan()).isNull();
  }

  @Test
  void theWhereOfAnotherSegmentIsNotRead() {
    final String query = "MATCH (a:A) WHERE a.id = 3 WITH a MATCH (a)-[:R]->(b:B) WHERE b.x = 1 RETURN b";
    final CypherStatement statement = parse(query);
    final List<MatchSegment> segments = MatchSegment.of(statement);
    assertThat(CypherOptimizer.forSegment((DatabaseInternal) database, statement, segments.get(0), Map.of()).optimize()
        .getLogicalPlan().getWhereFilters()).hasSize(1);
    assertThat(CypherOptimizer.forSegment((DatabaseInternal) database, statement, segments.get(1), Map.of()).optimize()
        .getLogicalPlan().getWhereFilters()).hasSize(1).first().satisfies(where -> assertThat(where.toString()).contains("b"));
  }

  @Test
  void aSegmentThatIsTheWholeStatementPlansAsTheStatement() {
    final String query = "MATCH (a:A)-[:R]->(b:B) WHERE a.id > 3 RETURN b ORDER BY b.id LIMIT 4";
    final CypherStatement statement = parse(query);
    final PhysicalPlan whole = new CypherOptimizer((DatabaseInternal) database, statement, Map.of()).optimize();
    final PhysicalPlan segment = CypherOptimizer.forSegment((DatabaseInternal) database, statement, MatchSegment.of(statement).getFirst(),
        Map.of()).optimize();
    assertThat(segment.explain()).isEqualTo(whole.explain());
  }

  @Test
  void theSortOfTheNextClauseIsNotTakenFromTheIndex() {
    // the statement that ends after the WITH has its sort answered by the index, so the rewrite is one that would apply
    final String control = "MATCH (a:A) WHERE a.id > 0 WITH a ORDER BY a.id LIMIT 2 RETURN a";
    assertThat(new CypherOptimizer((DatabaseInternal) database, parse(control), Map.of()).optimize().isFirstWithIndexOrdered()).isTrue();

    final String query = "MATCH (a:A) WHERE a.id > 0 WITH a ORDER BY a.id LIMIT 2 MATCH (a)-[:R]->(b) RETURN b";
    final CypherStatement statement = parse(query);
    final PhysicalPlan plan = CypherOptimizer.forSegment((DatabaseInternal) database, statement, MatchSegment.of(statement).getFirst(),
        Map.of()).optimize();
    assertThat(plan.isFirstWithIndexOrdered()).isFalse();
    assertThat(plan.isIndexOrdered()).isFalse();
  }

  @Test
  void segmentPlansHangFromOnePlan() {
    final String query = "MATCH (a:A) WITH a MATCH (a)-[:R]->(b:B) RETURN b";
    final CypherStatement statement = parse(query);
    final List<MatchSegment> segments = MatchSegment.of(statement);
    final PhysicalPlan first = CypherOptimizer.forSegment((DatabaseInternal) database, statement, segments.get(0), Map.of()).optimize();
    final PhysicalPlan second = CypherOptimizer.forSegment((DatabaseInternal) database, statement, segments.get(1), Map.of()).optimize();

    final PhysicalPlan plan = PhysicalPlan.ofSegments(Map.of(0, first, 2, second));
    assertThat(plan.getRootOperator()).isNull();
    assertThat(plan.getSegment(0)).isSameAs(first);
    assertThat(plan.getSegment(2)).isSameAs(second);
    assertThat(plan.getSegment(1)).isNull();
    assertThat(plan.readsAnUnavailableView()).isFalse();
    assertThat(plan.explain()).contains("Segment at clause 0").contains("Segment at clause 2");
    assertThat(plan.toString()).isNotEmpty();

    final PhysicalPlan single = new CypherOptimizer((DatabaseInternal) database, parse("MATCH (a:A) RETURN a"), Map.of()).optimize();
    assertThat(single.getSegment(0)).isNull();
  }

  private MatchSegment segment(final String query, final int index) {
    return MatchSegment.of(parse(query)).get(index);
  }

  private static CypherStatement parse(final String query) {
    return new Cypher25AntlrParser().parse(query);
  }

  private CypherExecutionPlanner planner(final CypherStatement statement, final String query) {
    return new CypherExecutionPlanner((DatabaseInternal) database, statement, Map.of(),
        new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance())), query);
  }
}
