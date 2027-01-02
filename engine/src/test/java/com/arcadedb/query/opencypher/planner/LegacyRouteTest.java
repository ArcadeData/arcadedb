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
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which gate branch sends a statement to the legacy MATCH path (#15724). A row goes away with its constant, when the PR that moves
 * its shape to the optimizer deletes it.
 */
class LegacyRouteTest extends TestHelper {

  @BeforeEach
  void schema() {
    database.getSchema().createVertexType("A");
    database.getSchema().createVertexType("B");
    database.getSchema().createEdgeType("R");
    database.getSchema().createEdgeType("KNOWS");
  }

  static Stream<Arguments> routes() {
    return Stream.of(//
        Arguments.of("CREATE (:A)", LegacyRoute.NO_MATCH),//
        Arguments.of("MATCH (a:A)-[:R]->(b:B) MATCH (c:A)-[:R]->(d:B) RETURN a, d", LegacyRoute.DISCONNECTED_MULTI_HOP),//
        Arguments.of("MATCH (a:A)-[r:R]->(b:B), (c:A)-[r:R]->(d:B) RETURN a", null),//
        Arguments.of("MATCH (a:A)-[r:R]->(b:B) MATCH (b)<-[r:R]-(a) RETURN a", null),//
        Arguments.of("MATCH (a:A) OPTIONAL MATCH (a)-->(b) RETURN b", LegacyRoute.MATCH_AFTER_NON_MATCH),//
        Arguments.of("MATCH p = shortestPath((a:A)-[:R*]->(b:B)) RETURN p", LegacyRoute.SHORTEST_PATH),//
        Arguments.of("MATCH p = (a:A)-[:R]->(b) RETURN p", null),//
        Arguments.of("MATCH (a:A)-[r:KNOWS {since: 1}]->(b) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[r:KNOWS WHERE r.since = b.x AND a.x > 1]->(b) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[r:KNOWS]->(b)-[s:KNOWS WHERE s.since > r.since]->(c) RETURN c",
            LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN),//
        // a hop of variable length may be walked from either end: its filter reads its own relationships alone
        Arguments.of("MATCH (a:A)-[r:KNOWS*1..2 WHERE r.since > 1]->(b) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[r:KNOWS*1..2 WHERE r.since > a.x]->(b) RETURN b", LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN),//
        Arguments.of("MATCH p = (a:A), (a)-[r:KNOWS*1..2 WHERE r.since > length(p)]->(b) RETURN b",
            LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN),//
        // a quantified group is planned, unless one of its names names something else too
        Arguments.of("MATCH (a:A)((m)-[r:R]->(n))+(b)((u)-[s:R]->(v))+(c) RETURN c", null),//
        Arguments.of("MATCH (a:A)((m)-[r:R]->(n))+(b)((u)-[r:R]->(v))+(c) RETURN c", LegacyRoute.GROUP_NAME_BOUND_TWICE),//
        Arguments.of("MATCH (a:A)((m)-[r:R]->(n))+(b) MATCH (b)((u)-[s:R]->(n))+(c) RETURN c", LegacyRoute.GROUP_NAME_BOUND_TWICE),//
        // a path joined to a pattern that shares no node with it: the steps look the nodes of that one up by it
        Arguments.of("MATCH p = (a:A)-[:R]->(b), (d:B {x: length(p)}) RETURN d", LegacyRoute.FILTER_JOINS_ON_A_PATH),//
        Arguments.of("MATCH (d:B), p = (a:A)-[:R]->(b) WHERE a.x = 1 AND d.x > length(p) RETURN d", LegacyRoute.FILTER_JOINS_ON_A_PATH),//
        Arguments.of("MATCH p = (a:A), q = (d:B) WHERE length(p) = length(q) RETURN d", LegacyRoute.FILTER_JOINS_ON_A_PATH),//
        Arguments.of("MATCH p = (a:A)-[:R]->(b), (d:B) WHERE length(p) = 1 AND d.x = 3 RETURN d", null),//
        Arguments.of("MATCH p = (a:A)-[:R]->(b), (b)-[:KNOWS]->(d) WHERE d.x = length(p) RETURN d", null),//
        Arguments.of("MATCH (a:A) MATCH (b:B)-[r:KNOWS {since: a.x}]->(a) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[:R]->(c) MATCH (b:B)-[r:KNOWS {since: a.x}]->(c) RETURN b",
            LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN),//
        Arguments.of("MATCH (a:A)-[:R]->(b:$('B')) RETURN b", null),//
        Arguments.of("MATCH (a:A:B) RETURN a", null),//
        Arguments.of("MATCH (:A {x: 1}) RETURN 1", null),//
        Arguments.of("MATCH (a:A) WITH a SET a.x = 1", LegacyRoute.WRITE_AFTER_ROW_SOURCE),//
        Arguments.of("MATCH (a:A) WITH a MATCH (a)-->(b) RETURN b", LegacyRoute.MATCH_AFTER_NON_MATCH),//
        Arguments.of("MATCH (a:A) CALL db.labels() YIELD label RETURN a, label", LegacyRoute.CALL_OR_FOREACH),//
        Arguments.of("MATCH (a:A) MERGE (b:B {x: 1}) MERGE (c:B {x: 2})", LegacyRoute.SEVERAL_MERGES_OR_MERGE_WITH_DELETE),//
        Arguments.of("MATCH (a:A)-[p:R]->(c) WITH p MATCH (b:B)-[r:KNOWS WHERE r.since = p.x]->(c) RETURN b",
            LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN),//
        Arguments.of("MATCH (n) RETURN n", null),//
        Arguments.of("MATCH (a:A)-[:R*1..2]->(b) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[:R]->(b:B) RETURN a, b", null));
  }

  @ParameterizedTest
  @MethodSource("routes")
  void gateNamesTheRoute(final String query, final LegacyRoute expected) {
    final CypherExecutionPlanner planner = new CypherExecutionPlanner((DatabaseInternal) database, new Cypher25AntlrParser().parse(query), Map.of(),
        new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance())), query);
    assertThat(planner.legacyRoute()).as(query).isEqualTo(expected);
  }
}
