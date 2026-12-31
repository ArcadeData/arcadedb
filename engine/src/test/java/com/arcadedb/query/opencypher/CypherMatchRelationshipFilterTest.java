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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A property map or a {@code WHERE} on a relationship of a fixed length, {@code -[r:R {w: 1}]->} and
 * {@code -[r:R WHERE r.w < 5]->} (#15593): the hop of the optimizer tests each relationship, as the steps do. Each pin is a query
 * and its rows as they were before the shape moved to the optimizer, in any order: the values of a row are joined by a dash, the
 * rows by a bar.
 * <p>
 * The fixture, {@code A} 1 to 4 and {@code B} 5:
 * <pre>
 * R:   1-&gt;2 (w 1, t x, f 1.5, day 2024-01-02, l [1, 2]), 1-&gt;2 (w 2), 1-&gt;3 (w 1), 2-&gt;3 (w 2, t x), 2-&gt;4 (no w), 3-&gt;1 (w 3),
 *      4-&gt;4 (w 4), 2-&gt;5 (w 1)
 * Sub: 3-&gt;2 (w 1), a sub-type of R
 * S:   1-&gt;3 (w 1, t y), 2-&gt;3 (w 1), 3-&gt;4 (w 2), 4-&gt;1 (no w), with an index on w
 * L:   1-&gt;2 (no record), 1-&gt;2 (w 1)
 * O:   1-&gt;2 (w 7), 2-&gt;3 (w 8), not stored on the vertex they reach
 * </pre>
 */
class CypherMatchRelationshipFilterTest extends TestHelper {
  private static final Map<String, Object> PARAMETERS = Map.of("w", 1, "ws", List.of(1, 3));

  /** One hop, from either end, with a map, a WHERE or both. */
  private static final String[] ONE_HOP = {
      "MATCH (a:A)-[r:R {w: 1}]->(b:A) RETURN a.id, r.w, b.id => 1-1-2|1-1-3|3-1-2",
      "MATCH (a:A)-[:R {w: 1}]->(b) RETURN a.id, b.id => 1-2|1-3|2-5|3-2",
      "MATCH (a:A)<-[r:R {w: 2}]-(b) RETURN a.id, b.id => 2-1|3-2",
      "MATCH (a:A)-[r:R WHERE r.w < 3]->(b) RETURN a.id, r.w, b.id => 1-1-2|1-1-3|1-2-2|2-1-5|2-2-3|3-1-2",
      "MATCH (a:A)-[r:R {w: 1} WHERE r.t = 'x']->(b) RETURN a.id, r.w, b.id => 1-1-2",
      "MATCH (a:A)-[r:R WHERE r.w IS NULL]->(b) RETURN a.id, b.id => 2-4",
      "MATCH (a:A {id: 1})-[r:R {w: 2}]->(b) RETURN r.w, b.id => 2-2",
      "MATCH (a:A)-[r:R {w: 1}]->(b:A {id: 3}) RETURN a.id, b.id => 1-3",
      "MATCH (a:A)-[r:R WHERE r.w > a.id]->(b) RETURN a.id, r.w, b.id => 1-2-2",
      "MATCH (a:A)-[r:R {w: a.id}]->(b) RETURN a.id, r.w, b.id => 1-1-2|1-1-3|2-2-3|3-3-1|4-4-4",
      "MATCH (a:A)-[r:R WHERE EXISTS { (a)-[:S]->(:A {id: 4}) }]->(b) RETURN a.id, r.w, b.id => 3-1-2|3-3-1",
      "MATCH (a:A)-[r:R {w: 1}]->(b:B) RETURN a.id, b.id => 2-5" };

  /** Several hops of one pattern or clause, where a relationship may not be used twice. */
  private static final String[] SEVERAL_HOPS = {
      "MATCH (a:A)-[r:R {w: 1}]->(b)-[s:R {w: 2}]->(c) RETURN a.id, b.id, c.id => 1-2-3|3-2-3",
      "MATCH (a:A)-[:R {w: 1}]->(b)-[:R]->(c) RETURN a.id, b.id, c.id => 1-2-3|1-2-4|1-2-5|1-3-1|1-3-2|3-2-3|3-2-4|3-2-5",
      "MATCH (a:A)-[:R]->(b)-[:R {w: 3}]->(c) RETURN a.id, b.id, c.id => 1-3-1|2-3-1",
      "MATCH (a:A)-[:R {w: 1}]->(b)-[:R {w: 1}]-(c) RETURN a.id, b.id, c.id => 1-2-3|1-2-5|1-3-2|3-2-1|3-2-5",
      "MATCH (a:A)-[r:R {w: 1}]->(b)-[s:R WHERE s.w = 2]->(c)-[t:R {w: 3}]->(d) RETURN a.id, b.id, c.id, d.id => 1-2-3-1|3-2-3-1",
      "MATCH (a:A)-[:S {w: 1}]->(b)-[:R {w: 3}]->(c)-[:R]->(d)"
          + " RETURN a.id, b.id, c.id, d.id => 1-3-1-2|1-3-1-2|1-3-1-3|2-3-1-2|2-3-1-2|2-3-1-3",
      "MATCH (a:A)-[:R {w: 1}]->(b), (a)-[:R {w: 2}]->(c) RETURN a.id, b.id, c.id => 1-2-2|1-3-2|2-5-3",
      "MATCH (a:A)-[:R {w: 1}]->(b)-[:R*1..2]->(c)"
          + " RETURN a.id, b.id, c.id => 1-2-1|1-2-2|1-2-3|1-2-4|1-2-4|1-2-5|1-3-1|1-3-2|1-3-2|1-3-2|1-3-3|1-3-4|1-3-5|3-2-1|3-2-3|3-2-4|3-2-4|3-2-5",
      "MATCH (a:A)-[:R {w: 1}]->(b) MATCH (b)-[:R {w: 2}]->(c) RETURN a.id, b.id, c.id => 1-2-3|3-2-3" };

  /** A hop between two nodes the plan has bound already, or one of which a unique key names. */
  private static final String[] BOTH_ENDS_BOUND = {
      "MATCH (a:A {id: 1}), (b:A {id: 2}) MATCH (a)-[r:R {w: 2}]->(b) RETURN a.id, r.w, b.id => 1-2-2",
      "MATCH (a:A)-[:R]->(b)-[:R]->(c)-[r:R {w: 3}]->(a) RETURN a.id, b.id, c.id => 1-2-3|1-2-3",
      "MATCH (a:A {id: 1})-[r:R WHERE r.w > 0]->(b:A {id: 2}) RETURN r.w => 1|2",
      "MATCH (a:A)-[r:R {w: 4}]->(a) RETURN a.id => 4",
      "MATCH (a:A)-[r:R {w: 1}]->(b:A) WHERE b.id IN [2, 3] RETURN count(r) => 3",
      "MATCH (a:A {id: 1})-[:R {w: 1}]->(b:A) WHERE b.id IN [2] RETURN count(*) => 1" };

  /** An undirected hop walks both edge lists, and a self-loop counts once. */
  private static final String[] UNDIRECTED = {
      "MATCH (a:A)-[r:R {w: 4}]-(b) RETURN a.id, b.id => 4-4",
      "MATCH (a:A)-[r:R {w: 1}]-(b) RETURN a.id, b.id => 1-2|1-3|2-1|2-3|2-5|3-1|3-2",
      "MATCH (a:A)-[:R WHERE a.id > 0]-(b) RETURN a.id, b.id => 1-2|1-2|1-3|1-3|2-1|2-1|2-3|2-3|2-4|2-5|3-1|3-1|3-2|3-2|4-2|4-4",
      "MATCH (a:A {id: 4}), (b:A {id: 4}) MATCH (a)-[r:R {w: 4}]-(b) RETURN a.id, b.id => 4-4" };

  /** Several types, no type, a type with a parent, relationships without a record and types that store no incoming side. */
  private static final String[] TYPES = {
      "MATCH (a:A)-[r:R|S {w: 1}]->(b) RETURN type(r), a.id, b.id => R-1-2|R-1-3|R-2-5|S-1-3|S-2-3|Sub-3-2",
      "MATCH (a:A)-[r {w: 1}]->(b) RETURN type(r), a.id, b.id => L-1-2|R-1-2|R-1-3|R-2-5|S-1-3|S-2-3|Sub-3-2",
      "MATCH (a:A)-[r:Sub {w: 1}]->(b) RETURN type(r), a.id, b.id => Sub-3-2",
      "MATCH (a:A)-[r:L {w: 1}]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A)-[r:L WHERE r.w IS NULL]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A)-[r:Missing {w: 1}]->(b) RETURN a.id, b.id => ",
      "MATCH (a:A)-[r:O {w: 7}]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A {id: 2})<-[r:O {w: 7}]-(b) RETURN a.id, b.id => 2-1" };

  /** The values a map compares with, and parameters. */
  private static final String[] VALUES = {
      "MATCH (a:A)-[r:R {w: null}]->(b) RETURN a.id, b.id => ",
      "MATCH (a:A)-[r:R {w: 1.0}]->(b) RETURN a.id, b.id => 1-2|1-3|2-5|3-2",
      "MATCH (a:A)-[r:R {w: '1'}]->(b) RETURN a.id, b.id => ",
      "MATCH (a:A)-[r:S {w: '1'}]->(b) RETURN a.id, b.id => 1-3|2-3",
      "MATCH (a:A)-[r:R {t: 'x'}]->(b) RETURN a.id, b.id => 1-2|2-3",
      "MATCH (a:A)-[r:R {f: 1.5}]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A)-[r:R {day: date('2024-01-02')}]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A)-[r:R {l: [1, 2]}]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A)-[r:R {t: toLower('X'), w: 3 - 2}]->(b) RETURN a.id, b.id => 1-2",
      "MATCH (a:A)-[r:R {w: $w}]->(b) RETURN a.id, b.id => 1-2|1-3|2-5|3-2",
      "MATCH (a:A)-[r:R WHERE r.w IN $ws]->(b) RETURN a.id, r.w, b.id => 1-1-2|1-1-3|2-1-5|3-1-2|3-3-1",
      "MATCH (a:A)-[r:R WHERE 1 = 2]->(b) RETURN a.id, b.id => " };

  /** Patterns whose cheapest start is the relationship, and counts that name no node. */
  private static final String[] FROM_THE_RELATIONSHIP = {
      "MATCH (a)-[r:S {w: 1}]->(b) RETURN a.id, b.id => 1-3|2-3",
      "MATCH (a)-[:S {w: 1}]->(b) RETURN a.id, b.id => 1-3|2-3",
      "MATCH (a)-[:S {w: $w}]-(b) RETURN a.id, b.id => 1-3|2-3|3-1|3-2",
      "MATCH (a)-[:S {w: 1}]->(b)-[:S]->(c) RETURN a.id, b.id, c.id => 1-3-4|2-3-4",
      "MATCH (a)-[:S {w: 1}]->(b)<-[:S]-(c) RETURN a.id, b.id, c.id => 1-3-2|2-3-1",
      "MATCH (a)-[:S {w: 1, t: 'y'}]->(b) RETURN a.id, b.id => 1-3",
      "MATCH ()-[r:R {w: 1}]->() RETURN count(r) => 4",
      "MATCH ()-[:R {w: 1}]->() RETURN count(*) => 4",
      "MATCH (a)-[r:R {w: 1}]->(b) RETURN sum(r.w), min(b.id) => 4-2",
      "MATCH (a)-[r:S {w: 1} WHERE r.t = 'y']->(b) RETURN a.id, b.id => 1-3" };

  /** A MATCH after another clause, whose filter may read the input row. */
  private static final String[] INPUT_ROWS = {
      "UNWIND [1, 2, 9] AS k MATCH (a:A)-[r:R {w: k}]->(b) RETURN k, a.id, b.id => 1-1-2|1-1-3|1-2-5|1-3-2|2-1-2|2-2-3",
      "UNWIND [{id: 1, w: 2}, {id: 3, w: 3}, {id: 3, w: 1}] AS row MATCH (a:A {id: row.id})-[r:R {w: row.w}]->(b)"
          + " RETURN a.id, row.w, b.id => 1-2-2|3-1-2|3-3-1",
      "MATCH (a:A) WITH a MATCH (a)-[r:R WHERE r.w > a.id]->(b) RETURN a.id, r.w, b.id => 1-2-2",
      "MATCH (a:A)-[p:S]->() WITH a, p MATCH (a)-[r:R WHERE r.w = p.w]->(b) RETURN a.id, p.w, b.id => 1-1-2|1-1-3|2-1-5",
      "UNWIND [2, 1] AS k MATCH (a:A {id: 1}), (b:A {id: 2}) MATCH (a)-[r:R {w: k}]->(b) RETURN k, r.w => 1-1|2-2",
      "MATCH (a:A) MATCH (b)-[r:R {w: a.id}]->(c) RETURN a.id, b.id, c.id => 1-1-2|1-1-3|1-2-5|1-3-2|2-1-2|2-2-3|3-3-1|4-4-4",
      "MATCH (a:A) WITH a ORDER BY a.id LIMIT 2 MATCH (a)-[:R {w: 1}]->(b)-[:R {w: 2}]->(c) RETURN a.id, b.id, c.id => 1-2-3" };

  /** The body of a subquery. */
  private static final String[] BODIES = {
      "MATCH (a:A) RETURN a.id, COUNT { MATCH (a)-[:R {w: 1}]->(b) RETURN b } AS n => 1-2|2-1|3-1|4-0",
      "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R WHERE r.w > 2]->(b) WHERE b.id > 0 } RETURN a.id => 3|4",
      "MATCH (a:A) CALL (a) { MATCH (a)-[r:R {w: a.id}]->(b) RETURN sum(b.id) AS s } RETURN a.id, s => 1-5|2-3|3-1|4-4",
      "UNWIND [1, 2] AS k RETURN k, COLLECT { MATCH (:A {id: 1})-[r:R {w: k}]->(b) RETURN b.id ORDER BY b.id } AS l => 1-[2, 3]|2-[2]" };

  /** Statements that read only the far ends, which other plans answer without a row for each relationship. */
  private static final String[] DISTINCT_ENDS = {
      "MATCH (a:A)-[:R {w: 1}]->(b) RETURN DISTINCT b.id => 2|3|5",
      "MATCH (a:A)-[:R {w: 1}]->(b) RETURN count(DISTINCT b) => 3",
      "MATCH (a:A)-[:R]->(b)-[:R {w: 3}]->(c) RETURN DISTINCT c.id => 1",
      "MATCH (a:A)-[:R {w: 1}]->(b)-[:R]->(c) RETURN c.id, count(*) => 1-1|2-1|3-2|4-2|5-2",
      "MATCH (a:A {id: 1})-[r:R {w: 1}]->(b) RETURN b.id ORDER BY b.id LIMIT 1 => 2" };

  /** A filter that reads a name another hop or part of the pattern binds. */
  private static final String[] READS_THE_PATTERN = {
      "MATCH (a:A)-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c) RETURN a.id, r.w, s.w, c.id => 1-1-2-3|1-1-3-1|2-2-3-1|3-1-2-3" };

  @Override
  protected void beginTest() {
    fixture(database);
  }

  private static void fixture(final Database database) {
    for (final String statement : new String[] { "VERTEX TYPE A", "PROPERTY A.id INTEGER", "INDEX ON A (id) UNIQUE", "VERTEX TYPE B",
        "EDGE TYPE R", "EDGE TYPE Sub EXTENDS R", "EDGE TYPE S", "PROPERTY S.w INTEGER", "INDEX ON S (w) NOTUNIQUE", "EDGE TYPE L",
        "EDGE TYPE O UNIDIRECTIONAL" })
      database.command("sql", "CREATE " + statement);
    database.transaction(() -> {
      final MutableVertex[] a = new MutableVertex[5];
      for (int i = 1; i <= 4; i++)
        a[i] = database.newVertex("A").set("id", i).save();
      final MutableVertex b5 = database.newVertex("B").set("id", 5).save();
      a[1].newEdge("R", a[2]).set("w", 1).set("t", "x").set("f", 1.5).set("day", LocalDate.of(2024, 1, 2)).set("l", List.of(1, 2)).save();
      a[1].newEdge("R", a[2]).set("w", 2).save();
      a[1].newEdge("R", a[3]).set("w", 1).save();
      a[2].newEdge("R", a[3]).set("w", 2).set("t", "x").save();
      a[2].newEdge("R", a[4]).save();
      a[3].newEdge("R", a[1]).set("w", 3).save();
      a[4].newEdge("R", a[4]).set("w", 4).save();
      a[2].newEdge("R", b5).set("w", 1).save();
      a[3].newEdge("Sub", a[2]).set("w", 1).save();
      a[1].newEdge("S", a[3]).set("w", 1).set("t", "y").save();
      a[2].newEdge("S", a[3]).set("w", 1).save();
      a[3].newEdge("S", a[4]).set("w", 2).save();
      a[4].newEdge("S", a[1]).save();
      a[1].newLightEdge("L", a[2]);
      a[1].newEdge("L", a[2]).set("w", 1).save();
      a[1].newEdge("O", a[2]).set("w", 7).save();
      a[2].newEdge("O", a[3]).set("w", 8).save();
    });
  }

  static Stream<String> pins() {
    return Stream.of(ONE_HOP, SEVERAL_HOPS, BOTH_ENDS_BOUND, UNDIRECTED, TYPES, VALUES, FROM_THE_RELATIONSHIP, INPUT_ROWS, DISTINCT_ENDS).flatMap(Arrays::stream);
  }

  @ParameterizedTest
  @MethodSource("pins")
  void theOptimizerAnswersTheRowsOfTheSteps(final String pin) {
    assertAnsweredByTheOptimizer(pin);
  }

  /**
   * The same with many more relationships of the types, between vertices no pin reaches: the plans then start from the nodes and walk,
   * where a scan of the few relationships of the fixture was the cheaper start.
   */
  @Test
  void amongManyRelationshipsTheRowsAreTheSame() {
    ballast();
    pins().forEach(this::assertAnsweredByTheOptimizer);
    for (final String pin : BODIES)
      assertPin(pin);
  }

  @Test
  void theBodyOfASubqueryIsPlannedByTheOptimizer() {
    for (final String pin : BODIES) {
      assertThat(CypherMatchInSubqueryBodyTest.bodyRoutes(() -> assertPin(pin))).as(pin).isNotEmpty().containsOnly("OPTIMIZER");
      BothPaths.assertBothPathsAgree(database, query(pin), PARAMETERS);
    }
  }

  /** A graph view holds no property of a relationship, so a hop with a filter reads the edges and the others may read the view. */
  @Test
  void throughAViewTheRowsAreTheSame() {
    ballast();
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, Z) EDGE TYPES (R, Sub, S, L, O) PROPERTIES (id) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(explain("MATCH (a:A)-[:R]->(b) RETURN a.id, b.id")).contains("GAV");
    pins().forEach(this::assertPin);
    for (final String pin : BODIES)
      assertPin(pin);
    for (final String pin : READS_THE_PATTERN)
      assertPin(pin);
    assertThat(explain("MATCH (a:A)-[:R {w: 1}]->(b) RETURN a.id, b.id")).doesNotContain("GAV");
    assertThat(explain("MATCH (a:A {id: 1})-[:S]->(b)-[:R {w: 1}]->(c) RETURN a.id, c.id")).contains("GAVExpandAll").contains("+ ExpandAll");
    // Between two bound nodes too
    final String bound = "MATCH (a:A {id: 1})-[:R$]->(b) MATCH (b)-[:R$]->(a) RETURN count(*) AS n";
    assertThat(explain(bound.replace("$", ""))).contains("GAVExpandInto");
    assertThat(explain(bound.replace("$", " {w: 1}"))).contains("ExpandInto").doesNotContain("GAVExpandInto");
    assertPin(bound.replace("$", " {w: 12345}") + " => 0");
  }

  /** The operator that finds each far end once walks its hops without a look at the relationships: not for a hop with a filter. */
  @Test
  void aHopWithAFilterIsNotReplacedByTheWalkToTheDistinctEnds() {
    final String chain = "MATCH (a:A {id: 1})-[:R$]-()-[:R]-(x) RETURN count(DISTINCT x) AS n";
    assertThat(explain(chain.replace("$", ""))).contains("ExpandToDistinctEnds");
    assertThat(explain(chain.replace("$", " {w: 1}"))).doesNotContain("ExpandToDistinctEnds");
    assertPin(chain.replace("$", " {w: 12345}") + " => 0");
  }

  /**
   * The WHERE of a relationship may read both ends of its hop, whichever of them the plan starts from. The steps read the end they
   * had not reached yet as null, and returned no row.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) RETURN a.id, r.w, b.id => 1-2-2|4-4-4",
      "MATCH (a)-[r:R WHERE r.w = b.id]->(b:A) RETURN a.id, r.w, b.id => 1-2-2|4-4-4",
      "MATCH (a:A)<-[r:R WHERE r.w = b.id]-(b) RETURN a.id, r.w, b.id => 1-3-3|2-1-1|3-1-1|3-2-2|4-4-4",
      "MATCH (a:A)-[r:R WHERE r.w = a.id AND b.id > 2]->(b) RETURN a.id, r.w, b.id => 1-1-3|2-2-3|4-4-4",
      "MATCH (a:A {id: 1})-[r:R WHERE r.w = b.id]->(b:A {id: 2}) RETURN a.id, r.w, b.id => 1-2-2",
      "MATCH (a:A)-[r:R WHERE r.w = b.id]-(b) RETURN a.id, r.w, b.id => 1-2-2|1-3-3|2-1-1|3-1-1|3-2-2|4-4-4" })
  void theWhereReadsBothEndsOfItsHop(final String pin) {
    assertAnsweredByTheOptimizer(pin);
  }

  /** What else the statement holds does not change that, nor does counting the rows instead of returning them. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) RETURN count(*) AS n => 2",
      "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) MATCH (z:A) RETURN count(*) AS n => 8",
      "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) MATCH (z:A) RETURN a.id, count(*) AS n => 1-4|4-4",
      "MATCH (z:A) WITH z MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) RETURN count(*) AS n => 8",
      "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b), (z:A) RETURN count(*) AS n => 8",
      "MATCH p = (a:A)-[r:R WHERE r.w = b.id]->(b) RETURN length(p), b.id => 1-2|1-4",
      "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) OPTIONAL MATCH (b)-[:Missing]->(x) RETURN a.id, x => 1-null|4-null",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:R WHERE r.w = b.id]->(b) RETURN a.id, b.id => 1-2|2-null|3-null|4-4",
      "MATCH (b:A {id: 2}) OPTIONAL MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) RETURN a.id, b.id => 1-2" })
  void theWhereReadsBothEndsOfItsHopInEveryStatement(final String pin) {
    assertPin(pin);
    ballast();
    assertPin(pin);
  }

  /**
   * What a condition keeps of a node is a guess, and reading a relationship type, or every relationship of a key, for a few nodes is
   * slow: a property map does not start the plan from its relationship then, nor where a LIMIT stops the walk.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MATCH (a:A)-[:R]->(b)-[:S {w: 1}]->(c) WHERE a.id < 2 RETURN count(c)                 | false",
      "MATCH (a:A)-[:R]->(b)-[:R {w: 1}]->(c) WHERE a.id < 2 RETURN count(c)                 | false",
      "MATCH (a:A)-[:R {w: 1}]->(c) WHERE a.id < 2 RETURN count(c)                           | false",
      "MATCH (a:A) WHERE a.id < 2 MATCH (a)-[:S {w: 1}]-(b) RETURN count(b)                  | false",
      "MATCH (a)-[:R]->(b)-[:S {w: 1}]->(c) RETURN a.id LIMIT 1                              | false",
      "MATCH (a)-[:R]->(b)-[:S {w: 1}]->(c) RETURN a.id ORDER BY a.id LIMIT 1                | true",
      "MATCH (a)-[:R]->(b)-[:S {w: 1}]->(c) RETURN count(a) LIMIT 1                          | true",
      "MATCH (a)-[:R]->(b)-[:S {w: 1}]->(c) RETURN count(c)                                  | true",
      "MATCH (a:A)-[:S {w: 1}]->(c) WHERE a.id < 2 RETURN count(c)                           | true",
      "MATCH (a:A)-[:R]->(b)-[:U {k: 1}]->(c) WHERE a.id < 100 RETURN count(c)               | true" })
  void aPropertyMapStartsThePlanOnlyWhereNothingNarrowsTheNodes(final String query, final boolean fromTheRelationship) {
    for (final String statement : new String[] { "EDGE TYPE U", "PROPERTY U.k INTEGER", "INDEX ON U (k) UNIQUE" })
      database.command("sql", "CREATE " + statement);
    ballast();
    database.transaction(() -> {
      for (int i = 100; i < 600; i++)
        database.newVertex("A").set("id", i).save();
    });
    final String plan = explain(query);
    assertThat(plan.contains("EdgeIndexSeek") || plan.contains("EdgeTypeScan")).as("%s: %s", query, plan).isEqualTo(fromTheRelationship);
    BothPaths.assertBothPathsAgree(database, query, PARAMETERS);
  }

  /** An undirected hop meets a self-loop in both lists of its node. Tested in each, a random filter would keep three in four. */
  @ParameterizedTest
  @ValueSource(strings = { "rand() < 0.5", "rand() < 0.5 AND b.loop" })
  void anUndirectedHopTestsASelfLoopOnce(final String filter) {
    database.transaction(() -> {
      for (int i = 0; i < 4000; i++) {
        final MutableVertex vertex = database.newVertex("B").set("loop", true).save();
        vertex.newEdge("L", vertex).save();
      }
    });
    final String query = "MATCH (a:B)-[r:L WHERE " + filter + "]-(b) RETURN count(*) AS n";
    assertThat(explain(query)).contains("ExpandAll");
    assertThat(Integer.parseInt(rows(query).getFirst())).isBetween(1700, 2300);
  }

  /** A name another hop binds may not be bound yet where the plan tests the filter: the steps keep the shape. */
  @Test
  void aFilterThatReadsAnotherHopKeepsTheSteps() {
    for (final String pin : READS_THE_PATTERN) {
      assertPin(pin);
      assertThat(explain(query(pin))).as(pin).contains("Using Traditional Execution");
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MATCH (a:A)-[r:R {w: 1}]->(b) RETURN a, b, r | ExpandAll",
      "MATCH (a:A {id: 1}), (b:A {id: 2}) MATCH (a)-[r:R {w: 1}]->(b) RETURN r | ExpandInto",
      "MATCH (a:A {id: 1})-[r:R {w: 1}]->(b:A) WHERE b.id IN [2, 3] RETURN count(r) | SeekOrWalkExpand",
      "MATCH (a)-[r:S {w: 1}]->(b) RETURN a, b, r | EdgeIndexSeek",
      "MATCH (a)-[:S {w: 1}]->(b) RETURN a, b | EdgeIndexSeek",
      "MATCH (a:A)-[:S {w: $w}]->(b) RETURN a, b | EdgeIndexSeek",
      "MATCH (a)-[r:R {w: 1}]->(b) RETURN a, b, r | EdgeTypeScan",
      "MATCH ()-[:R {w: 1}]->() RETURN count(*) | EdgeTypeScan" })
  void eachHopOperatorTestsTheFilter(final String query, final String operator) {
    if (operator.startsWith("Edge"))
      assertThat(explain(query)).as(query).contains(operator);
    ballast();
    assertThat(explain(query)).as(query).contains(operator).contains(operator.equals("EdgeIndexSeek") ? "w" : "[filter: {w}]");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[r:R {w: 1}]->(b) SET b.x = a.id RETURN b.id",
      "MATCH (a:A)-[r:R {w: 1}]->(b) SET r.w = 2 RETURN a.id, b.id",
      "MATCH (a:A)-[r:S {w: 1}]->(b) SET r.w = 2 RETURN a.id, b.id",
      "MATCH (a)-[r:S {w: 1}]->(b) CREATE (a)-[:S {w: 1}]->(b) RETURN a.id, b.id",
      "MATCH (a)-[r:R {w: 1}]->(b) CREATE (a)-[:R {w: 1}]->(b) RETURN a.id, b.id",
      "MATCH (a:A)-[r:R WHERE r.w > 1]->(b) DELETE r RETURN a.id, b.id",
      "MATCH (a:A {id: 1}), (b:A {id: 2}) MATCH (a)-[r:R {w: 1}]->(b) DELETE r",
      "MATCH (a:A)-[:R {w: 3}]->(b) DETACH DELETE b",
      "MATCH (a:A)-[:R {w: 1}]->(b) MERGE (a)-[m:M]->(b) ON CREATE SET m.n = 1 ON MATCH SET m.n = 2",
      "UNWIND [1, 2] AS k MATCH (a:A)-[r:R {w: k}]->(b) SET r.w = k + 10 RETURN k, a.id",
      "UNWIND [1, 2] AS k CALL (k) { MATCH (a:A)-[r:R {w: k}]->(b) SET r.w = k + 1 RETURN count(r) AS n } RETURN k, n",
      "MATCH (a:A) SET a.n = COUNT { MATCH (a)-[:R {w: 1}]->(b) RETURN b }" })
  void aStatementThatWritesLeavesTheSameGraph(final String query) {
    BothPaths.assertBothPathsWriteAlike(CypherMatchRelationshipFilterTest::fixture, query, PARAMETERS);
  }

  /**
   * A filter that cannot be evaluated on a relationship the plan reads fails the statement, as in the WHERE clause. Which
   * relationships it reads depends on where it starts.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[r:R WHERE r.w / 0 = 1]->(b) RETURN a.id",
      "MATCH (a:A)-[r:R {w: 1 / 0}]->(b) RETURN a.id",
      "MATCH (a:A)-[r:R WHERE r.w / (r.w - r.w) = 1]->(b)-[:Missing]->(c) RETURN a.id",
      "MATCH (a:A {id: 1}), (b:A {id: 2}) MATCH (a)-[r:R WHERE r.w / 0 = 1]->(b) RETURN a.id" })
  void aFilterThatFailsFailsTheStatement(final String query) {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, PARAMETERS);
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
    assertThatThrownBy(() -> rows(query)).as(query).hasStackTraceContaining("by zero");
  }

  private void ballast() {
    database.command("sql", "CREATE VERTEX TYPE Z");
    database.transaction(() -> {
      final MutableVertex[] z = new MutableVertex[500];
      for (int i = 0; i < z.length; i++)
        z[i] = database.newVertex("Z").save();
      for (int i = 0; i < z.length; i++)
        for (final String type : new String[] { "R", "S", "O" })
          z[i].newEdge(type, z[(i + 1) % z.length]).set("w", 1000 + i).save();
    });
  }

  private void assertAnsweredByTheOptimizer(final String pin) {
    assertPin(pin);
    final String query = query(pin);
    assertThat(explain(query)).as(query).doesNotContain("Using Traditional Execution");
    BothPaths.assertBothPathsAgree(database, query, PARAMETERS);
  }

  private static String query(final String pin) {
    return pin.substring(0, pin.indexOf(" => "));
  }

  private void assertPin(final String pin) {
    final String rows = pin.substring(pin.indexOf(" => ") + 4);
    assertThat(rows(query(pin))).as(pin).containsExactlyInAnyOrder(rows.isEmpty() ? new String[0] : rows.split("\\|"));
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, PARAMETERS)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, PARAMETERS)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<String> values = new ArrayList<>();
        for (final String column : row.getPropertyNames())
          values.add(String.valueOf(row.<Object>getProperty(column)));
        rows.add(String.join("-", values));
      }
    }
    return rows;
  }
}
