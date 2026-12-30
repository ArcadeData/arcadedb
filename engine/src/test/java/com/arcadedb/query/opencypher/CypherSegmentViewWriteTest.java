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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GAVVertex;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * In a statement that writes, a run of {@code MATCH} clauses planned on its own (a segment) reads a Graph Analytical View (#15961).
 * Every statement has to answer the same rows, count the same writes and leave the same graph with a view as without one, and as the
 * legacy steps with a view: a {@code CALL} ahead of the first {@code MATCH} keeps a statement on them.
 * <p>
 * The graph: {@value #NODES} nodes of {@code A}, more than two pull batches, every fifth of the sub-type {@code B}, with {@code id},
 * {@code v = 1000 - id}, {@code x = id} and {@code g = id % 3}; the view holds all but {@code x}. {@code R} joins each node to the next,
 * twice for every tenth, every fourth to the one seven further, and every twenty-fifth to itself. {@code S} joins a node to the one of
 * twice its id, {@code Q} to one of ten nodes of {@code P}. A {@code CREATE} writes every ten rows, so that it writes while the
 * {@code MATCH} before it is read. No statement here depends on the order of its rows, which a view does not keep.
 */
class CypherSegmentViewWriteTest {
  private static final String DB_PATH = "./target/databases/cypher-segment-view-write";
  private static final int    NODES   = 250;
  /** Placeholder of the clauses most statements start with. */
  private static final String M       = "MATCH (a:A) WITH a MATCH (a)-[:R]->(n)";
  /** Placeholder of the clauses that meet the same few nodes again, for input rows of several pull batches. */
  private static final String U       = "UNWIND range(1, 250) AS k MATCH (a:A {id: k % 7})-[:R]->(n)";
  private static final String STEPS   = LegacySteps.FIRST_CLAUSE;

  private enum View {
    NONE, EVERY_TYPE, SOME_TYPES
  }

  private Database database;

  /** What a run answered, or its refusal, the writes it counted, and the graph it left. */
  private record Outcome(List<String> rows, String writes, List<String> stored) {
  }

  @BeforeEach
  void writeInSmallBatches() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(10);
  }

  @AfterEach
  void tearDown() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.reset();
    drop();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // SET, of what the row holds and of what a later row, or a later clause, reads
      "$M SET a.v = 7 SET a.w = n.v",
      "$M SET n.v = n.v + 1 RETURN a.id AS i, a.v AS v, n.v AS w",
      "$M SET a.v = 5, a.x = 6 WITH n RETURN n.id AS i, n.v AS v, n.x AS x",
      "$M SET a.v = 5 WITH n CREATE (:L {v: n.v})",
      "$M SET a = {id: a.id, y: 1} RETURN n.id AS i, n.v AS v, n.y AS y",
      "$M SET a += {v: 3} RETURN n",
      "MATCH (a:A)-[:R]->(n) WITH a, n SET a.v = 7 SET a.w = n.v",
      "$U SET n.v = coalesce(n.v, 0) + 1 RETURN k, a.id AS i, a.v AS v, n.v AS w",
      "$U SET n.v = n.v + k WITH a, n RETURN a.v AS v, n.v AS w",
      "$U WHERE n.v > 995 SET n.v = 0 RETURN a.id AS i, a.v AS v, n.id AS j",
      "UNWIND range(1, 250) AS k MATCH (a:A {id: k})-[:R]->(n) WHERE n.x > 100 SET a.x = 0 RETURN a.id AS i, n.x AS x, n.id AS j",
      "UNWIND range(1, 250) AS k MATCH (a)-[:R]->(n:A {id: 10 + k % 12}) SET n.v = 1000 + n.id WITH a, n RETURN sum(a.v) AS s",
      "UNWIND range(1, 250) AS k MATCH (n:A {id: k}) MATCH (n)<-[:R]-(a) SET a.v = 1 WITH n RETURN n.v AS v",
      // labels
      "$M SET a:L RETURN n.id AS i, labels(n) AS l, n.x AS x",
      "$M SET a:L SET n.w = 1",
      "MATCH (a:B) WITH a MATCH (a)-[:R]->(n) REMOVE a:B RETURN n.id AS i, labels(n) AS l, n.v AS v",
      "$M WITH a, collect(n) AS ns SET a:L RETURN a.id AS i, [m IN ns | m.x] AS xs, [m IN ns | labels(m)] AS ls",
      "$M WITH a, collect(n) AS ns UNWIND ns AS n SET n:L, n.v = n.v + 1 RETURN a.id AS i, a.v AS v, labels(a) AS l",
      // REMOVE
      "$M REMOVE a.v RETURN n.id AS i, n.v AS v",
      "$M REMOVE a.v SET a.w = coalesce(n.v, -1)",
      // CREATE, of the relationship walked and of the label matched too
      "$M CREATE (a)-[:R]->(:L {id: n.id, v: n.v})",
      "$M CREATE (n)-[:R {w: a.v}]->(a) RETURN a.id AS i, n.id AS j, COUNT { (n)-[:R]->() } AS c",
      "$M WITH a, count(n) AS c CREATE (a)-[:R]->(:A {id: 1000 + a.id, v: c}) RETURN count(*) AS c",
      "$U CREATE (:L {v: n.v, k: k})",
      "$U CREATE (a)-[:R {w: k}]->(n)",
      // MERGE
      "$M MERGE (a)-[:X]->(n) RETURN count(*) AS c",
      "$M MERGE (n)-[:R]->(a) RETURN count(*) AS c",
      "$M MERGE (m:A {id: n.id}) ON MATCH SET m.v = 9 RETURN a.id AS i, a.v AS v, n.v AS w",
      "$M MERGE (m:A {id: n.id + 3}) ON CREATE SET m.v = 1 ON MATCH SET m.v = 2 WITH a, n RETURN a.id AS i, a.v AS v, n.v AS w",
      "$U MERGE (m:L {v: n.v}) ON CREATE SET m.c = 1 ON MATCH SET m.c = m.c + 1 RETURN count(m) AS c",
      // DELETE: nodes met again by later rows, and rows that hold a node a later row deletes
      "$M DETACH DELETE n",
      "$M DETACH DELETE a, n RETURN count(*) AS c",
      // DELETE behind a WITH that hands its rows on one at a time (#15960)
      "$M WITH n DETACH DELETE n",
      "$M WITH n AS m, a DETACH DELETE m RETURN count(*) AS c",
      "$U WITH n, k DETACH DELETE n RETURN k",
      "$U WITH n AS m, k DETACH DELETE m RETURN count(*) AS c",
      "$U WITH a, n, k UNWIND [1, 2] AS x DETACH DELETE n RETURN k, x",
      "$U WITH a, n, k WHERE n.v > 995 DETACH DELETE a RETURN k",
      "$M WITH a, count(n) AS c DETACH DELETE a RETURN sum(c) AS s",
      "$M WITH n, collect(a) AS sources DETACH DELETE n RETURN size(sources) AS c",
      "$M WITH a, n ORDER BY a.id, n.id SET a.v = 2 DETACH DELETE n",
      "$M WITH a, n ORDER BY a.id, n.id DETACH DELETE a RETURN n",
      "$M WITH a, n ORDER BY a.id, n.id DETACH DELETE a RETURN COUNT { (n)-[:R]->() } AS c",
      "$M WITH a, n, [n] AS ns ORDER BY a.id, n.id DETACH DELETE a RETURN ns",
      "$M WITH a, collect(n) AS ns DETACH DELETE a RETURN size([m IN ns WHERE EXISTS { (m)-[:R]->() }]) AS c",
      "$U DETACH DELETE n RETURN count(*) AS c",
      // an aggregation over the view, then the write
      "$M WITH a, sum(n.v) AS s SET a.v = s RETURN a.id AS i, a.v AS v",
      "$M WITH a, count(n) AS c SET a.c = c",
      "$M WITH a, sum(n.v) AS s, collect(n) AS ns SET a.v = s RETURN a.id AS i, [m IN ns | m.v] AS vs",
      "$M WITH a, count(DISTINCT n) AS c, max(n.v) AS m SET a.v = c, a.x = m",
      "MATCH (a:A)-[:R]->(n) WITH a, count(n) AS c SET a.c = c RETURN a.id AS i, c",
      // several hops, without a direction, with labels, over several types, onto a node already bound
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b)-[:R]->(c) SET a.v = 1 SET b.w = b.v RETURN count(*) AS c",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b)-[:R]->(c) WITH a, count(c) AS k, sum(c.v) AS s SET a.k = k, a.v = s",
      "MATCH (a:A)-[:R]->(b)-[:R]->(c) WITH b, count(*) AS k SET b.k = k",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b)-[:S]->(c) WITH a, count(c) AS k SET a.v = k RETURN a.id AS i, a.v AS v",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) WITH a, c, count(*) AS k SET c.v = 4 RETURN a.id AS i, a.v AS v, c.v AS w, k",
      "MATCH (a:A) WITH a MATCH (a)-[:R]-(n) SET a.v = 1 RETURN a.id AS i, n.id AS j, n.v AS v",
      "MATCH (a:A) WITH a MATCH (a)-[:R]-(b)-[:R]-(c) WITH a, count(c) AS k SET a.c = k",
      "MATCH (a:A) WITH a MATCH (a)-[:R]-(b)-[:R]-(c) WITH a, c, count(*) AS k CREATE (a)-[:X {k: k}]->(c)",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(n)<-[:R]-(b) SET a.v = 7 RETURN a.id AS i, b.id AS j, b.v AS v",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(n:B) SET n.v = 7 RETURN a.id AS i, a.v AS v, n.id AS j, n.v AS w",
      "MATCH (a:A) WITH a MATCH (a)-->(p) WITH a, count(p) AS c SET a.c = c",
      "MATCH (a:A) WITH a MATCH (a)-[:R|S]->(b) SET a.v = 2 RETURN a.id AS i, b.id AS j, b.v AS v",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b)-[:Q]->(p) SET p.v = 1, b.v = 2 RETURN a.v AS v, b.v AS w, p.v AS z",
      "MATCH (a:A)-[:S]->(n) WITH a, n MATCH (a)-[:R]->(n) SET a.v = 7 RETURN a.id AS i, n.id AS j, n.v AS v",
      // several segments
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) WITH a, b MATCH (b)-[:S]->(c) SET a.v = 7 RETURN a.id AS i, b.v AS v, c.v AS w",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) WITH a, count(b) AS k MATCH (a)-[:S]->(c) SET c.v = 7 RETURN a.id AS i, a.v AS v, k",
      "MATCH (a:A)-[:R]->(b) WITH b, count(a) AS k MATCH (b)-[:R]->(c)-[:R]->(d) SET b.v = k WITH d RETURN d.id AS i, d.v AS v",
      "MATCH (a:A)-[:R]->(b) WITH DISTINCT b MATCH (b)-[:R]->(c) DETACH DELETE c RETURN count(*) AS k",
      "MATCH (a:A)-[:R]->(b) WITH a, b MATCH (b)-[:R]->(c) CREATE (a)-[:R]->(c)",
      // a MATCH after the write, which stays on the steps, behind a segment that reads the view
      "$M SET n.v = 1 WITH a MATCH (a)-[:R]->(m) RETURN a.id AS i, m.v AS v",
      "$M CREATE (a)-[:R]->(:L {id: n.id}) WITH DISTINCT a MATCH (a)-[:R]->(m) RETURN a.id AS i, m.id AS j",
      "$M SET a.v = 3 WITH a, n WHERE EXISTS { (n)-[:R]->(m) WHERE m.v = 3 } RETURN n.id AS i" })
  void aSegmentOverTheViewWritesAsOverTheRecords(final String statement) {
    assertAnswersAsWithoutTheView(statement);
    assertThat(explain(expand(statement))).as("a segment reads the view").contains("Using Cost-Based Query Optimizer").contains("+ GAV");
  }

  /** A row that reads a node another row deleted, and a DELETE of a node that keeps relationships, are refused, and nothing is written. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "$M DETACH DELETE a RETURN n.id AS i | DeletedEntityException",
      "$M WITH a, n DETACH DELETE n RETURN a.id AS i | DeletedEntityException",
      "$M WITH a, n DETACH DELETE a RETURN n.id AS i | DeletedEntityException",
      "$M WITH a, n ORDER BY a.id, n.id DETACH DELETE a RETURN n.x AS x | DeletedEntityException",
      "$M DELETE n | ObjectInUseException" })
  void aSegmentOverTheViewIsRefusedAsOverTheRecords(final String statement, final String refusal) {
    final Outcome records = run(View.NONE, expand(statement));
    assertThat(records.rows()).singleElement().asString().startsWith("refused: " + refusal);
    assertThat(records.stored()).as("nothing is written").isEqualTo(initial());
    assertAnswersAs(records, statement);
    assertThat(explain(expand(statement))).as("a segment reads the view").contains("Using Cost-Based Query Optimizer").contains("+ GAV");
  }

  /** A relationship that is read, or a walk of any length, has no place in a view: that hop walks the records next to the others. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(n) SET r.w = 1000 + r.w RETURN a.id AS i, n.id AS j, r.w AS w",
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(n) WHERE r.w > 20 SET n.v = 1, r.w = 0 RETURN a.id AS i, a.v AS v, r.w AS w",
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(b)-[:R]->(c) SET r.w = 1, c.v = 3 RETURN a.v AS v, b.v AS w, c.v AS z, r.w AS y",
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(b)-[:S]->(c) SET r.w = 1, c.v = 3 RETURN a.v AS v, b.v AS w, c.v AS z, r.w AS y",
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(n) WITH a, sum(r.w) AS s SET a.v = s RETURN a.id AS i, a.v AS v",
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(n) DELETE r RETURN a.id AS i, n.id AS j",
      "MATCH (a:A) WITH a MATCH (a)-[r:R]->(b)-[:S]->(n) DELETE r RETURN a.id AS i, n.id AS j, COUNT { (b)-[:R]->() } AS c",
      "UNWIND range(1, 250) AS k MATCH (a:A {id: k % 7})-[r:R]->(n) DELETE r RETURN count(*) AS c",
      "MATCH (a:A) WITH a MATCH (a)-[:R*1..2]->(n) SET a.v = 7 RETURN DISTINCT a.v AS v, n.id AS i" })
  void aRelationshipReadByTheStatementWalksTheRecords(final String statement) {
    assertAnswersAsWithoutTheView(statement);
  }

  /**
   * The branches of a UNION are planned before the first one runs: one that reads what an earlier one wrote reads the records, whether
   * it writes too or not, and so does one whose nodes a later branch may delete before the rows are answered.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      // a later branch that writes, planned by its segments and whole, and one that only reads
      "MATCH (a:A) WITH a SET a.v = 7 RETURN a.id AS i UNION ALL $M WITH a, n SET a.w = n.v RETURN n.id AS i",
      "MATCH (a:A) CREATE (a)-[:R]->(:L {id: a.id}) RETURN a.id AS i UNION ALL $M WITH a, count(n) AS k SET a.w = k RETURN k AS i",
      "MATCH (a:A)-[r:R]->() DELETE r RETURN 1 AS i UNION ALL $M WITH a, count(n) AS k SET a.w = k RETURN k AS i",
      "MATCH (a:A {id: 5}) DETACH DELETE a RETURN 1 AS i UNION ALL $M WITH a, n SET n.w = 1 RETURN n.id AS i",
      "MATCH (a:A) CREATE (a)-[:R]->(:L {id: a.id}) RETURN a.id AS i UNION ALL MATCH (a:A)-[:R]->(n) SET n.w = 1 RETURN n.id AS i",
      "MATCH (a:A) SET a.v = 7 RETURN a.v AS i UNION ALL MATCH (a:A)-[:R]->(n) RETURN n.v AS i",
      "MATCH (a:A) SET a.v = 7 RETURN a.v AS i UNION ALL $M RETURN n.v AS i",
      "MATCH (a:A) CREATE (a)-[:R]->(:L {id: a.id}) RETURN a.id AS i UNION ALL MATCH (a:A)-[:R]->(b)-[:R]->(n) RETURN count(*) AS i",
      // an earlier branch whose rows hold a node a later one deletes
      "$M WITH a, n SET a.w = 1 RETURN n AS i UNION ALL MATCH (a:A {id: 5}) DETACH DELETE a RETURN 1 AS i" })
  void aBranchNextToOneThatWritesReadsTheRecords(final String statement) {
    assertAnswersAsWithoutTheView(statement);
    assertThat(explain(expand(statement))).doesNotContain("+ GAV");
  }

  /** A row of an earlier branch answers its nodes as that branch read them, not as a later branch left them. */
  @Test
  void aRowOfAnEarlierBranchIsAnsweredAsItWasRead() {
    final String statement = expand("$M RETURN n AS i UNION ALL MATCH (a:A {id: 5}) SET a.x = -1 RETURN 1 AS i");
    final Outcome records = run(View.NONE, statement);
    assertThat(records.rows()).contains("{i=B{g=2, id=5, v=995, x=5}}");
    assertThat(run(View.EVERY_TYPE, statement)).isEqualTo(records);
    assertThat(explain(statement)).doesNotContain("+ GAV");
  }

  /**
   * The same on the steps, which look the view up when they run (#15997): one hop, a walk of any length, a nested plan, a UNION that
   * is the body of a CALL, and the one-hop scan of an aggregation, which replaces a plan of the optimizer that walks the records.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "$C MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL $W RETURN 1 AS i",
      "$C MATCH (a:A)-[:R]->(n) RETURN n AS i UNION $W RETURN 1 AS i",
      "$C MATCH (a:A)-[:R]->(n) RETURN collect(n) AS i UNION ALL $W RETURN 1 AS i",
      "$C MATCH (a:A)-[:R]->(b)-[:R]->(n) RETURN b AS j, n AS i UNION ALL $W RETURN 1 AS j, 1 AS i",
      "$C MATCH (a:A)-[:R]-(n) RETURN n AS i UNION ALL $W RETURN 1 AS i",
      "$C MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(n) RETURN n AS i UNION ALL $W RETURN 1 AS i",
      "$C MATCH (a:A)-[:R]->(n) WHERE n.v > 0 RETURN n AS i UNION ALL MATCH (a:A {id: 5}) DETACH DELETE a RETURN 1 AS i",
      "$C MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL MATCH (p:P) RETURN p AS i UNION ALL $W RETURN 1 AS i",
      "$C MATCH (a:A)-[:R]->(n) CREATE (:L {id: n.id}) RETURN n AS i UNION ALL $W RETURN 1 AS i",
      "CALL { MATCH (a:A {id: 4})-[:R*1..3]->(n) RETURN DISTINCT n } RETURN n AS i UNION ALL $W RETURN 1 AS i",
      "CALL { MATCH (a:A {id: 4})-[:R*1..3]->(n) RETURN DISTINCT n } RETURN n AS i UNION ALL MATCH (a:A {id: 5}) DETACH DELETE a RETURN 1 AS i",
      "MATCH (a:A {id: 4})-[:R*1..3]->(n) RETURN DISTINCT n AS i UNION ALL $W RETURN 1 AS i",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(n) RETURN n } RETURN n AS i UNION ALL $W RETURN 1 AS i",
      "MATCH (a:A) RETURN COLLECT { MATCH (a)-[:R]->(n) RETURN n } AS i UNION ALL $W RETURN 1 AS i",
      "CALL { MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL $W RETURN 1 AS i } RETURN i",
      "CALL { MATCH (a:A {id: 4})-[:R*1..3]->(n) RETURN DISTINCT n AS i UNION ALL $W RETURN 1 AS i } RETURN i",
      "{ $C MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL MATCH (p:P) RETURN p AS i } UNION $W RETURN 1 AS i",
      "UNWIND [1] AS k CALL (k) { MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL $W RETURN k AS i } RETURN i",
      "MATCH (a:A)-[:R]->(n) RETURN n AS i, count(*) AS c UNION ALL $W RETURN 1 AS i, 1 AS c",
      "MATCH (a:A)-[:R]->(n) RETURN collect(n) AS i UNION ALL $W RETURN 1 AS i" })
  void aRowOfAnEarlierBranchOnTheStepsIsAnsweredAsItWasRead(final String text) {
    final String statement = text.replace("$C ", STEPS).replace("$W", "MATCH (a:A {id: 5}) SET a.x = -1, a.v = -1");
    final Outcome records = run(View.NONE, statement);
    assertThat(records.rows()).as("the node as the branch read it").anyMatch(row -> row.contains("B{g=2, id=5, v=995, x=5}"));
    assertThat(run(View.EVERY_TYPE, statement)).isEqualTo(records);
  }

  /** On the steps too, a view serves a UNION that only reads, and the only branch that writes. */
  @ParameterizedTest
  @ValueSource(strings = {
      "$C MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL $C MATCH (a:A)<-[:R]-(n) RETURN n AS i",
      "CALL { MATCH (a:A {id: 4})-[:R*1..3]->(n) RETURN DISTINCT n } RETURN n AS i UNION ALL $C MATCH (a:A)-[:R]->(n) RETURN n AS i",
      "CALL { MATCH (a:A)-[:R]->(n) RETURN n AS i UNION ALL MATCH (a:A)<-[:R]-(n) RETURN n AS i } RETURN i",
      "$C MATCH (a:A)-[:R]->(n) CREATE (:L {id: n.id}) RETURN n AS i UNION ALL MATCH (p:P) WHERE p.id > 100 RETURN p AS i",
      "MATCH (p:P) WHERE p.id > 100 RETURN p AS i UNION ALL $C MATCH (a:A)-[:R]->(n) CREATE (:L {id: n.id}) RETURN n AS i",
      "$C MATCH (a:A)-[:R]->(n) CREATE (:L {id: n.id}) RETURN n AS i" })
  void aBranchOnTheStepsReadsTheViewWhenNoOtherWrites(final String text) {
    setUp(View.EVERY_TYPE);
    database.transaction(() -> {
      int rows = 0;
      try (final ResultSet rs = database.command("opencypher", text.replace("$C ", STEPS))) {
        for (; rs.hasNext(); rows++)
          assertThat(rs.next().<Object>getProperty("i")).isInstanceOf(GAVVertex.class);
      }
      assertThat(rows).isPositive();
    });
  }

  @Test
  void theOnlyBranchThatWritesReadsTheView() {
    final String statement = "MATCH (p:P) RETURN p.id AS i UNION ALL $M WITH a, count(n) AS c SET a.c = c RETURN c AS i";
    assertAnswersAsWithoutTheView(statement);
    assertThat(explain(expand(statement))).contains("+ GAV");
    assertThat(explain("MATCH (a:A)-[:R]->(n) RETURN n.id AS i UNION ALL MATCH (a:A)-[:R]->(n) RETURN a.id AS i"))
        .as("a UNION that only reads").contains("+ GAV");
  }

  /** A view that lacks some of the vertex types does not serve the hops. */
  @ParameterizedTest
  @ValueSource(strings = {
      "$M WITH a, sum(n.v) AS s SET a.v = s RETURN a.id AS i, a.v AS v",
      "$M SET a.v = 7 SET a.w = n.v",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b)-[:Q]->(p) SET p.v = 1, b.v = 2 RETURN a.v AS v, b.v AS w, p.v AS z" })
  void aViewOfSomeTypesIsNotRead(final String statement) {
    final Outcome records = run(View.NONE, expand(statement));
    assertThat(run(View.SOME_TYPES, expand(statement))).isEqualTo(records);
    assertThat(explain(expand(statement))).doesNotContain("+ GAV");
  }

  /** A transaction that holds changes gets no view, and its statements read what it wrote. */
  @Test
  void aTransactionHoldingChangesReadsTheRecords() {
    final String count = "MATCH (a:A {id: 3}) WITH a MATCH (a)-[:R]->(n) WITH a, count(n) AS c, sum(n.v) AS s SET a.c = c, a.s = s RETURN c, s";
    setUp(View.EVERY_TYPE);
    assertThat(rowsOf(count)).containsExactly("{c=1, s=996}");
    assertThat(explain(count)).contains("+ GAV");

    database.transaction(() -> {
      database.command("opencypher", "MATCH (a:A {id: 3})-[:R]->(n) SET n.v = 1 CREATE (a)-[:R]->(:L {v: 10})").close();
      assertThat(explain(count)).doesNotContain("+ GAV");
      assertThat(rowsOf(count)).containsExactly("{c=2, s=11}");
    });

    // committed: the cached plan that reads the view answers again, from the view as the commit left it
    assertThat(explain(count)).contains("+ GAV");
    assertThat(rowsOf(count)).containsExactly("{c=2, s=11}");
  }

  /**
   * A cached plan follows its view: planned again when the view is not to be read any more, and when it can be again. The view is not
   * kept up to date, so every commit makes it stale.
   */
  @Test
  void aCachedPlanFollowsTheViewFromOneRunToTheNext() {
    final String statement = "MATCH (a:A {id: 3}) WITH a MATCH (a)-[:R]->(n) WITH a, sum(n.v) AS s SET a.s = s RETURN s";
    setUp(View.NONE);
    assertThat(rowsOf(statement)).as("no view").containsExactly("{s=996}");

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv PROPERTIES (id, v, g) UPDATE MODE OFF").close();
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gv");
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(explain(statement)).contains("+ GAV");
    assertThat(rowsOf(statement)).as("the view is ready").containsExactly("{s=996}");

    write("MATCH (n:A {id: 4}) SET n.v = 5");
    assertThat(view.isReady()).isFalse();
    assertThat(explain(statement)).doesNotContain("+ GAV");
    assertThat(rowsOf(statement)).as("the view is stale").containsExactly("{s=5}");

    view.build();
    assertThat(explain(statement)).contains("+ GAV");
    assertThat(rowsOf(statement)).as("the view is built again").containsExactly("{s=5}");

    database.command("sql", "DROP GRAPH ANALYTICAL VIEW gv").close();
    write("MATCH (n:A {id: 4}) SET n.v = 6");
    assertThat(rowsOf(statement)).as("the view is dropped").containsExactly("{s=6}");
  }

  /**
   * Where the user lets the planner read a stale view, a segment that writes reads what the view holds, as a statement that the
   * optimizer plans whole does, one that only reads, and the steps.
   */
  @Test
  void aStaleViewAllowedToServeIsReadAsByEveryOtherStatement() {
    setUp(View.NONE);
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv PROPERTIES (id, v, g) UPDATE MODE OFF").close();
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gv");
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    view.setUseWhenStale(true);
    write("MATCH (n:A {id: 4}) SET n.v = 5");
    assertThat(view.isStale()).isTrue();

    final String segment = "MATCH (a:A {id: 3}) WITH a MATCH (a)-[:R]->(n) WITH a, n SET a.w = 1 RETURN n.v AS v";
    assertThat(explain(segment)).contains("+ GAV");
    for (final String statement : new String[] { segment, STEPS + segment,
        "MATCH (a:A {id: 3})-[:R]->(n) SET a.w = 1 RETURN n.v AS v",
        "MATCH (a:A {id: 3})-[:R]->(n) RETURN n.v AS v" })
      assertThat(rowsOf(statement)).as(statement).containsExactly("{v=996}");
  }

  private void assertAnswersAsWithoutTheView(final String statement) {
    final Outcome records = run(View.NONE, expand(statement));
    assertThat(records.rows()).as("the statement runs").noneMatch(row -> row.startsWith("refused"));
    assertThat(records.stored()).as("the statement writes").isNotEqualTo(initial());
    assertAnswersAs(records, statement);
  }

  private void assertAnswersAs(final Outcome records, final String statement) {
    assertThat(run(View.EVERY_TYPE, STEPS + expand(statement).replace("UNION ALL ", "UNION ALL " + STEPS))).as("the steps, with the view")
        .isEqualTo(records);
    // last, so that the database it ran on tells how it was planned
    assertThat(run(View.EVERY_TYPE, expand(statement))).as("the optimizer, with the view").isEqualTo(records);
  }

  private static String expand(final String statement) {
    return statement.replace("$M", M).replace("$U", U);
  }

  private String explain(final String statement) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private void write(final String statement) {
    database.transaction(() -> database.command("opencypher", statement).close());
  }

  private Outcome run(final View view, final String statement) {
    setUp(view);
    final List<String> rows = new ArrayList<>();
    final String[] writes = new String[1];
    try {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          rows.addAll(read(rs));
          writes[0] = rs.getStatistics().map(CypherSegmentViewWriteTest::render).orElse("none");
        }
      }, false, 1);
    } catch (final RuntimeException e) {
      Throwable cause = e;
      while (cause.getCause() != null)
        cause = cause.getCause();
      rows.clear();
      rows.add("refused: " + cause.getClass().getSimpleName() + " " + String.valueOf(cause.getMessage()).replaceAll("#\\d+:\\d+", "#"));
    }
    return new Outcome(rows, writes[0], stored());
  }

  private List<String> rowsOf(final String statement) {
    try (final ResultSet rs = database.command("opencypher", statement)) {
      return read(rs);
    }
  }

  private static List<String> read(final ResultSet rs) {
    final List<String> rows = new ArrayList<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      final Map<String, String> values = new TreeMap<>();
      for (final String name : row.getPropertyNames())
        values.put(name, render(row.<Object>getProperty(name)));
      rows.add(values.toString());
    }
    Collections.sort(rows);
    return rows;
  }

  private List<String> initial;

  private List<String> initial() {
    if (initial == null) {
      setUp(View.NONE);
      initial = stored();
    }
    return initial;
  }

  /** Every node and relationship the database holds, read from the records in a new transaction. */
  private List<String> stored() {
    final List<String> all = new ArrayList<>();
    database.transaction(() -> {
      for (final DocumentType type : database.getSchema().getTypes())
        database.iterateType(type.getName(), false).forEachRemaining(record -> {
          if (type instanceof EdgeType) {
            final Edge edge = record.asEdge();
            all.add(render(edge.getOutVertex()) + " -" + render(edge) + "-> " + render(edge.getInVertex()));
          } else
            all.add(render(record.asVertex()));
        });
    });
    Collections.sort(all);
    return all;
  }

  private static String render(final QueryStatistics writes) {
    return "nodes +%d -%d, relationships +%d -%d, properties %d, labels +%d -%d".formatted(writes.getNodesCreated(),
        writes.getNodesDeleted(), writes.getRelationshipsCreated(), writes.getRelationshipsDeleted(), writes.getPropertiesSet(),
        writes.getLabelsAdded(), writes.getLabelsRemoved());
  }

  private static String render(final Object value) {
    if (value instanceof Document document)
      return document.getTypeName() + new TreeMap<>(document.propertiesAsMap());
    if (value instanceof Map<?, ?> map)
      return new TreeMap<>(map).toString();
    if (value instanceof Collection<?> list) {
      final List<String> elements = new ArrayList<>(list.size());
      for (final Object element : list)
        elements.add(render(element));
      Collections.sort(elements);
      return elements.toString();
    }
    return String.valueOf(value);
  }

  private void drop() {
    if (database != null && database.isOpen())
      database.drop();
  }

  private void setUp(final View view) {
    drop();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    for (final String definition : new String[] { "VERTEX TYPE A", "PROPERTY A.id INTEGER", "PROPERTY A.v INTEGER", "PROPERTY A.x INTEGER",
        "PROPERTY A.g INTEGER", "INDEX ON A (id) UNIQUE", "VERTEX TYPE B EXTENDS A", "VERTEX TYPE P", "VERTEX TYPE L", "EDGE TYPE R",
        "PROPERTY R.w INTEGER", "EDGE TYPE S", "EDGE TYPE Q", "EDGE TYPE X" })
      database.command("sql", "CREATE " + definition).close();
    database.transaction(() -> {
      final MutableVertex[] a = new MutableVertex[NODES];
      for (int i = 0; i < NODES; i++)
        a[i] = database.newVertex(i % 5 == 0 ? "B" : "A").set("id", i).set("v", 1000 - i).set("x", i).set("g", i % 3).save();
      final MutableVertex[] p = new MutableVertex[10];
      for (int i = 0; i < p.length; i++)
        p[i] = database.newVertex("P").set("id", i).set("v", i).save();
      for (int i = 0; i < NODES; i++) {
        if (i + 1 < NODES)
          a[i].newEdge("R", a[i + 1]).set("w", i).save();
        if (i % 4 == 0 && i + 7 < NODES)
          a[i].newEdge("R", a[i + 7]).set("w", i).save();
        if (i % 10 == 0)
          a[i].newEdge("R", a[i + 1]).set("w", -i).save();
        if (i % 25 == 0)
          a[i].newEdge("R", a[i]).set("w", i).save();
        a[i].newEdge("S", a[i * 2 % NODES]).save();
        a[i].newEdge("Q", p[i % p.length]).save();
      }
    });
    if (view != View.NONE) {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv " + (view == View.SOME_TYPES ? "VERTEX TYPES (A) EDGE TYPES (R) " : "")
          + "PROPERTIES (id, v, g) UPDATE MODE SYNCHRONOUS").close();
      assertThat(GraphAnalyticalViewRegistry.get(database, "gv").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    }
  }
}
