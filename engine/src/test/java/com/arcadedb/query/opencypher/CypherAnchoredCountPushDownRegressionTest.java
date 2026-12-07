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
import com.arcadedb.database.RID;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek;
import com.arcadedb.query.opencypher.optimizer.RangePredicate;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for count push-downs over a pattern anchored by a selective lookup: an index seek or a narrow range is left to
 * the ordinary plan, a chain starts from its selective end, and the preconditions and entry points the two count push-downs share.
 * Each count is checked against the row pipeline.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherAnchoredCountPushDownRegressionTest {
  /**
   * Regression tests for issue #11680: a {@code count(*)} over a pattern anchored at one vertex by a selective index lookup was
   * taken by a CSR count push-down ({@code COUNT CHAIN PATHS}, {@code COUNT STAR JOIN}), which walks a whole label to count the
   * neighbours of that one vertex, so its cost grew with the graph while the answer did not. Such a statement is now left to the
   * ordinary plan, an index seek plus an expansion from it, which is what the same statement with {@code sum(1)} already got.
   * A chain with an end pinned by a UNIQUE key keeps its push-down, walked from the one vertex the key names (issue #11594).
   * <p>
   * Every {@code Record} has 10 {@code Section}s (chained by {@code PARENT_OF}) and 2 {@code Chunk}s; {@code Record.external_id}
   * has a UNIQUE index. A count with no selective anchor keeps its push-down.
   */
  @Nested
  class AnchoredCountPushDown extends TestHelper {
    private static final int RECORDS = 300;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Record");
      database.command("sql", "CREATE VERTEX TYPE Section");
      database.command("sql", "CREATE VERTEX TYPE Chunk");
      database.command("sql", "CREATE EDGE TYPE OF_RECORD");
      database.command("sql", "CREATE EDGE TYPE PARENT_OF");
      database.command("sql", "CREATE EDGE TYPE LOF_RECORD LIGHTWEIGHT");
      database.command("sql", "CREATE PROPERTY Record.external_id STRING");
      database.command("sql", "CREATE PROPERTY Record.tenant STRING");
      database.command("sql", "CREATE PROPERTY Record.code INTEGER");
      database.command("sql", "CREATE PROPERTY Section.n INTEGER");
      database.command("sql", "CREATE INDEX ON Record (external_id) UNIQUE");
      database.command("sql", "CREATE INDEX ON Record (tenant, code) UNIQUE");
      database.command("sql", "CREATE INDEX ON Section (n) NOTUNIQUE");

      database.transaction(() -> {
        database.command("opencypher",
            "UNWIND range(0, $last) AS i CREATE (r:Record {external_id: 'r' + toString(i), tenant: 't' + toString(i % 3), code: i}) "
                + "WITH r UNWIND range(0, 9) AS j CREATE (s:Section {n: j})-[:OF_RECORD]->(r) CREATE (s)-[:LOF_RECORD]->(r)",
            Map.of("last", RECORDS - 1));
        database.command("opencypher",
            "MATCH (r:Record)<-[:OF_RECORD]-(s:Section) WITH r, s ORDER BY s.n WITH r, collect(s) AS ss "
                + "UNWIND range(1, size(ss) - 1) AS k WITH ss[k - 1] AS p, ss[k] AS c CREATE (p)-[:PARENT_OF]->(c)");
        database.command("opencypher", "MATCH (r:Record) UNWIND range(0, 1) AS j CREATE (:Chunk {n: j})-[:OF_RECORD]->(r)");
      });
    }

    // Regression: #11680
    /**
     * A chain is the one push-down that can start from one vertex: an end pinned by a UNIQUE key is looked up when the count
     * runs and the chain is walked from it alone (issue #11594), which costs what the seek plus expansion costs without a row per
     * path, so it keeps the push-down whichever end the key is written on.
     */
    @Test
    void aChainAnchoredByAUniqueKeyIsSeededFromTheKey() {
      assertSeeded("MATCH (r:Record {external_id: 'r5'})<-[:OF_RECORD]-(s:Section) RETURN count(*) AS c", Map.of(), 10);
      assertSeeded("MATCH (r:Record {external_id: 'r5'})<-[:OF_RECORD]-(s:Section)<-[:PARENT_OF]-(p:Section) RETURN count(*) AS c",
          Map.of(), 9);
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record {external_id: 'r5'}) RETURN count(*) AS c", Map.of(), 10);
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record) WHERE r.external_id = 'r5' RETURN count(*) AS c", Map.of(), 10);
      assertSeeded("MATCH (s:Section)-[:LOF_RECORD]->(r:Record {external_id: 'r5'}) RETURN count(*) AS c", Map.of(), 10);
    }

    // Regression: #11680
    @Test
    void aStarAnchoredByAUniqueKeyIsNotPushedDown() {
      assertAnchored("MATCH (r:Record {external_id: 'r5'})<-[:OF_RECORD]-(s:Section) OPTIONAL MATCH (p:Section)-[:PARENT_OF]->(s) "
          + "RETURN count(*) AS c", 10);
      assertAnchored("MATCH (r:Record {external_id: 'r5'})<-[:OF_RECORD]-(s:Section), (p:Section)-[:PARENT_OF]->(s) RETURN count(*) AS c",
          9);
      assertAnchored("MATCH (r:Record {external_id: 'r5'})<-[:OF_RECORD]-(s:Section) MATCH (s)<-[:PARENT_OF]-(p) RETURN count(*) AS c", 9);
      assertAnchored("MATCH (r:Record {external_id: 'r5'}) MATCH (r)<-[:OF_RECORD]-(s:Section) MATCH (r)<-[:OF_RECORD]-(c:Chunk) "
          + "RETURN count(*) AS c", 20);
    }

    // Regression: #11680
    @Test
    void otherSelectiveAnchors() {
      // a parameter is as selective as the literal it stands for
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record {external_id: $id}) RETURN count(*) AS c", Map.of("id", "r5"), 10);
      // a composite UNIQUE index fully covered by equalities
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record {tenant: 't2', code: 5}) RETURN count(*) AS c", Map.of(), 10);
      // a pass-through WITH is folded away before the push-downs read the statement (issue #9597)
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record {external_id: 'r5'}) WITH s RETURN count(*) AS c", Map.of(), 10);
      // a short IN list over a UNIQUE key is two seeks, not one vertex: left to the ordinary plan
      assertAnchored("MATCH (s:Section)-[:OF_RECORD]->(r:Record) WHERE r.external_id IN ['r5', 'r6'] RETURN count(*) AS c", 20);
    }

    // Regression: #11680
    /**
     * The key the seeded walk looks up is converted to the declared key type, as any index lookup is, and the vertex it finds is
     * checked against the label and every predicate of its position (issue #11594).
     */
    @Test
    void aSeededKeyIsConvertedAndItsVertexChecked() {
      // a Long parameter for the INTEGER column of a composite UNIQUE key
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record {tenant: $t, code: $code}) RETURN count(*) AS c",
          Map.of("t", "t2", "code", 5L), 10);
      // an extra predicate on the keyed node that the record fails
      assertSeeded("MATCH (s:Section)-[:OF_RECORD]->(r:Record {external_id: 'r5', tenant: 't0'}) RETURN count(*) AS c", Map.of(), 0);

      // a UNIQUE index declared on a supertype holds the keys of every subtype: a key a sibling holds is no vertex of the label
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.key STRING");
      database.command("sql", "CREATE INDEX ON Doc (key) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE DocA EXTENDS Doc");
      database.command("sql", "CREATE VERTEX TYPE DocB EXTENDS Doc");
      database.command("sql", "CREATE VERTEX TYPE Part");
      database.command("sql", "CREATE EDGE TYPE PART_OF");
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:DocA {key: 'a1'}), (b:DocB {key: 'b1'}) WITH a, b UNWIND range(1, 3) AS i "
              + "CREATE (:Part)-[:PART_OF]->(a) WITH b, i WHERE i <= 2 CREATE (:Part)-[:PART_OF]->(b)"));
      final String sibling = "MATCH (p:Part)-[:PART_OF]->(d:DocA {key: 'b1'}) RETURN count(*) AS c";
      assertThat(explainOf(sibling, Map.of())).contains("seeded anchor: unique key Doc[key] = [b1]");
      assertThat(scalarOf(sibling, Map.of())).isZero();
      assertThat(scalarOf(sibling.replace("count(*)", "sum(1)"), Map.of())).isZero();
      assertThat(scalarOf("MATCH (p:Part)-[:PART_OF]->(d:DocA {key: 'a1'}) RETURN count(*) AS c", Map.of())).isEqualTo(3);
      assertThat(scalarOf("MATCH (p:Part)-[:PART_OF]->(d:Doc {key: 'b1'}) RETURN count(*) AS c", Map.of())).isEqualTo(2);
    }

    // Regression: #11680
    @Test
    void anIdAnchorIsNotPushedDownWhereTheOrdinaryPlanLooksTheRecordUp() {
      final Map<String, Object> params = Map.of("rid", recordRid("r5").toString());
      // the pipeline of a statement with an OPTIONAL MATCH starts from the first node, which it looks up by id
      assertAnchored("MATCH (r:Record)<-[:OF_RECORD]-(s:Section) WHERE id(r) = $rid OPTIONAL MATCH (p:Section)-[:PARENT_OF]->(s) "
          + "RETURN count(*) AS c", params, 10);
      // so does the optimizer's plan, which fetches the record by id (issue #12134) where it used to filter a scan of the label
      final String byId = "MATCH (r:Record)<-[:OF_RECORD]-(s:Section) WHERE id(r) = $rid RETURN count(*) AS c";
      assertAnchored(byId, params, 10);
      assertThat(explainOf(byId, params)).contains("NodeByIdSeek(r:Record)").doesNotContain("NodeByLabelScan(r");
    }

    // Regression: #11680
    @Test
    void aCountWithNoSelectiveAnchorKeepsItsPushDown() {
      assertPushedDown("MATCH (s:Section)-[:OF_RECORD]->(r:Record) RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS", RECORDS * 10L);
      assertPushedDown("MATCH (r:Record)<-[:OF_RECORD]-(s:Section), (p:Section)-[:PARENT_OF]->(s) RETURN count(*) AS c", Map.of(),
          "COUNT STAR JOIN", RECORDS * 9L);
      // a NOTUNIQUE key estimated at a tenth of the label is not selective
      assertPushedDown("MATCH (s:Section {n: 3})-[:OF_RECORD]->(r:Record) RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS",
          RECORDS);
      // the leading column of a composite UNIQUE index alone is a prefix range, not a key
      assertPushedDown("MATCH (s:Section)-[:OF_RECORD]->(r:Record {tenant: 't2'}) RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS",
          RECORDS / 3 * 10L);
    }

    private void assertAnchored(final String query, final long expected) {
      assertAnchored(query, Map.of(), expected);
    }

    private void assertAnchored(final String query, final Map<String, Object> params, final long expected) {
      assertThat(explainOf(query, params)).as(query).doesNotContain("COUNT CHAIN PATHS").doesNotContain("COUNT STAR JOIN");
      assertThat(scalarOf(query, params)).as(query).isEqualTo(expected);
      // the same statement with sum(1) never reached the push-downs: the oracle for the count
      assertThat(scalarOf(query.replace("count(*)", "sum(1)"), params)).as(query).isEqualTo(expected);
    }

    private void assertSeeded(final String query, final Map<String, Object> params, final long expected) {
      assertThat(explainOf(query, params)).as(query).contains("COUNT CHAIN PATHS").contains("seeded anchor: unique key Record[");
      assertThat(scalarOf(query, params)).as(query).isEqualTo(expected);
      assertThat(scalarOf(query.replace("count(*)", "sum(1)"), params)).as(query).isEqualTo(expected);
    }

    private void assertPushedDown(final String query, final Map<String, Object> params, final String operator, final long expected) {
      assertThat(explainOf(query, params)).as(query).contains(operator);
      assertThat(scalarOf(query, params)).as(query).isEqualTo(expected);
      assertThat(scalarOf(query.replace("count(*)", "sum(1)"), params)).as(query).isEqualTo(expected);
    }

    private RID recordRid(final String externalId) {
      try (final ResultSet rs = database.query("sql", "SELECT FROM Record WHERE external_id = ?", externalId)) {
        return rs.next().getIdentity().orElseThrow();
      }
    }

    private long scalarOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private String explainOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Regression tests for #11594: the chain count push-down ({@code COUNT CHAIN PATHS}) always enumerated the label of the
   * chain's first position, so {@code MATCH (c:Chunk)-[:OF_RECORD]->(r:Record {external_id: $id}) RETURN count(c)} walked
   * every chunk of the database to keep the ones of one record. An uncorrelated chain now starts from its far end when that
   * end carries the only node predicate, or, with predicates on neither or both ends, when its label holds fewer vertices.
   * The count is the same read either way; each one is checked against the row pipeline, reached through a {@code sum(1)}
   * that the push-downs decline. An end pinned by a UNIQUE key is not walked at all: the vertex is looked up when the count runs
   * and the chain walked from it alone.
   */
  @Nested
  class CountChainStartsAtSelectiveEnd extends TestHelper {

    private static final int RECORDS = 20;
    private static final int CHUNKS  = 400;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Record");
      database.command("sql", "CREATE PROPERTY Record.external_id STRING");
      database.command("sql", "CREATE INDEX ON Record (external_id) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE Chunk");
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE EDGE TYPE OF_RECORD");
      database.command("sql", "CREATE EDGE TYPE MENTIONS");
      database.transaction(() -> {
        final List<MutableVertex> records = new ArrayList<>();
        for (int i = 0; i < RECORDS; i++)
          records.add(database.newVertex("Record").set("external_id", "r" + i).save());
        final List<MutableVertex> entities = new ArrayList<>();
        for (int i = 0; i < 5; i++)
          entities.add(database.newVertex("Entity").set("id", i).save());
        for (int i = 0; i < CHUNKS; i++) {
          final MutableVertex chunk = database.newVertex("Chunk").set("i", i).save();
          chunk.newEdge("OF_RECORD", records.get(i % RECORDS));
          if (i % 3 == 0)
            chunk.newEdge("MENTIONS", entities.get(i % 5));
          // a second, parallel mention: two MENTIONS hops can then come back to the same chunk over two edges, which only the
          // inequality of aFlippedChainKeepsItsInequality rules out
          if (i % 9 == 0)
            chunk.newEdge("MENTIONS", entities.get(i % 5));
        }
      });
    }

    // Regression: #11594
    @Test
    void aChunkFirstCountStartsFromTheRecord() {
      final String[] queries = {
          "MATCH (c:Chunk)-[:OF_RECORD]->(r:Record {external_id: 'r7'}) RETURN count(c) AS n",
          "MATCH (c:Chunk)-[:OF_RECORD]->(r:Record) WHERE r.external_id = 'r7' RETURN count(*) AS n",
          "MATCH (r:Record {external_id: 'r7'})<-[:OF_RECORD]-(c:Chunk) RETURN count(c) AS n" };
      for (final String query : queries) {
        final String plan = plan(query);
        assertThat(plan).as(query).contains("COUNT CHAIN PATHS");
        // the record is looked up by its key, not found by walking the label: the count costs the seek and its own chunks
        assertThat(plan).as(query).contains("seeded anchor: unique key Record[external_id] = [r7]");
        assertThat(chainLine(plan)).as(query).startsWith("(Record");
        assertThat(count(query)).as(query).isEqualTo(CHUNKS / RECORDS);
      }
    }

    // Regression: #11594
    @Test
    void countsMatchTheRowPipelineInEitherOrientation() {
      final String[] patterns = {
          "(c:Chunk)-[:OF_RECORD]->(r:Record {external_id: 'r3'})",
          "(e:Entity)<-[:MENTIONS]-(c:Chunk)-[:OF_RECORD]->(r:Record {external_id: 'r3'})",
          "(r:Record {external_id: 'r3'})<-[:OF_RECORD]-(c:Chunk)-[:MENTIONS]->(e:Entity)",
          "(c:Chunk {i: 6})-[:OF_RECORD]->(r:Record)",
          "(c:Chunk)-[:OF_RECORD]->(r:Record)",
          "(c:Chunk)-[:MENTIONS]->(e:Entity)",
          "(e:Entity {id: 1})<-[:MENTIONS]-(c:Chunk)-[:OF_RECORD]->(r:Record)" };
      for (final String pattern : patterns) {
        final String counted = "MATCH " + pattern + " RETURN count(*) AS n";
        final String oracle = "MATCH " + pattern + " RETURN sum(1) AS n";
        assertThat(plan(counted)).as(counted).contains("COUNT CHAIN PATHS");
        assertThat(count(counted)).as(counted).isEqualTo(count(oracle));
      }
    }

    // Regression: #11594
    @Test
    void anEndWithTheOnlyPredicateIsTheStartWhateverItsSize() {
      // The predicate is on the large label: the chain starts there and filters, rather than enumerating every record and
      // walking all of their chunks
      final String query = "MATCH (c:Chunk {i: 6})-[:OF_RECORD]->(r:Record) RETURN count(*) AS n";
      assertThat(chainLine(plan(query))).startsWith("(Chunk");
      // Neither end has one: the smaller label starts
      assertThat(chainLine(plan("MATCH (c:Chunk)-[:OF_RECORD]->(r:Record) RETURN count(*) AS n"))).startsWith("(Record");
    }

    // Regression: #11594
    /**
     * A flipped chain renumbers the positions of its node inequality. The two MENTIONS hops can bind one edge only when c1 and c2
     * are one chunk, which the inequality rules out, so the push-down keeps the chain, now walked from Record; and a chunk with
     * two parallel mentions reaches itself over two edges, so an inequality left on the wrong positions changes the count.
     */
    @Test
    void aFlippedChainKeepsItsInequality() {
      final String[] patterns = {
          "(c2:Chunk)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(c1:Chunk)-[:OF_RECORD]->(r:Record) WHERE c1 <> c2",
          "(c:Chunk)-[:MENTIONS]->(e:Entity) WHERE c <> e" };
      for (final String pattern : patterns) {
        final String counted = "MATCH " + pattern + " RETURN count(*) AS n";
        final String oracle = "MATCH " + pattern + " RETURN sum(1) AS n";
        final String plan = plan(counted);
        assertThat(plan).as(counted).contains("COUNT CHAIN PATHS");
        assertThat(chainLine(plan)).as(counted).doesNotStartWith("(Chunk");
        assertThat(count(counted)).as(counted).isEqualTo(count(oracle));
      }
      // The walk seeded from a key applies no inequality, and a walk of the Record label to apply it would read every record to
      // keep one: the ordinary plan seeks the key instead (issue #11680), and counts the same
      final String keyed = "MATCH (c2:Chunk)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(c1:Chunk)-[:OF_RECORD]->(r:Record {external_id: 'r3'}) "
          + "WHERE c1 <> c2";
      assertThat(plan(keyed + " RETURN count(*) AS n")).doesNotContain("COUNT CHAIN PATHS");
      assertThat(count(keyed + " RETURN count(*) AS n")).isEqualTo(count(keyed + " RETURN sum(1) AS n")).isPositive();
      // the inequality removes the paths that come back to the same chunk over its two parallel mentions: a count that ignored it
      // would be larger
      final String withInequality = "MATCH " + patterns[0] + " RETURN count(*) AS n";
      final String without = "MATCH (c2:Chunk)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(c1:Chunk)-[:OF_RECORD]->(r:Record) "
          + "RETURN sum(1) AS n";
      assertThat(count(withInequality)).isLessThan(count(without));
    }

    // Regression: #11594
    /**
     * The record is looked up when the count runs, not when it is planned, and the count sees what the transaction wrote: a key no
     * record holds counts 0, a record and its chunks created in the same transaction are counted, and so are the chunks of a
     * record found by a parameter.
     */
    @Test
    void theSeededRecordIsLookedUpWhenTheCountRuns() {
      final String query = "MATCH (c:Chunk)-[:OF_RECORD]->(r:Record {external_id: $id}) RETURN count(c) AS n";
      assertThat(plan(query, Map.of("id", "nope"))).contains("seeded anchor: unique key Record[external_id] = [nope]");
      assertThat(count(query, Map.of("id", "nope"))).isZero();
      assertThat(count(query, Map.of("id", "r4"))).isEqualTo(CHUNKS / RECORDS);

      database.begin();
      try {
        database.command("opencypher", "CREATE (r:Record {external_id: 'fresh'}) WITH r UNWIND range(1, 3) AS i "
            + "CREATE (:Chunk {i: -i})-[:OF_RECORD]->(r)");
        assertThat(count(query, Map.of("id", "fresh"))).isEqualTo(3);
        database.command("opencypher", "MATCH (c:Chunk {i: -1}) DETACH DELETE c");
        assertThat(count(query, Map.of("id", "fresh"))).isEqualTo(2);
      } finally {
        database.rollback();
      }
      assertThat(count(query, Map.of("id", "fresh"))).isZero();
    }

    // Regression: #11594
    /**
     * The seeded walk carries the number of paths reaching each vertex rather than one entry per path: parallel edges multiply
     * the count, not the frontier. Every shape is checked against the row pipeline, without a graph view (the OLTP walk) and with
     * one (the CSR walk): parallel edges at every hop, an undirected hop over a self loop, a predicate in the middle and at the far
     * end, and the chain read from its last node.
     */
    @Test
    void theSeededWalkCountsPathsPerVertexReached() {
      database.command("sql", "CREATE VERTEX TYPE Hub");
      database.command("sql", "CREATE VERTEX TYPE Leaf");
      database.command("sql", "CREATE EDGE TYPE P1");
      database.command("sql", "CREATE EDGE TYPE P2");
      database.command("sql", "CREATE EDGE TYPE P3");
      database.transaction(() -> {
        final MutableVertex record = database.newVertex("Record").set("external_id", "mult").save();
        final MutableVertex h1 = database.newVertex("Hub").set("n", 1).save();
        final MutableVertex h2 = database.newVertex("Hub").set("n", 2).save();
        final List<MutableVertex> leaves = new ArrayList<>();
        for (int i = 0; i < 4; i++)
          leaves.add(database.newVertex("Leaf").set("n", i).save());
        for (int i = 0; i < 3; i++)
          record.newEdge("P1", h1);
        for (int i = 0; i < 2; i++)
          record.newEdge("P1", h2);
        for (final MutableVertex leaf : leaves)
          h1.newEdge("P2", leaf);
        h1.newEdge("P2", leaves.getFirst());
        h2.newEdge("P2", leaves.get(1));
        h2.newEdge("P2", leaves.get(2));
        leaves.getFirst().newEdge("P3", leaves.getFirst());
        leaves.get(1).newEdge("P3", leaves.get(2));
        leaves.get(1).newEdge("P3", leaves.get(2));
      });
      final String[] patterns = {
          "(r:Record {external_id: 'mult'})-[:P1]->(h:Hub)-[:P2]->(l:Leaf)",
          "(r:Record {external_id: 'mult'})-[:P1]->(h:Hub)-[:P2]->(l:Leaf)-[:P3]-(m:Leaf)",
          "(r:Record {external_id: 'mult'})-[:P1]->(h:Hub)-[:P2]->(l:Leaf {n: 1})",
          "(r:Record {external_id: 'mult'})-[:P1]-(h:Hub {n: 2})-[:P2]->(l:Leaf)-[:P3]->(m)",
          "(m:Leaf)-[:P3]-(l:Leaf)<-[:P2]-(h:Hub)<-[:P1]-(r:Record {external_id: 'mult'})" };
      final long[] oracle = new long[patterns.length];
      for (int i = 0; i < patterns.length; i++) {
        final String counted = "MATCH " + patterns[i] + " RETURN count(*) AS n";
        assertThat(plan(counted)).as(counted).contains("seeded anchor: unique key Record[external_id] = [mult]");
        oracle[i] = count("MATCH " + patterns[i] + " RETURN sum(1) AS n");
        assertThat(oracle[i]).as(counted).isPositive();
        assertThat(count(counted)).as(counted + " (OLTP)").isEqualTo(oracle[i]);
      }
      // 3 parallel P1 edges reach h1 and its 5 P2 edges, 2 reach h2 and its 2: one entry per path would hold 19
      assertThat(oracle[0]).isEqualTo(3 * 5 + 2 * 2);

      final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("seeded")
          .withVertexTypes("Record", "Chunk", "Entity", "Hub", "Leaf").withEdgeTypes("P1", "P2", "P3").build();
      try {
        assertThat(GraphTraversalProviderRegistry.awaitAll(database, 30, TimeUnit.SECONDS)).isTrue();
        assertThat(GraphTraversalProviderRegistry.findProvider(database, "P1", "P2", "P3")).isNotNull();
        for (int i = 0; i < patterns.length; i++) {
          final String counted = "MATCH " + patterns[i] + " RETURN count(*) AS n";
          assertThat(count(counted)).as(counted + " (CSR)").isEqualTo(oracle[i]);
        }
      } finally {
        view.drop();
      }
    }

    // Regression: #11594
    /** A UNIQUE key on a document type pins no vertex: a node pattern naming that type matches nothing. */
    @Test
    void aKeyOnADocumentTypeIsNotSeeded() {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.id INTEGER");
      database.command("sql", "CREATE INDEX ON Doc (id) UNIQUE");
      database.transaction(() -> database.newDocument("Doc").set("id", 1).save());
      final String query = "MATCH (d:Doc {id: 1})-[:OF_RECORD]->(r:Record) RETURN count(*) AS n";
      assertThat(plan(query)).doesNotContain("seeded anchor");
      assertThat(count(query)).isZero();
    }

    // Regression: #11594
    /** A key that cannot pin one vertex is not looked up: the chain is walked as before and counts the same. */
    @Test
    void aKeyThatPinsNoVertexIsNotSeeded() {
      // a null key matches nothing, while a unique index holds an entry per record whose key is null
      database.transaction(() -> database.newVertex("Record").save());
      final String nullKey = "MATCH (c:Chunk)-[:OF_RECORD]->(r:Record {external_id: $id}) RETURN count(*) AS n";
      final Map<String, Object> nullParam = new HashMap<>();
      nullParam.put("id", null);
      assertThat(plan(nullKey, nullParam)).doesNotContain("seeded anchor");
      assertThat(count(nullKey, nullParam)).isZero();
      // a computed key is a filter, never a seek of the index (RowIndependentValues.isSeekable)
      final String computed = "MATCH (c:Chunk)-[:OF_RECORD]->(r:Record {external_id: 'r' + '5'}) RETURN count(*) AS n";
      assertThat(plan(computed, Map.of())).doesNotContain("seeded anchor");
      assertThat(count(computed, Map.of())).isEqualTo(CHUNKS / RECORDS);
      // a property the index does not cover
      final String unindexed = "MATCH (c:Chunk {i: 6})-[:OF_RECORD]->(r:Record) RETURN count(*) AS n";
      assertThat(plan(unindexed, Map.of())).contains("COUNT CHAIN PATHS").doesNotContain("seeded anchor");
      assertThat(count(unindexed, Map.of())).isEqualTo(1);
    }

    // Regression: #11594
    /** The incoming side of a unidirectional edge type is stored on no vertex: such a chain keeps its written orientation. */
    @Test
    void aChainOverAUnidirectionalTypeIsNotFlipped() {
      database.command("sql", "CREATE EDGE TYPE BELONGS UNIDIRECTIONAL");
      database.transaction(() -> database.command("opencypher",
          "MATCH (c:Chunk), (r:Record) WHERE c.i % 20 = 3 AND r.external_id = 'r3' CREATE (c)-[:BELONGS]->(r)"));
      final String counted = "MATCH (c:Chunk)-[:BELONGS]->(r:Record {external_id: 'r3'}) RETURN count(*) AS n";
      assertThat(count(counted)).isEqualTo(CHUNKS / RECORDS);
      assertThat(count("MATCH (c:Chunk)-[:BELONGS]->(r:Record) RETURN count(*) AS n")).isEqualTo(CHUNKS / RECORDS);
      final String plan = plan(counted);
      assertThat(plan).contains("COUNT CHAIN PATHS");
      assertThat(chainLine(plan)).startsWith("(Chunk");
    }

    // Regression: #11594
    /** An unlabeled first end is flipped away from (it would enumerate every vertex); an unlabeled last end is never the start. */
    @Test
    void anUnlabeledEndIsNeverTheStart() {
      final String unlabeledFirst = "(x)-[:OF_RECORD]->(r:Record {external_id: 'r3'})";
      final String unlabeledLast = "(c:Chunk)-[:OF_RECORD]->(x)";
      for (final String pattern : new String[] { unlabeledFirst, unlabeledLast }) {
        final String counted = "MATCH " + pattern + " RETURN count(*) AS n";
        final String oracle = "MATCH " + pattern + " RETURN sum(1) AS n";
        final String plan = plan(counted);
        assertThat(plan).as(counted).contains("COUNT CHAIN PATHS");
        assertThat(count(counted)).as(counted).isEqualTo(count(oracle));
      }
      assertThat(chainLine(plan("MATCH " + unlabeledFirst + " RETURN count(*) AS n"))).startsWith("(Record");
      assertThat(chainLine(plan("MATCH " + unlabeledLast + " RETURN count(*) AS n"))).startsWith("(Chunk");
    }

    private long count(final String query) {
      return count(query, Map.of());
    }

    private long count(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        final Number n = rs.next().getProperty("n");
        return n == null ? 0L : n.longValue();
      }
    }

    private String plan(final String query) {
      return plan(query, Map.of());
    }

    private String plan(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private static String chainLine(final String plan) {
      for (final String line : plan.split("\n"))
        if (line.trim().startsWith("chain: "))
          return line.trim().substring("chain: ".length());
      throw new AssertionError("no chain line in the plan:\n" + plan);
    }
  }

  /**
   * Regression tests for issue #11889: a {@code count(*)} whose ordinary plan starts from an index range seek was taken by a CSR
   * count push-down ({@code COUNT CHAIN PATHS}, {@code COUNT STAR JOIN}) however narrow the range, so it walked the whole label
   * while the same statement with {@code sum(1)} cost the range and the expansion from it. The optimizer estimates any range at a
   * fixed share of the label, so the range's index entries are now counted, up to a quarter of the label: a range holding fewer is
   * left to the ordinary plan, a wider one keeps the push-down.
   * <p>
   * An equality on a NOTUNIQUE key had the same problem: its estimate is an average over the keys, which was never under the
   * hundredth of the label an equality seek has to find to decline the push-down, however few vertices the key held. Its entries
   * are now counted too, up to that hundredth.
   * <p>
   * The probe is bounded by the index entries it READS, not by the ones it counts: an index declared on a supertype also holds the
   * siblings' entries, which the scan reads and drops, so a range or a key that makes it read as many as the cap keeps the
   * push-down however few of them are the label's. And a whole key is looked up with the cap as its limit, so a key that holds
   * thousands of entries is not collected whole to be told "not selective".
   * <p>
   * {@code P} has {@value #VERTICES} vertices with a UNIQUE {@code id} (0 to 399), a NOTUNIQUE {@code g} ({@code id % 10}, 40
   * vertices a key), a NOTUNIQUE {@code h} ({@code id % 200}, 2 vertices a key) and a NOTUNIQUE {@code m} ({@code id % 133}: 4
   * vertices for the key 0, 3 for every other); each has two outgoing {@code K} relationships. A quarter of the label is 100
   * vertices, a hundredth 4.
   */
  @Nested
  class RangeAnchoredCountPushDown extends TestHelper {
    private static final int VERTICES = 400;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE EDGE TYPE K");
      database.command("sql", "CREATE PROPERTY P.id INTEGER");
      database.command("sql", "CREATE PROPERTY P.g INTEGER");
      database.command("sql", "CREATE PROPERTY P.h INTEGER");
      database.command("sql", "CREATE PROPERTY P.m INTEGER");
      database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
      database.command("sql", "CREATE INDEX ON P (g) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (h) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON P (m) NOTUNIQUE");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, $last) AS i CREATE (:P {id: i, g: i % 10, h: i % 200, m: i % 133})",
            Map.of("last", VERTICES - 1));
        database.command("opencypher", "MATCH (a:P), (b:P) WHERE b.id = (a.id * 7 + 1) % $n OR b.id = (a.id * 13 + 5) % $n "
            + "CREATE (a)-[:K]->(b)", Map.of("n", VERTICES));
      });
    }

    // Regression: #11889
    @Test
    void aNarrowRangeIsNotPushedDown() {
      // the shapes of the issue: a star with a filtered arm and without
      assertAnchored("MATCH (p:P) WHERE p.id < 20 MATCH (p)-[:K]->(q:P) WHERE q.id < 200 RETURN count(*) AS c", Map.of());
      assertAnchored("MATCH (p:P) WHERE p.id < 20 MATCH (p)-[:K]->(q:P) RETURN count(*) AS c", Map.of());
      // a chain, whichever end the range is written on
      assertAnchored("MATCH (p:P)-[:K]->(q:P) WHERE p.id < 20 RETURN count(*) AS c", Map.of());
      assertAnchored("MATCH (q:P)-[:K]->(p:P) WHERE p.id < 20 RETURN count(*) AS c", Map.of());
      // both bounds, and a range that holds nothing
      assertAnchored("MATCH (p:P)-[:K]->(q:P) WHERE p.id >= 200 AND p.id < 230 RETURN count(*) AS c", Map.of());
      assertAnchored("MATCH (p:P)-[:K]->(q:P) WHERE p.id < -5 RETURN count(*) AS c", Map.of());
      // the entries of a NOTUNIQUE index are counted, not its keys: one key of ten is 40 vertices
      assertAnchored("MATCH (p:P)-[:K]->(q:P) WHERE p.g < 1 RETURN count(*) AS c", Map.of());
    }

    // Regression: #11889
    @Test
    void aWideRangeKeepsItsPushDown() {
      assertPushedDown("MATCH (p:P) WHERE p.id < 300 MATCH (p)-[:K]->(q:P) WHERE q.id < 300 RETURN count(*) AS c", Map.of(),
          "COUNT STAR JOIN");
      assertPushedDown("MATCH (p:P)-[:K]->(q:P) WHERE p.id < 300 RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
      assertPushedDown("MATCH (p:P)-[:K]->(q:P) WHERE p.g < 5 RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
    }

    // Regression: #11889
    /** The probe stops at a quarter of the label: 99 entries are fewer, 100 are not. */
    @Test
    void theRangeIsCountedUpToAQuarterOfTheLabel() {
      assertAnchored("MATCH (p:P)-[:K]->(q:P) WHERE p.id < 99 RETURN count(*) AS c", Map.of());
      assertPushedDown("MATCH (p:P)-[:K]->(q:P) WHERE p.id < 100 RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
    }

    // Regression: #11889
    /** The range is counted with the parameters of each execution: the same statement takes either plan. */
    @Test
    void aParameterBoundIsCountedPerExecution() {
      final String query = "MATCH (p:P) WHERE p.id < $hi MATCH (p)-[:K]->(q:P) RETURN count(*) AS c";
      assertAnchored(query, Map.of("hi", 20));
      assertPushedDown(query, Map.of("hi", 300), "COUNT STAR JOIN");
      assertAnchored(query, Map.of("hi", 20));
    }

    // Regression: #11889
    /**
     * An index declared on a supertype holds the keys of every subtype, and the scan reads every entry of the range to keep the
     * label's own. The probe stops at the cap of entries READ: a range that holds 5 of DocA's entries among 400 of DocB's would
     * be read whole by the ordinary plan, against the 40 vertices of the label the push-down walks.
     */
    @Test
    void anInheritedIndexIsBoundedByTheEntriesRead() {
      createDocs();
      // 5 entries, all DocA's, against a quarter of DocA's 40 vertices
      assertAnchored("MATCH (p:Part)-[:PART_OF]->(d:DocA) WHERE d.key >= 10000 AND d.key < 15000 RETURN count(*) AS c", Map.of());
      // 8 entries, one of them DocA's: fewer than the cap read, and counted by the label
      assertAnchored("MATCH (p:Part)-[:PART_OF]->(d:DocA) WHERE d.key < 8 RETURN count(*) AS c", Map.of());
      // 405 entries, 5 of them DocA's: the cap is reached by what is read, not by what is counted
      assertPushedDown("MATCH (p:Part)-[:PART_OF]->(d:DocA) WHERE d.key < 5000 RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
      assertPushedDown("MATCH (p:Part)-[:PART_OF]->(d:DocA) WHERE d.key < 30000 RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
    }

    // Regression: #11889
    /** A NOTUNIQUE key is counted up to a hundredth of the label: 3 entries are fewer than the 4 of the cap, 4 are not. */
    @Test
    void aKeyIsCountedUpToAHundredthOfTheLabel() {
      assertAnchored("MATCH (p:P {m: 1})-[:K]->(q:P) RETURN count(*) AS c", Map.of());
      assertPushedDown("MATCH (p:P {m: 0})-[:K]->(q:P) RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
      // an IN-list is counted value by value: 2 entries a value, 4 for two of them
      assertAnchored("MATCH (p:P) WHERE p.h IN [1] MATCH (p)<-[:K]-(x) RETURN count(x) AS c", Map.of());
      assertPushedDown("MATCH (p:P) WHERE p.h IN [1, 2] MATCH (p)<-[:K]-(x) RETURN count(x) AS c", Map.of(), "COUNT STAR JOIN");
    }

    // Regression: #11889
    /** The operators answer the entries they read, at most the cap, which is what the plan compares with it. */
    @Test
    void countEntriesStopsAtTheCap() {
      database.transaction(() -> {
        final BasicCommandContext context = new BasicCommandContext();
        context.setDatabase(database);

        final NodeIndexRangeScan below50 = rangeScan("P", "P[id]", "id", 50);
        assertThat(below50.countEntries(context, 100L)).isEqualTo(50L);
        assertThat(below50.countEntries(context, 50L)).isEqualTo(50L);
        assertThat(below50.countEntries(context, 10L)).isEqualTo(10L);
        assertThat(rangeScan("P", "P[id]", "id", -5).countEntries(context, 10L)).isZero();

        assertThat(keySeek("P", "P[m]", "m", 1).countEntries(context, 4L)).isEqualTo(3L);
        assertThat(keySeek("P", "P[m]", "m", 0).countEntries(context, 4L)).isEqualTo(4L);
        // a key of 40 entries read to the cap only
        assertThat(keySeek("P", "P[g]", "g", 3).countEntries(context, 5L)).isEqualTo(5L);
        assertThat(keySeek("P", "P[g]", "g", 3).countEntries(context, 100L)).isEqualTo(40L);
        assertThat(keySeek("P", "P[g]", "g", 1000).countEntries(context, 5L)).isZero();

        // nothing is below a cap of one: a negative limit would be no limit at all
        assertThat(keySeek("P", "P[g]", "g", 3).countEntries(context, 0L)).isZero();
        assertThat(below50.countEntries(context, 0L)).isZero();
      });
    }

    // Regression: #11889
    /** The entries of the siblings of an inherited index are read, and only the label's own are counted, below the cap. */
    @Test
    void countEntriesOfAnInheritedIndexReadsTheSiblingsEntries() {
      createDocs();
      database.transaction(() -> {
        final BasicCommandContext context = new BasicCommandContext();
        context.setDatabase(database);

        // keys 0 (DocA) and 1 to 7 (DocB)
        assertThat(rangeScan("DocA", "Doc[key]", "key", 8).countEntries(context, 10L)).isEqualTo(1L);
        // 405 entries, 5 of them DocA's, stopped at the 10 read
        assertThat(rangeScan("DocA", "Doc[key]", "key", 5000).countEntries(context, 10L)).isEqualTo(10L);
        assertThat(rangeScan("DocA", "Doc[key]", "key", 5000).countEntries(context, 1000L)).isEqualTo(5L);
        assertThat(keySeek("DocA", "Doc[key]", "key", 3000).countEntries(context, 10L)).isEqualTo(1L);
        // DocB's key, not DocA's
        assertThat(keySeek("DocA", "Doc[key]", "key", 3).countEntries(context, 10L)).isZero();
      });
    }

    // Regression: #11889
    /**
     * A NOTUNIQUE key that holds a few vertices of the label: the shapes of the issue's follow-up, a chain to an unlabeled node and a
     * star, with the anchor written inline, in a WHERE, and passed through a WITH.
     */
    @Test
    void aNotUniqueKeyHoldingFewVerticesIsNotPushedDown() {
      assertAnchored("MATCH (p:P {h: 7})<-[:K]-(x) RETURN count(*) AS c", Map.of());
      assertAnchored("MATCH (p:P) WHERE p.h = 7 MATCH (p)<-[:K]-(x) RETURN count(x) AS c", Map.of());
      assertAnchored("MATCH (p:P) WHERE p.h = 7 WITH p MATCH (p)<-[:K]-(x) RETURN count(x) AS c", Map.of());
      assertAnchored("MATCH (p:P {h: $h})-[:K]->(q:P) RETURN count(*) AS c", Map.of("h", 7));
      // a key no vertex holds
      assertAnchored("MATCH (p:P {h: 1000})<-[:K]-(x) RETURN count(*) AS c", Map.of());
    }

    // Regression: #11889
    /** A NOTUNIQUE key holding a hundredth of the label or more keeps the push-down, as before. */
    @Test
    void aNotUniqueKeyHoldingManyVerticesKeepsItsPushDown() {
      assertPushedDown("MATCH (p:P {g: 7})<-[:K]-(x) RETURN count(*) AS c", Map.of(), "COUNT CHAIN PATHS");
      assertPushedDown("MATCH (p:P) WHERE p.g = 7 MATCH (p)<-[:K]-(x) RETURN count(x) AS c", Map.of(), "COUNT STAR JOIN");
    }

    /** DocA has 40 vertices, keys 0, 1000, ... 39000; its sibling DocB 400, keys 1 to 400: one UNIQUE index on Doc holds both. */
    private void createDocs() {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.key INTEGER");
      database.command("sql", "CREATE INDEX ON Doc (key) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE DocA EXTENDS Doc");
      database.command("sql", "CREATE VERTEX TYPE DocB EXTENDS Doc");
      database.command("sql", "CREATE VERTEX TYPE Part");
      database.command("sql", "CREATE EDGE TYPE PART_OF");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 39) AS i CREATE (:Part)-[:PART_OF]->(:DocA {key: i * 1000})");
        database.command("opencypher", "UNWIND range(1, 400) AS i CREATE (:Part)-[:PART_OF]->(:DocB {key: i})");
      });
    }

    /** The seek of {@code property < upper} over {@code label}, as the optimizer builds it. */
    private static NodeIndexRangeScan rangeScan(final String label, final String index, final String property, final int upper) {
      return new NodeIndexRangeScan("n", label, property,
          List.of(new RangePredicate(property, ComparisonExpression.Operator.LESS_THAN, upper, false)), index, 1.0, 1L);
    }

    /** The seek of {@code property = value} over {@code label}, as the optimizer builds it. */
    private static NodeIndexSeek keySeek(final String label, final String index, final String property, final int value) {
      return new NodeIndexSeek("n", label, property, value, index, 1.0, 1L);
    }

    private void assertAnchored(final String query, final Map<String, Object> params) {
      assertThat(explainOf(query, params)).as(query).doesNotContain("COUNT CHAIN PATHS").doesNotContain("COUNT STAR JOIN");
      assertSameCount(query, params);
    }

    private void assertPushedDown(final String query, final Map<String, Object> params, final String operator) {
      assertThat(explainOf(query, params)).as(query).contains(operator);
      assertSameCount(query, params);
    }

    /** The same statement with sum(1) never reaches the push-downs: the oracle for the count. Every node bound here is non-null. */
    private void assertSameCount(final String query, final Map<String, Object> params) {
      final String oracle = query.replace("count(*)", "sum(1)").replace("count(x)", "sum(1)");
      assertThat(oracle).as(query).isNotEqualTo(query);
      assertThat(scalarOf(query, params)).as(query).isEqualTo(scalarOf(oracle, params));
    }

    private long scalarOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        final Number value = rs.next().getProperty("c");
        return value == null ? 0L : value.longValue();
      }
    }

    private String explainOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Regression tests for issue #5715: the two Cypher count push-downs - the O(1) {@code Type.count()} one and the CSR
   * one - disagreed on their preconditions and on their entry points.
   * <p>
   * One of the five is a wrong answer: the CSR push-down replaced the whole step chain and the {@code SKIP} / {@code
   * LIMIT} steps were never built, so {@code RETURN count(*) LIMIT 0} returned a row. The other four are a plan choice
   * rather than a result, and are measured as {@code readRecord} deltas from the database statistics, which separate
   * the two plans exactly: a push-down answers from the cached type counter or the CSR arrays and reads nothing, the
   * ordinary pipeline reads one record per vertex.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CountPushDownPreconditions extends TestHelper {
    private static final int BIG    = 300;
    private static final int LONELY = 100;

    @Override
    protected void beginTest() {
      database.command("opencypher", "UNWIND range(1, " + BIG + ") AS i CREATE (:Big {k: i})");
      // A chain the CSR count push-down propagates through: 3 vertices, 2 edges.
      database.command("opencypher", "CREATE (q1:Q {k: 1})-[:LINKS]->(q2:Q {k: 2})-[:LINKS]->(q3:Q {k: 3})");
      // Vertices with no edge at all, and an edge type declared with no instance, so a chain over them can only be 0.
      database.command("opencypher", "UNWIND range(1, " + LONELY + ") AS i CREATE (:Lonely {k: i})");
      database.command("sql", "CREATE EDGE TYPE ISOLATED");
      // A lightweight edge type keeps no edge record, so its counter stays 0 while its edges exist.
      database.command("sql", "CREATE EDGE TYPE LIGHT LIGHTWEIGHT");
      database.command("opencypher", "MATCH (a:Q {k: 1}), (b:Q {k: 3}) CREATE (a)-[:LIGHT]->(b)");
    }

    // ===================================================================================================
    // 1. the wrong answer: SKIP and LIMIT apply to the one row a push-down produces
    // ===================================================================================================

    // Regression: #5715
    /**
     * The CSR push-down replaces the whole chain, so before this change the {@code SkipStep} and {@code LimitStep} of
     * the statement were never built and the count came back regardless. Neo4j applies both to the one-row aggregate
     * result: {@code LIMIT 0} and {@code SKIP 1} each return no rows.
     */
    @Test
    void skipAndLimitApplyToTheCsrCountPushDown() {
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c")).containsExactly(2L);

      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c LIMIT 0")).isEmpty();
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c SKIP 1")).isEmpty();
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c SKIP 5")).isEmpty();

      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c LIMIT 1")).containsExactly(2L);
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c SKIP 0 LIMIT 1")).containsExactly(2L);
    }

    // Regression: #5715
    /** The other push-down already answered these correctly - by giving up on them. It now keeps the fast path. */
    @Test
    void skipAndLimitApplyToTheTypeCountPushDown() {
      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c")).containsExactly((long) BIG);

      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c LIMIT 0")).isEmpty();
      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c SKIP 1")).isEmpty();

      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c LIMIT 1")).containsExactly((long) BIG);
      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c SKIP 0")).containsExactly((long) BIG);
    }

    // Regression: #5715
    /**
     * The values are evaluated rather than read off the statement, so a parameter is the case that would break if the
     * steps were built with the wrong context - and building them on the push-down path is the whole fix.
     */
    @Test
    void aParametrizedSkipAndLimitApplyToo() {
      final String query = "MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c SKIP $s LIMIT $l";
      assertThat(countsOf(query, Map.of("s", 0, "l", 1))).containsExactly(2L);
      assertThat(countsOf(query, Map.of("s", 0, "l", 0))).isEmpty();
      assertThat(countsOf(query, Map.of("s", 1, "l", 1))).isEmpty();

      final String typeCount = "MATCH (m:Big) RETURN count(m) AS c SKIP $s LIMIT $l";
      assertThat(countsOf(typeCount, Map.of("s", 0, "l", 1))).containsExactly((long) BIG);
      assertThat(countsOf(typeCount, Map.of("s", 1, "l", 1))).isEmpty();
    }

    // Regression: #5715
    /**
     * And the point of applying them rather than rejecting the statement that carries them: a count written with a
     * harmless {@code LIMIT 1} costs exactly what the same count costs without one.
     */
    @Test
    void aSkippedOrLimitedCountIsStillAnsweredByThePushDown() {
      for (final String query : List.of("MATCH (m:Big) RETURN count(m) AS c",
          "MATCH (m:Big) RETURN count(*) AS c",
          "MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c")) {
        final long plain = recordsReadBy(query);
        assertThat(recordsReadBy(query + " LIMIT 1")).as(query + " LIMIT 1").isEqualTo(plain);
        assertThat(recordsReadBy(query + " SKIP 1")).as(query + " SKIP 1").isEqualTo(plain);
      }
    }

    // Regression: #5715
    /**
     * {@code ORDER BY} cannot reorder a single row, but it is rejected rather than ignored: it is evaluated by the
     * ordinary pipeline, which is the only thing here that knows what an aggregate alias sorts by.
     */
    @Test
    void anOrderedCountIsStillCorrect() {
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c ORDER BY c")).containsExactly(2L);
      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c ORDER BY c DESC")).containsExactly((long) BIG);
      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c ORDER BY c LIMIT 0")).isEmpty();
    }

    // Regression: #5715
    /**
     * A push-down replaces the whole chain, so the query never reaches the optimizer - and {@code EXPLAIN} described it
     * by the physical plan the optimizer had built for it anyway, naming a plan the engine does not run. That gap
     * predates this issue, which widens it by sending the plainest counting queries down the fast path too.
     */
    @Test
    void explainDescribesThePlanThatActuallyRuns() {
      assertThat(explainOf("MATCH (m:Big) RETURN count(m) AS c")).contains("Count Push-Down", "TYPE COUNT");
      assertThat(explainOf("MATCH (m:Big) RETURN count(*) AS c")).contains("Count Push-Down");
      assertThat(explainOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c")).contains("Count Push-Down", "COUNT CHAIN");
      // The SKIP and LIMIT steps this issue added to the fast path are part of the plan, so they are described with it.
      assertThat(explainOf("MATCH (m:Big) RETURN count(m) AS c SKIP 1 LIMIT 2")).contains("SKIP", "LIMIT");
      // The early-out says why it can answer without reading.
      assertThat(explainOf("MATCH (a:Lonely)-[:NOSUCHTYPE]->(b:Lonely) RETURN count(*) AS c")).contains("CONSTANT COUNT");

      // A query no push-down claims is still described by whatever does run it.
      assertThat(explainOf("MATCH (m:Big) WHERE m.k <= 5 RETURN count(*) AS c")).doesNotContain("Count Push-Down");
    }

    // ===================================================================================================
    // 2. the simplest counting query there is now takes the fast path
    // ===================================================================================================

    // Regression: #5715
    /**
     * {@code tryCreateTypeCountOptimization} was only reachable from {@code buildExecutionStepsWithOrder}, which a
     * top-level query reaches only when the optimizer declines it. A single-label {@code MATCH ... RETURN count(v)}
     * satisfies the optimizer, so it scanned - while the identical body inside a subquery was answered in O(1).
     */
    @Test
    void aTopLevelTypeCountIsAnsweredByThePushDown() {
      assertThat(countsOf("MATCH (m:Big) RETURN count(m) AS c")).containsExactly((long) BIG);
      assertThat(recordsReadBy("MATCH (m:Big) RETURN count(m) AS c")).isZero();
      // The subquery body, which already had it, is unchanged.
      assertThat(recordsReadBy("RETURN COLLECT { MATCH (m:Big) RETURN count(m) } AS c")).isZero();
    }

    // Regression: #5715
    /**
     * {@code count(*)} on a single-node pattern fell between the two detectors: the type-count one required the
     * argument to name the MATCH variable, and every CSR detector requires at least one relationship. For a pattern
     * producing exactly one row per node the two counts are the same.
     */
    @Test
    void countStarOnASingleNodePatternIsAnsweredByThePushDown() {
      assertThat(countsOf("MATCH (m:Big) RETURN count(*) AS c")).containsExactly((long) BIG);
      assertThat(recordsReadBy("MATCH (m:Big) RETURN count(*) AS c")).isZero();

      // The variable is not needed when nothing names it.
      assertThat(countsOf("MATCH (:Big) RETURN count(*) AS c")).containsExactly((long) BIG);
      assertThat(recordsReadBy("MATCH (:Big) RETURN count(*) AS c")).isZero();

      assertThat(recordsReadBy("RETURN COLLECT { MATCH (m:Big) RETURN count(*) } AS c")).isZero();
    }

    // Regression: #5715
    /** What must keep scanning: a filter, a property, a second label and a non-vertex label are all still refused. */
    @Test
    void aCountThePushDownCannotAnswerStillScans() {
      assertThat(countsOf("MATCH (m:Big) WHERE m.k <= 5 RETURN count(*) AS c")).containsExactly(5L);
      assertThat(countsOf("MATCH (m:Big {k: 7}) RETURN count(*) AS c")).containsExactly(1L);
      assertThat(countsOf("MATCH (m:Big) RETURN count(m.k) AS c")).containsExactly((long) BIG);
      assertThat(countsOf("MATCH (m:LINKS) RETURN count(*) AS c")).containsExactly(0L);
      assertThat(countsOf("MATCH (m:NoSuchLabel) RETURN count(*) AS c")).containsExactly(0L);
    }

    // ===================================================================================================
    // 3. COUNT { } over a body whose row count is the match count
    // ===================================================================================================

    // Regression: #5715
    /**
     * A {@code COUNT { }} body with no {@code RETURN} of its own is normalised to one row per match, and the
     * expression counted those rows: a materialised scan for a number the type counter already holds.
     */
    @Test
    void countOverABodyThatProducesOneRowPerMatchIsAnsweredByThePushDown() {
      for (final String query : List.of(
          "RETURN COUNT { MATCH (m:Big) } AS c",
          "RETURN COUNT { (m:Big) } AS c",
          "RETURN COUNT { MATCH (m:Big) RETURN m } AS c",
          "RETURN COUNT { MATCH (m:Big) RETURN 1 } AS c")) {
        assertThat(scalarOf(query)).as(query).isEqualTo(BIG);
        assertThat(recordsReadBy(query)).as(query).isZero();
      }

      final String chain = "RETURN COUNT { MATCH (a:Q)-[:LINKS]->(b:Q) } AS c";
      assertThat(scalarOf(chain)).isEqualTo(2L);
    }

    // Regression: #5715
    /**
     * The widest bodies this accepts, pinned because they are outside the shape the other push-down takes - a
     * {@code RETURN} of exactly one count item - and nothing else says which way they go. No projection can add or drop
     * a row, so for an uncorrelated body the row count is the match count whatever it names.
     */
    @Test
    void aBodyProjectingSeveralItemsOrEverythingIsStillOneRowPerMatch() {
      for (final String query : List.of(
          "RETURN COUNT { MATCH (m:Big) RETURN * } AS c",
          "RETURN COUNT { MATCH (m:Big) RETURN m, m.k } AS c",
          "RETURN COUNT { MATCH (m:Big) RETURN m.k AS a, m.k AS b } AS c")) {
        assertThat(scalarOf(query)).as(query).isEqualTo(BIG);
        assertThat(recordsReadBy(query)).as(query).isZero();
      }
    }

    // Regression: #5715
    /** A body whose row count is not the match count keeps the ordinary pipeline, and its answer. */
    @Test
    void countOverABodyThatDoesNotProduceOneRowPerMatchIsNotPushedDown() {
      assertThat(scalarOf("RETURN COUNT { MATCH (m:Big) RETURN count(m) } AS c")).isEqualTo(1L);
      assertThat(scalarOf("RETURN COUNT { MATCH (m:Big) RETURN m LIMIT 7 } AS c")).isEqualTo(7L);
      assertThat(scalarOf("RETURN COUNT { MATCH (m:Big) RETURN m SKIP " + (BIG - 4) + " } AS c")).isEqualTo(4L);
      assertThat(scalarOf("RETURN COUNT { MATCH (m:Big) RETURN DISTINCT 1 } AS c")).isEqualTo(1L);
      assertThat(scalarOf("RETURN COUNT { MATCH (m:Big) WHERE m.k <= 5 } AS c")).isEqualTo(5L);
    }

    // Regression: #5715
    /** And a correlated body is still answered against the row it is correlated to, not against the whole type. */
    @Test
    void aCorrelatedCountBodyIsStillNotAnsweredByTheGlobalCount() {
      assertThat(countsOf("MATCH (q:Q {k: 1}) RETURN COUNT { (q)-[:LINKS]->(:Q) } AS c")).containsExactly(1L);
      assertThat(countsOf("MATCH (q:Q {k: 1}) RETURN COUNT { MATCH (q:Q) } AS c")).containsExactly(1L);
    }

    // ===================================================================================================
    // 4. a chain that cannot match anything is answered without reading anything
    // ===================================================================================================

    // Regression: #5715
    /**
     * The CSR push-down was applied unconditionally: 100 {@code :Lonely} vertices with no edge at all cost 200 record
     * reads to answer 0, and an edge type absent from the schema cost the same.
     */
    @Test
    void aChainThatCannotMatchIsAnsweredWithoutReadingAnything() {
      for (final String query : List.of(
          "MATCH (a:Lonely)-[:NOSUCHTYPE]->(b:Lonely) RETURN count(*) AS c",
          "MATCH (a:Lonely)-[:NOSUCHTYPE]->(b:Lonely)-[:LINKS]->(c:Q) RETURN count(*) AS c",
          "MATCH (a:Q)-[:LINKS]->(b:NoSuchLabel) RETURN count(*) AS c",
          "MATCH (a:NoSuchLabel)-[:LINKS]->(b:Q) RETURN count(*) AS c")) {
        assertThat(countsOf(query)).as(query).containsExactly(0L);
        assertThat(recordsReadBy(query)).as(query).isZero();
      }

      // The same answer through the other door, where the push-down is asked for a row count.
      final String body = "RETURN COUNT { MATCH (a:Lonely)-[:NOSUCHTYPE]->(b:Lonely) } AS c";
      assertThat(scalarOf(body)).isZero();
      assertThat(recordsReadBy(body)).isZero();
    }

    // Regression: #5715
    /**
     * A declared edge type with no record is not proven empty (light edges keep no record, #9389), so the answer is still 0 but it
     * is computed by the push-down instead of being known up front.
     */
    @Test
    void anEdgeTypeWithNoRecordIsCountedNotAssumedEmpty() {
      assertThat(countsOf("MATCH (a:Lonely)-[:ISOLATED]->(b:Lonely) RETURN count(*) AS c")).containsExactly(0L);
      assertThat(countsOf("MATCH (a:Lonely)-[:ISOLATED]->(b:Lonely)-[:LINKS]->(c:Q) RETURN count(*) AS c")).containsExactly(0L);
    }

    // Regression: #5715
    /**
     * The one type whose record count says nothing about whether it has instances. A LIGHTWEIGHT edge lives in the
     * vertices' edge lists and writes no record, so its counter is 0 while its edges are there to be counted: reading
     * that 0 as "cannot match" would turn the early-out into a wrong answer.
     */
    @Test
    void aLightweightEdgeTypeIsNeverTakenForAnEmptyOne() {
      assertThat(database.countType("LIGHT", true)).isZero();
      assertThat(countsOf("MATCH (a:Q)-[:LIGHT]->(b:Q) RETURN count(*) AS c")).containsExactly(1L);
      assertThat(rowCountOf("MATCH (a:Q)-[:LIGHT]->(b:Q) RETURN a.k AS c")).isEqualTo(1);
    }

    // Regression: #5715
    /** The early-out only fires when the answer must be 0: a chain that does match is untouched. */
    @Test
    void aChainThatCanMatchIsUnaffected() {
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) AS c")).containsExactly(2L);
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Q)-[:LINKS]->(c:Q) RETURN count(*) AS c")).containsExactly(1L);
    }

    // ===================================================================================================
    // 5. two wrong answers the same code had, both from a label the operator could not read
    // ===================================================================================================

    // Regression: #5715
    /**
     * Every CSR operator walks out from one labelled position of the pattern and enumerates that label's buckets. An
     * <b>unlabelled</b> anchor left it with no bucket set, which each operator read as an empty one and answered 0 -
     * for a pattern that does match. The push-down is not built for such a pattern any more.
     */
    @Test
    void anUnlabelledAnchorIsNotAnsweredWithZero() {
      assertThat(countsOf("MATCH (a)-[:LINKS]->(b) RETURN count(*) AS c")).containsExactly(2L);
      assertThat(countsOf("MATCH (a)-[:LINKS]->(b:Q) RETURN count(*) AS c")).containsExactly(2L);
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b) RETURN count(*) AS c")).containsExactly(2L);
      // The count is what the ordinary pipeline produces one row per.
      assertThat(rowCountOf("MATCH (a)-[:LINKS]->(b) RETURN a.k AS c")).isEqualTo(2);
    }

    // Regression: #5715
    /**
     * The mirror of it: a label declared on a hop but absent from the schema was read as "no filter" rather than as
     * "matches nothing", so the chain was counted unfiltered - 2 for a pattern the ordinary pipeline answers with no
     * row at all.
     */
    @Test
    void aHopLabelThatMatchesNothingIsNotIgnored() {
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:NoSuchLabel) RETURN count(*) AS c")).containsExactly(0L);
      assertThat(rowCountOf("MATCH (a:Q)-[:LINKS]->(b:NoSuchLabel) RETURN b.k AS c")).isZero();
      assertThat(countsOf("MATCH (a:Q)-[:LINKS]->(b:Lonely) RETURN count(*) AS c")).containsExactly(0L);
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    /** The {@code c} column of every row, as longs. An empty list is a query that returned no row at all. */
    private List<Long> countsOf(final String query) {
      return countsOf(query, Map.of());
    }

    private List<Long> countsOf(final String query, final Map<String, Object> parameters) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, parameters)) {
        while (rs.hasNext())
          values.add(((Number) rs.next().getProperty("c")).longValue());
      }
      return values;
    }

    /** The single {@code c} value of a one-row query. */
    private long scalarOf(final String query) {
      final List<Long> values = countsOf(query);
      assertThat(values).as(query).hasSize(1);
      return values.get(0);
    }

    /** The rendered execution plan of {@code EXPLAIN <query>}. */
    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }

    /** How many rows the query produced, whatever they hold. */
    private int rowCountOf(final String query) {
      int rows = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      return rows;
    }

    /** The records the query materialized: zero when the count was answered from the counter or the CSR arrays. */
    private long recordsReadBy(final String query) {
      final long before = readRecords();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          row.getPropertyNames();
        }
      }
      return readRecords() - before;
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }
  }
}
