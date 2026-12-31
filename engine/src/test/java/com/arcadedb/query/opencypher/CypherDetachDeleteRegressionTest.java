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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.StripedEdgeList;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.executor.steps.DeleteStep;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.ExecutionStep;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for openCypher DETACH DELETE: the cascade of relationships, hubs, a node the MATCH is still traversing,
 * variable-length and TRAIL patterns.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherDetachDeleteRegressionTest {
  /**
   * Regression test for GitHub issue #11688: a relationship removed by the cascade of a DETACH DELETE of one of its
   * endpoints must be treated as deleted for the rest of the query, exactly as a relationship removed by an explicit
   * {@code DELETE r}: reading one of its properties raises {@code DeletedEntityAccess} and rolls the statement back.
   */
  @Nested
  class DetachDeleteCascade {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-detach-delete-cascade-11688").create();
      database.getSchema().createVertexType("Node");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Node {id:1,v:1,s:'a',b:true,l:[1,2]})
          CREATE (b:Node {id:2,v:2,s:'b',b:false,l:[]})
          CREATE (c:Node {id:3,v:3,s:'c',b:true,l:[3]})
          CREATE (a)-[:R {k:1}]->(b)
          CREATE (b)-[:R {k:2}]->(c)"""));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #11688
    @Test
    void directDeleteOfTheRelationshipThenPropertyReadIsRejected() {
      assertThatThrownBy(() -> database.transaction(() -> drain("MATCH ()-[r:R]->() DELETE r RETURN r.k AS rk")))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("DeletedEntityAccess");

      assertCounts(3, 2);
    }

    // Regression: #11688
    @Test
    void detachDeleteOfTheTargetThenPropertyReadOfTheCascadedRelationshipIsRejected() {
      assertThatThrownBy(() -> database.transaction(
          () -> drain("MATCH (a:Node {id:2})-[r:R]->(b:Node {id:3}) DETACH DELETE b RETURN r.k AS rk")))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("DeletedEntityAccess");

      // the statement is rolled back with the failed read, as the direct DELETE r path is
      assertCounts(3, 2);
    }

    // Regression: #11688
    @Test
    void detachDeleteOfTheSourceThenPropertyReadOfTheCascadedRelationshipIsRejected() {
      assertThatThrownBy(() -> database.transaction(
          () -> drain("MATCH (a:Node {id:2})-[r:R]->(b:Node {id:3}) DETACH DELETE a RETURN r.k AS rk")))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("DeletedEntityAccess");

      assertCounts(3, 2);
    }

    // Regression: #11688
    @Test
    void detachDeleteThenReturnOfTheCascadedRelationshipMatchesTheDirectDeletePath() {
      final List<Object> direct = new ArrayList<>();
      database.begin();
      try (final ResultSet rs = database.command("opencypher", "MATCH (:Node {id:2})-[r:R]->(:Node {id:3}) DELETE r RETURN r")) {
        while (rs.hasNext())
          direct.add(rs.next().getProperty("r"));
      } finally {
        database.rollback();
      }
      assertCounts(3, 2);

      final List<Object> cascaded = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (a:Node {id:2})-[r:R]->(b:Node {id:3}) DETACH DELETE b RETURN r")) {
          while (rs.hasNext())
            cascaded.add(rs.next().getProperty("r"));
        }
      });

      assertThat(cascaded).hasSize(1);
      assertThat(direct).hasSize(1);
      assertThat(String.valueOf(cascaded.getFirst())).isEqualTo(String.valueOf(direct.getFirst()));
      // node c and the relationship b->c are gone, a->b survives
      assertCounts(2, 1);
      assertThat(edgeKeys()).containsExactly(1L);
    }

    // Regression: #11688
    @Test
    void typeOfTheCascadedRelationshipIsStillReadable() {
      final List<Object> types = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (a:Node {id:2})-[r:R]->(b:Node {id:3}) DETACH DELETE b RETURN type(r) AS t")) {
          while (rs.hasNext())
            types.add(rs.next().getProperty("t"));
        }
      });
      assertThat(types).containsExactly("R");
      assertCounts(2, 1);
    }

    // Regression: #11688
    @Test
    void cascadeOverAHubWithIncomingAndOutgoingRelationshipsMarksEveryBoundRelationship() {
      database.transaction(() -> database.command("opencypher", """
          MATCH (b:Node {id:2})
          CREATE (x:Node {id:10})-[:R {k:10}]->(b)
          CREATE (y:Node {id:11})-[:R {k:11}]->(b)
          CREATE (b)-[:R {k:12}]->(:Node {id:12})
          CREATE (b)-[:R {k:13}]->(:Node {id:13})"""));
      assertCounts(7, 6);

      // every row binds a different relationship of the hub, in either direction: all of them went with it
      assertThatThrownBy(() -> database.transaction(
          () -> drain("MATCH (h:Node {id:2})-[r:R]-(o) DETACH DELETE h RETURN r.k AS rk")))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("DeletedEntityAccess");
      assertCounts(7, 6);

      // the cascade removed exactly the hub's six relationships, and a relationship not touching it is still readable
      database.transaction(() -> database.command("opencypher", "MATCH (a:Node {id:1}), (c:Node {id:3}) CREATE (a)-[:R {k:99}]->(c)"));
      final List<Object> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (h:Node {id:2})-[r:R]-(o)
            WITH h, collect(r) AS rels
            MATCH (:Node {id:1})-[keep:R {k:99}]->(:Node {id:3})
            DETACH DELETE h
            RETURN keep.k AS kk, size(rels) AS n""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            rows.add(((Number) row.getProperty("kk")).longValue());
            rows.add(((Number) row.getProperty("n")).longValue());
          }
        }
      });
      assertThat(rows).containsExactly(99L, 6L);
      assertCounts(6, 1);
      assertThat(edgeKeys()).containsExactly(99L);
    }

    // Regression: #11688
    @Test
    void relationshipNotTouchedByTheCascadeStaysReadable() {
      final List<Object> keys = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (a:Node {id:1})-[r:R]->(b:Node {id:2}), (c:Node {id:3}) DETACH DELETE c RETURN r.k AS rk")) {
          while (rs.hasNext())
            keys.add(((Number) rs.next().getProperty("rk")).longValue());
        }
      });
      assertThat(keys).containsExactly(1L);
      assertCounts(2, 1);
    }

    private void drain(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }

    private List<Object> edgeKeys() {
      final List<Object> keys = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:R]->() RETURN r.k AS k ORDER BY k")) {
        while (rs.hasNext())
          keys.add(((Number) rs.next().getProperty("k")).longValue());
      }
      return keys;
    }

    private void assertCounts(final long nodes, final long edges) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).as("node count").isEqualTo(nodes);
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r]->() RETURN count(r) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).as("relationship count").isEqualTo(edges);
      }
    }
  }

  /**
   * Regression tests for GitHub issue #11681: openCypher {@code DETACH DELETE} of a vertex deleted each relationship with
   * {@code edge.delete()}, which also removed it from the deleted vertex's own edge list. On a hub that list is a
   * {@link StripedEdgeList}, and every removal scanned a stripe's segments for the entry, so the statement grew faster than the
   * number of relationships (3.9 s against 0.34 s for SQL {@code DELETE} at 48,000). The lists of the vertex are dropped
   * wholesale a moment later by {@code GraphEngine.deleteVertex}, which since #5760 disconnects each edge from its far endpoint
   * only.
   * <p>
   * The hub here carries every shape DETACH DELETE has to count: regular relationships in both directions (enough of them to
   * promote its incoming list to the striped layout), lightweight ones, a self-loop, parallel lightweight twins (#10008) and
   * relationships of a unidirectional type that only their source stores (#8676).
   */
  @Nested
  class DetachDeleteHub extends TestHelper {
    private static final int CHUNKS     = 600;
    private static final int LINKED     = 300;
    private static final int TWINS      = 3;
    private static final int UNI        = 5;
    // EVERY RELATIONSHIP OF THE HUB: OF_RECORD IN, LINK OUT, ITS EXTRA TWINS, THE SELF-LOOP, UNI IN
    private static final int HUB_DEGREE = CHUNKS + LINKED + TWINS + 1 + UNI;

    private int savedThreshold;
    private RID hub;

    @BeforeEach
    void promoteEarly() {
      savedThreshold = GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.getValueAsInteger();
      GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(256);
    }

    @AfterEach
    void restoreThreshold() {
      GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(savedThreshold);
    }

    // Regression: #11681
    @Test
    void detachDeleteOfAHubLeavesNoReferenceAndCountsEachRelationshipOnce() {
      buildHub();

      final QueryStatistics stats = detachDeleteHub();
      assertThat(stats.getNodesDeleted()).isEqualTo(1);
      assertThat(stats.getRelationshipsDeleted()).isEqualTo(HUB_DEGREE);

      assertThat(count("MATCH (c:Chunk)-[:OF_RECORD]->() RETURN count(*) AS n")).isZero();
      assertThat(count("MATCH (c:Chunk)<-[:LINK]-() RETURN count(*) AS n")).isZero();
      assertThat(count("MATCH (c:Chunk)-[:UNI]->() RETURN count(*) AS n")).isZero();
      assertThat(count("MATCH (r:Record) RETURN count(*) AS n")).isZero();
      database.transaction(() -> {
        assertThat(database.countType("OF_RECORD", false)).isZero();
        assertThat(database.countType("UNI", false)).isZero();
        assertThat(database.existsRecord(hub)).isFalse();
        final Iterator<Vertex> chunks = database.iterateType("Chunk", false);
        while (chunks.hasNext()) {
          final Vertex chunk = chunks.next();
          assertThat(chunk.countEdges(Vertex.DIRECTION.BOTH)).as("edges left on " + chunk.getIdentity()).isZero();
        }
      });
      assertIntegrityClean();
    }

    // Regression: #11681
    /**
     * The cost check, without a clock: every relationship is reported to the delete listeners once, and when each of them is,
     * the hub still lists everything it listed before the statement. Removing each relationship from the hub's own list first
     * (the superlinear work of the issue) shrinks the hub's degree from one report to the next.
     */
    @Test
    void theHubsOwnListsAreNotEditedPerRelationship() {
      buildHub();
      final long[] degreeBefore = new long[1];
      database.transaction(() -> degreeBefore[0] = hubDegree());

      final List<Long> degreeSeenAtEachEdgeDelete = new ArrayList<>();
      final BeforeRecordDeleteListener probe = record -> {
        if (record instanceof Edge)
          degreeSeenAtEachEdgeDelete.add(hubDegree());
        return true;
      };
      database.getEvents().registerListener(probe);
      final QueryStatistics stats;
      try {
        stats = detachDeleteHub();
      } finally {
        database.getEvents().unregisterListener(probe);
      }

      assertThat(stats.getRelationshipsDeleted()).isEqualTo(HUB_DEGREE);
      assertThat(degreeSeenAtEachEdgeDelete).as("each relationship is deleted, and reported, exactly once").hasSize(HUB_DEGREE);
      assertThat(degreeSeenAtEachEdgeDelete).as("the hub's own lists are dropped whole, not edited per relationship")
          .containsOnly(degreeBefore[0]);
      assertIntegrityClean();
    }

    // Regression: #11681
    /**
     * One statement reaching the same relationships from both endpoints, or as a vertex's relationship and as a bound one: each
     * is counted once, the lightweight twins as many times as there are twins.
     */
    @Test
    void aRelationshipReachedTwiceInOneStatementIsCountedOnce() {
      createSchema();
      createPair();
      QueryStatistics stats = stats("MATCH (a:Record {id: 'a'})-[r]-(b:Chunk {n: -1}) DETACH DELETE a, b");
      assertThat(stats.getNodesDeleted()).isEqualTo(2);
      assertThat(stats.getRelationshipsDeleted()).isEqualTo(4);

      createPair();
      stats = stats("MATCH (a:Record {id: 'a'})-[r]-(b:Chunk {n: -1}) DETACH DELETE a, r");
      assertThat(stats.getNodesDeleted()).isEqualTo(1);
      assertThat(stats.getRelationshipsDeleted()).isEqualTo(4);

      createPair();
      stats = stats("MATCH (a:Record {id: 'a'})-[r]-(b:Chunk {n: -1}) DETACH DELETE r, b, a");
      assertThat(stats.getNodesDeleted()).isEqualTo(2);
      assertThat(stats.getRelationshipsDeleted()).isEqualTo(4);

      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS n")).isZero();
      assertIntegrityClean();
    }

    // Regression: #11681
    /** The FOREACH deferred flush shares the helper: same counts, one listener report per relationship, hub lists dropped whole. */
    @Test
    void foreachDetachDeleteOfAHubCountsEachRelationshipOnce() {
      buildHub();
      final long[] degreeBefore = new long[1];
      database.transaction(() -> degreeBefore[0] = hubDegree());

      final List<Long> degreeSeenAtEachEdgeDelete = new ArrayList<>();
      final BeforeRecordDeleteListener probe = record -> {
        if (record instanceof Edge)
          degreeSeenAtEachEdgeDelete.add(hubDegree());
        return true;
      };
      database.getEvents().registerListener(probe);
      final QueryStatistics stats;
      try {
        stats = stats("MATCH (r:Record {id: 'r0'}) WITH collect(r) AS xs FOREACH (x IN xs | DETACH DELETE x)");
      } finally {
        database.getEvents().unregisterListener(probe);
      }

      assertThat(stats.getNodesDeleted()).isEqualTo(1);
      assertThat(stats.getRelationshipsDeleted()).isEqualTo(HUB_DEGREE);
      assertThat(degreeSeenAtEachEdgeDelete).hasSize(HUB_DEGREE);
      assertThat(degreeSeenAtEachEdgeDelete).containsOnly(degreeBefore[0]);
      assertThat(count("MATCH (r:Record) RETURN count(*) AS n")).isZero();
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS n")).isZero();
      assertIntegrityClean();
    }

    // Regression: #11681
    /** Both endpoints of the same relationships in one FOREACH batch: each relationship is counted once. */
    @Test
    void foreachDetachDeleteOfBothEndpointsCountsEachRelationshipOnce() {
      createSchema();
      createPair();
      final QueryStatistics stats = stats(
          "MATCH (a:Record {id: 'a'}), (b:Chunk {n: -1}) WITH collect(a) + collect(b) AS xs FOREACH (x IN xs | DETACH DELETE x)");
      assertThat(stats.getNodesDeleted()).isEqualTo(2);
      assertThat(stats.getRelationshipsDeleted()).isEqualTo(4);
      assertThat(count("MATCH (n) RETURN count(n) AS n")).isZero();
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS n")).isZero();
      assertIntegrityClean();
    }

    private void createSchema() {
      database.command("sql", "CREATE VERTEX TYPE Record");
      database.command("sql", "CREATE VERTEX TYPE Chunk");
      database.command("sql", "CREATE EDGE TYPE OF_RECORD");
      database.command("sql", "CREATE EDGE TYPE LINK LIGHTWEIGHT");
      database.command("sql", "CREATE EDGE TYPE UNI UNIDIRECTIONAL");
    }

    /** a -[:OF_RECORD]-> b, and two lightweight twins a -[:LINK]-> b, plus a unidirectional b -[:UNI]-> a. */
    private void createPair() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Record {id: 'a'}), (b:Chunk {n: -1})
          CREATE (a)-[:OF_RECORD]->(b), (a)-[:LINK]->(b), (a)-[:LINK]->(b), (b)-[:UNI]->(a)"""));
    }

    private void buildHub() {
      createSchema();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Record {id: 'r0'})");
        database.command("opencypher",
            "MATCH (r:Record {id: 'r0'}) UNWIND range(0, $last) AS i CREATE (:Chunk {n: i})-[:OF_RECORD]->(r)",
            Map.of("last", CHUNKS - 1));
        database.command("opencypher", "MATCH (r:Record {id: 'r0'}), (c:Chunk) WHERE c.n < $linked CREATE (r)-[:LINK]->(c)",
            Map.of("linked", LINKED));
        database.command("opencypher",
            "MATCH (r:Record {id: 'r0'}), (c:Chunk {n: 0}) UNWIND range(1, $twins) AS k CREATE (r)-[:LINK]->(c)",
            Map.of("twins", TWINS));
        database.command("opencypher", "MATCH (r:Record {id: 'r0'}) CREATE (r)-[:OF_RECORD]->(r)");
        database.command("opencypher", "MATCH (r:Record {id: 'r0'}), (c:Chunk) WHERE c.n < $uni CREATE (c)-[:UNI]->(r)",
            Map.of("uni", UNI));
      });
      database.transaction(() -> {
        try (final ResultSet rs = database.query("opencypher", "MATCH (r:Record {id: 'r0'}) RETURN r")) {
          hub = rs.next().<Vertex>getProperty("r").getIdentity();
        }
        // THE PRECONDITION: WITHOUT PROMOTION THE HUB'S LIST IS A PLAIN CHAIN, NOT THE STRIPED ONE OF THE ISSUE
        final GraphEngine engine = ((DatabaseInternal) database).getGraphEngine();
        assertThat(engine.getEdgeHeadChunk((VertexInternal) hub.asVertex(), Vertex.DIRECTION.IN)).isInstanceOf(
            StripedEdgeList.class);
        assertThat(count("MATCH (r:Record {id: 'r0'})-[:LINK]->(c:Chunk {n: 0}) RETURN count(*) AS n")).isEqualTo(TWINS + 1);
      });
    }

    private QueryStatistics detachDeleteHub() {
      return stats("MATCH (r:Record {id: 'r0'}) DETACH DELETE r");
    }

    private QueryStatistics stats(final String cypher) {
      final QueryStatistics[] stats = new QueryStatistics[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext())
            rs.next();
          stats[0] = rs.getStatistics().orElseThrow();
        }
      });
      return stats[0];
    }

    private long hubDegree() {
      return database.lookupByRID(hub, true).asVertex().countEdges(Vertex.DIRECTION.BOTH);
    }

    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return ((Number) rs.next().getProperty("n")).longValue();
      }
    }

    private void assertIntegrityClean() {
      try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(longProperty(row, "totalErrors")).as("check database: " + row.toJSON()).isZero();
          assertThat(longProperty(row, "totalWarnings")).as("check database: " + row.toJSON()).isZero();
        }
      }
    }

    private static long longProperty(final Result row, final String name) {
      final Object value = row.getProperty(name);
      return value == null ? 0L : ((Number) value).longValue();
    }
  }

  /**
   * Regression test for issue #12254: a {@code DETACH DELETE} of a node bound by a relationship pattern ran on the
   * streaming path, so the first row deleted every relationship of the anchor while the MATCH was still walking the
   * anchor's edge list. The walk then stopped early and the remaining rows were never produced:
   * {@code MATCH (a {k:0})-[r]->(b) DETACH DELETE a, b} over 500 relationships deleted 166 nodes and answered 200, and a
   * {@code SET} on {@code b} in the same statement reached a third of them. Neo4j reads the MATCH to completion first.
   * <p>
   * Every consumer of the rows of such a MATCH carries the hazard, not only a DELETE written right after it: a WITH, an UNWIND,
   * a FOREACH body and a CALL subquery body hand the entity on while the walk is still open, so each of them is covered, and so
   * is the statement that reaches a node only through a relationship variable ({@code endNode(r)}).
   */
  @Nested
  class DetachDeleteTraversedNode extends TestHelper {
    private static final int FAN_OUT = 500;

    private void createFan() {
      createFan(FAN_OUT);
    }

    /** One vertex k = 0 with a relationship to each of the {@code fanOut} vertices k = 1..fanOut. */
    private void createFan(final int fanOut) {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("F");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, " + fanOut + ") AS i CREATE (:V {k: i})");
        database.command("opencypher", "MATCH (a:V {k: 0}), (b:V) WHERE b.k > 0 CREATE (a)-[:F]->(b)");
      });
      assertThat(countVertices()).isEqualTo(fanOut + 1);
    }

    private long countEdges() {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM F")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long countVertices() {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM V")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long countWithX() {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM V WHERE x = 1")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long rowsOf(final String cypher) {
      final long[] rows = { 0 };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext()) {
            rs.next();
            rows[0]++;
          }
        }
      });
      return rows[0];
    }

    // Regression: #12254
    @Test
    void detachDeleteOfAnchorAndNeighboursDeletesEveryMatchedNode() {
      createFan();
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r]->(b) DETACH DELETE a, b RETURN b")).isEqualTo(FAN_OUT);
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void reversedPatternDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (b)<-[r]-(a:V {k: 0}) DETACH DELETE a, b");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void countOfMatchedNeighboursIsNotCutShort() {
      createFan();
      final long[] count = { -1 };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (a:V {k: 0})-[r]->(b) DETACH DELETE a RETURN count(b) AS c")) {
          count[0] = rs.next().<Number>getProperty("c").longValue();
        }
      });
      assertThat(count[0]).isEqualTo(FAN_OUT);
      assertThat(countVertices()).isEqualTo(FAN_OUT);
    }

    // Regression: #12254
    @Test
    void setBeforeDetachDeleteReachesEveryNeighbour() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) SET b.x = 1 DETACH DELETE a");
      assertThat(countWithX()).isEqualTo(FAN_OUT);
      assertThat(countVertices()).isEqualTo(FAN_OUT);
    }

    // Regression: #12254
    @Test
    void setAfterDetachDeleteReachesEveryNeighbour() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) DETACH DELETE a SET b.x = 1");
      assertThat(countWithX()).isEqualTo(FAN_OUT);
    }

    // Regression: #12254
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void detachDeleteAfterWithPassthroughDeletesEveryMatchedNode(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      createFan();
      rowsOf(clauseBefore + "MATCH (a:V {k: 0})-[r]->(b) WITH a, b DETACH DELETE a, b");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void secondDetachDeleteAfterWithDeletesEveryNeighbour() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) DETACH DELETE a WITH b DETACH DELETE b");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** A list projection of the traversed nodes carries the hazard of the nodes it holds. */
    @Test
    void detachDeleteOfListProjectionDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r:F]->(b) WITH [a, b] AS victims DETACH DELETE victims");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** Neo4j deletes y and z: both rows of the chain x->y->z are read before either target is deleted. */
    @Test
    void chainDetachDeleteOfTargetsMatchesNeo4j() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("F");
      database.transaction(() -> database.command("opencypher",
          "CREATE (:V {k: 'x'})-[:F]->(:V {k: 'y'})-[:F]->(:V {k: 'z'})"));
      rowsOf("MATCH (a:V)-[r]->(b:V) DETACH DELETE b");
      final List<String> left = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT k FROM V ORDER BY k")) {
        while (rs.hasNext())
          left.add(rs.next().getProperty("k"));
      }
      assertThat(left).containsExactly("x");
    }

    // Regression: #12254
    /** A node-only MATCH keeps the streaming path: nothing it reads is reached by the DETACH of another row. */
    @Test
    void nodeOnlyDetachDeleteStillDeletesEverything() {
      createFan();
      rowsOf("MATCH (n:V) DETACH DELETE n");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** Both ends labelled: the statement is planned by the optimizer, whose DeleteStep has its own construction site. */
    @Test
    void labelledEndsPlannedByTheOptimizerDeleteEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r:F]->(b:V) DETACH DELETE a, b");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void pathVariableTargetDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH p = (a:V {k: 0})-[r]->(b) DETACH DELETE p");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** The UNWIND hands the nodes on one at a time while the walk behind it is still open. */
    @Test
    void unwindOfTraversedNodesDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) UNWIND [a, b] AS victim DETACH DELETE victim");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void unwindOfAListProjectedByAWithDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) WITH [a, b] AS victims UNWIND victims AS victim DETACH DELETE victim");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** The body of a FOREACH deletes per row, behind the walk of the MATCH that feeds it. */
    @Test
    void foreachBodyDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) FOREACH (victim IN [a, b] | DETACH DELETE victim)");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void foreachBodyNamingTheMatchedNodesDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) FOREACH (i IN [1] | DETACH DELETE a, b)");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** The body of a CALL subquery runs once per row of the walk behind it. */
    @Test
    void callSubqueryBodyDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) CALL (a, b) { DETACH DELETE a, b }");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    @Test
    void implicitImportSubqueryBodyDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) CALL { WITH a, b DETACH DELETE a, b }");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** The far end is anonymous: it is reached through the relationship variable, which names no node variable. */
    @Test
    void anonymousEndpointReachedThroughAnAliasIsDeletedForEveryRelationship() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->() WITH endNode(r) AS b DETACH DELETE b");
      assertThat(countVertices()).isEqualTo(1);
    }

    // Regression: #12254
    @Test
    void anonymousEndpointReachedThroughAnAliasKeepsTheRowsAfterTheDelete() {
      createFan();
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r]->() WITH a, endNode(r) AS b DETACH DELETE a RETURN b")).isEqualTo(FAN_OUT);
      assertThat(countVertices()).isEqualTo(FAN_OUT);
    }

    // Regression: #12254
    /** A WITH item that is no entity (b.k) does not end the walk: the rows behind it are still produced one at a time. */
    @Test
    void withOfAScalarComputedFromTheNeighbourKeepsEveryRow() {
      createFan();
      assertThat(rowsOf("MATCH (a:V {k: 0})-[r]->(b) WITH a, b.k AS m DETACH DELETE a RETURN m")).isEqualTo(FAN_OUT);
      assertThat(countVertices()).isEqualTo(FAN_OUT);
    }

    // Regression: #12254
    /**
     * The node deleted is bound by a node-only MATCH of a later segment, fed by the rows of the walk: it names none of the
     * variables of the relationship pattern, and its DETACH still removes the relationships the walk has not reached.
     */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void nodeOnlyMatchAfterAWithFedByTheWalkDeletesEveryNeighbour(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      createFan();
      rowsOf(clauseBefore + "MATCH (a:V {k: 0})-[r]->(b) WITH b MATCH (n:V) WHERE n.k = b.k DETACH DELETE n");
      assertThat(countVertices()).isEqualTo(1);
    }

    // Regression: #12254
    /**
     * The mixed graph of the report: several vertex and edge types, a hub of 4,500 relationships and a WHERE on the far end.
     * The report saw a RecordNotFoundException on its own graph; this fixture does not reproduce that error without the guard,
     * so it pins the result of the eager read on a hub of several types: only the hub and the matched neighbours go.
     */
    @Test
    void hubOfSeveralTypesWithAWhereOnTheFarEndDeletesEveryMatchedNode() {
      database.getSchema().createVertexType("V");
      database.getSchema().createVertexType("W");
      database.getSchema().createEdgeType("F");
      database.getSchema().createEdgeType("G");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, 3000) AS i CREATE (:V {k: i})");
        database.command("opencypher", "UNWIND range(1, 1500) AS i CREATE (:W {k: i})");
        database.command("opencypher", "MATCH (a:V {k: 0}), (b:V) WHERE b.k > 0 CREATE (a)-[:F]->(b)");
        database.command("opencypher", "MATCH (a:V {k: 0}), (b:W) CREATE (a)-[:G]->(b)");
      });
      rowsOf("MATCH (a {k: 0})-[r]->(b) WHERE b.k < 30 DETACH DELETE a, b");
      // the hub and the 29 + 29 neighbours with k < 30 are gone, nothing else
      assertThat(countVertices()).isEqualTo(3001 - 1 - 29);
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM W")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1500 - 29);
      }
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM F")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #12254
    /**
     * The relationship deleted is an entry of the edge list the first MATCH is still walking, read again by the second MATCH
     * for every row of the first: reading the rows first is what keeps all 50 x 50 of them (the streaming path answered 100).
     * A delete that names only the relationships of its own segment is streaming only while no earlier walk is open.
     */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void relationshipDeletedBehindAnEarlierOpenWalkKeepsEveryRow(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      createFan(50);
      assertThat(rowsOf(clauseBefore + "MATCH (a:V {k: 0})-[:F]->(b) WITH a MATCH (a)-[s:F]->(c) DETACH DELETE s RETURN 1 AS one"))
          .isEqualTo(2500);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12254
    /** A WITH that sorts reads the walk to the end, like one that aggregates: what follows it is decided on its own. */
    @Test
    void deleteAfterASortingWithDeletesEveryMatchedNode() {
      createFan();
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) WITH a, b ORDER BY b.k DETACH DELETE a, b");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** Deleting the matched relationship itself never disturbs the walk: it stays on the streaming path. */
    @Test
    void relationshipOnlyDetachDeleteKeepsStreaming() {
      createFan();
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) DETACH DELETE r");
      assertThat(countVertices()).isEqualTo(FAN_OUT + 1);
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:F]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #12254
    /** Reading the rows first is what bounds a node delete by the heap limit: the same cap fails it where it spares the one above. */
    @Test
    void nodeDetachDeleteBehindARelationshipPatternReadsItsRowsUnderTheHeapLimit() {
      createFan();
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      assertThatThrownBy(() -> rowsOf("MATCH (a:V {k: 0})-[r]->(b) DETACH DELETE b"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
      assertThat(countVertices()).as("the failed delete was rolled back").isEqualTo(FAN_OUT + 1);
    }

    // Regression: #12254
    @Test
    void nodeOnlyDetachDeleteKeepsStreamingUnderTheHeapLimit() {
      createFan();
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      rowsOf("MATCH (n:V) DETACH DELETE n");
      assertThat(countVertices()).isZero();
    }

    // Regression: #12254
    /** A DELETE without DETACH refuses a node that still has a relationship: it has no walk to race and keeps streaming. */
    @Test
    void plainDeleteOfTheRelationshipsKeepsStreamingUnderTheHeapLimit() {
      createFan();
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) DELETE r");
      assertThat(countVertices()).isEqualTo(FAN_OUT + 1);
      assertThat(countEdges()).isZero();
    }

    // Regression: #12254
    /** An aggregating WITH drains the walk before it emits its first row: what follows it streams again. */
    @Test
    void deleteAfterAnAggregatingWithKeepsStreamingUnderTheHeapLimit() {
      createFan();
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      rowsOf("MATCH (a:V {k: 0})-[r]->(b) WITH count(*) AS c MATCH (n:V) DETACH DELETE n");
      assertThat(countVertices()).isZero();
    }
  }

  /**
   * Regression test for GitHub issue #7149: a 2-hop variable-length traversal whose rows repeat the same node,
   * followed by {@code SET} and {@code DETACH DELETE} on that node, reported a transaction deadlock to a single
   * client ({@code Neo.TransientError.Transaction.DeadlockDetected} over Bolt).
   * <p>
   * Two independent defects met on that query. The traversal is now read to completion before the first deletion is
   * applied (the eager gate widened for issue #7023), so every {@code SET} lands while its node is still there -
   * which is what Neo4j's own Eager operator does for the same shape. And underneath, a write to a record the same
   * transaction had already deleted is now dropped rather than queued for a commit that reported it as a conflict
   * with a concurrent transaction that never existed - see
   * {@link com.arcadedb.database.TransactionRetryAndRollbackTest.UpdateAfterDeleteInSameTx}.
   * <p>
   * The graph is the reporter's: 128 nodes and 72 relationships, chosen so the 2-hop pattern yields 222 rows over
   * 128 nodes and therefore binds most nodes from several rows.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class VarLengthDetachDelete {
    private static final String EDGES = "[[14,126],[72,112],[13,11],[57,54],[2,105],[64,13],[123,26],[60,75],[101,2],[70,51],"
        + "[59,2],[33,113],[73,52],[94,46],[73,93],[93,104],[64,41],[33,38],[27,72],[118,118],[85,24],[85,67],[51,89],[19,38],"
        + "[113,22],[59,78],[0,33],[76,76],[78,64],[15,16],[95,95],[9,38],[2,2],[67,2],[126,87],[42,86],[54,54],[48,101],"
        + "[107,50],[85,39],[116,13],[101,47],[5,84],[123,81],[93,26],[107,127],[57,116],[10,57],[65,65],[101,81],[22,22],"
        + "[65,65],[117,116],[27,42],[116,116],[26,93],[41,5],[35,38],[57,71],[86,47],[67,84],[107,124],[98,110],[67,28],"
        + "[48,48],[72,17],[52,95],[123,2],[93,127],[52,65],[98,105],[13,5]]";

    private Database database;

    @BeforeEach
    void setUp() {
      // No pre-created schema, exactly as the reporter's clean database: the Cypher setup creates every type.
      database = new DatabaseFactory("./target/databases/testopencypher-7149-detach-delete").create();
      database.command("opencypher", "UNWIND range(0, 127) AS id CREATE (:N {id: id})").close();
      database.command("opencypher",
          "UNWIND " + EDGES + " AS e MATCH (a {id: e[0]}), (b {id: e[1]}) CREATE (a)-[:R]->(b)").close();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private int countRows(final String query) {
      int rows = 0;
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
      return rows;
    }

    private long countNodes(final String label) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + ") RETURN count(n) AS c")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    /**
     * The state every successful run of the reproduction must leave behind: the 57 nodes the 2-hop pattern binds are
     * gone with their relationships, the 71 that no 2-hop path reaches are untouched, and no surviving node carries
     * the marker - a marked survivor would mean a node was written and then NOT deleted.
     */
    private void assertEveryTraversedNodeWasDeleted() {
      assertThat(countNodes("N")).as("only the nodes no 2-hop path reaches survive").isEqualTo(71);
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:N) WHERE n.marker IS NOT NULL RETURN count(n) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).as("no marked node survived the delete").isZero();
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (a)-[*2]-() RETURN count(a) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).as("no 2-hop path is left").isZero();
      }
    }

    // Regression: #7149
    @Test
    void controlWithoutDetachDeleteReturnsEveryTwoHopPath() {
      // The issue's control case: the reporter measured 256 rows, but that count walked each of the graph's self-loops
      // twice, once from each of its node's lists. An undirected pattern takes a self-loop once (the openCypher TCK's
      // "undirected match in self-relationship graph", and what the fixed-length (n2)-[]-()-[]-() always answered), so
      // the 2-hop paths are 222 (issue #8537). They still bind the same node from several rows, which is what the
      // reproduction below needs.
      assertThat(countRows("""
          MERGE (:DeadlockProbe {id: 999995})
          MATCH p0 = (n2) -[*2]-()
          SET n2.marker = 'probe'
          RETURN null AS alias0""")).isEqualTo(222);
    }

    // Regression: #7149
    @Test
    void varLengthTraversalFollowedByDetachDeleteCompletes() {
      // The issue's reproduction, verbatim. Pre-fix: ConcurrentModificationException ("... was deleted by a
      // concurrent transaction"), retried arcadedb.txRetries times and reported as DeadlockDetected over Bolt.
      assertThat(countRows("""
          MERGE (:DeadlockProbe {id: 999995})
          MATCH p0 = (n2) -[*2]-()
          SET n2.marker = 'probe'
          DETACH DELETE n2
          CALL merge.node(['Person'], {name: 'ArcadeGenerated'}, {name: 'ArcadeGenerated'}) YIELD node AS alias3
          RETURN null AS alias0""")).isEqualTo(222);

      assertEveryTraversedNodeWasDeleted();
      assertThat(countNodes("Person")).as("the procedure merged one node, not one per row").isEqualTo(1);
    }

    // Regression: #7149
    @Test
    void varLengthTraversalFollowedByDetachDeleteCompletesInsideAnExplicitTransaction() {
      // The same statement inside a caller-owned transaction: the deferred write reaches a commit the statement does
      // not own, so nothing about the drop of a write to an already-deleted record may depend on who commits.
      database.transaction(() -> assertThat(countRows("""
          MERGE (:DeadlockProbe {id: 999995})
          MATCH p0 = (n2) -[*2]-()
          SET n2.marker = 'probe'
          DETACH DELETE n2
          CALL merge.node(['Person'], {name: 'ArcadeGenerated'}, {name: 'ArcadeGenerated'}) YIELD node AS alias3
          RETURN null AS alias0""")).isEqualTo(222));

      assertEveryTraversedNodeWasDeleted();
    }

    // Regression: #7149
    @Test
    void aSetOnANodeThatSurvivesIsStillWritten() {
      // Regression guard for the drop: only a write to a node this statement has already deleted may vanish.
      assertThat(countRows("MATCH (n:N {id: 5}) SET n.marker = 'kept' RETURN n")).isEqualTo(1);

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:N {id: 5}) RETURN n.marker AS marker")) {
        assertThat(rs.next().<String>getProperty("marker")).isEqualTo("kept");
      }
    }
  }

  /**
   * Regression test for issue #6491: a {@code DETACH DELETE} inside a {@code TRAIL}/self-loop fan-out
   * threw {@code RecordNotFoundException} because a later output row of the same MATCH kept
   * dereferencing a node already removed by an earlier row's DELETE within the same statement.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TrailDetachDelete {
    private Database database;

    @AfterEach
    void tearDown() {
      if (database != null) {
        if (database.isOpen())
          database.drop();
        database = null;
      }
    }

    // Regression: #6491
    @Test
    void detachDeleteAfterTrailSelfLoopFanOutDoesNotThrow() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6491").create();

      database.transaction(() -> {
        database.command("opencypher",
            "CREATE (n0 :l2{k1 : true, k2 : '7Y', k3 : false, k4 : 978957757, k5 : 'un', k11 : 1063739587, id : 0, k6 : 'lT', k10 : 'J', k7 : -1774603358, k9 : -541988996, klist : ['QnMSUwb', 'L', 'C', 'y2ODSSGN']})");
        database.command("opencypher",
            "CREATE (n0 :l11:l1:l6:l8:l4:l2:l3:l9:l0:l5{k0 : false, k1 : false, k2 : 'b', k4 : -588521116, k5 : 'ZjmG', id : 1, k10 : 'Au24Ocj', k7 : -1364487066, k8 : false})");
        database.command("opencypher",
            "CREATE (n0 :l11:l1:l6:l8:l4:l2:l3:l9:l0:l5{k0 : false, k1 : false, k2 : 'b', k4 : -588521116, k5 : 'ZjmG', id : 2, k10 : 'Au24Ocj', k7 : -1364487066, k8 : false})");
        database.command("opencypher",
            "CREATE (n0 :l8:l9:l2{k0 : false, k1 : true, k2 : 'X0cdZ5', k5 : 'L', k11 : -43316742, id : 13, k6 : '0w4ohOc4', k10 : 'h', k7 : -969787684, k8 : true, k9 : -256415028, klist : []})");
        database.command("opencypher",
            "CREATE (n0 :l3:l2:l7:l10:l6:l9:l1:l5:l4{k3 : false, k5 : 'cmK6ZYnaQ', k11 : 532250155, id : 32, k6 : 'V0', k10 : '1', k7 : -1303523236, k8 : true, k9 : 1178986})");
        database.command("opencypher",
            "CREATE (n0 :l1:l7:l5:l0:l2:l8{k1 : true, k2 : 'SkA', k3 : true, k5 : 'l', k11 : 356654659, id : 47, k6 : 'U', k10 : '7', k7 : 1035784699})");
        database.command("opencypher",
            "CREATE (n0 :l8:l6:l3:l10:l1:l4:l7:l11:l0:l5:l9:l2{k1 : true, k2 : 'sJ1GAA', k5 : 'B', id : 50, k6 : 'idYrroYId', k10 : 'b', k7 : 365435696, k8 : true, k9 : 1538248021, klist : [-1273064944, 713469903, -1390606580]})");
        database.command("opencypher",
            "CREATE (n0 :l9:l8:l11:l2:l3:l6:l5:l0:l7:l4:l1:l10{k2 : 'i', k3 : false, k5 : 'd6w', k11 : 493487259, id : 61, k10 : 'Szx3', k7 : -1652611899, k8 : true, k9 : 919062054})");
        database.command("opencypher",
            "CREATE (n0 :l7:l11:l2:l6:l10:l8:l0:l9:l5:l1{k0 : true, k1 : false, k3 : false, k4 : -332818474, k5 : 'D', id : 63, k6 : 'laiZUfa', k10 : '8d', k7 : 632373400, k8 : true, k9 : 1952376764, klist : ['m']})");
        database.command("opencypher",
            "CREATE (n0 :l4:l10:l1:l2:l6{k0 : true, k1 : false, k2 : 'MNbY', k3 : true, k5 : 'vozL0OEbN', k11 : 1637873211, id : 95, k10 : 'U2MN', k7 : 345683480, k8 : true, k9 : 761767703, klist : ['B']})");
        database.command("opencypher",
            "CREATE (n0 :l2:l0:l9:l5:l11:l8{k0 : true, k2 : 'uuiO', k3 : true, k4 : -1709840903, k5 : 'O', k11 : -1438114993, id : 109, k10 : '8de3', k8 : true, klist : [539008409]})");
        database.command("opencypher",
            "CREATE (n0 :l7:l0:l8:l4:l3{k0 : false, k1 : true, k3 : true, k4 : 158759993, k11 : 1785296671, id : 112, k6 : 'HvYp', k10 : '9', k7 : -1511332071, k8 : true, k9 : 1368099125})");

        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 47}) MERGE(n0)-[r :rt4{k0 : false, k1 : true, k2 : 'yDP', k3 : true, k4 : 1936048494, k5 : 'o', k11 : 749576131, k6 : 't', k10 : 'O', k7 : -1103132776, k8 : false, k9 : 10937250, id : 138, klist : [37587925]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt10{k0 : false, k1 : true, k2 : 'p', k3 : true, k4 : -2075496847, k5 : '6', k11 : -300042034, k6 : 'b', k10 : 'ZpH0pBy', k7 : 1875550045, k8 : false, k9 : -1625857092, id : 19, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt10{k0 : true, k1 : true, k2 : 'Dp8tnldwu', k3 : true, k4 : 27842061, k5 : 'F', k11 : -1697848320, k6 : 'qd', k10 : '5ZKeNPh3L', k7 : -1436456444, k8 : false, k9 : -191933183, id : 46, klist : ['nyGziiK']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt5{k0 : true, k1 : false, k2 : '4', k3 : true, k4 : 1541568696, k5 : 'MdKBkKP', k11 : 547910532, k6 : 'b3', k10 : 'Q', k7 : -2031011752, k8 : false, k9 : 21533447, id : 55, klist : [590450264, -1929005694, -2055187623, -2062795327]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt5{k0 : true, k1 : true, k2 : 'GyD', k3 : true, k4 : -255406390, k5 : '2', k11 : 1645842322, k6 : 'VSA9ee', k10 : 'x', k7 : -2111616258, k8 : false, k9 : 188621682, id : 56, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt6{k0 : false, k1 : true, k3 : true, k4 : -1889675071, k5 : '8', k11 : 1141094652, k6 : 'FFHQFwaW2', k10 : 'X7', k7 : -1843587940, k8 : false, k9 : 1863700587, id : 69, klist : ['oBsuDcSq']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt4{k0 : false, k1 : true, k2 : 'y3Pt2FUh', k3 : true, k4 : -106802386, k5 : 't2', k11 : -330024054, k6 : 'RuHnyODkT', k10 : 'Too', k7 : -520742564, k8 : false, k9 : -1614064212, id : 74, klist : ['kzlDrbO']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt2{k0 : false, k1 : false, k2 : 'QutJN', k3 : false, k4 : -1837965990, k5 : 'D', k11 : -2077008664, k6 : 'Q4MJLkrXA', k10 : 'sVrN', k7 : -1546692995, k8 : false, k9 : -1524530346, id : 83, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt9{k0 : false, k1 : true, k2 : '4', k3 : true, k4 : 1547513299, k5 : 'mC2ayLtuK', k11 : 838169207, k6 : 'f', k10 : 'a', k7 : -215542939, k8 : false, k9 : 495708701, id : 153, klist : ['0', 'pC', 'rLD5XaV', 'k']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt3{k0 : false, k1 : false, k2 : 'u', k3 : true, k4 : -89168607, k5 : 'b', k11 : -254711332, k6 : 'A', k10 : '3F', k7 : 410016732, k8 : true, k9 : -1927530826, id : 201, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt6{k0 : false, k1 : true, k2 : 'z', k3 : false, k4 : -1462472899, k5 : 'uJb', k11 : 1358210785, k6 : 'c', k10 : 'd', k7 : 1827613636, k8 : false, k9 : -241887831, id : 230, klist : [648291860]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt1{k1 : true, k2 : '7o3jPys1', k3 : true, k4 : 1467868090, k5 : 'cfKB8P7', k11 : -905004356, id : 236, k6 : 'pa', k10 : 'N2zpd', k7 : 1814944569, k8 : true, k9 : -1736442959}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt4{k0 : true, k1 : true, k3 : true, k4 : -1694381881, k5 : 'qkp', id : 250, k6 : 'rPP0KBQ8', k10 : 'phJ', k7 : -2056605696, k9 : 1788066541, klist : [-1677069883, -1722628107, -1673976951, 748899562]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 47}), (n1 {id : 1}) MERGE(n0)-[r :rt3{k0 : false, k1 : true, k2 : 'V5ZF', k3 : false, k4 : -1780203615, k5 : 'VfdKJ7op', k11 : 1189208871, k6 : '3', k10 : 'vF70a', k7 : 2089566395, k8 : true, id : 268, klist : ['95Q']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 2}), (n1 {id : 2}) MERGE(n0)-[r :rt0{k0 : true, k1 : false, k2 : '7OoC', k3 : true, k4 : 59440778, k11 : 2015320013, k6 : 'q', k10 : 'z', k7 : -1536231599, k8 : true, k9 : -1649816513, id : 97, klist : [-386765274, -1568757710]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt6{k0 : true, k1 : false, k2 : 'x', k3 : false, k4 : 1979180036, k5 : 'j', k11 : 155142787, k6 : 'x9C', k10 : 'O', k7 : -428124377, k8 : false, k9 : 327127700, id : 92, klist : [206052898]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt9{k0 : true, k1 : true, k2 : 'TM', k3 : false, k4 : -1302352519, k5 : 'U', k11 : 33528952, k6 : 'F', k10 : 'fU7', k7 : 2092880591, k8 : false, k9 : -1290035815, id : 14, klist : ['g']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 32}), (n1 {id : 32}) MERGE(n0)-[r :rt4{k0 : false, k1 : false, k2 : 'j', k3 : false, k4 : 1597072507, k5 : '0', k11 : -1097047702, k6 : 'ZZ', k10 : 'VT7', k7 : 1258300374, k8 : true, k9 : -29719996, id : 199, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt4{k0 : true, k1 : false, k2 : '72X', k3 : true, k4 : -2086435140, k5 : 'C', k11 : -230480237, k6 : 'a', k10 : 'my', k7 : -238408429, k8 : true, id : 311, klist : ['e', 'O57brRbf6', 'xq']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 50}), (n1 {id : 50}) MERGE(n0)-[r :rt7{k0 : true, k2 : 'c', k3 : true, k4 : -557450797, k5 : 'O85xCp', id : 195, k6 : 'xd', k10 : 'bxMmfGUO', k7 : -1567972939, k8 : false, k9 : 1720602863, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 61}), (n1 {id : 61}) MERGE(n0)-[r :rt9{k1 : true, k2 : 'IVmSM', k3 : true, k4 : -1714577447, k5 : 'U2mZH6p', k11 : -1766616315, id : 278, k6 : '0e', k10 : 'qX', k7 : 1709764385, k8 : false, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt7{k0 : true, k1 : true, k2 : 'G', k3 : true, k5 : 'w', k11 : -697703689, k6 : 'sRQNxF', k10 : 'X', k7 : 966245917, k8 : true, k9 : -1010958398, id : 8, klist : ['t', '2']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 63}), (n1 {id : 63}) MERGE(n0)-[r :rt0{k0 : false, k1 : false, k2 : 'Hm7b', k3 : false, k4 : -1057743736, k5 : '3O4x4CDxp', k11 : -451886211, k6 : 'A', k10 : 'm', k7 : 1092242399, k8 : false, k9 : 765266953, id : 318, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt7{k0 : true, k1 : true, k2 : 'tjp', k3 : true, k4 : -579164724, k5 : 'E', k11 : -1686189897, k6 : '3hZQ', k10 : '0', k7 : -711265195, k8 : true, k9 : 902842914, id : 292, klist : [-1966698877, 1018824523]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt0{k0 : true, k1 : true, k2 : 'cEN', k3 : false, k5 : 'lI1QM', k11 : -252567918, k6 : 'G', k10 : 'W6qT', k7 : 1688471691, k8 : false, k9 : 1079029165, id : 207, klist : [-1868901604, 415590082]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 95}), (n1 {id : 95}) MERGE(n0)-[r :rt7{k0 : true, k1 : false, k2 : 'Dk6r72Lfz', k3 : false, k4 : -1677906800, k5 : '1imJey', k11 : -1311170651, k6 : 'OI', k10 : 'b8', k7 : 1889726638, k8 : true, k9 : 1848089882, klist : ['sE9P6zo']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 109}), (n1 {id : 109}) MERGE(n0)-[r :rt0{k0 : false, k1 : false, k2 : '6', k3 : false, k4 : 1878859223, k5 : 'YU', k11 : -219308369, k6 : 'L', k10 : 'C', k7 : -171893969, k8 : false, k9 : 269961804, id : 68, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 112}), (n1 {id : 112}) MERGE(n0)-[r :rt9{k0 : true, k1 : false, k2 : 'lHbCNYrs', k3 : false, k4 : 1726190317, k5 : 'BWWQFCxM', k11 : -328652841, k6 : 'ak', k7 : -992473017, k8 : false, k9 : -426361853, id : 114, klist : [243328600, -1308341480, -177158674, -786443605]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt8{k0 : false, k1 : false, k2 : 'H', k3 : true, k4 : -1306531872, k5 : 'p2Twu', k11 : 1500583550, k6 : 'z', k10 : 'E', k7 : 1557384097, k8 : false, k9 : 1842757, id : 58, klist : ['AFAX', 'qlJL8', 'NiFqSmr', 'Vt']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt4{k0 : true, k1 : false, k2 : '48', k3 : false, k4 : 76911865, k5 : '5', k11 : -897296510, k6 : '9G', k10 : 'wwp', k7 : 678651546, k8 : false, k9 : 1443357371, id : 98, klist : [566155798, 2000312671, -2026941845, -1562380162]}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt11{k0 : true, k1 : false, k2 : '3', k3 : false, k4 : -1928708168, k5 : 'JHS', k6 : 'M', k10 : '5qA', k7 : 871516401, k8 : false, k9 : 575976348, id : 176, klist : ['CG']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt10{k0 : false, k1 : false, k2 : 'NMa', k3 : true, k4 : -1211871831, k5 : 'N0M1', k11 : -1146503336, k6 : 'JxZisXHCJ', k10 : 'W', k7 : -774707099, k8 : false, k9 : -177462808, klist : ['1', 'Z', 'w', 'l']}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt6{k1 : false, k2 : 'K', k3 : false, k4 : -1518580216, k5 : 'Lmv2l4t4L', k11 : 2118744307, id : 169, k6 : 'ZGpNb', k10 : 's', k7 : 1008566405, k9 : 1106634875, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 2}), (n1 {id : 2}) MERGE(n0)-[r :rt4{k0 : false, k1 : false, k2 : 'g', k3 : true, k4 : 1764863636, k5 : '8PUrE0w', k11 : -631347247, k6 : 'P', k10 : 'v', k7 : -1474713031, k8 : true, k9 : 625521074, id : 182, klist : []}]->(n1)");
        database.command("opencypher",
            "MATCH (n0 {id : 13}), (n1 {id : 13}) MERGE(n0)-[r :rt8{k0 : true, k1 : true, k2 : '4', k3 : true, k4 : 839983172, k5 : 'ossSzaNG', k11 : -1289445578, k10 : 'Nsy', k7 : -722207244, k8 : false, k9 : 690077828, id : 303, klist : ['djHqz', 'k2GH0']}]->(n1)");
        database.command("opencypher",
            "UNWIND range(0,53) AS i MATCH (a {id: 0}), (b {id: 1}) CREATE (a)-[:FILL {k6: 'f', i: i}]->(b)");
      });

      final String query = """
          OPTIONAL MATCH (n1 {k8: false, id: 116}) <-[r1:rt7 {id: 76, k6: "I6"}]- ( {k6: "Dm"}) <-[r0 {k8: false}]- (n0:l7:l0:l4 {id: 66}) -[ {k8: true, k1: true}]-> (:l7:l10:l0 {k0: true}), ( {k11: -43316742}) <-[:rt9]- (n2:l0:l7) WHERE  (r1.k10 IS NULL) WITH *\s
          CALL () { CALL db.schema.visualization() YIELD name AS alias0, type AS alias1 MATCH TRAIL (:l8:l7 {k11: 356654659, k6: "U"}) <-[]- (:l0:l7:l1:l2:l8) -[r2]-> (), (n3) <-[]- (n3), p0 = (n3) WHERE  ((toStringOrNull(n3.k10) STARTS WITH 'KO') XOR (toStringOrNull(n3.k10) <= toStringOrNull(r2.k6))) DETACH DELETE n3 WITH sum(toFloatOrNull(1)) AS alias2\s
          CALL () { UNWIND [] AS alias4 RETURN alias4 AS alias5 SKIP 0}
           RETURN collect(toStringOrNull(alias2)) AS alias7 SKIP 0
          UNION ALL
          CALL db.schema() YIELD name AS alias9, type AS alias10 UNWIND [-1328417065,1617464201,1678765992] AS alias11 CREATE (:l5:l6:l4:l1:l7:l10:l9:l3 {k0: true, k3: false, k4: 1256807501, k11: -2128059805, id: 133, k6: "B", k10: "Oz", k7: -958726819, k8: true, k9: -1188316991}) FOREACH (elem704 IN ['A', 'B', 'C'] | CREATE (:l4 {k1: elem704})) WITH count(DISTINCT toFloatOrNull(1)) AS alias19 FOREACH (elem7731 IN range(4, 6) | CREATE (:l8 {k10: elem7731})) RETURN null AS alias7 SKIP 3}
           WITH alias7, n0, n1, n2, r0, r1 WHERE r1 IS NOT NULL AND r0 IS NOT NULL AND n0 IS NOT NULL SET n0.k3 = TRUE, r0.k9 = -1701215515, r1.k2 = NULL RETURN n0, r0, alias7, n2.k5 AS alias24, toIntegerList(keys(n0)) AS alias25, valueType(r1.k7) AS alias26
          """;

      assertThatCode(() -> database.transaction(() -> {
        try (ResultSet result = database.command("opencypher", query)) {
          while (result.hasNext())
            result.next();
        }
      })).doesNotThrowAnyException();
    }

    // Regression: #6491
    /**
     * Smaller, hand-written shape of a disconnected-pattern MATCH feeding a DETACH DELETE - an unrelated
     * "fan-out" pattern ({@code (o:Other)}, three rows) cross-joined with a self-loop pattern
     * ({@code (n:Loop)<-[:SELF]-(n)}, one row) - without the TRAIL/CALL/UNION scaffolding of the
     * fuzzer-generated repro above.
     * <p>
     * This shape alone is not sufficient to reproduce issue #6491 end-to-end: the cost-based optimizer
     * plans it as a {@code CartesianProduct} that materializes the smaller (self-loop) side once and
     * reuses it, which never observes a mid-iteration delete. Reproducing the original hazard requires
     * the traditional (non-optimized) execution path, which only a disqualifying construct - such as the
     * leading {@code CALL db.schema.visualization()} in the repro above - forces; a hand-written query
     * that adds one for the sole purpose of forcing that path stops being "minimal" in any way that
     * earns its keep over the real repro. This test is kept instead as a correctness check of the new
     * {@code DeleteStep} eager-materialization path itself (it does get exercised here, since
     * {@code MatchClause#hasDisconnectedPathPatterns()} is true for this MATCH) on a case the optimizer
     * plans safely without it: it must still delete exactly the one self-loop node once and return all
     * three fan-out rows unchanged.
     * <p>
     * This is also the only test that exercises the {@code DeleteStep} construction site inside
     * {@code CypherExecutionPlan.buildExecutionStepsWithOptimizer()} with a disconnected-pattern MATCH -
     * the other two construction sites (the traditional ordered-clause build and the legacy fixed-order
     * build) are covered by the fuzzer-derived repro above, which is routed to the traditional path by
     * its leading {@code CALL} clause.
     */
    @Test
    void detachDeleteOfSelfLoopCrossJoinedWithUnrelatedPatternDeletesOnceAndReturnsAllRows() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6491-minimal").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      final List<Object> ids = new ArrayList<>();
      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL DETACH DELETE n RETURN o.id AS id")) {
          while (result.hasNext())
            ids.add(result.next().getProperty("id"));
        }
      });

      assertThat(ids).containsExactlyInAnyOrder(1, 2, 3);

      try (ResultSet remainingLoops = database.query("opencypher", "MATCH (n:Loop) RETURN n")) {
        assertThat(remainingLoops.hasNext()).isFalse();
      }
    }

    // Regression: #6491
    /**
     * Same disconnected-pattern shape as
     * {@link #detachDeleteOfSelfLoopCrossJoinedWithUnrelatedPatternDeletesOnceAndReturnsAllRows()}, but
     * spelled as two separate {@code MATCH} keywords instead of one {@code MATCH} with a comma. A code
     * review on this fix pointed out that {@code MatchClause.hasDisconnectedPathPatterns()} originally
     * only unioned node variables within a single MATCH clause, so this exact shape - which the execution
     * plan builders chain onto the same step chain as the comma form (see
     * {@code CypherExecutionPlan.matchClausesHaveDisconnectedPatterns()}) - went undetected. Kept as its
     * own test (rather than folded into the one above) so a future regression in the cross-clause
     * overload fails here specifically, pointing straight at the two-clause spelling.
     */
    @Test
    void detachDeleteOfSelfLoopSpelledAsTwoSeparateMatchClausesDeletesOnceAndReturnsAllRows() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6491-twomatch").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      final List<Object> ids = new ArrayList<>();
      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "MATCH (n:Loop)<-[:SELF]-(n) MATCH (o:Other) WHERE n.tag IS NULL DETACH DELETE n RETURN o.id AS id")) {
          while (result.hasNext())
            ids.add(result.next().getProperty("id"));
        }
      });

      assertThat(ids).containsExactlyInAnyOrder(1, 2, 3);

      try (ResultSet remainingLoops = database.query("opencypher", "MATCH (n:Loop) RETURN n")) {
        assertThat(remainingLoops.hasNext()).isFalse();
      }
    }

    // Regression: #6491
    /**
     * Same disconnected-pattern shape again, but the DETACH DELETE runs inside a FOREACH body instead of
     * directly after the MATCH. A code review on this fix pointed out that {@code ForeachStep} streams
     * its own outer input exactly the way the pre-fix {@code DeleteStep} did, so the same disconnected
     * MATCH re-enumeration hazard applies one level up - each of the three fan-out rows binds the very
     * same self-loop node, and FOREACH runs its body (hence the DELETE) once per row.
     * <p>
     * This shape surfaces two distinct bugs, both fixed together:
     * <ul>
     *   <li>The read hazard from issue #6491 itself: {@code ForeachStep} now eagerly materializes its
     *   upstream row set before running any iteration whose body contains a DELETE, mirroring
     *   {@code DeleteStep}'s own fix (see {@code ForeachStep.eagerMaterialize} and
     *   {@code ForeachClause#containsDelete()}).</li>
     *   <li>A second, write-side bug this shape exposed: {@code DeleteStep.flushDeferredDeletes} rebuilds
     *   its de-duplication set fresh on every call (one call per FOREACH outer row), so it cannot
     *   remember a vertex an earlier row already deleted - deleting the same node bound by three
     *   different rows threw on the second and third attempts. Neo4j treats deleting an already-deleted
     *   node as a no-op, so {@code flushDeferredDeletes} now catches that case instead of propagating it.</li>
     * </ul>
     */
    @Test
    void detachDeleteInsideForeachOfSelfLoopCrossJoinedWithUnrelatedPatternDeletesOnceAndReturnsAllRows() {
      database = new DatabaseFactory("./target/databases/testopencypher-issue6491-foreach").create();

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Loop {tag: null})");
        database.command("opencypher", "CREATE (:Other {id: 1})");
        database.command("opencypher", "CREATE (:Other {id: 2})");
        database.command("opencypher", "CREATE (:Other {id: 3})");
        database.command("opencypher", "MATCH (n:Loop) CREATE (n)-[:SELF]->(n)");
      });

      final List<Object> ids = new ArrayList<>();
      database.transaction(() -> {
        try (ResultSet result = database.command("opencypher",
            "MATCH (o:Other), (n:Loop)<-[:SELF]-(n) WHERE n.tag IS NULL "
                + "FOREACH (x IN [1] | DETACH DELETE n) RETURN o.id AS id")) {
          while (result.hasNext())
            ids.add(result.next().getProperty("id"));
        }
      });

      assertThat(ids).containsExactlyInAnyOrder(1, 2, 3);

      try (ResultSet remainingLoops = database.query("opencypher", "MATCH (n:Loop) RETURN n")) {
        assertThat(remainingLoops.hasNext()).isFalse();
      }
    }
  }

  /**
   * Regression test for issue #7023: {@code MATCH p = ()<-[*1..6]-(n0) DETACH DELETE n0} failed with
   * {@code RecordNotFoundException: Record #12:0 not found} raised from inside {@code MutableEdgeSegment
   * #getPrevious()}.
   * <p>
   * A variable-length relationship is expanded by {@code DepthFirstTraverser}, which keeps edge-segment
   * cursors open across the rows it is still producing. The DELETE ran on the streaming path, so the very
   * first row's {@code DETACH DELETE n0} unlinked the edge chunks that same cursor was about to follow, and
   * the next {@code hasNext()} dereferenced an already-removed segment record. That is the issue #6491
   * hazard - a row observing what an earlier row's write already removed - reached through the traversal
   * cursor instead of through a disconnected pattern's cross join, so it gets the same remedy: the DELETE
   * reads the upstream MATCH to completion before removing anything.
   */
  @Nested
  class VarLengthPathDetachDelete {
    private static final String CREATE_NODES =
        "UNWIND [0,1,2,3,4,7,8,9,11,14,15,16,18,19,20,22,23,24,26,28,30,32,33,35,37,39,40,44,47,49,52,53,54,55,56,57,58,59,60,62,63,64,68,69,73,74,75,76,77,78,79,80,81,82,84,85,87,89,91,92,94,95,96,97,98,99,100,101,102,108,110,111,112,116,117,119,120,121,122,123,124,126,127] AS i CREATE (:V {id: i})";

    private static final String CREATE_EDGES =
        "UNWIND [[73,85],[52,77],[116,56],[47,74],[58,16],[108,94],[87,2],[76,94],[28,23],[39,97],[23,62],[108,47],[77,49],[111,7],[28,87],[39,87],[80,119],[68,52],[116,35],[35,112],[127,39],[11,49],[97,81],[26,28],[35,62],[44,77],[22,108],[18,49],[47,63],[73,73],[127,108],[39,108],[74,68],[44,2],[121,19],[63,35],[119,49],[14,122],[0,30],[101,8],[111,44],[120,68],[102,40],[108,55],[112,112],[108,85],[73,73],[28,28],[26,53],[60,112],[82,53],[99,76],[111,120],[116,108],[40,108],[1,19],[108,126],[80,68],[16,26],[49,22],[28,99],[85,62],[24,39],[110,47],[30,8],[35,14],[56,68],[54,37],[2,97],[116,3],[98,4],[14,7],[64,44],[7,122],[68,81],[80,39],[28,108],[47,89],[49,37],[124,108],[121,30],[99,102],[14,2],[91,7],[68,47],[64,94],[116,22],[94,26],[116,117],[28,1],[124,119],[9,112],[57,108],[116,23],[59,91],[78,87],[100,87],[124,39],[81,19],[49,49],[68,108],[89,32],[78,23],[73,9],[16,91],[52,14],[102,126],[68,55],[2,26],[68,96],[3,60],[56,2],[14,91],[3,3],[68,28],[22,91],[52,91],[89,37],[53,53],[47,73],[1,75],[7,68],[52,127],[119,4],[14,52],[23,19],[37,116],[28,60],[37,108],[84,52],[1,68],[39,99],[123,98],[30,91],[117,30],[119,102],[52,35],[99,24],[99,116],[116,68],[22,58],[117,23],[111,108],[110,22],[37,116],[7,52],[0,8],[95,77],[116,57],[23,116],[39,91],[19,100],[7,18],[68,68],[37,52],[116,11],[40,11],[108,121],[56,62],[112,22],[14,76],[15,19],[81,20],[112,49],[8,127],[89,68],[40,14],[120,39],[73,73],[37,37],[116,39],[58,11],[55,92],[126,80],[35,91],[116,8],[80,73],[4,110],[4,75],[47,75],[119,119],[44,32],[94,116],[23,52],[57,28],[7,108],[37,37],[7,121],[2,119],[111,110],[124,2],[26,102],[68,74],[121,30],[18,62],[119,58],[35,84],[8,2],[60,91],[59,82],[69,58],[64,32],[11,55],[120,60],[32,73],[121,94],[14,53],[123,117],[33,39],[122,35],[116,22],[73,79],[26,126],[122,74],[89,89],[54,78],[14,121],[80,116],[99,99],[47,30],[98,102],[110,60],[39,26],[98,98],[7,55],[116,3],[19,19],[14,112],[116,116],[75,30],[4,4],[32,32],[30,94],[32,14],[96,81],[68,0],[28,7],[32,15],[91,24],[78,47],[26,111],[22,47],[28,28],[52,121],[78,56],[44,60],[26,7],[32,49],[97,2],[62,62],[52,19],[54,39],[68,68],[56,58],[62,122]] AS e MATCH (a {id: e[0]}), (b {id: e[1]}) CREATE (a)-[:E]->(b)";

    private Database database;

    @AfterEach
    void tearDown() {
      if (database != null) {
        if (database.isOpen())
          database.drop();
        database = null;
      }
    }

    private static boolean eagerMaterializeOf(final Object step) {
      try {
        final Field field = step.getClass().getDeclaredField("eagerMaterialize");
        field.setAccessible(true);
        return field.getBoolean(step);
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    private static <T> T findStep(final ResultSet result, final Class<T> type) {
      final Optional<ExecutionPlan> plan = result.getExecutionPlan();
      assertThat(plan).isPresent();
      for (final ExecutionStep step : plan.get().getSteps())
        if (type.isInstance(step))
          return type.cast(step);
      throw new IllegalStateException("No " + type.getSimpleName() + " found in execution plan");
    }

    private void createFixture(final String databaseName) {
      database = new DatabaseFactory("./target/databases/" + databaseName).create();
      database.transaction(() -> {
        database.command("opencypher", CREATE_NODES);
        database.command("opencypher", "MATCH (n) WHERE n.id IN [65, 66, 67, 68] SET n:l3:l2 SET n.k4 = -1012660514");
        database.command("opencypher", CREATE_EDGES);
        database.command("opencypher", "MATCH (a {id: 26}), (b {id: 52}) CREATE (a)-[:E]->(b)");
      });
    }

    /** Number of paths the MATCH alone produces, i.e. how many rows the DELETE variant must also return. */
    private long countPathsWithoutDelete() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH p = () <-[*1..6]-(n0:l3&l2 {k4: -1012660514}) RETURN count(p) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    // Regression: #7023
    @Test
    void detachDeleteWhileVariableLengthTraversalIsStillStreaming() {
      createFixture("testopencypher-issue7023");

      final long expectedRows = countPathsWithoutDelete();
      assertThat(expectedRows)
          .withFailMessage("fixture did not land: the variable-length MATCH must produce rows for this test to mean anything")
          .isGreaterThan(1L);

      final long[] returnedRows = { -1 };
      database.transaction(() -> assertThatCode(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH p = () <-[*1..6]-(n0:l3&l2 {k4: -1012660514}) DETACH DELETE n0 RETURN 1 AS ok")) {
          long rows = 0;
          while (rs.hasNext()) {
            assertThat(rs.next().<Number>getProperty("ok").intValue()).isEqualTo(1);
            rows++;
          }
          returnedRows[0] = rows;
        }
      }).doesNotThrowAnyException());

      assertThat(returnedRows[0])
          .withFailMessage("the DELETE must not truncate the traversal it is fed by")
          .isEqualTo(expectedRows);

      // The single node carrying both labels (id 68) and every edge incident to it are gone...
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:l3) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (n {id: 68}) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
      // ...while the rest of the graph is untouched: 83 created nodes minus the one deleted.
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(82L);
      }
      // Only edges incident to id 68 disappear: 256 created, 19 of them touch node 68.
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(237L);
      }
    }

    // Regression: #7023
    @Test
    void deleteFedByAVariableLengthMatchIsEagerlyMaterialized() {
      createFixture("testopencypher-issue7023-plan");

      database.transaction(() -> {
        try (final ResultSet result = database.command("opencypher",
            "PROFILE MATCH p = () <-[*1..6]-(n0:l3&l2 {k4: -1012660514}) DETACH DELETE n0 RETURN 1 AS ok")) {
          while (result.hasNext())
            result.next();

          assertThat(eagerMaterializeOf(findStep(result, DeleteStep.class)))
              .withFailMessage("a DELETE fed by a variable-length MATCH must read the traversal to completion "
                  + "before removing anything, or the still-open edge-segment cursor follows an unlinked chunk")
              .isTrue();
        }
      });
    }

    // Regression: #7023
    @Test
    void deleteOfAVariableLengthBoundVariableForwardedThroughWithIsEagerlyMaterialized() {
      createFixture("testopencypher-issue7023-with");

      database.transaction(() -> {
        try (final ResultSet result = database.command("opencypher",
            "PROFILE MATCH p = () <-[*1..6]-(n0:l3&l2 {k4: -1012660514}) WITH n0 DETACH DELETE n0 RETURN 1 AS ok")) {
          while (result.hasNext())
            result.next();

          assertThat(eagerMaterializeOf(findStep(result, DeleteStep.class)))
              .withFailMessage("a plain WITH forwards rows one at a time, so it does not neutralize the hazard "
                  + "for a variable-length-bound variable deleted after it")
              .isTrue();
        }
      });
    }

    // Regression: #7023
    @Test
    void deleteFedByAPlainConnectedMatchStaysOnTheStreamingPath() {
      createFixture("testopencypher-issue7023-streaming");

      database.transaction(() -> {
        try (final ResultSet result = database.command("opencypher",
            "PROFILE MATCH (n:l3&l2 {k4: -1012660514}) DETACH DELETE n RETURN 1 AS ok")) {
          while (result.hasNext())
            result.next();

          assertThat(eagerMaterializeOf(findStep(result, DeleteStep.class)))
              .withFailMessage("a fixed-length, connected MATCH keeps no traversal cursor open across rows, so it "
                  + "must not pay the eager-materialization memory cost")
              .isFalse();
        }
      });
    }
  }
}
