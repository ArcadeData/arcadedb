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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DeletedEntityException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for an entity deleted earlier in the same statement, or by a concurrent commit: access through a
 * collection, a path variable or the outer query of a CALL body, a write targeting it, its id(), and index reads that name a
 * deleted vertex.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherDeletedEntityRegressionTest {
  /**
   * Regression test for GitHub issue #12548:
   * When a node or relationship is deleted earlier in a statement and is still referenced elsewhere in the row
   * (top-level alias, List, Map, nested List/Map, or TraversalPath), subsequent property/label/key/map-projection
   * access must raise DeletedEntityAccess instead of reading stale state or returning null.
   */
  @Nested
  class DeletedEntityInCollection {
    private static final String DB_PATH = "./target/databases/testopencypher-deleted-entity-in-collections-12548";
    private Database            database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createVertexType("A");
      database.getSchema().createVertexType("B");
      database.getSchema().createVertexType("C");
      database.getSchema().createVertexType("Isolated");
      database.getSchema().createVertexType("Hub");
      database.getSchema().createVertexType("Leaf");
      database.getSchema().createEdgeType("R");
      resetGraph();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private void resetGraph() {
      database.transaction(() -> {
        execute("MATCH (n) DETACH DELETE n");
        execute("""
            CREATE (a:A {id: 1, v: 10})
            CREATE (b:B {id: 2, v: 20})
            CREATE (c:C {id: 3, v: 30})
            CREATE (iso:Isolated {id: 4, v: 40})
            CREATE (h:Hub {id: 5, v: 50})
            CREATE (l1:Leaf {id: 6, v: 60})
            CREATE (l2:Leaf {id: 7, v: 70})
            CREATE (a)-[:R {k: 100}]->(b)
            CREATE (b)-[:R {k: 200}]->(c)
            CREATE (h)-[:R {k: 501}]->(l1)
            CREATE (h)-[:R {k: 502}]->(l2)""");
      });
    }

    private void execute(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }

    private void assertDeletedEntityAccess(final String query) {
      assertThatThrownBy(() -> database.transaction(() -> execute(query)))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("DeletedEntityAccess");
    }

    // Regression: #12548
    @Test
    void testExactReproIssue12548() {
      assertDeletedEntityAccess("""
          MATCH (a:A)-[r:R]->(b:B)
          WITH a, b, collect(r) AS rs
          DETACH DELETE b
          UNWIND rs AS rr
          RETURN rr.k""");
    }

    // Regression: #12548
    @Test
    void testDirectDeleteOfRelationshipWithCollectedList() {
      assertDeletedEntityAccess("""
          MATCH ()-[r:R]->()
          WITH r, collect(r) AS rs
          DELETE r
          UNWIND rs AS rr
          RETURN rr.k""");

      assertDeletedEntityAccess("""
          MATCH ()-[r:R]->()
          WITH r, collect(r) AS rs
          DELETE r
          RETURN rs[0].k""");

      assertDeletedEntityAccess("""
          MATCH ()-[r:R]->()
          WITH r, collect(r) AS rs
          DELETE r
          RETURN rs[0]['k']""");

      assertDeletedEntityAccess("""
          MATCH ()-[r:R]->()
          WITH r, collect(r) AS rs
          DELETE r
          RETURN properties(rs[0])""");

      assertDeletedEntityAccess("""
          MATCH ()-[r:R]->()
          WITH r, collect(r) AS rs
          DELETE r
          RETURN keys(rs[0])""");
    }

    // Regression: #12548
    @Test
    void testTypeAndSizeSucceedOnCollectedListWithDeletedRelationships() {
      final List<Object> types = new ArrayList<>();
      final List<Long> sizes = new ArrayList<>();

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (a:A)-[r:R]->(b:B)
            WITH collect(r) AS rs, b
            DETACH DELETE b
            UNWIND rs AS rr
            RETURN type(rr) AS t, size(rs) AS s""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            types.add(row.getProperty("t"));
            sizes.add(((Number) row.getProperty("s")).longValue());
          }
        }
      });

      assertThat(types).containsExactly("R");
      assertThat(sizes).containsExactly(1L);
    }

    // Regression: #12548
    @Test
    void testDirectDeleteNodeWithCollectionsMapsAndProjections() {
      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH n, collect(n) AS ns
          DETACH DELETE n
          UNWIND ns AS x
          RETURN x.v""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH n, {node: n} AS m
          DETACH DELETE n
          RETURN m.node.v""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH n, {items: [n]} AS m
          DETACH DELETE n
          RETURN m.items[0].v""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH n, n AS m
          DETACH DELETE n
          RETURN m.v""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH n, collect(n) AS ns
          DETACH DELETE n
          UNWIND ns AS x
          RETURN x { .v }""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH n, collect(n) AS ns
          DETACH DELETE n
          UNWIND ns AS x
          RETURN x { .* }""");
    }

    // Regression: #12548
    @Test
    void testDeleteMapPropertyAndListIndex() {
      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH {node: n} AS m
          DETACH DELETE m.node
          RETURN m.node.v""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH collect(n) AS ns
          DETACH DELETE ns[0]
          RETURN ns[0].v""");

      assertDeletedEntityAccess("""
          MATCH (n:B)
          WITH collect(n) AS ns
          DETACH DELETE ns[0]
          RETURN labels(ns[0])""");
    }

    // Regression: #12548
    @Test
    void testForeachDeleteMarksOuterCollections() {
      assertDeletedEntityAccess("""
          MATCH (iso:Isolated)
          WITH collect(iso) AS ns
          FOREACH (x IN ns | DELETE x)
          UNWIND ns AS m
          RETURN m.v""");
    }

    // Regression: #12548
    @Test
    void testTraversalPathHoldingDeletedEntities() {
      assertDeletedEntityAccess("""
          MATCH p = (a:A)-[r:R]->(b:B)
          DETACH DELETE b
          UNWIND relationships(p) AS rr
          RETURN rr.k""");

      assertDeletedEntityAccess("""
          MATCH p = (a:A)-[r:R]->(b:B)
          DETACH DELETE b
          UNWIND nodes(p) AS nn
          RETURN nn.v""");

      final List<String> types = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH p = (a:A)-[r:R]->(b:B)
            DETACH DELETE b
            UNWIND relationships(p) AS rr
            RETURN type(rr) AS t""")) {
          while (rs.hasNext())
            types.add(rs.next().getProperty("t"));
        }
      });

      assertThat(types).containsExactly("R");
    }

    // Regression: #12548
    @Test
    void testPartialDeletionInMixedCollectionPreservesSurvivingElements() {
      final List<Long> survivorValues = new ArrayList<>();
      final List<Long> listSizes = new ArrayList<>();

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (a:A), (b:B)
            WITH [a, b] AS ns, b
            DETACH DELETE b
            RETURN ns[0].v AS av, size(ns) AS s""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            survivorValues.add(((Number) row.getProperty("av")).longValue());
            listSizes.add(((Number) row.getProperty("s")).longValue());
          }
        }
      });

      assertThat(survivorValues).containsExactly(10L);
      assertThat(listSizes).containsExactly(2L);

      resetGraph();

      final List<Long> mapSurvivorValues = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (a:A), (b:B)
            WITH {survivor: a, dead: b} AS m, b
            DETACH DELETE b
            RETURN m.survivor.v AS av""")) {
          while (rs.hasNext())
            mapSurvivorValues.add(((Number) rs.next().getProperty("av")).longValue());
        }
      });

      assertThat(mapSurvivorValues).containsExactly(10L);

      resetGraph();

      assertDeletedEntityAccess("""
          MATCH (a:A), (b:B)
          WITH {survivor: a, dead: b} AS m, b
          DETACH DELETE b
          RETURN m.dead.v""");
    }

    // Regression: #12548
    @Test
    void testNonDetachMultiRowDeleteWithPendingVerticesInList() {
      assertDeletedEntityAccess("""
          MATCH (h:Hub)-[r:R]->(l:Leaf)
          WITH [h] AS hs, r, h
          DELETE r, h
          RETURN hs[0].v""");
    }

    // Regression: #12548
    @Test
    void testMultiRowBatchDeletionWhereLaterRowDeletesEntityRetainedByEarlierRow() {
      assertDeletedEntityAccess("""
          MATCH (b:B {id: 2})
          WITH b
          UNWIND [null, b] AS target
          WITH target, b, [b] AS refs
          DETACH DELETE target
          RETURN refs[0].v""");
    }

    // Regression: #12548
    @Test
    void testParallelLightweightEdgesDeletionRetainsSurvivingEdge() {
      // Two LIGHTWEIGHT edges of one type over the same ordered pair share their RID: told apart by the entry of the edge list they
      // were read from. Deleting one renumbers the other, so a survivor retained in a collection must keep the number it had
      createTwoParallelLightweightEdges();

      final List<Object> survivingKeys = new ArrayList<>();
      final List<Long> sizes = new ArrayList<>();

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (p1:Leaf {id: 101})-[r:L]->(p2:Leaf {id: 102})
            WITH collect(r) AS rs
            DELETE rs[0]
            RETURN keys(rs[1]) AS ks, size(rs) AS s""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            survivingKeys.add(row.getProperty("ks"));
            sizes.add(((Number) row.getProperty("s")).longValue());
          }
        }
      });

      // The twin that was not deleted is read as it is, where a deleted one raises
      assertThat(survivingKeys).hasSize(1);
      assertThat((List<?>) survivingKeys.get(0)).isEmpty();
      assertThat(sizes).containsExactly(2L);

      // ... and the one deleted is read as deleted
      assertDeletedEntityAccess("""
          MATCH (p1:Leaf {id: 101})-[r:L]->(p2:Leaf {id: 102})
          WITH collect(r) AS rs
          DELETE rs[0]
          RETURN keys(rs[0]) AS ks""");
    }

    // Regression: #12548
    @Test
    void testParallelLightweightEdgesDeletedTogetherAreBothDeleted() {
      createTwoParallelLightweightEdges();

      assertDeletedEntityAccess("""
          MATCH (p1:Leaf {id: 101})-[r:L]->(p2:Leaf {id: 102})
          WITH collect(r) AS rs
          DELETE rs[0], rs[1]
          RETURN keys(rs[1]) AS ks""");
    }

    private void createTwoParallelLightweightEdges() {
      database.getSchema().createEdgeType("L");
      database.transaction(() -> {
        final MutableVertex p1 = database.newVertex("Leaf").set("id", 101L).save();
        final MutableVertex p2 = database.newVertex("Leaf").set("id", 102L).save();
        p1.newLightEdge("L", p2);
        p1.newLightEdge("L", p2);
      });
    }

    // Regression: #12548
    @Test
    void testNestedForeachDeletionPropagatesToOuterRow() {
      assertDeletedEntityAccess("""
          MATCH (n:Isolated)
          FOREACH (i IN [1] | FOREACH (j IN [1] | DELETE n))
          RETURN n.v""");
    }

    // Regression: #12548
    @Test
    void testMultiRowForeachBufferedRowSeesLaterRowDeletion() {
      // Row lid = 6 is processed first and deletes nothing; row lid = 7 deletes b. Only the EARLIER row reads the list, so it is
      // the earlier row that has to raise: it was buffered before the node it holds was deleted
      assertDeletedEntityAccess("""
          MATCH (b:B {id: 2}), (l:Leaf)
          WITH b, [b] AS list, l.id AS lid ORDER BY lid
          FOREACH (i IN CASE WHEN lid = 7 THEN [1] ELSE [] END | DETACH DELETE b)
          RETURN CASE WHEN lid = 6 THEN list[0].v ELSE null END AS v""");
    }

    // Regression: #12548
    @Test
    void testForeachRowWithANullListIsServedReadingTheDeletionOfALaterRow() {
      // The FOREACH list of row lid = 6 is null: its body never runs, but the row holds a node row lid = 7 deletes
      assertDeletedEntityAccess("""
          MATCH (b:B {id: 2}), (l:Leaf)
          WITH b, [b] AS list, l.id AS lid ORDER BY lid
          FOREACH (i IN CASE WHEN lid = 7 THEN [1] END | DETACH DELETE b)
          RETURN CASE WHEN lid = 6 THEN list[0].v ELSE null END AS v""");
    }

    // Regression: #12548
    @Test
    void testForeachBodyClauseAfterTheDeleteReadsTheNestedAliasAsDeleted() {
      // The body's DELETE runs when the iteration ends, but the clause after it reads the node as deleted already, through the
      // list as it does through the variable
      assertDeletedEntityAccess("""
          MATCH (b:B {id: 2}), (a:A)
          WITH a, b, [b] AS refs
          FOREACH (i IN [1] | DETACH DELETE b SET a.c = refs[0].v)""");

      assertDeletedEntityAccess("""
          MATCH (b:B {id: 2}), (a:A)
          WITH a, b
          FOREACH (i IN [1] | DETACH DELETE b SET a.c = b.v)""");
    }

    // Regression: #12548
    @Test
    void testForeachBodyReadsTheRelationshipsAnIterationDetachDeletesAsDeleted() {
      // DETACH DELETE a is deferred to the end of the iteration: the relationship of a, held in a list, is read as deleted by the
      // clause after it, as it is once the iteration ends
      assertDeletedEntityAccess("""
          MATCH (a:A)-[r:R]->(b:B)
          WITH a, b, [r] AS rs
          FOREACH (i IN [1] | DETACH DELETE a SET b.c = rs[0].k)""");

      // Without DETACH the relationship is not taken away with the node: the statement fails on the node still connected
      assertThatThrownBy(() -> database.transaction(() -> execute("""
          MATCH (a:A)-[r:R]->(b:B)
          WITH a, b, [r] AS rs
          FOREACH (i IN [1] | DELETE a SET b.c = rs[0].k)""")))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("DeleteConnectedNode");
    }

    // Regression: #12548
    @Test
    void testForeachBodyReadsADeferredLightweightEdgeAsDeletedAndItsTwinAsLive() {
      createTwoParallelLightweightEdges();

      // The twin deleted by the iteration is read as deleted by the clause after the DELETE
      assertDeletedEntityAccess("""
          MATCH (p1:Leaf {id: 101})-[r:L]->(p2:Leaf {id: 102}), (a:A)
          WITH a, collect(r) AS rs
          FOREACH (i IN [1] | DELETE rs[0] SET a.c = size(keys(rs[0])))""");

      // ... and the twin that is kept is not
      final List<Long> sizes = new ArrayList<>();
      database.transaction(() -> {
        execute("""
            MATCH (p1:Leaf {id: 101})-[r:L]->(p2:Leaf {id: 102}), (a:A)
            WITH a, collect(r) AS rs
            FOREACH (i IN [1] | DELETE rs[0] SET a.c = size(keys(rs[1])))""");
        try (final ResultSet rs = database.query("opencypher", "MATCH (a:A) RETURN a.c AS c")) {
          sizes.add(((Number) rs.next().getProperty("c")).longValue());
        }
      });
      assertThat(sizes).containsExactly(0L);
    }

    // Regression: #12548
    @Test
    void testForeachOverManyIterationsKeepsOneViewOfTheListItDeletesFrom() {
      // Each iteration runs on a plan of its own: a view stacked on the one of the iteration before would be as deep as the loop is
      // long, and the first read of the list would overflow the stack
      final int count = 20_000;
      database.getSchema().createVertexType("Many");
      database.transaction(() -> {
        for (int i = 0; i < count; i++)
          database.newVertex("Many").set("i", (long) i).save();
      });

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Many)
            WITH collect(n) AS ns
            FOREACH (x IN ns | DELETE x)
            RETURN size(ns) AS s""")) {
          assertThat(((Number) rs.next().getProperty("s")).longValue()).isEqualTo(count);
        }
      });

      assertDeletedEntityAccess("""
          MATCH (n:Isolated)
          WITH collect(n) AS ns
          FOREACH (x IN [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] | FOREACH (y IN ns | DELETE y))
          RETURN ns[0].v""");
    }

    // Regression: #12548
    @Test
    void testForeachLaterIterationReadsWhatAnEarlierOneDeleted() {
      assertDeletedEntityAccess("""
          MATCH (n:Isolated), (a:A)
          FOREACH (i IN [1, 2] | SET a.c = n.v DELETE n)""");
    }

    // Regression: #12548
    @Test
    void testForeachDeletingTheSameNodeInEveryIterationDeletesItOnce() {
      final List<Long> deleted = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Isolated)
            FOREACH (i IN [1, 2, 3] | DELETE n)
            RETURN count(*) AS c""")) {
          while (rs.hasNext())
            deleted.add(((Number) rs.next().getProperty("c")).longValue());
        }
      });

      assertThat(deleted).containsExactly(1L);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Isolated) RETURN count(n) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isZero();
      }
    }

    // Regression: #12548
    @Test
    void testLabelWriteAfterTheDeleteKeepsThePathReadingTheDeletion() {
      // SET a:Extra replaces the node a under a new RID and rebuilds the path that holds it: the rebuilt path still reads b as deleted
      database.getSchema().createVertexType("Extra");
      assertDeletedEntityAccess("""
          MATCH p = (a:A)-[:R]->(b:B)
          DETACH DELETE b
          SET a:Extra
          UNWIND nodes(p) AS nn
          RETURN nn.v""");
    }

    // Regression: #12548
    @Test
    void testEqualityDistinctAndMembershipStillWorkOnCollectionsHoldingDeletedEntities() {
      // What is read of a deleted entity raises, but the collection that holds it is still a value: it can be counted, compared,
      // grouped and searched, as the entity the clause deleted is
      final List<Object> answers = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:B {id: 2})
            WITH n, [n, 3] AS ns
            DETACH DELETE n
            RETURN count(DISTINCT ns) AS d, size(ns) AS s, n IN ns AS has, 3 IN ns AS hasThree, ns = ns AS same""")) {
          final Result row = rs.next();
          answers.add(((Number) row.getProperty("d")).longValue());
          answers.add(((Number) row.getProperty("s")).longValue());
          answers.add(row.getProperty("has"));
          answers.add(row.getProperty("hasThree"));
          answers.add(row.getProperty("same"));
          assertThat(rs.hasNext()).isFalse();
        }
      });

      assertThat(answers).containsExactly(1L, 2L, true, true, true);
    }

    // Regression: #12548
    @Test
    void testAPathThatWentThroughADeleteIsUsedByTheClausesAfterIt() {
      // The path is extended nowhere, rebuilt nowhere: it is read as the row carries it, over a plan with a disconnected pattern
      // after the delete
      final List<Long> lengths = new ArrayList<>();
      final List<Long> nodeCounts = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH p = (a:A)-[:R]->(b:B), (l:Leaf)
            DETACH DELETE b
            WITH p, l
            MATCH (h:Hub)
            RETURN length(p) AS len, size(nodes(p)) AS s""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            lengths.add(((Number) row.getProperty("len")).longValue());
            nodeCounts.add(((Number) row.getProperty("s")).longValue());
          }
        }
      });

      assertThat(lengths).containsExactly(1L, 1L);
      assertThat(nodeCounts).containsExactly(2L, 2L);
    }

    // Regression: #12548
    @Test
    void testAnOrdinaryDeleteStillAnswersRowsThatHoldNoDeletedEntity() {
      final List<Long> values = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (a:A), (b:B)
            WITH a, b, [a, 'text', 3] AS mixed, {k: a.v} AS m
            DETACH DELETE b
            RETURN a.v AS av, size(mixed) AS s, mixed[0].v AS mv, m.k AS k""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            values.add(((Number) row.getProperty("av")).longValue());
            values.add(((Number) row.getProperty("s")).longValue());
            values.add(((Number) row.getProperty("mv")).longValue());
            values.add(((Number) row.getProperty("k")).longValue());
          }
        }
      });
      assertThat(values).containsExactly(10L, 3L, 10L, 10L);
    }

    // Regression: #12548
    /**
     * The rows of a DELETE that removes one node per row share the list that holds them all: the cost of a row must not grow with
     * the size of that list (a copy or a walk of it per row made the statement quadratic).
     */
    @Test
    @Tag("slow")
    void testPerRowDeleteOfAnElementOfASharedListIsLinear() {
      final int count = 100_000;
      database.getSchema().createVertexType("Perf");
      database.transaction(() -> {
        for (int i = 0; i < count; i++)
          database.newVertex("Perf").set("i", (long) i).save();
      });

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      final long[] rows = new long[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Perf)
            WITH collect(n) AS ns
            UNWIND ns AS x
            DELETE x
            RETURN size(ns) AS s""")) {
          while (rs.hasNext()) {
            assertThat(((Number) rs.next().getProperty("s")).longValue()).isEqualTo(count);
            rows[0]++;
          }
        }
      });

      assertThat(rows[0]).isEqualTo(count);
      // Measured: a couple of seconds for 100,000 rows, where a copy or a walk of the shared list per row took minutes
      stopwatch.assertGaveUpWithin(20_000L, "linear in the rows (seconds) from quadratic in the size of the shared list (minutes)");
    }
  }

  /**
   * Regression test for GitHub issue #5795.
   * <p>
   * ArcadeDB rejected reads of a node deleted earlier in the same query (property read, SET
   * right-hand-side read) with a {@code CommandExecutionException} and rolled back the whole
   * statement - including the earlier DELETE. However using that same deleted node only as the
   * *target* of a {@code SET}, {@code REMOVE} or label write silently succeeded: the statement
   * reported success, the preceding DELETE was committed, and the write itself had no effect.
   * <p>
   * All access paths that require a deleted node must be validated consistently: using a deleted
   * node as a write target must raise the same {@code DeletedEntityAccess} error as reading from
   * it, and the whole statement (including the DELETE) must roll back.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DeletedNodeWriteTarget {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-deleted-node-write-target").create();
      database.getSchema().createVertexType("BugA");
      database.getSchema().createEdgeType("BugRel");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private void createNode() {
      database.transaction(() -> database.command("opencypher", "CREATE (t:BugA {_id:'zz', v:0})"));
    }

    private long propertyValue() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:BugA {_id:'zz'}) RETURN t.v AS v")) {
        assertThat(rs.hasNext()).as("node must still exist").isTrue();
        return ((Number) rs.next().getProperty("v")).longValue();
      }
    }

    private boolean nodeExists() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:BugA {_id:'zz'}) RETURN t")) {
        return rs.hasNext();
      }
    }

    // Regression: #5795
    @Test
    void setPropertyOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t SET t.v = 99")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).as("DELETE must be rolled back, not silently committed").isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void setPropertyOnDeletedNodeWithoutWithBoundaryAlsoRaisesError() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t SET t.v = 99")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).as("DELETE must be rolled back, not silently committed").isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void replaceMapOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t SET t = {v: 99}")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void mergeMapOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t SET t += {v: 99}")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void setLabelOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t SET t:DeletedLabel")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).as("DELETE must be rolled back, not silently committed").isTrue();
    }

    // Regression: #5795
    @Test
    void removePropertyOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t REMOVE t.v")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).as("DELETE must be rolled back, not silently committed").isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void removeLabelOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t REMOVE t:BugA")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).as("DELETE must be rolled back, not silently committed").isTrue();
    }

    // Regression: #5795
    @Test
    void readingAPropertyFromADeletedNodeStillRaisesErrorAndRollsBack() {
      // Pre-existing behavior (issue's control case): must remain unchanged by the fix.
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t RETURN t.v")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void settingAPropertyOnALiveNodeStillWorks() {
      // Regression guard: the fix must not break ordinary (non-deleted) SET targets.
      createNode();

      database.transaction(() ->
          database.command("opencypher", "MATCH (t:BugA {_id:'zz'}) SET t.v = 99"));

      assertThat(propertyValue()).isEqualTo(99);
    }

    // Regression: #5795
    @Test
    void setCaseExpressionTargetOnDeletedNodeRaisesErrorAndRollsBackTheDelete() {
      // The CASE-subclause write target (SET (CASE WHEN ... THEN t END).prop = value, issue #3468)
      // resolves its target via a separate evaluation path (ExpressionEvaluator) that does not go
      // through resolveLatestDoc(), so it needs its own DeletedEntityMarker check.
      createNode();

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher",
              "MATCH (t:BugA {_id:'zz'}) DELETE t WITH t SET (CASE WHEN true THEN t END).v = 99")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(nodeExists()).as("DELETE must be rolled back, not silently committed").isTrue();
      assertThat(propertyValue()).isEqualTo(0);
    }

    // Regression: #5795
    @Test
    void setPropertyOnDeletedRelationshipRaisesErrorAndRollsBackTheDelete() {
      // The fix is type-generic (DeletedEntityMarker.checkNotDeleted doesn't distinguish vertex vs
      // relationship deletes, and resolveLatestDoc/removeProperty operate on the shared Document
      // supertype), but nothing above exercised a deleted relationship as a SET target.
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:BugA {_id:'a'})-[r:BugRel {v:0}]->(b:BugA {_id:'b'})"));

      assertThatThrownBy(() -> database.transaction(() ->
          database.command("opencypher",
              "MATCH (:BugA {_id:'a'})-[r:BugRel]->(:BugA {_id:'b'}) DELETE r WITH r SET r.v = 99")))
          .isInstanceOf(CommandExecutionException.class);

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (:BugA {_id:'a'})-[r:BugRel]->(:BugA {_id:'b'}) RETURN r.v AS v")) {
        assertThat(rs.hasNext()).as("relationship DELETE must be rolled back").isTrue();
        assertThat(((Number) rs.next().getProperty("v")).longValue()).isEqualTo(0);
      }
    }
  }

  /**
   * id() and elementId() of a node or relationship deleted earlier in the same statement answer the id the entity had, as
   * Neo4j does, while its labels and properties stay inaccessible (issue #13582).
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class IdOfDeletedEntity extends TestHelper {

    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1})-[:R {w: 1}]->(:B {k: 2})"));
    }

    private List<Result> run(final String cypher) {
      return run(cypher, Map.of());
    }

    private List<Result> run(final String cypher, final Map<String, Object> params) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher, params)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    // Regression: #13582
    @Test
    void idOfDeletedRelationshipIsTheIdItHad() {
      final List<Result> rows = run("""
          MATCH ()-[r:R]->() WITH r, id(r) AS before, elementId(r) AS eBefore DELETE r
          RETURN id(r) = before AS sameId, id(r) IS NULL AS idIsNull, elementId(r) = eBefore AS sameEid,
                 elementId(r) IS NULL AS eidIsNull, type(r) AS t""");
      assertThat(rows).hasSize(1);
      final Result row = rows.getFirst();
      assertThat(row.<Boolean>getProperty("sameId")).isTrue();
      assertThat(row.<Boolean>getProperty("idIsNull")).isFalse();
      assertThat(row.<Boolean>getProperty("sameEid")).isTrue();
      assertThat(row.<Boolean>getProperty("eidIsNull")).isFalse();
      assertThat(row.<String>getProperty("t")).isEqualTo("R");
    }

    // Regression: #13582
    @Test
    void idOfDeletedNodeIsTheIdItHad() {
      final List<Result> rows = run("""
          MATCH (a:A) WITH a, id(a) AS before, elementId(a) AS eBefore DETACH DELETE a
          RETURN id(a) = before AS sameId, id(a) IS NULL AS idIsNull, elementId(a) = eBefore AS sameEid""");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Boolean>getProperty("sameId")).isTrue();
      assertThat(rows.getFirst().<Boolean>getProperty("idIsNull")).isFalse();
      assertThat(rows.getFirst().<Boolean>getProperty("sameEid")).isTrue();
    }

    // Regression: #13582
    @Test
    void eachDeletedNodeKeepsItsOwnId() {
      run("CREATE (:A {k: 10}), (:A {k: 11})");
      final List<Result> rows = run("MATCH (a:A) WITH a, id(a) AS before DETACH DELETE a RETURN before, id(a) AS after");
      assertThat(rows).hasSize(3);
      for (final Result row : rows)
        assertThat(row.<Object>getProperty("after")).isEqualTo(row.getProperty("before"));
      assertThat(rows.stream().map(r -> r.getProperty("after")).distinct().count()).isEqualTo(3);
    }

    // Regression: #13582
    /** The statement Neo4j-OGM sends to delete a relationship entity, which registers the ids it returns. */
    @Test
    void neo4jOgmRelationshipDeleteReturnsTheIds() {
      final long relId = ((Number) run("MATCH ()-[r:R]->() RETURN id(r) AS id").getFirst().getProperty("id")).longValue();
      final List<Result> rows = run("""
              UNWIND $rows AS row MATCH ()-[r]->() WHERE ID(r) = row.relId DELETE r RETURN ID(r) as ref, ID(r) as id, $type as type""",
          Map.of("rows", List.of(Map.of("relId", relId)), "type", "rel"));
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("ref")).longValue()).isEqualTo(relId);
      assertThat(((Number) rows.getFirst().getProperty("id")).longValue()).isEqualTo(relId);
    }

    // Regression: #13582
    /** The statement Neo4j-OGM sends to delete a node together with its relationships. */
    @Test
    void neo4jOgmNodeDeleteReturnsTheId() {
      final long nodeId = ((Number) run("MATCH (n:A) RETURN id(n) AS id").getFirst().getProperty("id")).longValue();
      final List<Result> rows = run("MATCH (n) WHERE id(n) = $id OPTIONAL MATCH (n)-[r0]-() DELETE r0, n RETURN ID(n)",
          Map.of("id", nodeId));
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("ID(n)")).longValue()).isEqualTo(nodeId);
    }

    // Regression: #13582
    @Test
    void deletedEntityHeldInAnotherAliasOrListKeepsItsId() {
      final List<Result> rows = run("""
          MATCH (a:A)-[r:R]->(b:B) WITH a, b, r, b AS other, [r] AS rels, id(b) AS bId, id(r) AS rId
          DELETE r, b
          RETURN id(other) = bId AS otherSame, id(rels[0]) = rId AS listSame, elementId(other) IS NULL AS otherEidNull""");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Boolean>getProperty("otherSame")).isTrue();
      assertThat(rows.getFirst().<Boolean>getProperty("listSame")).isTrue();
      assertThat(rows.getFirst().<Boolean>getProperty("otherEidNull")).isFalse();
    }

    // Regression: #13582
    @Test
    void deletedEntitiesOfAPathKeepTheirIds() {
      final List<Result> rows = run("""
          MATCH p = (a:A)-[r:R]->(b:B) WITH p, r, b, id(r) AS rId, id(b) AS bId
          DELETE r, b
          RETURN [x IN relationships(p) | id(x)] AS rels, [x IN nodes(p) | id(x)] AS nodes, rId, bId""");
      assertThat(rows).hasSize(1);
      final Result row = rows.getFirst();
      assertThat(row.<List<Object>>getProperty("rels")).containsExactly(row.<Object>getProperty("rId"));
      assertThat(row.<List<Object>>getProperty("nodes")).hasSize(2).last().isEqualTo(row.getProperty("bId"));
    }

    // Regression: #13582
    @Test
    void labelsAndPropertiesOfDeletedEntitiesStayInaccessible() {
      assertThatThrownBy(() -> run("MATCH (b:B) DETACH DELETE b RETURN labels(b)")).isInstanceOf(DeletedEntityException.class);
      assertThatThrownBy(() -> run("MATCH (b:B) DETACH DELETE b RETURN properties(b)")).isInstanceOf(DeletedEntityException.class);
      assertThatThrownBy(() -> run("MATCH ()-[r:R]->() DELETE r RETURN r.w")).isInstanceOf(DeletedEntityException.class);
      assertThatThrownBy(() -> run("MATCH ()-[r:R]->() DELETE r RETURN keys(r)")).isInstanceOf(DeletedEntityException.class);
    }

    // Regression: #13582
    @Test
    void namespacedIdFunctionsOfDeletedEntitiesAnswerTheRidTheyHad() {
      final List<Result> rows = run("""
          MATCH (a:A)-[r:R]->() WITH a, r, node.id(a) AS aBefore, rel.id(r) AS rBefore DETACH DELETE a
          RETURN node.id(a) = aBefore AS nodeSame, rel.id(r) = rBefore AS relSame""");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<Boolean>getProperty("nodeSame")).isTrue();
      assertThat(rows.getFirst().<Boolean>getProperty("relSame")).isTrue();
    }
  }

  /**
   * Issue #14058, without a race to win: a read answered by an index names records, and a commit that deletes one of them after the
   * index answered leaves an entry with no record behind. The read skips it, as it would not have found it had the commit come
   * first, instead of failing with a {@code RecordNotFoundException} (404).
   * <p>
   * The delete is committed between two batches of one read: the first batch opens the index cursor, which holds the entries of the
   * pages it read, then the vertices not served yet are deleted, then the read goes on. The same read through a label scan never
   * sees the deleted vertices, so every shape below has to answer what the label scan answers: the range scan, the seek (a key with more
   * entries than one consistent lookup serves, the leading property of a composite key), the index join and the MATCH NODE step.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class IndexReadDeletedVertex extends TestHelper {
    /** Vertices that carry the sought key: more than a batch (100 rows) and than ConsistentKeyLookup serves in one state (256 entries). */
    private static final int  TARGET     = 1_000;
    /** Vertices that carry another key, so that the index is what serves the read and not a scan of the label. */
    private static final int  BACKGROUND = 20_000;
    /** The vertices of the target with an id from here on are deleted while the read is under way. */
    private static final int  KEEP       = 500;
    private static final long KEY        = 7L;

    // Regression: #14058
    @Test
    void aRangeReadSkipsAVertexDeletedAfterTheIndexAnswered() {
      populate("p");
      final String query = "MATCH (n:L) WHERE n.p >= 7 AND n.p < 8 RETURN n.id AS id";

      assertThat(plan(query)).contains("NodeIndexRangeScan");
      assertSkipsTheDeleted(readDeletingMidway(query));
    }

    // Regression: #14058
    @Test
    void aSeekOfAKeyWithManyEntriesSkipsAVertexDeletedAfterTheIndexAnswered() {
      populate("p");
      final String query = "MATCH (n:L) WHERE n.p = 7 RETURN n.id AS id";

      assertThat(plan(query)).contains("NodeIndexSeek");
      assertSkipsTheDeleted(readDeletingMidway(query));
    }

    // Regression: #14058
    @Test
    void aSeekOfTheLeadingPropertyOfACompositeKeySkipsAVertexDeletedAfterTheIndexAnswered() {
      populate("p", "q");
      final String query = "MATCH (n:L) WHERE n.p = 7 RETURN n.id AS id";

      assertThat(plan(query)).contains("NodeIndexSeek");
      assertSkipsTheDeleted(readDeletingMidway(query));
    }

    // Regression: #14058
    @Test
    void anIndexJoinSkipsAVertexDeletedAfterTheIndexAnswered() {
      populate("p");
      database.getSchema().createVertexType("A");
      database.transaction(() -> database.newVertex("A").set("p", KEY).save());
      final String query = "MATCH (a:A), (n:L) WHERE n.p = a.p RETURN n.id AS id";

      assertThat(plan(query)).contains("IndexNestedLoopJoin");
      assertSkipsTheDeleted(readDeletingMidway(query));
    }

    // Regression: #14058
    @Test
    void anOptionalMatchOfAnIndexedPropertySkipsAVertexDeletedAfterTheIndexAnswered() {
      populate("p");
      // on the steps, where the MATCH NODE step reads the index itself
      final String query = "OPTIONAL MATCH /*steps*/ (n:L {p: 7}) RETURN n.id AS id";

      assertThat(plan(query)).contains("MATCH NODE (n:L)").contains("[index: L[p]]");
      assertSkipsTheDeleted(readDeletingMidway(query));
    }

    /** What the reads must answer: every vertex that is still there, once, and not the ones deleted before they were loaded. */
    private static void assertSkipsTheDeleted(final List<Long> ids) {
      final Set<Long> distinct = new HashSet<>(ids);
      assertThat(distinct).as("no vertex is served twice").hasSameSizeAs(ids);
      for (long id = 1; id < KEEP; id++)
        assertThat(distinct).as("the vertex %d is still there", id).contains(id);
      assertThat(ids).as("the vertices deleted before they were loaded are not rows").hasSizeLessThan(TARGET);
    }

    /**
     * Opens the read, takes its first row, which reads a batch and so opens the index cursor, deletes the vertices at the end of the
     * range in another transaction, and takes the remaining rows.
     */
    private List<Long> readDeletingMidway(final String query) {
      final List<Long> ids = new ArrayList<>();
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, query)) {
        ids.add(rs.next().<Number>getProperty("id").longValue());
        database.transaction(() -> database.command("opencypher", "MATCH (n:L) WHERE n.id >= " + KEEP + " AND n.id <= " + TARGET + " DELETE n").close());
        while (rs.hasNext())
          ids.add(rs.next().<Number>getProperty("id").longValue());
      }
      return ids;
    }

    private void populate(final String... indexedProperties) {
      database.getSchema().createVertexType("L");
      database.getSchema().getType("L").createProperty("id", Type.LONG);
      for (final String property : indexedProperties)
        database.getSchema().getType("L").createProperty(property, Type.LONG);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "L", indexedProperties);

      database.transaction(() -> {
        for (int i = 1; i <= TARGET; i++)
          database.newVertex("L").set("id", i).set("p", KEY).set("q", i).save();
        for (int i = 1; i <= BACKGROUND; i++)
          database.newVertex("L").set("id", TARGET + i).set("p", 1_000L + i).set("q", i).save();
      });
    }

    private String plan(final String query) {
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #14058: a read answered by an index range over a property reads the properties of the vertices the index named. A vertex a concurrent
   * commit deleted after the index answered has no properties to read: it is not a row, and the read must neither fail nor count
   * it. The same read through a label scan, an equality seek or SQL skips such a vertex.
   */
  @Tag("slow")
  @Nested
  class IndexRangeConcurrentDelete extends TestHelper {
    private static final long RUN_MS = 4_000;

    // Regression: #14058
    @Test
    void aRangeReadOfAPropertyNeverSeesARecordNotFound() throws Exception {
      database.command("opencypher", "CREATE INDEX FOR (n:L) ON (n.p)");
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 1000) AS i CREATE (:L {id: i, p: i % 100, q: i})"));

      final long stop = System.currentTimeMillis() + RUN_MS;
      final AtomicInteger next = new AtomicInteger(100_000);
      final AtomicInteger reads = new AtomicInteger();
      final List<Throwable> failures = new CopyOnWriteArrayList<>();
      final List<Thread> threads = new ArrayList<>();
      for (int t = 0; t < 2; t++) {
        threads.add(new Thread(() -> {
          while (System.currentTimeMillis() < stop) {
            final int from = next.getAndAdd(20);
            run(failures, () -> database.command("opencypher", "UNWIND range($from, $from + 19) AS i CREATE (:L {id: i, p: 7, q: i})", Map.of("from", from)).close());
          }
        }, "adder-" + t));
        threads.add(new Thread(() -> {
          while (System.currentTimeMillis() < stop)
            run(failures, () -> database.command("opencypher", "MATCH (n:L) WHERE n.id >= 100000 DELETE n").close());
        }, "remover-" + t));
      }
      for (int t = 0; t < 4; t++)
        threads.add(new Thread(() -> {
          while (System.currentTimeMillis() < stop)
            try (final ResultSet rs = database.query("opencypher", "MATCH (n:L) WHERE n.p >= 7 AND n.p < 8 RETURN n.q AS q")) {
              while (rs.hasNext())
                assertThat(rs.next().<Number>getProperty("q")).isNotNull();
              reads.incrementAndGet();
            } catch (final Throwable e) {
              failures.add(e);
            }
        }, "reader-" + t));
      threads.forEach(Thread::start);
      for (final Thread thread : threads)
        thread.join();

      if (!failures.isEmpty())
        throw new AssertionError(failures.size() + " failure(s) beside " + reads.get() + " completed reads, first: " + failures.getFirst(), failures.getFirst());
      assertThat(reads.get()).as("the readers must have run").isGreaterThan(0);
    }

    private void run(final List<Throwable> failures, final Runnable work) {
      try {
        database.transaction(work::run);
      } catch (final NeedRetryException e) {
        // CONTENTION BETWEEN THE WRITERS: THE DOCUMENTED, RETRYABLE OUTCOME
      } catch (final Throwable e) {
        failures.add(e);
      }
    }
  }

  // Regression: #14545
  /**
   * Regression test for issue #14545: after {@code DELETE p} on a path variable, {@code p} was replaced by the deleted-entity
   * marker, so {@code length(p)}, {@code nodes(p)} and {@code relationships(p)} failed with a type mismatch naming an internal
   * class and rolled the statement back, and {@code RETURN p} answered the string {@code "<deleted>"}. As in Neo4j, and as through
   * a FOREACH, the path stays a path read through the deletion view: its structure answers, a property of a member raises
   * DeletedEntityAccess.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class DeletedPathVariable extends TestHelper {
    private static final String PATH = "MATCH p = (:A {v: 1})-->() ";

    @BeforeEach
    void createPath() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {v: 1})-[:R]->(:A {v: 2})"));
    }

    @Test
    void lengthOfADeletedPathAnswers() {
      assertThat(longOf(PATH + "DELETE p RETURN length(p) AS x")).isEqualTo(1L);
      assertThat(nodesLeft()).isZero();
    }

    @Test
    void lengthOfADetachDeletedPathAnswers() {
      assertThat(longOf(PATH + "DETACH DELETE p RETURN length(p) AS x")).isEqualTo(1L);
      assertThat(nodesLeft()).isZero();
    }

    @Test
    void nodesOfADeletedPathAnswer() {
      assertThat(longOf(PATH + "DELETE p RETURN size(nodes(p)) AS x")).isEqualTo(2L);
    }

    @Test
    void relationshipsOfADeletedPathAnswer() {
      assertThat(longOf(PATH + "DELETE p RETURN size(relationships(p)) AS x"))
          .isEqualTo(1L);
    }

    @Test
    void aDeletedPathIsStillAPath() {
      final Object value = valueOf(PATH + "DELETE p RETURN p", "p");
      assertThat(value).isNotEqualTo("<deleted>");
      assertThat(value).isInstanceOf(TraversalPath.class);
      assertThat(((TraversalPath) value).length()).isEqualTo(1);
    }

    @Test
    void aPropertyOfAMemberOfADeletedPathRaisesDeletedEntityAccess() {
      assertThatThrownBy(() -> valueOf(PATH + "DELETE p RETURN nodes(p)[0].v AS x", "x"))
          .hasStackTraceContaining(DeletedEntityException.class.getName()).hasStackTraceContaining("DeletedEntityAccess");
      // the statement rolled back
      assertThat(nodesLeft()).isEqualTo(2L);
    }

    @Test
    void aPathDeletedThroughAForeachAnswersTheSame() {
      assertThat(longOf(PATH + "FOREACH (y IN [p] | DELETE y) RETURN length(p) AS x"))
          .isEqualTo(1L);
    }

    private long longOf(final String statement) {
      return ((Number) valueOf(statement, "x")).longValue();
    }

    private Object valueOf(final String statement, final String column) {
      final Object[] answer = new Object[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          assertThat(rs.hasNext()).isTrue();
          answer[0] = rs.next().getProperty(column);
          assertThat(rs.hasNext()).isFalse();
        }
      });
      return answer[0];
    }

    private long nodesLeft() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  // Regression: #14547
  /**
   * Regression test for issue #14547: a node or a relationship deleted inside {@code CALL { WITH a DELETE a }} was not marked
   * deleted for the outer query. {@code labels(a)} answered the old labels and committed, while {@code a.v}, {@code keys(a)} and
   * {@code SET a.v} failed with a raw RecordNotFoundException. As after a top-level DELETE (TCK Return2 [16]), and as Neo4j
   * refuses them, they raise DeletedEntityAccess; {@code id(a)} still answers.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class SubqueryDeletedOuterVariable extends TestHelper {
    private static final String DELETED_IN_BODY = "MATCH (a:A {v: 1}) CALL { WITH a DELETE a } ";

    @BeforeEach
    void createNodes() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {v: 1}), (:A {v: 2})"));
    }

    @Test
    void labelsOfANodeDeletedInTheBodyRaiseDeletedEntityAccess() {
      assertDeletedEntityAccess(DELETED_IN_BODY + "RETURN labels(a) AS x");
    }

    @Test
    void aPropertyOfANodeDeletedInTheBodyRaisesDeletedEntityAccess() {
      assertDeletedEntityAccess(DELETED_IN_BODY + "RETURN a.v AS x");
    }

    @Test
    void keysOfANodeDeletedInTheBodyRaiseDeletedEntityAccess() {
      assertDeletedEntityAccess(DELETED_IN_BODY + "RETURN keys(a) AS x");
    }

    @Test
    void aSetOfANodeDeletedInTheBodyRaisesDeletedEntityAccess() {
      assertDeletedEntityAccess(DELETED_IN_BODY + "SET a.v = 9");
    }

    @Test
    void anotherAliasOfTheNodeDeletedInTheBodyRaisesDeletedEntityAccess() {
      assertDeletedEntityAccess("MATCH (a:A {v: 1}) WITH a, a AS b CALL { WITH a DELETE a } RETURN b.v AS x");
    }

    @Test
    void theIdOfANodeDeletedInTheBodyStillAnswers() {
      final Object[] ids = new Object[2];
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:A {v: 1}) RETURN id(a) AS id")) {
        ids[0] = rs.next().getProperty("id");
      }
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", DELETED_IN_BODY + "RETURN id(a) AS id")) {
          ids[1] = rs.next().getProperty("id");
        }
      });
      assertThat(ids[1]).isEqualTo(ids[0]);
      assertThat(nodesLeft()).isEqualTo(1L);
    }

    @Test
    void aPropertyOfARelationshipDeletedInTheBodyRaisesDeletedEntityAccess() {
      database.transaction(() -> database.command("opencypher", "MATCH (a:A {v: 1}), (b:A {v: 2}) CREATE (a)-[:R {w: 1}]->(b)"));
      assertDeletedEntityAccess("MATCH ()-[r:R]->() CALL { WITH r DELETE r } RETURN r.w AS x");
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:R]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
    }

    @Test
    void aNodeTheBodyDidNotDeleteStillReadsItsWrites() {
      // control: the body writes, the outer variable reads the write (issue #4182)
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (a:A {v: 1}) CALL { WITH a SET a.v = 5 } RETURN a.v AS x")) {
          assertThat(rs.next().<Number>getProperty("x").longValue()).isEqualTo(5L);
        }
      });
    }

    /** The statement is refused with DeletedEntityAccess and rolled back: both nodes are still there. */
    private void assertDeletedEntityAccess(final String statement) {
      assertThatThrownBy(() -> database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          while (rs.hasNext())
            rs.next();
        }
      })).as(statement).hasStackTraceContaining(DeletedEntityException.class.getName()).hasStackTraceContaining("DeletedEntityAccess");
      assertThat(nodesLeft()).isEqualTo(2L);
    }

    private long nodesLeft() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }
}
