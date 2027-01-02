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
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.graph.StripedEdgeList;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Read/write visibility inside one statement: write barriers, Halloween protection, autocommit atomicity and deleting while walking.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherWriteVisibilityTest {
  /**
   * Issues #8826 and #8827: a no-op boundary (a {@code CALL (*) { RETURN 0 }} or an empty {@code OPTIONAL MATCH}) between a
   * write clause and a {@code LIMIT} must not change what the write does to the graph.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue8826Issue8827CypherWriteBoundary extends TestHelper {

    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private void drain(final String cypher) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext())
            rs.next();
        }
      });
    }

    private void setup8826() {
      drain("CREATE (b:B {k: 'x'}), (a1:A {id: 1}), (a2:A {id: 2}), (c:C {id: 3}), (b)-[:R]->(a1), (b)-[:R]->(a2), (b)-[:S]->(c)");
      drain("UNWIND range(1, 10) AS i CREATE (:D {id: i}), (f:F {id: i})-[:T]->(e:E {id: i})");
    }

    private static final String MATCH_8826 = "MATCH p0 = TRAIL (n0) <-[]- (n1:B {k: 'x'}) -[:S]-> (x:C), (n2:D), (n3:E) <-[:T]- (y:F) "
        + "WHERE n1.k =~ '.*' FOREACH (i IN range(0, 9) | CREATE (:Z {k: i})) WITH n0, n1, n2, n3, p0 LIMIT 1 ";

    @Test
    void noOpCallDoesNotChangeForeachCardinality() {
      setup8826();
      drain(MATCH_8826 + "RETURN n0, n1, n2, n3, p0");
      final long control = count("MATCH (z:Z) RETURN count(z) AS c");
      drain("MATCH (n) DETACH DELETE n");
      setup8826();

      drain(MATCH_8826 + "WITH n0, n1, n2, n3, p0 CALL (*) { RETURN 0 AS barrier } WITH n0, n1, n2, n3, p0 RETURN n0, n1, n2, n3, p0");
      final long withCall = count("MATCH (z:Z) RETURN count(z) AS c");
      assertThat(withCall).isEqualTo(control).isEqualTo(2000L);
    }

    @Test
    void foreachRunsForEveryRowBeforeLimit() {
      setup8826();
      final long rows = count("MATCH p0 = TRAIL (n0) <-[]- (n1:B {k: 'x'}) -[:S]-> (x:C), (n2:D), (n3:E) <-[:T]- (y:F) RETURN count(*) AS c");
      drain(MATCH_8826 + "RETURN n0");
      assertThat(count("MATCH (z:Z) RETURN count(z) AS c")).isEqualTo(rows * 10);
    }

    private void setup8827() {
      drain("UNWIND range(1, 5) AS i CREATE (a:A {id: i})-[:R]->(b:B {id: i}), (p:P {k: 0})-[:S]->(q:Q {id: i}), (m:M {k: 'm'})-[:T]->(z:Z {k: 'z'})");
    }

    private static final String HEAD_8827 = "OPTIONAL MATCH (n0:A)-[r0:R]->(), p0 = (p:P {k: 0})-[:S]->(), p1 = (m:M {k: 'm'})-[:T]->({k: 'z'}) "
        + "WHERE n0.id IS NOT NULL AND p0 IS NOT NULL AND p1 IS NOT NULL ";
    private static final String CALL_8827 = "CALL (n0, p0, p1) { SET n0.k = NULL DETACH DELETE n0 RETURN DISTINCT max('pma') AS alias0 } ";

    @Test
    void emptyOptionalMatchDoesNotChangeDetachDeleteState() {
      setup8827();
      drain(HEAD_8827 + "WITH * WHERE n0 IS NOT NULL AND p0 IS NOT NULL AND p1 IS NOT NULL " + CALL_8827 + "WITH alias0 LIMIT 1 RETURN alias0");
      final long control = count("MATCH (n) RETURN count(n) AS c");
      final long controlEdges = count("MATCH ()-[r]->() RETURN count(r) AS c");
      drain("MATCH (n) DETACH DELETE n");

      setup8827();
      final String barrier = "OPTIONAL MATCH (__barrier:NoSuchType) WHERE false ";
      drain(HEAD_8827 + barrier + "WITH n0, r0, p0, p1 WITH * WHERE n0 IS NOT NULL AND p0 IS NOT NULL AND p1 IS NOT NULL " + barrier
          + "WITH n0, r0, p0, p1 " + CALL_8827 + barrier + "WITH alias0 WITH alias0 LIMIT 1 RETURN alias0");
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(control).isEqualTo(25L);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(controlEdges).isEqualTo(10L);
    }

    @Test
    void createRunsForEveryRowBeforeFinalLimit() {
      drain("UNWIND range(1, 500) AS i CREATE (n:Item {i: i}) RETURN n LIMIT 1");
      assertThat(count("MATCH (n:Item) RETURN count(n) AS c")).isEqualTo(500L);
    }

    @Test
    void createRunsForEveryRowBeforeWithLimit() {
      drain("UNWIND range(1, 500) AS i CREATE (n:Item {i: i}) WITH n LIMIT 1 RETURN n");
      assertThat(count("MATCH (n:Item) RETURN count(n) AS c")).isEqualTo(500L);
    }

    private void seedItems() {
      drain("UNWIND range(1, 500) AS i CREATE (:Src {i: i})");
    }

    @Test
    void labeledMatchCreateBeforeReturnLimit() {
      seedItems();
      drain("MATCH (a:Src) CREATE (:Out {i: a.i}) RETURN a LIMIT 1");
      assertThat(count("MATCH (o:Out) RETURN count(o) AS c")).isEqualTo(500L);
    }

    @Test
    void labeledMatchCreateBeforeWithLimit() {
      seedItems();
      drain("MATCH (a:Src) CREATE (:Out {i: a.i}) WITH a LIMIT 1 RETURN a");
      assertThat(count("MATCH (o:Out) RETURN count(o) AS c")).isEqualTo(500L);
    }

    @Test
    void labeledMatchSetBeforeWithLimit() {
      seedItems();
      drain("MATCH (a:Src) SET a.seen = true WITH a LIMIT 1 RETURN a");
      assertThat(count("MATCH (a:Src) WHERE a.seen = true RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void labeledMatchDeleteBeforeWithLimit() {
      seedItems();
      drain("MATCH (a:Src) DELETE a WITH 1 AS x LIMIT 1 RETURN x");
      assertThat(count("MATCH (a:Src) RETURN count(a) AS c")).isZero();
    }

    @Test
    void mergeBeforeSkipAndLimit() {
      drain("UNWIND range(1, 500) AS i MERGE (:Mg {i: i}) WITH i SKIP 1 LIMIT 1 RETURN i");
      assertThat(count("MATCH (a:Mg) RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void removeBeforeWithLimit() {
      drain("UNWIND range(1, 500) AS i CREATE (:Rm {i: i, t: 1})");
      drain("MATCH (a:Rm) REMOVE a.t WITH a LIMIT 1 RETURN a");
      assertThat(count("MATCH (a:Rm) WHERE a.t IS NULL RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void limitZeroAfterWriteStillWrites() {
      drain("UNWIND range(1, 500) AS i CREATE (:Lz {i: i}) WITH i LIMIT 0 RETURN i");
      assertThat(count("MATCH (a:Lz) RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void readOnlyLimitKeepsStreaming() {
      seedItems();
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (a:Src) RETURN a LIMIT 1")) {
        assertThat(rs.next().toString()).doesNotContain("EagerStep");
      }
    }

    @Test
    void standaloneForeachBeforeWithAndReturnLimit() {
      seedItems();
      drain("MATCH (a:Src) FOREACH (i IN [1, 2] | CREATE (:Fe)) WITH a LIMIT 1 RETURN a");
      assertThat(count("MATCH (f:Fe) RETURN count(f) AS c")).isEqualTo(1000L);
      drain("MATCH (a:Src) FOREACH (i IN [1] | CREATE (:Fr)) RETURN a LIMIT 1");
      assertThat(count("MATCH (f:Fr) RETURN count(f) AS c")).isEqualTo(500L);
    }

    @Test
    void writingSubqueryBeforeLimit() {
      seedItems();
      drain("MATCH (a:Src) CALL (a) { CREATE (:Sq {i: a.i}) RETURN 1 AS one } WITH a LIMIT 1 RETURN a");
      assertThat(count("MATCH (s:Sq) RETURN count(s) AS c")).isEqualTo(500L);
    }

    @Test
    void orderByAndAggregationLimitStillWriteForEveryRow() {
      seedItems();
      drain("MATCH (a:Src) CREATE (:Ob {i: a.i}) WITH a ORDER BY a.i LIMIT 1 RETURN a");
      assertThat(count("MATCH (o:Ob) RETURN count(o) AS c")).isEqualTo(500L);
      drain("MATCH (a:Src) CREATE (:Ag {i: a.i}) RETURN count(a) AS n LIMIT 1");
      assertThat(count("MATCH (o:Ag) RETURN count(o) AS c")).isEqualTo(500L);
    }

    @Test
    void writeBeforeLimitPlansTheBarrier() {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (a:Src) SET a.x = 1 RETURN a LIMIT 1")) {
        assertThat(rs.next().toString()).contains("EagerStep");
      }
    }

    @Test
    void parameterLimitAfterWriteKeepsTheFirstRowsAndWritesAll() {
      seedItems();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (a:Src) CREATE (:Out {i: a.i}) WITH a SKIP 2 LIMIT $n RETURN a.i AS i",
            Map.of("n", 3))) {
          int rows = 0;
          while (rs.hasNext()) {
            rs.next();
            rows++;
          }
          assertThat(rows).isEqualTo(3);
        }
      });
      assertThat(count("MATCH (o:Out) RETURN count(o) AS c")).isEqualTo(500L);
    }

    @Test
    void filteredLimitAfterWriteStillReturnsMatchingRows() {
      seedItems();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (a:Src) CREATE (:Out {i: a.i}) WITH a WHERE a.i > 400 LIMIT 5 RETURN a.i AS i")) {
          int rows = 0;
          while (rs.hasNext()) {
            rs.next();
            rows++;
          }
          assertThat(rows).isEqualTo(5);
        }
      });
      assertThat(count("MATCH (o:Out) RETURN count(o) AS c")).isEqualTo(500L);
    }

    @Test
    void repeatedLimitsAfterWriteStillWriteForEveryRow() {
      drain("UNWIND range(1, 500) AS i CREATE (:Lz {i: i}) WITH i LIMIT 1 WITH i LIMIT 0 RETURN i");
      assertThat(count("MATCH (a:Lz) RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void returnLimitZeroAfterWriteStillWrites() {
      drain("UNWIND range(1, 500) AS i CREATE (:Rz {i: i}) RETURN i LIMIT 0");
      assertThat(count("MATCH (a:Rz) RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void distinctLimitAfterWriteStillWritesAndDeduplicates() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "UNWIND range(1, 500) AS i CREATE (:Dt {i: i}) WITH DISTINCT i % 7 AS k LIMIT 3 RETURN k")) {
          int rows = 0;
          while (rs.hasNext()) {
            rs.next();
            rows++;
          }
          assertThat(rows).isEqualTo(3);
        }
      });
      assertThat(count("MATCH (a:Dt) RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void skipWithoutLimitAfterWriteStillWrites() {
      drain("UNWIND range(1, 500) AS i CREATE (:Sk {i: i}) WITH i SKIP 10 RETURN i");
      assertThat(count("MATCH (a:Sk) RETURN count(a) AS c")).isEqualTo(500L);
    }

    @Test
    void writeProcedureBeforeLimitRunsForEveryRow() {
      drain("UNWIND range(1, 300) AS i CREATE (:Wp {i: i})");
      drain("CREATE (:Hub)");
      drain("MATCH (h:Hub), (w:Wp) CALL merge.relationship(h, 'LINKS', {}, {}, w) YIELD rel WITH rel LIMIT 1 RETURN rel");
      assertThat(count("MATCH (:Hub)-[r:LINKS]->(:Wp) RETURN count(r) AS c")).isEqualTo(300L);
    }

    @Test
    void limitZeroWithOrderByAfterWriteStillWrites() {
      drain("UNWIND range(1, 500) AS i CREATE (:Ol {i: i}) WITH i ORDER BY i LIMIT 0 RETURN i");
      assertThat(count("MATCH (a:Ol) RETURN count(a) AS c")).isEqualTo(500L);
    }
  }

  /**
   * Issue #10190: a Cypher write statement run through the embedded API with no transaction open is ONE transaction, as it
   * is over HTTP and as Neo4j's implicit transaction is. The write steps used to begin and commit their own, row by row, so
   * a failing statement kept the writes made before the error, a MERGE over several pairs conflicted with its own earlier
   * rows, and a label round trip never returned.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue10190AutoCommitStatementAtomicity extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A");
        database.getSchema().createVertexType("B");
        database.getSchema().createEdgeType("R");
        database.getSchema().createEdgeType("S");
      });
    }

    @Test
    void aFailingCreateLeavesNothingBehind() {
      assertThatThrownBy(() -> drain("CREATE (:A {k: 1}) WITH 1 AS z RETURN 1 / (z - 1) AS e")).hasMessageContaining("/ by zero");
      assertThat(graph()).isEmpty();
      assertThat(database.isTransactionActive()).isFalse();
    }

    @Test
    void aSetFailingOnALaterRowUndoesTheEarlierRows() {
      setup("CREATE (:A {k: 0}), (:A {k: 1})");
      assertThatThrownBy(() -> drain("MATCH (n:A) WITH n ORDER BY n.k SET n.i = 10 / (n.k - 1)")).hasMessageContaining("/ by zero");
      assertThat(graph()).containsExactly("[A]{k=0}", "[A]{k=1}");
    }

    @Test
    void aDeleteRefusedOnALaterRowUndoesTheEarlierRows() {
      setup("CREATE (:A {k: 0}), (:A {k: 1})-[:R]->(:A {k: 2})");
      assertThatThrownBy(() -> drain("MATCH (n:A) DELETE n")).hasMessageContaining("still has relationships");
      assertThat(graph()).containsExactly("[A]{k=0}", "[A]{k=1}", "[A]{k=2}");
      assertThat(relationships()).isEqualTo(1);
    }

    @Test
    void aMergeOverPairsCreatesEveryRelationship() {
      setup("CREATE (:A {k: 0}), (:A {k: 1}), (:A {k: 2})");
      drain("MATCH (a:A), (b:A) WHERE a.k < b.k MERGE (a)-[:S]->(b)");
      assertThat(relationships()).isEqualTo(3);
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS) // A HANG DETECTOR: THE STATEMENT USED TO NEVER RETURN
    void aLabelRoundTripReturnsAndKeepsTheLabel() {
      setup("CREATE (:A {k: 0})");
      final List<Result> rows = drain("MATCH (n:A) REMOVE n:A SET n:A RETURN labels(n) AS l");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<List<String>>getProperty("l")).containsExactly("A");
      assertThat(graph()).containsExactly("[A]{k=0}");
    }

    @Test
    void aSucceedingStatementIsCommittedAsOneTransaction() {
      setup("CREATE (:A {k: 0}), (:A {k: 1}), (:A {k: 2})");
      // THE SAME STATEMENT IN AN EXPLICIT TRANSACTION IS THE YARDSTICK: ONE PER ROW USED TO BE COMMITTED WITHOUT ONE
      final long beforeExplicit = writeTransactions();
      database.transaction(() -> drain("MATCH (n:A) SET n.j = n.k"));
      final long explicitCommits = writeTransactions() - beforeExplicit;

      final long before = writeTransactions();
      drain("MATCH (n:A) SET n.i = n.k * 10");
      assertThat(writeTransactions() - before).isEqualTo(explicitCommits);
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(graph()).containsExactly("[A]{i=0, j=0, k=0}", "[A]{i=10, j=1, k=1}", "[A]{i=20, j=2, k=2}");
    }

    @Test
    void aStatementInsideAnOpenTransactionIsLeftToItsOwner() {
      setup("CREATE (:A {k: 0})");
      database.begin();
      try {
        drain("MATCH (n:A) SET n.i = 1");
        // THE CALLER'S TRANSACTION IS STILL OPEN AND STILL OWNS THE WRITE
        assertThat(database.isTransactionActive()).isTrue();
      } finally {
        database.rollback();
      }
      assertThat(graph()).containsExactly("[A]{k=0}");
    }

    @Test
    void callInTransactionsStillCommitsItsBatches() {
      setup("UNWIND range(1, 10) AS i CREATE (:A {k: i})");
      drain("MATCH (n:A) CALL { WITH n SET n.done = true } IN TRANSACTIONS OF 3 ROWS");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) WHERE n.done RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(10L);
      }
      assertThat(database.isTransactionActive()).isFalse();
    }

    /**
     * The commit follows the drain of the write statement, so every write shape must have run before it: each is committed
     * (seen from ANOTHER thread, which has no view of this thread's transaction) and nothing is left open.
     */
    @Test
    void everyWriteShapeIsDrainedBeforeTheCommit() throws Exception {
      final String[][] shapes = {
          { "UNWIND range(1, 3) AS i CREATE (n:B {k: i}) RETURN n.k AS k", "MATCH (n:B) RETURN count(n) AS c", "3" },
          { "MATCH (n:B) WITH n WHERE n.k > 1 SET n.big = true RETURN n", "MATCH (n:B) WHERE n.big RETURN count(n) AS c", "2" },
          { "MATCH (n:B) WITH collect(n) AS ns FOREACH (x IN ns | SET x.f = 1)", "MATCH (n:B) WHERE n.f = 1 RETURN count(n) AS c", "3" },
          { "CREATE (:A {k: 100}) RETURN 1 AS x UNION ALL CREATE (:A {k: 101}) RETURN 2 AS x",
              "MATCH (n:A) WHERE n.k >= 100 RETURN count(n) AS c", "2" },
          { "CALL merge.node(['A'], {k: 200}, {}, {}) YIELD node RETURN node", "MATCH (n:A {k: 200}) RETURN count(n) AS c", "1" },
          { "MATCH (a:A {k: 100}), (b:A {k: 101}) CREATE (a)-[r:R]->(b) RETURN r LIMIT 1", "MATCH ()-[r:R]->() RETURN count(r) AS c", "1" },
          { "CALL { CREATE (:A {k: 300}) } RETURN 1 AS x", "MATCH (n:A {k: 300}) RETURN count(n) AS c", "1" } };

      for (final String[] shape : shapes) {
        final List<Result> rows = drain(shape[0]);
        assertThat(database.isTransactionActive()).as(shape[0]).isFalse();
        assertThat(countFromAnotherThread(shape[1])).as(shape[0] + " (" + rows.size() + " rows)").isEqualTo(Long.parseLong(shape[2]));
      }
    }

    /** The rows are read only after command() returned, or never: the writes are committed either way, PROFILE included. */
    @Test
    void theWritesAreCommittedBeforeTheResultIsRead() throws Exception {
      final ResultSet unread = database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (n:B {k: i}) RETURN n");
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(countFromAnotherThread("MATCH (n:B) RETURN count(n) AS c")).isEqualTo(4L);
      int rows = 0;
      while (unread.hasNext()) {
        assertThat(unread.next().<Object>getProperty("n")).isNotNull();
        ++rows;
      }
      unread.close();
      assertThat(rows).isEqualTo(4);

      database.command("opencypher", "MATCH (n:B) SET n.seen = true RETURN n").close();
      assertThat(countFromAnotherThread("MATCH (n:B) WHERE n.seen RETURN count(n) AS c")).isEqualTo(4L);

      database.command("opencypher", "PROFILE MATCH (n:B) SET n.profiled = true RETURN n").close();
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(countFromAnotherThread("MATCH (n:B) WHERE n.profiled RETURN count(n) AS c")).isEqualTo(4L);
    }

    /**
     * Concurrent auto-commit statements on one record conflict, and a conflict re-runs the whole statement from committed
     * state: every increment that reports success lands exactly once, none is lost and none is applied twice.
     */
    @Test
    void aConflictReRunsTheWholeStatementOnce() throws Exception {
      setup("CREATE (:A {k: 0, v: 0})");
      final int threads = 4;
      final int perThread = 25;
      final AtomicInteger succeeded = new AtomicInteger();
      final AtomicInteger refused = new AtomicInteger();
      final List<Throwable> unexpected = new CopyOnWriteArrayList<>();
      final CountDownLatch start = new CountDownLatch(1);
      final List<Thread> workers = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final Thread worker = new Thread(() -> {
          try {
            start.await();
            for (int i = 0; i < perThread; i++)
              try {
                database.command("opencypher", "MATCH (n:A {k: 0}) SET n.v = n.v + 1").close();
                succeeded.incrementAndGet();
              } catch (final NeedRetryException e) {
                // ALL THE ATTEMPTS CONFLICTED: THE INCREMENT IS NOT APPLIED, AND THE CALLER IS TOLD
                refused.incrementAndGet();
              }
          } catch (final Throwable e) {
            unexpected.add(e);
          }
        });
        workers.add(worker);
        worker.start();
      }
      start.countDown();
      for (final Thread worker : workers)
        worker.join();

      assertThat(unexpected).isEmpty();
      assertThat(succeeded.get() + refused.get()).isEqualTo(threads * perThread);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A {k: 0}) RETURN n.v AS v")) {
        assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(succeeded.get());
      }
    }

    /** A UNION of writes is one statement: a failing branch takes back what the other branches wrote. */
    @Test
    void aUnionOfWritesFailingInOneBranchLeavesNothingBehind() throws Exception {
      assertThatThrownBy(() -> drain("CREATE (:A {k: 1}) RETURN 1 AS x UNION ALL CREATE (:A {k: 2}) WITH 0 AS z RETURN 1 / z AS x"))
          .hasMessageContaining("/ by zero");
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(countFromAnotherThread("MATCH (n:A) RETURN count(n) AS c")).isZero();
    }

    /** A statement refused by an existence constraint checked at its end is rolled back before the error reaches the caller. */
    @Test
    void aFailedExistenceCheckAtTheEndOfTheStatementRollsItBack() throws Exception {
      database.command("opencypher", "CREATE CONSTRAINT b_k_exists IF NOT EXISTS FOR (n:B) REQUIRE n.k IS NOT NULL").close();
      setup("CREATE (:A {k: 0})");

      assertThatThrownBy(() -> drain("MATCH (a:A) SET a.touched = true CREATE (:B {name: 'no k'})")).hasMessageContaining("k");
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(countFromAnotherThread("MATCH (n:B) RETURN count(n) AS c")).isZero();
      assertThat(countFromAnotherThread("MATCH (n:A) WHERE n.touched RETURN count(n) AS c")).isZero();

      // PROFILE runs the write the same way: in the statement's transaction, with the constraints checked at its end
      assertThatThrownBy(() -> drain("PROFILE MATCH (a:A) SET a.touched = true CREATE (:B {name: 'no k'})")).hasMessageContaining("k");
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(countFromAnotherThread("MATCH (n:B) RETURN count(n) AS c")).isZero();
      assertThat(countFromAnotherThread("MATCH (n:A) WHERE n.touched RETURN count(n) AS c")).isZero();
    }

    private long countFromAnotherThread(final String cypher) throws Exception {
      final long[] count = new long[1];
      final Throwable[] failure = new Throwable[1];
      final Thread reader = new Thread(() -> {
        try (final ResultSet rs = database.query("opencypher", cypher)) {
          count[0] = rs.next().<Number>getProperty("c").longValue();
        } catch (final Throwable t) {
          failure[0] = t;
        }
      });
      reader.start();
      reader.join();
      if (failure[0] != null)
        throw new AssertionError("The read from another thread failed: " + cypher, failure[0]);
      return count[0];
    }

    private void setup(final String cypher) {
      database.transaction(() -> database.command("opencypher", cypher).close());
    }

    private List<Result> drain(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    private List<String> graph() {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN labels(n) AS l, properties(n) AS p ORDER BY n.k")) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.getProperty("l") + "" + new TreeMap<>(r.<Map<String, Object>>getProperty("p")));
        }
      }
      return out;
    }

    private long relationships() {
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r]->() RETURN count(r) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private long writeTransactions() {
      return ((Number) database.getStats().get("writeTx")).longValue();
    }
  }

  /**
   * Issue #10251 (the Halloween problem): an openCypher write that moves the key of the index its MATCH walks must update
   * every matched record exactly once. The range scan used to meet the keys the statement had just written ahead of its
   * cursor, update the same records again and again, and end in an {@code OutOfMemoryError}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue10251SetIndexedRangeHalloween extends TestHelper {
    private static final int N = 300;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A").createProperty("k", Integer.class);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "A", "k");
      });
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, " + N + ") AS i CREATE (:A {k: i})").close());
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // A HANG DETECTOR: THE STATEMENT USED TO NEVER RETURN
    void autoCommitSetOfTheRangeKeyRaisesEveryKeyOnce() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void setOfTheRangeKeyInsideATransactionRaisesEveryKeyOnce() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000").close());
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void lowerBoundedDescendingMoveRaisesEveryKeyOnce() {
      // THE KEYS MOVE DOWN, BEHIND AN ASCENDING CURSOR BUT AHEAD OF A DESCENDING ONE
      database.command("opencypher", "MATCH (n:A) WHERE n.k <= " + N + " WITH n ORDER BY n.k DESC SET n.k = n.k - 1000").close();
      assertRaisedOnce(-1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void boundedRangeReturnsEachRowOnce() {
      final List<Result> rows = drain("MATCH (n:A) WHERE n.k >= 1 AND n.k <= " + N + " SET n.k = n.k + 1 RETURN n.k AS k");
      assertThat(rows).hasSize(N);
      // EVERY KEY EXACTLY ONCE: A NODE SKIPPED AND ANOTHER RAISED TWICE WOULD KEEP THE COUNT AND THE BOUNDS
      final List<Integer> returned = new ArrayList<>();
      for (final Result row : rows)
        returned.add(row.<Number>getProperty("k").intValue());
      assertThat(returned).containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(2, N + 1).boxed().toList());
      final List<Integer> stored = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN n.k AS k")) {
        while (rs.hasNext())
          stored.add(rs.next().<Number>getProperty("k").intValue());
      }
      assertThat(stored).containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(2, N + 1).boxed().toList());
      assertRaisedOnce(1);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void mapMergeOfTheRangeKeyRaisesEveryKeyOnce() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 SET n += {k: n.k + 1000}").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void setThroughAWithRaisesEveryKeyOnce() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 WITH n, n.k AS old SET n.k = old + 1000").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void mergeOnCreateSetOfTheRangeKeyRaisesEveryKeyOnce() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 MERGE (n)-[:R]->(m:B {id: n.k}) ON CREATE SET n.k = n.k + 1000").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void mergeOnMatchSetOfTheRangeKeyRaisesEveryKeyOnce() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 MERGE (m:A {k: n.k}) ON MATCH SET m.k = m.k + 1000").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void legacyPipelineRaisesEveryKeyOnce() {
      // THE STEPS READ NO INDEX RANGE
      database.command("opencypher", LegacySteps.FIRST_CLAUSE + "MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void matchBehindACallRaisesEveryKeyOnce() {
      database.command("opencypher", "CALL { RETURN 1 AS x } MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000 * x").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void matchBehindAnUnwindRaisesEveryKeyOnce() {
      database.command("opencypher", "UNWIND [1] AS x MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000 * x").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void indexOrderedDescendingReturnRaisesEveryKeyOnceInOrder() {
      final List<Result> rows = drain("MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000 RETURN n.k AS k ORDER BY k DESC");
      assertThat(rows).hasSize(N);
      assertThat(rows.getFirst().<Number>getProperty("k").intValue()).isEqualTo(N + 1000);
      assertThat(rows.getLast().<Number>getProperty("k").intValue()).isEqualTo(1001);
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void indexOrderedScanWithNullKeysRaisesEveryKeyOnce() {
      // AN INDEX-ORDERED SCAN OF THE WHOLE LABEL ALSO READS THE VERTICES THAT HAVE NO KEY, AFTER THE INDEX
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 10) AS i CREATE (:A {other: i})").close());
      database.command("opencypher", "MATCH (n:A) WITH n ORDER BY n.k SET n.k = coalesce(n.k, 0) + 1000").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c, min(n.k) AS lo, max(n.k) AS hi")) {
        final Result r = rs.next();
        assertThat(r.<Number>getProperty("c").longValue()).isEqualTo(N + 10);
        assertThat(r.<Number>getProperty("lo").intValue()).isEqualTo(1000);
        assertThat(r.<Number>getProperty("hi").intValue()).isEqualTo(N + 1000);
      }
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void joinOnACompositePrefixRaisesEveryKeyOnce() {
      // THE INNER SIDE OF AN INDEX NESTED-LOOP JOIN SEEKS A PREFIX PER LEFT ROW
      database.transaction(() -> {
        database.getSchema().createVertexType("C").createProperty("g", Integer.class);
        database.getSchema().getType("C").createProperty("k", Integer.class);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "C", "g", "k");
        database.getSchema().createVertexType("G").createProperty("g", Integer.class);
      });
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, " + N + ") AS i CREATE (:C {g: i % 2, k: i})").close();
        database.command("opencypher", "CREATE (:G {g: 0}), (:G {g: 1})").close();
      });

      final String join = "MATCH (x:G), (n:C) WHERE n.g = x.g SET n.k = n.k + 1000";
      assertThat(explain(join)).contains("IndexNestedLoopJoin");
      database.command("opencypher", join).close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:C) RETURN count(n) AS c, min(n.k) AS lo, max(n.k) AS hi")) {
        final Result r = rs.next();
        assertThat(r.<Number>getProperty("c").longValue()).isEqualTo(N);
        assertThat(r.<Number>getProperty("lo").intValue()).isEqualTo(1001);
        assertThat(r.<Number>getProperty("hi").intValue()).isEqualTo(N + 1000);
      }
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void theAddressesReadFirstAreChargedToTheHeapBudgetAndReleased() {
      final long baseline = QueryHeapBudget.getReservedBytes();
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000").close();
      assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);

      // 150,000 addresses take about 2MB, past a budget of 1MB: the statement fails, rolls back and gives the budget back
      database.transaction(() -> database.command("opencypher", "UNWIND range(" + (N + 1) + ", 150000) AS i CREATE (:A {k: i})").close());
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      try {
        assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:A) WHERE n.k > 1000 SET n.k = n.k + 1000000").close())
            .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
        assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
      } finally {
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) WHERE n.k > 1000000 RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void setInsideACallSubqueryRaisesEveryKeyOnce() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 CALL { WITH n SET n.k = n.k + 1000 }").close();
      assertRaisedOnce(1000);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void thePrefixSeekGivesBackTheHeapItCharged() {
      database.transaction(() -> {
        database.getSchema().createVertexType("C").createProperty("g", Integer.class);
        database.getSchema().getType("C").createProperty("k", Integer.class);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "C", "g", "k");
      });
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, " + N + ") AS i CREATE (:C {g: 1, k: i})").close());
      final long baseline = QueryHeapBudget.getReservedBytes();
      database.command("opencypher", "MATCH (n:C {g: 1}) SET n.k = n.k + 1000").close();
      database.command("opencypher", "MATCH (n:C) WHERE n.g IN [1, 2] SET n.k = n.k + 1000").close();
      assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:C) RETURN min(n.k) AS lo, max(n.k) AS hi")) {
        final Result r = rs.next();
        assertThat(r.<Number>getProperty("lo").intValue()).isEqualTo(2001);
        assertThat(r.<Number>getProperty("hi").intValue()).isEqualTo(N + 2000);
      }
    }

    @Test
    void aWriteOfAnotherKeyKeepsStreamingAndWritesEveryNode() {
      database.command("opencypher", "MATCH (n:A) WHERE n.k > 0 SET n.other = n.k * 2").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) WHERE n.other = n.k * 2 RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(N);
      }
      assertRaisedOnce(0);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void createInTheScannedTypeCreatesOnePerMatchedRow() {
      // THE SAME PROBLEM WITHOUT AN INDEX: THE NEW NODES LAND IN THE TYPE THE MATCH SCANS
      database.command("opencypher", "MATCH (n:A) CREATE (:A {k: n.k + 1000})").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(2L * N);
      }
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void setOfTheTrailingKeyOfACompositePrefixSeekRaisesEveryKeyOnce() {
      // THE SEEK OF A PREFIX WALKS THE ENTRIES SHARING IT: RAISING THE TRAILING KEY MOVES EACH ONE AHEAD OF THE CURSOR
      database.transaction(() -> {
        database.getSchema().createVertexType("C").createProperty("g", Integer.class);
        database.getSchema().getType("C").createProperty("k", Integer.class);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "C", "g", "k");
      });
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, " + N + ") AS i CREATE (:C {g: 1, k: i})").close());

      database.command("opencypher", "MATCH (n:C {g: 1}) SET n.k = n.k + 1000").close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:C) RETURN count(n) AS c, min(n.k) AS lo, max(n.k) AS hi")) {
        final Result r = rs.next();
        assertThat(r.<Number>getProperty("c").longValue()).isEqualTo(N);
        assertThat(r.<Number>getProperty("lo").intValue()).isEqualTo(1001);
        assertThat(r.<Number>getProperty("hi").intValue()).isEqualTo(N + 1000);
      }
    }

    @Test
    void theRangeIsReadFirstOnlyWhenTheStatementWritesItsKey() {
      assertThat(explain("MATCH (n:A) WHERE n.k > 0 SET n.k = n.k + 1000")).contains("range read first");
      assertThat(explain("MATCH (n:A) WHERE n.k > 0 SET n += {k: 1}")).contains("range read first");
      // A WRITE OF ANOTHER KEY KEEPS THE STREAMING SCAN
      assertThat(explain("MATCH (n:A) WHERE n.k > 0 SET n.other = 1")).doesNotContain("range read first");
      assertThat(explain("MATCH (n:A) WHERE n.k > 0 RETURN n")).doesNotContain("range read first");
    }

    private String explain(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + cypher)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private void assertRaisedOnce(final int delta) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c, min(n.k) AS lo, max(n.k) AS hi")) {
        final Result r = rs.next();
        assertThat(r.<Number>getProperty("c").longValue()).isEqualTo(N);
        assertThat(r.<Number>getProperty("lo").intValue()).isEqualTo(1 + delta);
        assertThat(r.<Number>getProperty("hi").intValue()).isEqualTo(N + delta);
      }
      // THE INDEX AGREES WITH THE RECORDS: EVERY KEY IS FOUND, ONCE
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM A WHERE k >= " + (1 + delta) + " AND k <= " + (N + delta))) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(N);
      }
    }

    private List<Result> drain(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }
  }

  /**
   * Issue #15815: a MATCH the step pipeline answers from a prefix of a composite index streamed what is past the entries it reads
   * whole, so a SET of a later column of the index moved the entries ahead of the walk and the statement met them again, without
   * end. Every write is capped, so that a walk that meets its own entries ends with a wrong key instead of hanging.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class Issue15815PrefixSeekHalloween extends TestHelper {
    private static final int    N     = 700;
    private static final String RAISE = "CASE WHEN n.k2 < 20000 THEN n.k2 + 1000 ELSE n.k2 END";

    private void createNodes(final int buckets, final Class<?> prefixType) {
      database.transaction(() -> {
        database.getSchema().buildVertexType().withName("C").withTotalBuckets(buckets).create();
        database.getSchema().getType("C").createProperty("k1", prefixType);
        database.getSchema().getType("C").createProperty("k2", Integer.class);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "C", "k1", "k2");
      });
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(0, " + (N - 1) + ") AS i CREATE (:C {k1: 1, k2: i, id: i}), (:C {k1: 2, k2: i, id: -1})").close());
    }

    /** Joins each node of the prefix 1 to the one as far from its other end. */
    private void createMirrors() {
      database.transaction(
          () -> database.command("opencypher", "MATCH (a:C {k1: 1}), (b:C {k1: 1}) WHERE b.id = " + (N - 1) + " - a.id CREATE (a)-[:R]->(b)")
              .close());
    }

    // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH of most of them
    @ParameterizedTest
    @CsvSource({ "1, ''", "8, ''", "1, '" + LegacySteps.FIRST_CLAUSE + "'", "8, '" + LegacySteps.FIRST_CLAUSE + "'" })
    void aSetOfALaterColumnWritesEachNodeOnce(final int buckets, final String clauseBefore) {
      createNodes(buckets, Integer.class);
      final String[] statements = {
          "UNWIND [1] AS k MATCH (n:C {k1: 1}) SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C {k1: 1}) SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C {k1: k}) SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C) WHERE n.k1 = 1 SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C {k1: 1}) WITH n SET n.k2 = $raise",
          "MATCH (n:C {k1: 1}) WITH n SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C {k1: 1}) SET n += {k2: $raise}",
          "WITH 1 AS k MATCH (n:C {k1: 1}) SET n = {k1: 1, id: n.id, k2: $raise}",
          "WITH 'k2' AS k MATCH (n:C {k1: 1}) SET n[k] = $raise",
          "OPTIONAL MATCH (n:C {k1: 1}) SET n.k2 = $raise",
          "MATCH (n:C {k1: 1}) CALL { WITH n SET n.k2 = $raise }",
          "MATCH (n:C {k1: 1}) CALL { WITH n SET n.k2 = $raise } IN TRANSACTIONS OF 10 ROWS",
          "WITH 1 AS k MATCH (n:C {k1: 1}) FOREACH (x IN [1] | SET n.k2 = $raise)",
          "WITH 1 AS k CALL { MATCH (n:C {k1: 1}) SET n.k2 = $raise }",
          "WITH 1 AS k CALL (k) { MATCH (n:C {k1: k}) SET n.k2 = $raise RETURN count(n) AS c } RETURN c",
          "WITH 1 AS k CALL { MATCH (n:C {k1: 1}) RETURN n } SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C {k1: 1}) MERGE (m:M {id: 1}) ON CREATE SET n.k2 = $raise ON MATCH SET n.k2 = $raise",
          "WITH 1 AS k MATCH (n:C {k1: 1}) MATCH (m:C {k1: n.k1, k2: n.k2}) SET m.k2 = CASE WHEN m.k2 < 20000 THEN m.k2 + 1000 ELSE m.k2 END" };
      for (int i = 0; i < statements.length; i++) {
        final String statement = clauseBefore + statements[i].replace("$raise", RAISE);
        database.command("opencypher", statement).close();
        // EACH STATEMENT RAISES THE KEYS THE ONE BEFORE IT LEFT
        assertThat(offsets(1)).as(statement).hasSize(N).containsOnly((i + 1) * 1000);
      }
    }

    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void aRemoveOfALaterColumnMeetsEachNodeOnce(final String clauseBefore) {
      createNodes(1, Integer.class);
      database.begin();
      assertThat(rows(clauseBefore + "WITH 1 AS k MATCH (n:C {k1: 1}) REMOVE n.k2 RETURN n.id AS id")).hasSize(N).doesNotHaveDuplicates();
      database.rollback();
      // AN ENTRY WITHOUT THE KEY GOES TO THE FRONT OF THE PREFIX: ONLY A NODE THE WALK HAS NOT REACHED CAN BE MISSED
      createMirrors();
      assertThat(rows(clauseBefore + "WITH 1 AS k MATCH (n:C {k1: 1}) MATCH (n)-[:R]->(m) REMOVE m.k2 RETURN n.id AS id")).hasSize(N)
          .doesNotHaveDuplicates();
      assertThat(rows("MATCH (n:C {k1: 1}) WHERE n.k2 IS NOT NULL RETURN n.id AS id")).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void aDecimalPrefixSoughtWithADoubleIsReadFirst(final String clauseBefore) {
      createNodes(1, BigDecimal.class);
      final String statement = clauseBefore + "WITH 1.0 AS k MATCH (n:C {k1: k}) SET n.k2 = " + RAISE;
      database.command("opencypher", statement).close();
      assertThat(offsets(1)).hasSize(N).containsOnly(1000);
    }

    @ParameterizedTest
    @ValueSource(strings = { "WITH 1 AS k MATCH (n:C {k1: 1})", LegacySteps.FIRST_CLAUSE + "MATCH (n:C {k1: 1})", "MATCH (n:C {k1: 1})",
        "MATCH (x:G), (n:C) WHERE n.k1 = x.k1" })
    void aWriteThroughAnotherVariableHidesNoNodeFromTheWalk(final String match) {
      createNodes(1, Integer.class);
      database.transaction(() -> database.command("opencypher", "CREATE (:G {k1: 1})").close());
      createMirrors();
      // EACH NODE MOVES ITS MIRROR TO THE FRONT OF THE PREFIX, BEHIND THE WALK FOR THE ONES NOT YET SERVED
      final List<Object> served = rows(match + " MATCH (n)-[:R]->(m) SET m.k2 = -1 - m.id RETURN n.id AS id");
      assertThat(served).hasSize(N).doesNotHaveDuplicates();
    }

    /** The barrier in front of a CREATE or a MERGE of the label matched keeps the nodes out of the walk, however the prefix is read. */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void aCreateOrMergeInThePrefixWaitsForTheWalkToEnd(final String clauseBefore) {
      createNodes(1, Integer.class);
      for (final String write : List.of("CREATE (:C {k1: 1, k2: n.k2 + 1000})", "MERGE (:C {k1: 1, k2: n.k2 + 1000})"))
        try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + clauseBefore + "WITH 1 AS k MATCH (n:C {k1: 1}) " + write)) {
          assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(write).contains("EAGER");
        }
      database.command("opencypher",
          clauseBefore + "WITH 1 AS k MATCH (n:C {k1: 1}) CREATE (:C {k1: 1, k2: n.k2 + 1000, id: n.id + 1000})").close();
      assertThat(offsets(1)).hasSize(2 * N);
      database.command("opencypher",
          clauseBefore + "WITH 1 AS k MATCH (n:C {k1: 2}) MERGE (:C {k1: 2, k2: n.k2 + 1000, id: 7})").close();
      assertThat(offsets(2)).hasSize(2 * N);
    }

    @Test
    void theEntriesAreReadFirstOnlyWhenTheStatementWritesAColumnOfTheIndex() {
      createNodes(1, Integer.class);
      // MORE ADDRESSES THAN A BUDGET OF 1MB HOLDS: ONLY A WALK THAT STREAMS THEM REACHES THE LIMIT
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 150000) AS i CREATE (:C {k1: 3, k2: i})").close());
      final long baseline = QueryHeapBudget.getReservedBytes();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      try {
        // THE OPTIONAL MATCH RUNS ON THE STEPS. A CALL IN FRONT WOULD COUNT AS A WRITE OF EVERY COLUMN
        for (final String match : List.of("WITH 1 AS k MATCH (n:C {k1: 3})", "WITH 1 AS k OPTIONAL MATCH (n:C {k1: 3})",
            "MATCH (n:C {k1: 3})")) {
          assertThat(rows(match + " WITH n LIMIT 3 SET n.other = 1 RETURN n.k2 AS id")).as(match).hasSize(3);
          assertThat(rows(match + " RETURN n.k2 AS id LIMIT 3")).as(match).hasSize(3);
          assertThatThrownBy(() -> rows(match + " WITH n LIMIT 3 SET n.k2 = 0 RETURN n.k2 AS id")).as(match)
              .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
          assertThat(QueryHeapBudget.getReservedBytes()).as(match).isLessThanOrEqualTo(baseline);
        }
      } finally {
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
      }
      // THE HEAP GOES BACK WHEN THE WALK ENDS TOO
      database.command("opencypher", "WITH 1 AS k MATCH (n:C {k1: 1}) SET n.k2 = " + RAISE).close();
      assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
    }

    /** How far each node of the prefix is from the key it was created with. */
    private List<Integer> offsets(final int prefix) {
      final List<Integer> offsets = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT k2, id FROM C WHERE k1 = " + prefix)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          offsets.add(row.<Number>getProperty("k2").intValue() - row.<Number>getProperty("id").intValue());
        }
      }
      return offsets;
    }

    private List<Object> rows(final String cypher) {
      final List<Object> ids = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          ids.add(rs.next().getProperty("id"));
      }
      return ids;
    }
  }

  /**
   * Issue #15858: the counterpart of #15815 for relationships. A MATCH that finds relationships by a prefix of a composite index
   * walked the prefix while the statement wrote a later column of the index, so it met the entries it had moved ahead of the walk
   * again and never met the ones moved behind it. Every write is capped, so that a walk that meets its own entries ends with a wrong
   * key instead of hanging.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class Issue15858EdgePrefixSeekHalloween extends TestHelper {
    private static final int    N     = 700;
    private static final String RAISE = "CASE WHEN r.k2 < 20000 THEN r.k2 + 1000 ELSE r.k2 END";

    /** Two types with an index each, and a subtype that inherits the one of E: N relationships of each per value of k1. */
    private void createEdges(final int buckets, final Class<?> prefixType) {
      database.transaction(() -> {
        database.getSchema().createVertexType("V", 1);
        for (final String type : List.of("E", "F")) {
          database.getSchema().buildEdgeType().withName(type).withTotalBuckets(buckets).create();
          database.getSchema().getType(type).createProperty("k1", prefixType);
          database.getSchema().getType(type).createProperty("k2", Integer.class);
          database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, type, "k1", "k2");
        }
        database.getSchema().buildEdgeType().withName("Sub").withTotalBuckets(buckets).withSuperType("E").create();
      });
      database.transaction(() -> database.command("opencypher", "UNWIND range(0, " + (N - 1) + ") AS i CREATE (:V {id: i})").close());
      // EACH RELATIONSHIP ENDS WHERE ITS MIRROR STARTS
      for (final String type : List.of("E", "F", "Sub"))
        for (int k1 = 1; k1 <= 2; k1++) {
          final String create = "MATCH (a:V), (b:V) WHERE b.id = " + (N - 1) + " - a.id CREATE (a)-[:" + type + " {id: a.id, k1: " + k1
              + ", k2: a.id}]->(b)";
          database.transaction(() -> database.command("opencypher", create).close());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 8 })
    void aSetOfALaterColumnWritesEachRelationshipOnce(final int buckets) {
      createEdges(buckets, Integer.class);
      final String[] statements = {
          "MATCH (n)-[r:F {k1: 1}]->(b) SET r.k2 = $raise",
          "MATCH (n)<-[r:F {k1: 1}]-(b) SET r.k2 = $raise",
          "MATCH ()-[r:F]->() WHERE r.k1 = 1 SET r.k2 = $raise",
          "MATCH (n:V)-[r:F]->(b:V) WHERE r.k1 = 1 SET r.k2 = $raise",
          "MATCH (n)-[r:F {k1: 1}]->(b) WITH r SET r.k2 = $raise",
          "MATCH (n)-[r:F {k1: 1}]->(b) SET r += {k2: $raise}",
          "MATCH (n)-[r:F {k1: 1}]->(b) SET r = {k1: 1, id: r.id, k2: $raise}",
          "WITH 'k2' AS k MATCH (n)-[r:F {k1: 1}]->(b) SET r[k] = $raise",
          "MATCH (n)-[r:F {k1: 1}]->(b) SET r['k' + '2'] = $raise",
          "MATCH (n)-[r:F {k1: 1}]->(b) FOREACH (x IN [1] | SET r.k2 = $raise)",
          "MATCH (n)-[r:F {k1: 1}]->(b) CALL { WITH r SET r.k2 = $raise }",
          "WITH 1 AS k CALL { MATCH (n)-[r:F {k1: 1}]->(b) SET r.k2 = $raise }",
          "MATCH (n)-[r:F {k1: 1}]->(b) MERGE (m:M {id: 1}) ON CREATE SET r.k2 = $raise ON MATCH SET r.k2 = $raise" };
      for (int i = 0; i < statements.length; i++) {
        final String statement = statements[i].replace("$raise", RAISE);
        database.command("opencypher", statement).close();
        // EACH STATEMENT RAISES THE KEYS THE ONE BEFORE IT LEFT
        assertThat(offsets("F", 1)).as(statement).hasSize(N).containsOnly((i + 1) * 1000);
        assertThat(offsets("F", 2)).as(statement).hasSize(N).containsOnly(0);
      }
    }

    @Test
    void aSetReturnsEachRelationshipOnce() {
      createEdges(1, Integer.class);
      final String statement = "MATCH (n)-[r:F {k1: 1}]->(b) SET r.k2 = " + RAISE + " RETURN r.id AS id";
      assertThat(plan(statement)).contains("MATCH EDGE BY INDEX");
      assertThat(rows(statement)).hasSize(N).doesNotHaveDuplicates();
      assertThat(rows("MATCH (n)-[r:F {k1: 1}]->(b) REMOVE r.k2 RETURN r.id AS id")).hasSize(N).doesNotHaveDuplicates();
    }

    @ParameterizedTest
    @ValueSource(strings = { "F {k1: 1}", "F {k1: 1.0}", "Sub {k1: 1}" })
    void aWriteThroughAnotherVariableHidesNoRelationshipFromTheWalk(final String pattern) {
      createEdges(1, pattern.contains("1.0") ? BigDecimal.class : Integer.class);
      final String type = pattern.substring(0, pattern.indexOf(' '));
      final String statement = "MATCH (n)-[r:" + pattern + "]->(b) MATCH (b)-[s:" + type
          + "]->(c) WHERE s.id = b.id SET s.k2 = -1 - s.id RETURN r.id AS id, elementId(s) AS s";
      assertThat(plan(statement)).contains("MATCH EDGE BY INDEX");
      // TWO RELATIONSHIPS OF THE TYPE LEAVE EACH NODE, ONE PER VALUE OF k1
      final List<Object> served = rows(statement);
      assertThat(served).hasSize(2 * N);
      assertThat(new HashSet<>(served)).hasSize(N);
      assertThat(count("MATCH ()-[s:" + type + "]->() WHERE s.k2 = -1 - s.id RETURN count(s) AS id")).isEqualTo(2L * N);
    }

    @Test
    void everyKeyAndEveryTypeOfTheSeekIsReadFirst() {
      createEdges(1, Integer.class);
      final String list = "MATCH (n)-[r:F]->(b) WHERE r.k1 IN [1, 2] SET r.k2 = " + RAISE + " RETURN r.k1 * 10000 + r.id AS id";
      assertThat(rows(list)).hasSize(2 * N).doesNotHaveDuplicates();
      assertThat(offsets("F", 1)).hasSize(N).containsOnly(1000);
      assertThat(offsets("F", 2)).hasSize(N).containsOnly(1000);

      // ONE INDEX OF THE TWO IS ENOUGH, AND THE TYPE THAT INHERITS ITS INDEX IS ANSWERED BY THE SEEK OF ITS PARENT
      final String types = "MATCH (n)-[r:E|F {k1: 1}]->(b) SET r.k2 = " + RAISE + " RETURN elementId(r) AS id";
      assertThat(plan(types)).contains("MATCH EDGE BY INDEX").contains("E|F");
      assertThat(rows(types)).hasSize(3 * N).doesNotHaveDuplicates();
      assertThat(offsets("E", 1)).hasSize(2 * N).containsOnly(1000);
      assertThat(offsets("F", 1)).hasSize(N).containsOnly(2000);
    }

    @Test
    void anUndirectedHopServesBothOrdersOfEachRelationship() {
      createEdges(1, Integer.class);
      final List<Object> served = rows("MATCH (n)-[r:F {k1: 1}]-(b) SET r.k2 = " + RAISE + " RETURN r.id AS id");
      assertThat(served).hasSize(2 * N);
      assertThat(new HashSet<>(served)).hasSize(N);
    }

    @Test
    void aWholeKeyOfManyEntriesOnTheOptimizerIsReadFirst() {
      createEdges(1, Integer.class);
      database.command("opencypher", "MATCH ()-[r:F]->() SET r.k2 = r.k1").close();
      final String statement = "MATCH (n:V)-[r:F]->(b:V) WHERE r.k1 IN [1, 2] AND r.k2 IN [1, 2] SET r.k2 = 3 - r.k2 RETURN elementId(r) AS id";
      assertThat(plan(statement)).contains("EdgeIndexSeek");
      assertThat(rows(statement)).hasSize(2 * N).doesNotHaveDuplicates();
      assertThat(count("MATCH ()-[r:F]->() WHERE r.k2 = 3 - r.k1 RETURN count(r) AS id")).isEqualTo(2L * N);
    }

    @Test
    void theEntriesAreReadFirstOnlyWhenTheStatementWritesAColumnOfTheIndex() {
      createEdges(1, Integer.class);
      // MORE ADDRESSES THAN A BUDGET OF 1MB HOLDS: ONLY A WALK THAT STREAMS THEM REACHES THE LIMIT
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:V {id: 0}), (b:V {id: 1}) UNWIND range(1, 70000) AS i CREATE (a)-[:F {k1: 3, k2: i}]->(b)").close());
      final long baseline = QueryHeapBudget.getReservedBytes();
      final String match = "MATCH (n)-[r:F {k1: 3}]->(b)";
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      try {
        assertThat(rows(match + " WITH r LIMIT 3 SET r.other = 1 RETURN r.k2 AS id")).hasSize(3);
        assertThat(rows(match + " RETURN r.k2 AS id LIMIT 3")).hasSize(3);
        assertThatThrownBy(() -> rows(match + " WITH r LIMIT 3 SET r.k2 = 0 RETURN r.k2 AS id"))
            .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
        assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
      } finally {
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
      }
      // THE HEAP GOES BACK WHEN THE WALK ENDS, OR A LIMIT STOPS IT
      database.command("opencypher", "MATCH (n)-[r:E|F {k1: 1}]->(b) SET r.k2 = " + RAISE).close();
      assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
      assertThat(rows("MATCH (n)-[r:E|F {k1: 1}]->(b) WITH r LIMIT 3 SET r.k2 = 0 RETURN r.id AS id")).hasSize(3);
      assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
    }

    /** How far each relationship of the prefix, subtypes included, is from the key it was created with. */
    private List<Integer> offsets(final String type, final int prefix) {
      final List<Integer> offsets = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT k2, id FROM " + type + " WHERE k1 = " + prefix)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          offsets.add(row.<Number>getProperty("k2").intValue() - row.<Number>getProperty("id").intValue());
        }
      }
      return offsets;
    }

    private String plan(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + cypher)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private long count(final String cypher) {
      return ((Number) rows(cypher).getFirst()).longValue();
    }

    private List<Object> rows(final String cypher) {
      final List<Object> ids = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          ids.add(rs.next().getProperty("id"));
      }
      return ids;
    }
  }

  /**
   * Issue #11173: the filter of a MATCH must read the graph as it was before a later clause of the same query writes the key it
   * filters on, whatever the pull batch size. A write that names the key waits for the MATCH of every row; an opaque map write
   * keeps streaming, so the upsert shapes {@code MATCH (n {id: row.id}) SET n += row} are not made eager.
   */
  @Nested
  class Issue11173MatchFilterSeesLaterSet extends TestHelper {
    private static final String EAGER = "EAGER";

    @Test
    void matchWhereMatchesEveryRowBeforeTheSetRuns() {
      assertThat(count("""
          CREATE (b:B {k: 1})
          WITH b
          UNWIND range(1, 150) AS i
          CREATE (a:A {i: i})-[:R]->(b)
          WITH a, b
          MATCH (a)-[:R]->(c:B) WHERE c.k = 1
          SET c.k = 2
          RETURN count(*) AS c""")).isEqualTo(150L);
    }

    @Test
    void matchInlinePropertyMatchesEveryRowBeforeTheRemoveRuns() {
      assertThat(count("""
          CREATE (b:B {k: 1})
          WITH b
          UNWIND range(1, 150) AS i
          CREATE (a:A {i: i})-[:R]->(b)
          WITH a, b
          MATCH (a)-[:R]->(c:B {k: 1})
          REMOVE c.k
          RETURN count(*) AS c""")).isEqualTo(150L);
    }

    @Test
    void matchWhereMatchesEveryRowBeforeASetOfAMapLiteralRuns() {
      assertThat(count("""
          CREATE (b:B {k: 1})
          WITH b
          UNWIND range(1, 150) AS i
          CREATE (a:A {i: i})-[:R]->(b)
          WITH a, b
          MATCH (a)-[:R]->(c:B) WHERE c.k = 1
          SET c += {k: 2}
          RETURN count(*) AS c""")).isEqualTo(150L);
    }

    @Test
    void matchWhereMatchesEveryRowBeforeAMergeActionRuns() {
      assertThat(count("""
          CREATE (b:B {k: 1})
          WITH b
          UNWIND range(1, 150) AS i
          CREATE (a:A {i: i})-[:R]->(b)
          WITH a, b
          MATCH (a)-[:R]->(c:B) WHERE c.k = 1
          MERGE (m:M {id: 1}) ON CREATE SET c.k = 2 ON MATCH SET c.k = 2
          RETURN count(*) AS c""")).isEqualTo(150L);
    }

    @Test
    void barrierIsPlannedWhereAWriteNamesAKeyTheMatchFiltersOn() {
      assertThat(explain("MATCH (a)-[:R]->(b) WHERE b.k = 1 SET b.k = 2")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b {k: 1}) REMOVE b.k")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WHERE b.k = 1 SET b += {k: 2}")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WHERE b.k = 1 FOREACH (x IN [1] | SET b.k = 2)")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WHERE b.k = 1 CALL (b) { SET b.k = 2 }")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WHERE b.k = 1 CALL (b) { SET b.other = 2 }")).doesNotContain(EAGER);
    }

    @Test
    void upsertShapesKeepStreaming() {
      // an opaque map write may rewrite the lookup key, but holding the whole input for it is not worth it
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += row")).doesNotContain(EAGER);
      assertThat(explain("LOAD CSV WITH HEADERS FROM 'file:///x.csv' AS row MATCH (n:P {id: row.id}) SET n += row")).doesNotContain(EAGER);
      // a write of another key, and a statement that starts with a one-node MATCH (a different node on every row)
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n.name = row.name")).doesNotContain(EAGER);
      assertThat(explain("MATCH (n:P) WHERE n.k = 1 SET n.k = 2")).doesNotContain(EAGER);
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private long count(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        final Result row = resultSet.next();
        return ((Number) row.getProperty("c")).longValue();
      }
    }
  }

  /**
   * Issue #11230: an opaque map write ({@code SET n += map}, {@code SET n = map}) that can rewrite the key a MATCH looked the node up
   * by must wait for the MATCH of every row, or the MATCH of a later duplicate lookup sees the write of an earlier row and the row
   * count depends on the pull batch. The upsert shape, where the written map is the very row the lookup key is read from
   * ({@code MATCH (n {id: row.id}) SET n += row}), rewrites the key with the value it was found by and keeps streaming.
   */
  @Nested
  class Issue11230OpaqueMapWriteLookupKey extends TestHelper {
    private static final String EAGER = "EAGER";
    private static final int    ROWS  = 150;

    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void duplicateLookupsMatchBeforeAnOpaqueWriteOfAnotherMapRewritesTheKey(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      database.command("opencypher", "CREATE (:P {id: 1})");
      final List<Object> rows = new ArrayList<>();
      for (int i = 0; i < ROWS; i++)
        rows.add(Map.of("id", 1, "props", Map.of("id", 2)));
      assertThat(count(clauseBefore + "UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += row.props RETURN count(*) AS c",
          Map.of("rows", rows)))
          .isEqualTo((long) ROWS);
    }

    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void duplicateLookupsMatchBeforeAWholeMapReplacementRewritesTheKey(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      database.command("opencypher", "CREATE (:P {id: 1})");
      final List<Object> rows = new ArrayList<>();
      for (int i = 0; i < ROWS; i++)
        rows.add(Map.of("id", 1, "props", Map.of("id", 2)));
      assertThat(count(clauseBefore + "UNWIND $rows AS row MATCH (n:P) WHERE n.id = row.id SET n = row.props RETURN count(*) AS c",
          Map.of("rows", rows)))
          .isEqualTo((long) ROWS);
    }

    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void theUpsertShapeStillAnswersEveryRow(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      database.command("opencypher", "CREATE (:P {id: 1})");
      final List<Object> rows = new ArrayList<>();
      for (int i = 0; i < ROWS; i++)
        rows.add(Map.of("id", 1, "name", "x"));
      assertThat(count(clauseBefore + "UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += row RETURN count(*) AS c",
          Map.of("rows", rows)))
          .isEqualTo((long) ROWS);
    }

    @Test
    void barrierIsPlannedWhereTheWrittenMapIsNotTheRowTheKeyComesFrom() {
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += row.props")).contains(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n = row.props")).contains(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += $other")).contains(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P) WHERE n.id = row.id SET n += row.props")).contains(EAGER);
      // the key is read from another property of the row than the one the map is written to
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.oldId}) SET n += row")).contains(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P) WHERE n.id > row.id SET n += row")).contains(EAGER);
      // the map is a row, but not the one the lookup was fed from
      assertThat(explain("UNWIND $rows AS row UNWIND $others AS other MATCH (n:P {id: row.id}) SET n += other")).contains(EAGER);
      // a name rebound by a WITH is not the row the key was read from
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) WITH n, {id: 7} AS row SET n += row")).contains(EAGER);
      // a key projected from another property of the row than the one it is looked up by
      assertThat(explain("UNWIND [{id: 1, o: 2}] AS row WITH row, row.o AS id MATCH (n:P {id: id}) SET n += row")).contains(EAGER);
      // the write goes through another variable than the one the key was looked up by
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}), (m:P {id: row.other}) SET m += row")).contains(EAGER);
      // a subquery whose body writes an opaque map
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) CALL (n, row) { SET n += row.props }")).contains(EAGER);
      // a key computed per row
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n[row.key] = 1")).contains(EAGER);
    }

    @Test
    void upsertShapesKeepStreaming() {
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += row")).doesNotContain(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n = row")).doesNotContain(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P) WHERE n.id = row.id SET n += row")).doesNotContain(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P) WHERE row.id = n.id SET n += row")).doesNotContain(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P) WHERE row.id = n.id AND n.id > 0 SET n += row")).contains(EAGER);
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) WITH n, row SET n += row")).doesNotContain(EAGER);
      assertThat(explain("LOAD CSV WITH HEADERS FROM 'file:///x.csv' AS row MATCH (n:P {id: row.id}) SET n += row")).doesNotContain(EAGER);
      assertThat(explain("LOAD CSV WITH HEADERS FROM 'file:///x.csv' AS row WITH row, row.id AS id MATCH (n:P {id: id}) SET n += row"))
          .doesNotContain(EAGER);
      assertThat(explain("MATCH (n:P) WHERE n.k = 1 SET n += $map")).doesNotContain(EAGER);
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private long count(final String query, final Map<String, Object> parameters) {
      try (final ResultSet resultSet = database.command("opencypher", query, parameters)) {
        final Result row = resultSet.next();
        return ((Number) row.getProperty("c")).longValue();
      }
    }
  }

  /**
   * Issue #11234: one {@code MATCH (a)-[e]->(b) ... DELETE e} statement that deletes many of the OLDEST edges of a vertex failed with
   * {@code RecordNotFoundException}: the statement emptied a segment of the edge list, the removal deleted that segment, and a walk
   * of the same statement that was still streaming then stepped onto it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue11234DeleteOldestEdgesWhileWalking extends TestHelper {

    private static final String DELETE = """
        UNWIND range($from, $to) AS i
        MATCH (a:Entity {external_id: 'HUB'})-[e:RELATES_TO]->(b:Entity {external_id: 'E' + i})
        DELETE e RETURN b.external_id AS b""";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Entity");
      database.command("sql", "CREATE PROPERTY Entity.external_id STRING");
      database.command("sql", "CREATE INDEX ON Entity (external_id) UNIQUE");
      database.command("sql", "CREATE EDGE TYPE RELATES_TO");
    }

    @Test
    void deletingTheOldestEdgesInOneStatementDeletesThemAll() {
      buildHub(3000);

      assertThat(deleteRange(0, 99)).isEqualTo(100);
      assertThat(hubDegree()).isEqualTo(2900);
      assertThat(hubDegreeTo("E0")).isZero();
      assertThat(hubDegreeTo("E99")).isZero();
      assertThat(hubDegreeTo("E100")).isEqualTo(1);

      assertThat(deleteRange(100, 1099)).isEqualTo(1000);
      assertThat(hubDegree()).isEqualTo(1900);
      assertThat(checkDatabaseErrors()).isZero();
    }

    /** The clause in front keeps the statement on the steps, whose own walk of the edge list then meets the deleted segments. */
    @Test
    void deletingTheOldestEdgesOnTheStepsDeletesThemAll() {
      buildHub(3000);

      assertThat(deleteRange(LegacySteps.FIRST_CLAUSE + DELETE, 0, 999)).isEqualTo(1000);
      assertThat(hubDegree()).isEqualTo(2000);
      assertThat(hubDegreeTo("E999")).isZero();
      assertThat(hubDegreeTo("E1000")).isEqualTo(1);
      assertThat(checkDatabaseErrors()).isZero();
    }

    @Test
    void aSmallerHubFailsTheSameWay() {
      buildHub(300);

      assertThat(deleteRange(0, 99)).isEqualTo(100);
      assertThat(hubDegree()).isEqualTo(200);
      assertThat(checkDatabaseErrors()).isZero();
    }

    @Test
    void deletingEveryEdgeOldestFirstEmptiesTheList() {
      buildHub(3000);

      assertThat(deleteRange(0, 2999)).isEqualTo(3000);
      assertThat(hubDegree()).isZero();
      assertThat(checkDatabaseErrors()).isZero();

      // THE LIST IS STILL USABLE AFTERWARDS
      database.command("opencypher", "MATCH (a:Entity {external_id: 'HUB'}), (b:Entity {external_id: 'E5'}) CREATE (a)-[:RELATES_TO]->(b)");
      assertThat(hubDegree()).isEqualTo(1);
    }

    @Test
    void aSuperNodeHubFailsTheSameWay() {
      // THE HUB IS PROMOTED TO THE STRIPED LAYOUT HALF WAY: THE OLDEST EDGES STAY ON THE CLASSIC CHAIN, THE NEWEST GO TO THE STRIPES
      database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 256);
      buildHub(3000);
      assertThat(database.getSchema().existsBucket(StripedEdgeList.stripeBucketName("Entity", 0))).isTrue();

      assertThat(deleteRange(0, 999)).isEqualTo(1000);
      assertThat(hubDegree()).isEqualTo(2000);
      assertThat(deleteRange(1000, 2999)).isEqualTo(2000);
      assertThat(hubDegree()).isZero();
      assertThat(checkDatabaseErrors()).isZero();
    }

    @Test
    void aStatementTakenBackLeavesNoStaleRelinkForTheNextOne() {
      buildHub(3000);

      database.transaction(() -> {
        // THE FIRST STATEMENT EMPTIES AND DELETES THE OLD SEGMENTS, THEN FAILS: ONLY IT IS TAKEN BACK, THE TRANSACTION GOES ON
        assertThatThrownBy(() -> database.command("opencypher", """
            UNWIND range(0, 999) AS i
            MATCH (a:Entity {external_id: 'HUB'})-[e:RELATES_TO]->(b:Entity {external_id: 'E' + i})
            DELETE e WITH count(*) AS n RETURN 1 / (n - n) AS boom""").stream().count()).hasMessageContaining("/ by zero");
        assertThat(hubDegree()).isEqualTo(3000);

        // THE SAME SEGMENTS ARE EMPTIED AND DELETED AGAIN, BY A STATEMENT THAT STREAMS ITS MATCH INTO ITS DELETE
        assertThat(deleteRange(0, 999)).isEqualTo(1000);
        assertThat(hubDegree()).isEqualTo(2000);
        assertThat(deleteRange(1000, 1999)).isEqualTo(1000);
        assertThat(hubDegree()).isEqualTo(1000);
      });
      assertThat(hubDegree()).isEqualTo(1000);
      assertThat(checkDatabaseErrors()).isZero();
    }

    @Test
    void deletingTheNewestEdgesStillWorks() {
      buildHub(3000);

      assertThat(deleteRange(2500, 2999)).isEqualTo(500);
      assertThat(hubDegree()).isEqualTo(2500);
      assertThat(checkDatabaseErrors()).isZero();
    }

    private void buildHub(final int edges) {
      database.command("opencypher", "CREATE (:Entity {external_id: 'HUB'})");
      database.command("opencypher", "UNWIND range(0, $n - 1) AS i CREATE (:Entity {external_id: 'E' + i})", Map.of("n", edges));
      for (int from = 0; from < edges; from += 500)
        database.command("opencypher", """
            UNWIND range($from, $to) AS i
            MATCH (a:Entity {external_id: 'HUB'}) MATCH (b:Entity {external_id: 'E' + i})
            CREATE (a)-[:RELATES_TO]->(b)""", Map.of("from", from, "to", Math.min(from + 499, edges - 1)));
      assertThat(hubDegree()).isEqualTo(edges);
    }

    private long deleteRange(final int from, final int to) {
      return deleteRange(DELETE, from, to);
    }

    private long deleteRange(final String delete, final int from, final int to) {
      try (final ResultSet rs = database.command("opencypher", delete, Map.of("from", from, "to", to))) {
        return rs.stream().count();
      }
    }

    private long hubDegree() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (:Entity {external_id: 'HUB'})-[e:RELATES_TO]->() RETURN count(e) AS n")) {
        return ((Number) rs.next().getProperty("n")).longValue();
      }
    }

    private long hubDegreeTo(final String target) {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (:Entity {external_id: 'HUB'})-[e:RELATES_TO]->(:Entity {external_id: $t}) RETURN count(e) AS n", Map.of("t", target))) {
        return ((Number) rs.next().getProperty("n")).longValue();
      }
    }

    private long checkDatabaseErrors() {
      try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
        return ((Number) rs.next().getProperty("totalErrors")).longValue();
      }
    }
  }

  /**
   * Regression tests for GitHub issue #11463: a read that lives inside a {@code CALL} subquery body, or inside a
   * {@code COUNT {}} / {@code EXISTS {}} subquery or a pattern expression of a clause, was invisible to the read/write barrier
   * analysis. A later {@code CREATE} or {@code MERGE} of an entity those reads match therefore streamed behind them, and the
   * rows of the second pull batch (the first 100 rows are pulled before the write runs once) already saw what the write of the
   * first batch had created: the reporter's query answered 100 rows instead of 121, and an unrelated aggregating
   * {@code CALL} subquery in front of the MERGE "fixed" it by draining the rows.
   * <p>
   * openCypher requires a query's reads to be unaffected by that query's own writes; Neo4j plants an {@code Eager} in front of
   * the MERGE and answers 121 rows to both of the reporter's queries. The first {@code CALL} body returns its imported columns
   * under new names: returning {@code alias5, alias6} as written by the reporter is rejected, by Neo4j and since issue #11689
   * by ArcadeDB too, because a {@code CALL} subquery cannot return a name the outer scope already binds.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue11463SubqueryReadsNeedWriteBarrier {
    private static final String SETUP_EDGE = "CREATE (n:l2 {k10: 1912098346, k7: false})-[:rt1 {k1: 926826381, k10: 328995302}]->(:Z)";

    private static final String LEFT = """
        UNWIND range(1, 11) AS alias5
        UNWIND range(1, 11) AS alias6
        WITH alias5, alias6 ORDER BY alias5, alias6
        CALL (alias5, alias6) {
          MATCH () <-[:rt1 {k1: 926826381, k10: 328995302}]- (:l2 {k10: 1912098346, k7: false})
          WHERE COUNT {
            MATCH (:l2 {k7: false})
            RETURN alias5, alias6
          } = 1
          RETURN alias5 AS matched5, alias6 AS matched6
        }
        MERGE (:l11:l2:l10:l0 {k0: false, k7: false, id: 128})
        RETURN alias5, alias6, COUNT { MATCH (n) } AS graphNodeCount""";

    private static final String RIGHT = """
        UNWIND range(1, 11) AS alias5
        UNWIND range(1, 11) AS alias6
        WITH alias5, alias6 ORDER BY alias5, alias6
        CALL (alias5, alias6) {
          MATCH () <-[:rt1 {k1: 926826381, k10: 328995302}]- (:l2 {k10: 1912098346, k7: false})
          WHERE COUNT {
            MATCH (:l2 {k7: false})
            RETURN alias5, alias6
          } = 1
          RETURN alias5 AS matched5, alias6 AS matched6
        }
        CALL () {
          CALL db.index.vector.queryNodes('__ArcadeVectorBarrierProbe[embedding]', 1, [1.0, 0.0, 0.0]) YIELD node, score
          RETURN count(*) AS __discard
        }
        WITH alias5, alias6
        MERGE (:l11:l2:l10:l0 {k0: false, k7: false, id: 128})
        RETURN alias5, alias6, COUNT { MATCH (n) } AS graphNodeCount""";

    private static final String EAGER = "EAGER (read/write barrier)";

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue11463");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void reportersLeftQueryReturnsEveryRow() {
      database.transaction(() -> database.command("opencypher", SETUP_EDGE).close());

      final List<Result> rows = run(LEFT);

      assertThat(rows).hasSize(121);
      for (final Result row : rows)
        assertThat(((Number) row.getProperty("graphNodeCount")).longValue()).isEqualTo(3L);
    }

    @Test
    void reportersLeftAndRightQueriesAgree() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:__ArcadeVectorBarrierProbe {embedding: [1.0, 0.0, 0.0]})").close();
        database.command("opencypher", """
            CREATE VECTOR INDEX __ArcadeVectorBarrierProbeEmbeddingIndex FOR (n:__ArcadeVectorBarrierProbe) ON n.embedding \
            OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}""").close();
        database.command("opencypher", SETUP_EDGE).close();
      });

      final List<Result> left = run(LEFT);
      database.transaction(() -> database.command("opencypher", "MATCH (n:l11) DETACH DELETE n").close());
      final List<Result> right = run(RIGHT);

      assertThat(left).hasSize(121);
      assertThat(right).hasSize(121);
      assertThat(pairs(left)).containsExactlyElementsOf(pairs(right));
    }

    /**
     * The reads of a CALL subquery body's MATCH are reads of the outer query: a later write they match needs the barrier. Each
     * MERGE creates a node of its own ({@code id: i}), so without the barrier the rows of the second pull batch count the nodes
     * the first one merged.
     */
    @Test
    void callSubqueryBodyMatchIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          CALL (i) { MATCH (a:A) RETURN count(a) AS c }
          MERGE (:A {id: i})
          RETURN i, c""";

      assertThat(explain(query)).contains(EAGER);
      final List<Result> rows = run(query);

      assertThat(rows).hasSize(150);
      for (final Result row : rows)
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
      assertThat(countOf("A")).isEqualTo(151L);
    }

    /**
     * The CREATE of a CALL body is not a read, its MATCH is. A MERGE after it looks the label up, and with a key a row repeats it finds
     * the nodes the rows before created, so it gets the barrier; a write of a label the body does not create keeps streaming (issue #15227).
     */
    @Test
    void callSubqueryBodyWritePatternIsNotARead() {
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { CREATE (:A {id: i}) } MERGE (:A {id: i})")).contains(EAGER);
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { MATCH (b:B) CREATE (:A {id: i}) } MERGE (:A {id: i})")).contains(EAGER);
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { CREATE (:Z {id: i}) } MERGE (:A {id: i})")).doesNotContain(EAGER);
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { CREATE (:A {id: i}) } MERGE (:C {id: i})")).doesNotContain(EAGER);
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { MATCH (b:B) CREATE (:A {id: i}) } MERGE (:C {id: i})")).doesNotContain(EAGER);
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { MATCH (b:A) CREATE (:B {id: i}) } MERGE (:A {id: i})")).contains(EAGER);
    }

    /** A CALL body's MATCH filtered by a COUNT subquery: both read the graph. */
    @Test
    void callSubqueryBodyWhereCountSubqueryIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:X), (:A)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          CALL (i) { MATCH (x:X) WHERE COUNT { MATCH (:A) } = 1 RETURN i AS j }
          MERGE (:A {id: 2})
          RETURN j""";

      assertThat(explain(query)).contains(EAGER);
      assertThat(run(query)).hasSize(150);
    }

    /** A COUNT subquery in an outer WITH ... WHERE reads the graph once per row. */
    @Test
    void countSubqueryInWithWhereIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:B)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          WITH i WHERE COUNT { MATCH (:B) } = 1
          MERGE (:B {id: i})
          RETURN i""";

      assertThat(explain(query)).contains(EAGER);
      assertThat(run(query)).hasSize(150);
      assertThat(countOf("B")).isEqualTo(151L);
    }

    /** A COUNT subquery projected by a WITH reads the graph once per row. */
    @Test
    void countSubqueryInWithProjectionIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:B)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          WITH i, COUNT { MATCH (:B) } AS c
          MERGE (:B {id: i})
          RETURN c""";

      assertThat(explain(query)).contains(EAGER);
      final List<Result> rows = run(query);
      assertThat(rows).hasSize(150);
      for (final Result row : rows)
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
    }

    /** An EXISTS subquery in the WHERE of an outer MATCH reads the graph once per row. */
    @Test
    void existsSubqueryInMatchWhereIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:C)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          MATCH (c:C) WHERE NOT EXISTS { MATCH (:D) }
          MERGE (:D {id: i})
          RETURN i""";

      assertThat(explain(query)).contains(EAGER);
      assertThat(run(query)).hasSize(150);
      assertThat(countOf("D")).isEqualTo(150L);
    }

    /** A pattern predicate in a WITH ... WHERE reads the graph once per row. */
    @Test
    void patternPredicateIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:F)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          MATCH (f:F)
          WITH i, f WHERE NOT (f)-[:R]->(:E)
          MERGE (:E {id: i})<-[:R]-(:G)
          RETURN i""";

      assertThat(explain(query)).contains(EAGER);
      assertThat(run(query)).hasSize(150);
    }

    /** A pattern comprehension projected by a WITH reads the graph once per row. */
    @Test
    void patternComprehensionIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:F)-[:R]->(:E)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          WITH i, size([(:F)-[:R]->(e:E) | e]) AS c
          MERGE (:F {id: i})-[:R]->(:E {id: i})
          RETURN c""";

      assertThat(explain(query)).contains(EAGER);
      final List<Result> rows = run(query);
      assertThat(rows).hasSize(150);
      for (final Result row : rows)
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
    }

    /** A read nested two levels deep (a COUNT inside an EXISTS inside a CALL inside a CALL) joins the footprint too. */
    @Test
    void deeplyNestedSubqueryReadIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:X), (:A), (:H)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          CALL (i) {
            CALL (i) {
              MATCH (x:X) WHERE EXISTS { MATCH (a:A) WHERE COUNT { MATCH (:H) } = 1 }
              RETURN i AS j
            }
            RETURN j
          }
          MERGE (:H {id: i})
          RETURN j""";

      assertThat(explain(query)).contains(EAGER);
      assertThat(run(query)).hasSize(150);
      assertThat(countOf("H")).isEqualTo(151L);
    }

    /** The relationship a quantified path pattern repeats is a read of its type: a later write of that type needs the barrier. */
    @Test
    void quantifiedPathPatternInCallBodyIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Q)-[:S]->(:Q)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          CALL (i) { MATCH (:Q) ((:Q)-[:S]->(:Q)){1,2} (:Q) RETURN count(*) AS c }
          MERGE (:Q {id: i})-[:S]->(:Q {id: -i})
          RETURN c""";

      assertThat(explain(query)).contains(EAGER);
      final List<Result> rows = run(query);
      assertThat(rows).hasSize(150);
      final Object first = rows.getFirst().getProperty("c");
      for (final Result row : rows)
        assertThat((Object) row.getProperty("c")).isEqualTo(first);
    }

    /**
     * A quantified path pattern reads the types of the relationship it repeats, not every type: the untyped placeholder that stands
     * for the group in its enclosing pattern must not count as a read of any relationship.
     */
    @Test
    void quantifiedPathPatternReadsOnlyTheTypesItRepeats() {
      assertThat(explain("""
          UNWIND range(1, 150) AS i
          CALL (i) { MATCH (:Q) ((:Q)-[:S]->(:Q)){1,2} (:Q) RETURN count(*) AS c }
          MERGE (:Other {id: i})-[:T]->(:Other {id: -i})
          RETURN c""")).doesNotContain(EAGER);
      assertThat(explain("""
          UNWIND range(1, 150) AS i
          MATCH (:Q) ((:Q)-[:S]->(:Q)){1,2} (:Q)
          MERGE (:Other {id: i})-[:T]->(:Other {id: -i})""")).doesNotContain(EAGER);
    }

    /** A pattern subquery in the inline WHERE of a node pattern reads the graph once per row too. */
    @Test
    void subqueryInInlineNodePredicateIsARead() {
      database.transaction(() -> database.command("opencypher", "CREATE (:C)").close());
      final String query = """
          UNWIND range(1, 150) AS i
          MATCH (c:C WHERE NOT EXISTS { MATCH (:D) })
          MERGE (:D {id: i})
          RETURN i""";

      assertThat(explain(query)).contains(EAGER);
      assertThat(run(query)).hasSize(150);
      assertThat(countOf("D")).isEqualTo(150L);
    }

    /** A write the subquery's reads cannot match keeps streaming: no barrier is planned for it. */
    @Test
    void unrelatedWriteKeepsStreaming() {
      assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { MATCH (a:A) RETURN count(a) AS c } MERGE (:Other {id: i}) RETURN i, c"))
          .doesNotContain(EAGER);
      assertThat(explain("UNWIND range(1, 150) AS i WITH i WHERE COUNT { MATCH (:B) } = 1 MERGE (:Other {id: i})")).doesNotContain(EAGER);
      // two upserting MERGE clauses read nothing the footprint holds: a MERGE's own lookup is not a read of it
      assertThat(explain("UNWIND range(1, 150) AS i MERGE (a:P {id: i}) MERGE (b:P {id: i + 1}) MERGE (a)-[:R]->(b)")).doesNotContain(EAGER);
    }

    private List<Result> run(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          while (resultSet.hasNext())
            rows.add(resultSet.next());
        }
      });
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private long countOf(final String label) {
      try (final ResultSet resultSet = database.query("opencypher", "MATCH (n:" + label + ") RETURN count(n) AS c")) {
        return ((Number) resultSet.next().getProperty("c")).longValue();
      }
    }

    private static List<String> pairs(final List<Result> rows) {
      final List<String> pairs = new ArrayList<>(rows.size());
      for (final Result row : rows)
        pairs.add(row.getProperty("alias5") + ":" + row.getProperty("alias6") + ":" + row.getProperty("graphNodeCount"));
      return pairs;
    }
  }

  /**
   * Issue #11534 (consolidating #11532 and #11533): a read-only vector-index subquery, or a plain {@code WITH}, placed in front of
   * a correlated write changed what the query returned.
   * <ul>
   *   <li>#11532: a writing {@code CALL} body read a record the outer row held with the value from before the write the run
   *   for an earlier row had made to it, because that write went to the transaction's copy and the row still held the object
   *   it was produced with. How many rows a step read ahead decided which reads went stale, so a {@code WITH} in front of the
   *   CALL moved them. A writing body is now seeded with the copies the transaction wrote, paths included. A read-only body
   *   keeps the row's snapshot (issue #6362).</li>
   *   <li>#11533: a {@code CALL (n0) { RETURN n0 AS n21 }} after a {@code WITH} hid that {@code n21} is the {@code n0} of a
   *   disconnected MATCH, so {@code DETACH DELETE n21} streamed behind the MATCH and the later rows of its other component lost
   *   the nodes the earlier rows had deleted: 200 rows instead of 210.</li>
   * </ul>
   */
  @Nested
  class Issue11534VectorBarrierKeepsRowsAndValues extends TestHelper {
    private static final String VECTOR_BARRIER = """
        CALL () {
          CALL db.index.vector.queryNodes('Probe[embedding]', 1, [1.0, 0.0, 0.0]) YIELD node, score
          RETURN count(*) AS discard
        }
        """;

    private static final String PATH_BODY = """
        CALL (p0) {
          WITH [rel IN relationships(p0) | rel.k3] AS before, relationships(p0) AS rels
          UNWIND rels AS rel
          SET rel.k3 = 'K'
          RETURN before
        }
        RETURN before, [r IN relationships(p0) | toString(id(r))] AS ids, [n IN nodes(p0) | toString(id(n))] AS path""";

    private static final String DELETE_MATCH = "MATCH ({k6: false}), (n0 {k5: false, k9: false}), (n1 {k0: '1'})-[]->()\n";
    private static final String DELETE_TAIL  = "CALL (n0) { RETURN n0 AS n21 }\nDETACH DELETE n21\nRETURN count(*) AS rows";

    private void createVectorProbe() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Probe {embedding: [1.0, 0.0, 0.0]})").close();
        database.command("opencypher", """
            CREATE VECTOR INDEX ProbeEmbedding FOR (n:Probe) ON n.embedding \
            OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}""").close();
      });
    }

    @Test
    void vectorBarrierInFrontOfACorrelatedSetKeepsTheValuesTheRowsRead() {
      createVectorProbe();
      database.transaction(() -> database.command("opencypher",
          "CREATE (a), (b) WITH a, b UNWIND range(1, 8) AS i CREATE (a)-[:LINK {k3: 'old'}]->(b)").close());

      final List<Result> left = runAndReset("MATCH p0 = () -[*1..2]-()\n" + PATH_BODY);
      final List<Result> right = runAndReset("MATCH p0 = () -[*1..2]-()\n" + VECTOR_BARRIER + "WITH p0\n" + PATH_BODY);
      final List<Result> withOnly = runAndReset("MATCH p0 = () -[*1..2]-()\nWITH p0\n" + PATH_BODY);

      assertThat(left).hasSize(240);
      assertThat(befores(right)).containsExactlyElementsOf(befores(left));
      assertThat(befores(withOnly)).containsExactlyElementsOf(befores(left));

      for (final List<Result> rows : List.of(left, right, withOnly))
        assertEachRelationshipReadOldOnce(rows);
    }

    /**
     * The same body handed the relationships as a list, or inside a map, rather than as the path: the records nested in the
     * imported value are lined up with the transaction's writes as well, so the answer does not depend on how the body
     * receives them.
     */
    @Test
    void relationshipsImportedInAListOrAMapSeeTheWritesOfEarlierRows() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a), (b) WITH a, b UNWIND range(1, 8) AS i CREATE (a)-[:LINK {k3: 'old'}]->(b)").close());
      final String tail = "RETURN before, [r IN relationships(p0) | toString(id(r))] AS ids, [n IN nodes(p0) | toString(id(n))] AS path";

      final List<Result> listed = runAndReset("""
          MATCH p0 = () -[*1..2]-()
          WITH p0, relationships(p0) AS rels
          CALL (rels) {
            WITH rels, [rel IN rels | rel.k3] AS before
            UNWIND rels AS rel
            SET rel.k3 = 'K'
            RETURN before
          }
          """ + tail);
      final List<Result> mapped = runAndReset("""
          MATCH p0 = () -[*1..2]-()
          WITH p0, {rels: relationships(p0)} AS m
          CALL (m) {
            WITH m, [rel IN m.rels | rel.k3] AS before
            UNWIND m.rels AS rel
            SET rel.k3 = 'K'
            RETURN before
          }
          """ + tail);

      assertThat(listed).hasSize(240);
      assertEachRelationshipReadOldOnce(listed);
      assertThat(mapped).hasSize(240);
      assertEachRelationshipReadOldOnce(mapped);
    }

    /**
     * Each run of the body reads its relationships and then writes them: only the first path through a relationship can read
     * it before the write. The UNWIND returns a 2-hop path's row twice, so each path is counted once.
     */
    private void assertEachRelationshipReadOldOnce(final List<Result> rows) {
      final Map<String, Integer> oldReads = new TreeMap<>();
      final Set<String> paths = new HashSet<>();
      for (final Result row : rows) {
        if (!paths.add(row.getProperty("path").toString() + row.getProperty("ids")))
          continue;
        final List<String> ids = row.getProperty("ids");
        final List<String> before = row.getProperty("before");
        for (int i = 0; i < ids.size(); i++)
          if ("old".equals(before.get(i)))
            oldReads.merge(ids.get(i), 1, Integer::sum);
      }
      assertThat(paths).hasSize(128);
      assertThat(oldReads).hasSize(8);
      assertThat(oldReads.values()).containsOnly(1);
    }

    /** Every reader inside a writing body sees what the run for an earlier row wrote: property, chained, map, properties(), keys(). */
    @Test
    void everyReaderOfAHeldRecordSeesTheWriteOfAnEarlierRow() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {c: 0})").close());
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (a:A)
            UNWIND [1, 2, 3] AS i
            CALL (a, i) {
              WITH a, i, a.c AS before, head([a]).c AS chained, [x IN [a] | x.c] AS listed, a{.c} AS projected,
                   a{.*} AS all, properties(a) AS props, keys(a) AS keys
              SET a.c = i
              SET a['k' + i] = i
              RETURN before, chained, listed, projected, all, props, keys
            }
            RETURN i, before, chained, listed, projected, all, props, keys""")) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });

      assertThat(rows).hasSize(3);
      for (final Result row : rows) {
        final long previous = number(row.getProperty("i")) - 1;
        assertThat(number(row.getProperty("before"))).isEqualTo(previous);
        assertThat(number(row.getProperty("chained"))).isEqualTo(previous);
        assertThat(number(((List<?>) row.getProperty("listed")).getFirst())).isEqualTo(previous);
        assertThat(number(((Map<?, ?>) row.getProperty("projected")).get("c"))).isEqualTo(previous);
        assertThat(number(((Map<?, ?>) row.getProperty("all")).get("c"))).isEqualTo(previous);
        assertThat(number(((Map<?, ?>) row.getProperty("props")).get("c"))).isEqualTo(previous);
        assertThat((List<?>) row.getProperty("keys")).hasSize(1 + (int) previous);
      }
    }

    @Test
    void vectorBarrierInFrontOfACorrelatedDeleteKeepsEveryRow() {
      createDeleteGraph();
      assertThat(deleteRows(DELETE_MATCH + DELETE_TAIL)).isEqualTo(210L);

      createDeleteGraph();
      assertThat(deleteRows(DELETE_MATCH + VECTOR_BARRIER + "WITH n0\n" + DELETE_TAIL)).isEqualTo(210L);
    }

    /** The reporter's control: the vector search is not needed, the WITH alone lost the rows. */
    @Test
    void withInFrontOfACorrelatedDeleteKeepsEveryRow() {
      createDeleteGraph();
      assertThat(deleteRows(DELETE_MATCH + "WITH n0\n" + DELETE_TAIL)).isEqualTo(210L);

      // the importing-WITH form of the subquery, and CALL (*)
      createDeleteGraph();
      assertThat(deleteRows(DELETE_MATCH + "WITH n0\nCALL { WITH n0 RETURN n0 AS n21 }\nDETACH DELETE n21\nRETURN count(*) AS rows"))
          .isEqualTo(210L);
      createDeleteGraph();
      assertThat(deleteRows(DELETE_MATCH + "WITH n0\nCALL (*) { RETURN n0 AS n21 }\nDETACH DELETE n21\nRETURN count(*) AS rows"))
          .isEqualTo(210L);
    }

    /**
     * Issue #12323: the entity reaches the DELETE under a name bound by UNWIND or by a FOREACH variable, from a list built of
     * it. The taint follows every name bound from an expression that reads a tainted one, so the delete still waits for the
     * disconnected MATCH to finish instead of streaming behind it.
     */
    @Test
    void entityRenamedThroughUnwindOrForeachKeepsEveryRow() {
      for (final String tail : List.of(
          "WITH n0\nUNWIND [n0] AS n21\nDETACH DELETE n21\nRETURN count(*) AS rows",
          "WITH n0\nCALL (n0) { RETURN [n0] AS l }\nUNWIND l AS n21\nDETACH DELETE n21\nRETURN count(*) AS rows",
          "WITH n0\nFOREACH (x IN [n0] | DETACH DELETE x)\nRETURN count(*) AS rows",
          "WITH n0\nFOREACH (l IN [[n0]] | FOREACH (x IN l | DETACH DELETE x))\nRETURN count(*) AS rows",
          "WITH n0, {v: n0} AS m\nUNWIND [m.v] AS n21\nDETACH DELETE n21\nRETURN count(*) AS rows",
          "WITH [n0] AS l\nWITH l[0] AS n21\nDETACH DELETE n21\nRETURN count(*) AS rows",
          "WITH n0\nDETACH DELETE [n0][0]\nRETURN count(*) AS rows",
          // bound in the MATCH's own segment, before the WITH that closes it
          "UNWIND [n0] AS n21\nWITH n21\nDETACH DELETE n21\nRETURN count(*) AS rows",
          "CALL (n0) { RETURN [n0] AS l }\nWITH l\nUNWIND l AS n21\nDETACH DELETE n21\nRETURN count(*) AS rows",
          // a target whose text, stripped of whitespace, is one identifier
          "WITH n0\nFOREACH (i IN [1] | DETACH DELETE CASE WHEN true THEN n0 END)\nRETURN count(*) AS rows")) {
        createDeleteGraph();
        assertThat(deleteRows(DELETE_MATCH + tail)).as(tail).isEqualTo(210L);
      }
    }

    private long number(final Object value) {
      return ((Number) value).longValue();
    }

    private void createDeleteGraph() {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n) WHERE NOT n:Probe DETACH DELETE n").close();
        database.command("opencypher",
            "CREATE (n1 {k0: '1', k6: false}), (n3 {k5: false, k9: false, k6: false}), (n1)-[:LINK]->(n3)").close();
        database.command("opencypher", "UNWIND range(0, 12) AS i CREATE ({k5: false, k9: false, k6: false})").close();
      });
      if (!database.getSchema().existsType("Probe"))
        createVectorProbe();
    }

    private long deleteRows(final String query) {
      final long[] rows = new long[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          rows[0] = ((Number) rs.next().getProperty("rows")).longValue();
        }
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) WHERE NOT n:Probe RETURN count(n) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
      }
      return rows[0];
    }

    private List<Result> runAndReset(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      database.transaction(() -> database.command("opencypher", "MATCH ()-[r:LINK]->() SET r.k3 = 'old'").close());
      return rows;
    }

    private List<String> befores(final List<Result> rows) {
      final List<String> befores = new ArrayList<>(rows.size());
      for (final Result row : rows)
        befores.add(row.getProperty("path") + "=" + row.getProperty("before"));
      return befores;
    }
  }

  /**
   * Issue #12656: when several rows bind the same node, the {@code ON MATCH SET} / {@code ON CREATE SET} of a pattern
   * {@code MERGE} is visible to the clauses after it on every row, as on Neo4j (decided in #12627). The first row creates the
   * pattern and so holds its own copy of the bound endpoint; the write of a later row used to stay out of it, and the first row
   * answered {@code 1|10} where Neo4j answers {@code 1|99}.
   */
  @Nested
  class Issue12656PatternMergeActionVisibleToEveryRow extends TestHelper {
    private static final String HEAD = """
        UNWIND [1, 2] AS i
        MATCH (n0 {id: 1})<-[:rt4]-(m {id: 114}), (n1 {id: 126})-[:rt2]->(x)-[:rt5]->(n0)
        MERGE (n0)-[:rt1 {id: 42}]->(n2 {id: 2})<-[:rt11 {id: 43}]-(n0)
        ON MATCH SET n0.k4 = 99
        """;

    @Test
    void aPlainReturnReadsTheWriteOfEveryRow() {
      createReportedGraph();
      assertThat(rows(HEAD + "RETURN i, n0.k4 AS k4", "i", "k4")).containsExactly("1|99", "2|99");
    }

    @Test
    void anIdentitySubqueryReadsTheWriteOfEveryRow() {
      createReportedGraph();
      assertThat(rows(HEAD + "WITH i, n0, n2 CALL (*) { RETURN 0 AS barrier } WITH i, n0, n2 RETURN i, n0.k4 AS k4", "i", "k4"))
          .containsExactly("1|99", "2|99");
    }

    @Test
    void aPlainWithReadsTheWriteOfEveryRow() {
      createReportedGraph();
      assertThat(rows(HEAD + "WITH i, n0, n2 RETURN i, n0.k4 AS k4", "i", "k4")).containsExactly("1|99", "2|99");
    }

    @Test
    void theOnCreateSetOfTheFirstRowAndTheOnMatchSetOfTheSecondAreBothVisible() {
      createReportedGraph();
      assertThat(rows("""
          UNWIND [1, 2] AS i
          MATCH (n0 {id: 1})
          MERGE (n0)-[:rt1]->(n2 {id: 2})
          ON CREATE SET n0.c = i
          ON MATCH SET n0.k4 = 99
          RETURN i, n0.c AS c, n0.k4 AS k4""", "i", "c", "k4")).containsExactly("1|1|99", "2|1|99");
    }

    /** More input rows than one pull batch: the rows of the first batch read the writes of the rows of the last one too. */
    @Test
    void rowsOfAnEarlierBatchReadTheWritesOfALaterOne() {
      createReportedGraph();
      final List<String> rows = rows("""
          UNWIND range(1, 250) AS i
          MATCH (n0 {id: 1})
          MERGE (n0)-[:rt1]->(n2 {id: 2})
          ON MATCH SET n0.k4 = i
          RETURN i, n0.k4 AS k4""", "i", "k4");
      assertThat(rows).hasSize(250);
      for (int i = 0; i < rows.size(); i++)
        assertThat(rows.get(i)).isEqualTo((i + 1) + "|250");
    }

    @Test
    void aSingleNodeMergeOverMoreRowsThanABatchReadsTheLastWrite() {
      final List<String> rows = rows("""
          UNWIND range(1, 250) AS i
          MERGE (n:Node {id: 1})
          ON MATCH SET n.v = i
          RETURN i, n.v AS v""", "i", "v");
      assertThat(rows).hasSize(250);
      for (int i = 0; i < rows.size(); i++)
        assertThat(rows.get(i)).isEqualTo((i + 1) + "|250");
    }

    /** The same visibility for a plain SET, whose rows also used to be read one pull batch at a time. */
    @Test
    void aSetOverMoreRowsThanABatchReadsTheLastWrite() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Node {id: 1})").close());
      final List<String> rows = rows("""
          UNWIND range(1, 250) AS i
          MATCH (n:Node {id: 1})
          SET n.v = i
          RETURN i, n.v AS v""", "i", "v");
      assertThat(rows).hasSize(250);
      for (int i = 0; i < rows.size(); i++)
        assertThat(rows.get(i)).isEqualTo((i + 1) + "|250");
    }

    /**
     * A REMOVE of a property and of a label: every row but the last removes them from {@code a}, the last one from {@code b}, and
     * every row reads {@code b} after the REMOVE.
     */
    @Test
    void aRemoveOverMoreRowsThanABatchReadsTheLastWrite() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Node:Tag {id: 1, v: 1}), (:Node:Tag {id: 2, v: 2})").close());
      final List<String> rows = rows("""
          MATCH (a:Node {id: 1}), (b:Node {id: 2})
          UNWIND range(1, 250) AS i
          WITH i, b, CASE WHEN i = 250 THEN b ELSE a END AS t
          REMOVE t.v, t:Tag
          RETURN i, b.v AS v, b:Tag AS tagged""", "i", "v", "tagged");
      assertThat(rows).hasSize(250);
      for (int i = 0; i < rows.size(); i++)
        assertThat(rows.get(i)).isEqualTo((i + 1) + "|null|false");
    }

    /** A MERGE with no ON CREATE / ON MATCH SET whose following SET it applies itself. */
    @Test
    void aMergeFollowedByASetOverMoreRowsThanABatchReadsTheLastWrite() {
      final List<String> rows = rows("""
          UNWIND range(1, 250) AS i
          MERGE (n:Node {id: 1})
          SET n.v = i
          RETURN i, n.v AS v""", "i", "v");
      assertThat(rows).hasSize(250);
      for (int i = 0; i < rows.size(); i++)
        assertThat(rows.get(i)).isEqualTo((i + 1) + "|250");
    }

    /** A LIMIT after the write does not stop it early: every row writes, as behind Neo4j's Eager. */
    @Test
    void aLimitAfterTheWriteStillWritesEveryRow() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Node {id: 1, c: 0})").close());
      final List<String> rows = rows("""
          UNWIND range(1, 250) AS i
          MATCH (n:Node {id: 1})
          SET n.c = n.c + 1
          RETURN i, n.c AS c
          LIMIT 1""", "i", "c");
      assertThat(rows).containsExactly("1|250");
    }

    /**
     * The rows a write holds until every row has written are charged to the per-operation heap limit, as the eager barrier's are,
     * and a write that ends the statement holds none: nothing after it reads them, so a bulk write keeps streaming under the limit.
     */
    @Test
    void theHeldRowsAreChargedAndAWriteThatEndsTheStatementKeepsStreaming() {
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 50) AS i CREATE (:Node {id: i})").close());
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);

      for (final String write : List.of("SET n.v = i", "REMOVE n.v", "MERGE (n)-[:R]->(:Leaf) ON CREATE SET n.v = i")) {
        rows("UNWIND range(1, 50) AS i MATCH (n:Node {id: i}) " + write, "i");

        // the RETURN reads what the write writes, so the write holds its rows (a RETURN of i alone would not: issue #13120)
        assertThatThrownBy(() -> rows("UNWIND range(1, 50) AS i MATCH (n:Node {id: i}) " + write + " RETURN i, n.v AS v", "i"))
            .as(write)
            .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
      }
    }

    @Test
    void theWriteLands() {
      createReportedGraph();
      rows(HEAD + "RETURN i, n0.k4 AS k4", "i", "k4");
      assertThat(rows("MATCH (n {id: 1}) RETURN n.k4 AS k4", "k4")).containsExactly("99");
    }

    private void createReportedGraph() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (n0 {id: 1, k4: 10}), (m {id: 114}), (n1 {id: 126}), (x {id: 115})").close();
        database.command("opencypher", """
            MATCH (m {id: 114}), (n0 {id: 1}), (n1 {id: 126}), (x {id: 115})
            CREATE (m)-[:rt4]->(n0), (n1)-[:rt2]->(x)-[:rt5]->(n0)""").close();
      });
    }

    private List<String> rows(final String query, final String... columns) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          while (resultSet.hasNext()) {
            final Result row = resultSet.next();
            final StringBuilder flattened = new StringBuilder();
            for (final String column : columns) {
              if (!flattened.isEmpty())
                flattened.append('|');
              flattened.append(String.valueOf((Object) row.getProperty(column)));
            }
            rows.add(flattened.toString());
          }
        }
      });
      return rows;
    }
  }

  /**
   * Issue #13141: when several rows bind the same node and a {@code FOREACH} writes it for only some of them, the clauses after
   * the {@code FOREACH} read the write on every row, as Neo4j 5.26 answers and as a plain {@code SET} already did (#12656). The
   * rows whose own iteration did not run used to keep the value from before the statement.
   */
  @Nested
  class Issue13141ForeachWriteVisibleToEveryRow extends TestHelper {
    private static final String CONDITIONAL = "FOREACH (_ IN CASE WHEN row.f THEN [1] ELSE [] END | ";

    @Test
    void aForeachSetIsReadByEveryRow() {
      createNode("CREATE (:E {k: 'a', x: 2})");
      assertThat(rows("UNWIND [{f: true}, {f: false}] AS row MATCH (n:E {k: 'a'}) " + CONDITIONAL
          + "SET n.x = 5) RETURN row.f AS f, n.x AS x", "f", "x")).containsExactly("true|5", "false|5");
    }

    @Test
    void aForeachRemoveIsReadByEveryRow() {
      createNode("CREATE (:E {k: 'a', x: 2})");
      assertThat(rows("UNWIND [{f: true}, {f: false}] AS row MATCH (n:E {k: 'a'}) " + CONDITIONAL
          + "REMOVE n.x) RETURN row.f AS f, n.x AS x", "f", "x")).containsExactly("true|null", "false|null");
    }

    /** The first row writes and the second only reads: the row that did not write is the one that read the old value. */
    @Test
    void aWriteOfALaterRowIsReadByAnEarlierOne() {
      createNode("CREATE (:E {k: 'a', x: 2})");
      assertThat(rows("UNWIND [{f: false}, {f: true}] AS row MATCH (n:E {k: 'a'}) " + CONDITIONAL
          + "SET n.x = 5) RETURN row.f AS f, n.x AS x", "f", "x")).containsExactly("false|5", "true|5");
    }

    @Test
    void aMergeWithAConditionalForeachOverADuplicateKeyIsReadByEveryRow() {
      createNode("CREATE (:E {k: 'a'})");
      assertThat(rows("""
          UNWIND [{norm: 'a', eid: 'E1', flag: true}, {norm: 'a', eid: 'E2', flag: false}] AS row
          MERGE (n:E {k: row.norm})
          FOREACH (_ IN CASE WHEN row.flag THEN [1] ELSE [] END | SET n.external_id = row.eid)
          RETURN row.eid AS f, n.external_id AS x""", "f", "x")).containsExactly("E1|E1", "E2|E1");
    }

    @Test
    void aWithProjectionAfterTheForeachReadsTheWriteOfEveryRow() {
      createNode("CREATE (:E {k: 'a', x: 2})");
      assertThat(rows("UNWIND [{f: true}, {f: false}] AS row MATCH (n:E {k: 'a'}) " + CONDITIONAL
          + "SET n.x = 5) WITH n, row, n.x AS before RETURN row.f AS f, before", "f", "before"))
          .containsExactly("true|5", "false|5");
    }

    /** More input rows than one pull batch: the rows of the first batch read the write of the last row too. */
    @Test
    void rowsOfAnEarlierBatchReadTheWriteOfALaterOne() {
      createNode("CREATE (:E {k: 'a', x: 0})");
      final List<String> rows = rows("""
          UNWIND range(1, 250) AS i
          MATCH (n:E {k: 'a'})
          FOREACH (_ IN CASE WHEN i = 250 THEN [1] ELSE [] END | SET n.x = i)
          RETURN i, n.x AS x""", "i", "x");
      assertThat(rows).hasSize(250);
      for (int i = 0; i < rows.size(); i++)
        assertThat(rows.get(i)).isEqualTo((i + 1) + "|250");
    }

    /** The statement in its own autocommit transaction, as an HTTP command runs it. */
    @Test
    void anAutocommitStatementReadsTheWriteOfEveryRow() {
      createNode("CREATE (:E {k: 'a', x: 2})");
      final List<String> rows = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", "UNWIND [{f: true}, {f: false}] AS row MATCH (n:E {k: 'a'}) "
          + CONDITIONAL + "SET n.x = 5) RETURN row.f AS f, n.x AS x")) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          rows.add(row.getProperty("f") + "|" + row.getProperty("x"));
        }
      }
      assertThat(rows).containsExactly("true|5", "false|5");
    }

    /**
     * A FOREACH that ends the statement writes for every row and holds none of them: nothing after it reads them, so a bulk
     * FOREACH keeps streaming under a per-operation heap limit far below its row count.
     */
    @Test
    void aForeachThatEndsTheStatementWritesEveryRow() {
      createNode("CREATE (:E {k: 'a', x: 0})");
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(1, 250) AS i MATCH (n:E {k: 'a'}) FOREACH (_ IN [1] | SET n.x = n.x + 1)").close());
      assertThat(rows("MATCH (n:E {k: 'a'}) RETURN n.x AS x", "x")).containsExactly("250");
    }

    private void createNode(final String cypher) {
      database.transaction(() -> database.command("opencypher", cypher).close());
    }

    private List<String> rows(final String query, final String... columns) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          while (resultSet.hasNext()) {
            final Result row = resultSet.next();
            final StringBuilder flattened = new StringBuilder();
            for (final String column : columns) {
              if (!flattened.isEmpty())
                flattened.append('|');
              flattened.append(String.valueOf((Object) row.getProperty(column)));
            }
            rows.add(flattened.toString());
          }
        }
      });
      return rows;
    }
  }
}
