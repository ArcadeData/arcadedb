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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.ParallelScanProducerPool;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #11873: three shapes of openCypher label scan ran on the calling thread where SQL, and openCypher's own filtered
 * label scan, ran in the workers of a parallel scan: a filter calling a built-in function, a large index range served by a
 * label scan, and a top-K ORDER BY no index serves. Every parallel answer is checked against the same query with parallel
 * scans disabled, rows and order.
 * <p>
 * Issue #13761: an aggregation or a top-K over a range the index serves read the range twice, once to decide that no parallel
 * scan serves it and once more to serve it. The rows the deciding read started now serve the execution.
 */
class CypherParallelLabelScanTest extends TestHelper {
  private static final int ROWS = 20_000;

  @Override
  protected void beginTest() {
    // Small units, so the fixture's few hundred pages are cut in many of them
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    final VertexType type = database.getSchema().createVertexType("T", 4);
    type.createProperty("k", Type.INTEGER);
    type.createProperty("g", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "g");
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex("T").set("k", i, "g", i % 1000, "h", i % 97, "name", "N" + (i % 50)).save();
    });
  }

  // Regression: #11873
  @Test
  void aFilterCallingABuiltInFunctionRunsInParallel() {
    for (final String predicate : new String[] { "toString(n.k) STARTS WITH '12'", "abs(n.k - 10000) < 50",
        "toLower(n.name) = 'n7'", "size(n.name) = 2 AND n.h = 3", "coalesce(n.missing, n.h) = 5", "sqrt(n.k) > 140.5",
        "substring(toString(n.g), 0, 2) = '99'" }) {
      final String query = "MATCH (n:T) WHERE " + predicate + " RETURN n.k AS k";
      assertThat(profile(query)).as(query).contains("NodeByLabelScan").contains("[parallel]");
      assertThat(column(query)).as(query).isNotEmpty().isEqualTo(sequential(query));
    }

    final String count = "MATCH (n:T) WHERE toString(n.k) STARTS WITH '12' RETURN count(*) AS c";
    assertThat(profile(count)).contains("[parallel]");
    assertThat(column(count)).containsExactly(1111L).isEqualTo(sequential(count));
  }

  /**
   * The first run of MATCH clauses of a statement with a MATCH after another clause hands its rows to the aggregation of the WITH
   * after it in the workers of a parallel scan, as the MATCH of a statement of one run does (#15769).
   */
  @Test
  void theFirstRunOfMatchClausesOfAStatementAggregatesInParallel() {
    final String query = "MATCH (n:T) WHERE toString(n.k) STARTS WITH '12' WITH count(*) AS c MATCH (m:T) WHERE m.k = c RETURN m.k AS k";
    assertThat(profile(query)).contains("OPTIMIZED MATCH (physical operators, clause 0)").contains("[parallel]");
    assertThat(column(query)).containsExactly(1111).isEqualTo(sequential(query));
  }

  // Regression: #11873
  @Test
  void aFilterCallingAFunctionTheWorkersCannotRunStaysSequential() {
    for (final String predicate : new String[] { "sql.abs(n.h) = 5", "rand() < 2" }) {
      final String query = "MATCH (n:T) WHERE " + predicate + " RETURN n.k AS k";
      assertThat(profile(query)).as(query).doesNotContain("[parallel]");
    }
    final String query = "MATCH (n:T) WHERE sql.abs(n.h) = 5 RETURN n.k AS k";
    assertThat(column(query)).isNotEmpty().isEqualTo(sequential(query));
  }

  // Regression: #11873
  @Test
  void aLargeRangeServedByALabelScanRunsInParallel() {
    for (final String query : new String[] {
        "MATCH (n:T) WHERE n.k > 2000 RETURN count(n) AS c",
        "MATCH (n:T) WHERE n.k > 2000 AND n.h < 50 RETURN sum(n.g) AS c",
        "MATCH (n:T) WHERE n.k >= 1000 RETURN n.k AS k ORDER BY k" }) {
      final String plan = profile(query);
      assertThat(plan).as(query).contains("served by label scan: large range").contains("[parallel]").doesNotContain("Filter");
      assertThat(column(query)).as(query).isNotEmpty().isEqualTo(sequential(query));
    }
    assertThat(column("MATCH (n:T) WHERE n.k > 2000 RETURN count(n) AS c")).containsExactly(17_999L);
  }

  // Regression: #11873
  @Test
  void aLargeRangeWithAPredicateTheWorkersCannotRunStaysSequential() {
    final String query = "MATCH (n:T) WHERE n.k > 2000 AND sql.abs(n.h) = 5 RETURN count(n) AS c";
    final String plan = profile(query);
    assertThat(plan).contains("served by label scan: large range").doesNotContain("[parallel]");
    assertThat(column(query)).isEqualTo(sequential(query));
  }

  // Regression: #11873
  @Test
  void aSmallRangeIsStillServedByTheIndex() {
    final String query = "MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c";
    assertThat(profile(query)).contains("served in physical order").doesNotContain("[parallel]");
    assertThat(column(query)).containsExactly(100L);
  }

  // Regression: #13761
  @Test
  void anAggregateOrTopKOverASmallRangeAnswersFromOneRead() {
    final String count = "MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c";
    assertThat(profile(count)).contains("served in physical order").doesNotContain("[parallel]");
    assertThat(column(count)).containsExactly(100L);
    assertThat(column("MATCH (n:T) WHERE n.k < 100 RETURN sum(n.k) AS c")).containsExactly(4950);
    assertThat(column("MATCH (n:T) WHERE n.k < 100 RETURN n.k AS k ORDER BY n.h DESC, k LIMIT 3")).containsExactly(96, 95, 94);
    assertThat(column("MATCH (n:T) WHERE n.k < 100 AND n.h < 10 RETURN count(n) AS c")).containsExactly(13L);
    // A SKIP and a LIMIT after the aggregation or the top-K, served through the step that took the rows over
    assertThat(column("MATCH (n:T) WHERE n.k < 100 RETURN n.k AS k ORDER BY n.h DESC, k SKIP 2 LIMIT 3")).containsExactly(94, 93, 92);
    assertThat(column("MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c SKIP 0 LIMIT 1")).containsExactly(100L);
    assertThat(column("MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c SKIP 1")).isEmpty();
    for (final String query : new String[] { "MATCH (n:T) WHERE n.k < 100 RETURN sum(n.k) AS c",
        "MATCH (n:T) WHERE n.k < 100 RETURN n.k AS k ORDER BY n.h DESC, k SKIP 2 LIMIT 3" })
      assertThat(column(query)).as(query).isEqualTo(sequential(query));
  }

  // Regression: #13761
  @Test
  void aCachedPlanRunWithOtherBoundsReadsItsOwnRange() {
    final String query = "MATCH (n:T) WHERE n.k < $max RETURN count(n) AS c";
    for (final int max : new int[] { 100, 50, 100, 5000, 7 })
      assertThat(column(query, Map.of("max", max))).as("max=%d", max).containsExactly((long) max);
  }

  /**
   * The rows the deciding read hands over serve the entries that read holds: a vertex of the range committed after it is not
   * among them, where an execution that read the range a second time would serve it.
   */
  // Regression: #13761
  @Test
  void theDecidingReadServesTheSequentialExecution() {
    final NodeIndexRangeScan scan = cachedRangeScan("MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c");
    final ResultSet[] handed = new ResultSet[1];
    assertThat(scan.planParallelRows(newContext(), List.of(), 0, rows -> handed[0] = rows)).isNull();
    assertThat((Object) handed[0]).as("the rows of the execution the deciding read started").isNotNull();

    database.transaction(() -> database.newVertex("T").set("k", -1, "g", 0, "h", 0).save());
    final List<Integer> keys = new ArrayList<>();
    try (final ResultSet rows = handed[0]) {
      while (rows.hasNext())
        keys.add(rows.next().<Vertex>getProperty("n").getInteger("k"));
    }
    assertThat(keys).hasSize(100).doesNotContain(-1);
    assertThat(column("MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c")).containsExactly(101L);
  }

  // Regression: #13761
  @Test
  void theHandedOverRowsPassOverTheSkip() {
    final NodeIndexRangeScan scan = cachedRangeScan("MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c");
    final ResultSet[] handed = new ResultSet[1];
    assertThat(scan.planParallelRows(newContext(), List.of(), 30, rows -> handed[0] = rows)).isNull();
    int served = 0;
    try (final ResultSet rows = handed[0]) {
      while (rows.hasNext()) {
        rows.next();
        ++served;
      }
    }
    assertThat(served).isEqualTo(70);
  }

  // Regression: #13761
  @Test
  void handedOverRowsClosedUnreadLeaveTheCachedPlanUsable() {
    final String query = "MATCH (n:T) WHERE n.k < 100 RETURN count(n) AS c";
    final NodeIndexRangeScan scan = cachedRangeScan(query);
    final ResultSet[] handed = new ResultSet[1];
    assertThat(scan.planParallelRows(newContext(), List.of(), 0, rows -> handed[0] = rows)).isNull();
    handed[0].close();
    assertThat(column(query)).containsExactly(100L);
  }

  // Regression: #13761
  @Test
  void aLargeRangeHandsNoRowsOverAndStillRunsInParallel() {
    final String query = "MATCH (n:T) WHERE n.k > 2000 RETURN count(n) AS c";
    final NodeIndexRangeScan scan = cachedRangeScan(query);
    final ResultSet[] handed = new ResultSet[1];
    assertThat(scan.planParallelRows(newContext(), List.of(), 0, rows -> handed[0] = rows)).isNotNull();
    assertThat((Object) handed[0]).isNull();
    assertThat(profile(query)).contains("served by label scan: large range").contains("[parallel]");
    assertThat(column(query)).containsExactly(17_999L);
  }

  private NodeIndexRangeScan cachedRangeScan(final String query) {
    column(query);
    final PhysicalPlan plan = ((DatabaseInternal) database).getCypherPlanCache().get(query);
    assertThat(plan).as("the query's plan is cached").isNotNull();
    assertThat(plan.getRootOperator()).isInstanceOf(NodeIndexRangeScan.class);
    return (NodeIndexRangeScan) plan.getRootOperator();
  }

  private BasicCommandContext newContext() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  // Regression: #11873
  @Test
  void aTopKOrderByRunsInParallel() {
    for (final String query : new String[] {
        "MATCH (n:T) RETURN n.k AS k ORDER BY n.g DESC, n.k LIMIT 10",
        "MATCH (n:T) RETURN n.k AS k ORDER BY n.h, n.k DESC SKIP 5 LIMIT 10",
        "MATCH (n:T) WHERE n.name STARTS WITH 'N1' RETURN n.k AS k ORDER BY n.h DESC, n.k LIMIT 7",
        "MATCH (n:T) RETURN toString(n.k) AS s ORDER BY n.h, s LIMIT 5",
        "MATCH (n:T) WHERE n.k > 2000 RETURN n.k AS k ORDER BY n.h DESC, n.k LIMIT 10" }) {
      assertThat(profile(query)).as(query).contains("parallel: ").contains(" workers)");
      assertThat(column(query)).as(query).isNotEmpty().isEqualTo(sequential(query));
    }
  }

  // Regression: #11873
  /**
   * Among rows with equal keys the top K keeps the ones the scan meets first, in the order it meets them, sequential or in
   * parallel: a stable sort of every row cut at K.
   */
  @Test
  void aTopKWithTiesKeepsTheRowsAStableSortKeeps() {
    final List<Result> all = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:T) RETURN n.k AS k, n.h AS h")) {
      while (rs.hasNext())
        all.add(rs.next());
    }
    final List<Object> expected = all.stream()
        .sorted(Comparator.comparing((Result r) -> (Integer) r.getProperty("h")).reversed())
        .limit(25).map(r -> r.getProperty("k")).toList();

    final String query = "MATCH (n:T) RETURN n.k AS k ORDER BY n.h DESC LIMIT 25";
    assertThat(sequential(query)).isEqualTo(expected);
    assertThat(column(query)).isEqualTo(expected);
    assertThat(profile(query)).contains("parallel: ");
  }

  // Regression: #11873
  @Test
  void aTopKTheWorkersCannotRunStaysSequential() {
    for (final String query : new String[] {
        "MATCH (n:T) RETURN n.k AS k ORDER BY sql.abs(n.h), n.k LIMIT 5",
        "MATCH (n:T) RETURN DISTINCT n.h AS h ORDER BY h LIMIT 5",
        "MATCH (n:T) RETURN n.k AS k ORDER BY rand() LIMIT 5" }) {
      assertThat(profile(query)).as(query).doesNotContain("parallel: ");
    }
    final String query = "MATCH (n:T) RETURN DISTINCT n.h AS h ORDER BY h LIMIT 5";
    assertThat(column(query)).containsExactly(0, 1, 2, 3, 4);
  }

  // Regression: #11873
  /**
   * A top-K heap keeps every row's sort keys beside it, in the workers and on the calling thread, and charges them to the
   * query's heap budget with the row: a key computed for the sort can be far larger than the row returned. Here 100 rows of
   * one integer each sort on keys of 32 KB, over 3 MB the 1 MB budget refuses, which it never saw when only the rows were
   * charged.
   */
  @Test
  void aTopKChargesTheSortKeysItKeeps() {
    final String query = "MATCH (n:T) RETURN n.k AS k ORDER BY $pad + toString(n.k) DESC LIMIT 100";
    final Map<String, Object> parameters = Map.of("pad", "x".repeat(32 * 1024));
    assertThat(profile(query, parameters)).contains("parallel: ");
    final List<Object> expected = sequential(query, parameters);
    assertThat(expected).hasSize(100).first().isEqualTo(9_999);

    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
    for (final boolean parallel : new boolean[] { true, false }) {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, parallel);
      assertThatThrownBy(() -> column(query, parameters)).as("parallel scan " + parallel)
          .isInstanceOf(HeapLimitExceededException.class)
          .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
      assertThat(QueryHeapBudget.getReservedBytes()).as("the refused query gave its keys back").isZero();
    }
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);

    // The keys go with the heap: the rows returned are all the query holds once the sort is done
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    assertThat(column(query, parameters)).isEqualTo(expected);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  // Regression: #11873
  /**
   * A row that replaces the worst one of a full top-K heap is charged the difference of row AND keys in one step: here the row
   * kept first is small with a 700 KB key and the row replacing it 700 KB with a small key, so the heap holds about 700 KB before
   * and after, under the 1 MB budget. Charging the larger row before giving back the larger key held 1.4 MB for a moment, which
   * the budget refused.
   */
  @Test
  void aTopKReplacementIsChargedTheNetChangeOfRowAndKeys() {
    final String query = "UNWIND [0, 1] AS i RETURN i AS i, CASE i WHEN 1 THEN $big ELSE '' END AS payload "
        + "ORDER BY CASE i WHEN 0 THEN $big + 'b' ELSE 'a' END LIMIT 1";
    final Map<String, Object> parameters = Map.of("big", "x".repeat(700 * 1024));

    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
    assertThat(column(query, parameters)).containsExactly(1L);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  // Regression: #11873
  /**
   * The element cap holds for the merged answer of a parallel top K as it does for the sequential heap. Here about 200 rows
   * match, spread over the workers so that each keeps fewer than the cap of 100, while the LIMIT of 150 has the sequential heap
   * hold 150: the merge must be refused as the sequential heap is, not answer the 150 rows no single worker was refused for.
   */
  @Test
  void aParallelTopKIsRefusedByTheElementCapAsTheSequentialOneIs() {
    final String query = "MATCH (n:T) WHERE n.h = 3 RETURN n.k AS k ORDER BY n.g DESC, n.k LIMIT 150";
    assertThat(profile(query)).contains("parallel: ");
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100);
    for (final boolean parallel : new boolean[] { false, true }) {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, parallel);
      assertThatThrownBy(() -> column(query)).as("parallel scan " + parallel)
          .isInstanceOf(HeapLimitExceededException.class)
          .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
    }
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);

    // Within the cap the parallel answer is the sequential one
    final String withinCap = "MATCH (n:T) WHERE n.h = 3 RETURN n.k AS k ORDER BY n.g DESC, n.k LIMIT 100";
    assertThat(column(withinCap)).hasSize(100).isEqualTo(sequential(withinCap));
  }

  // Regression: #11873
  /**
   * The tie-break of a parallel top K follows the order the sequential label scan meets the buckets, which is the order of the
   * type's bucket list, not the order of the bucket ids. Here the type's last bucket is older than its others (its id is
   * lower): every row ties on the key, so the top K is the first K rows the scan meets, and the parallel answer must be the
   * sequential one.
   */
  @Test
  void aParallelTopKBreaksTiesInTheOrderOfTheTypesBucketList() {
    final Bucket older = database.getSchema().createBucket("older");
    final VertexType type = database.getSchema().createVertexType("U", 2);
    type.addBucket(older);
    assertThat(type.getBuckets(false).getLast().getFileId()).isLessThan(type.getBuckets(false).getFirst().getFileId());
    database.transaction(() -> {
      for (int i = 0; i < 6_000; i++) {
        final MutableVertex vertex = database.newVertex("U").set("id", i, "t", 0, "pad", "p".repeat(64));
        if (i % 3 == 0)
          vertex.save("older");
        else
          vertex.save();
      }
    });

    final String query = "MATCH (n:U) RETURN n.id AS id ORDER BY n.t LIMIT 20";
    assertThat(profile(query)).contains("parallel: ");
    final List<Object> expected = sequential(query);
    assertThat(expected).hasSize(20);
    assertThat(column(query)).isEqualTo(expected);
  }

  // Regression: #11873
  /**
   * The workers an index range weighs a label scan by are the ones the scan would run on: none under a row of an enclosing
   * statement, where {@link ParallelRecordScan#plan} keeps the scan sequential (issue #10609). Counting them there lowered the
   * share of the label above which the range gives way to a label scan that then ran on one thread.
   */
  @Test
  void theWorkersARangeWeighsAScanByAreNoneUnderAnEnclosingRow() {
    final List<Integer> bucketIds = database.getSchema().getType("T").getBuckets(true).stream().map(b -> b.getFileId()).toList();
    final BasicCommandContext statement = new BasicCommandContext();
    statement.setDatabase(database);
    if (ParallelScanProducerPool.getInstance().getMaxParallelism() > 1)
      assertThat(ParallelRecordScan.plannedWorkers(statement, bucketIds)).isGreaterThan(1);

    // a correlated subquery: the enclosing statement's row is its context's "current"
    final BasicCommandContext enclosing = new BasicCommandContext();
    enclosing.setDatabase(database);
    enclosing.setVariable("current", database.iterateType("T", false).next());
    final BasicCommandContext underRow = new BasicCommandContext();
    underRow.setDatabase(database);
    underRow.setParent(enclosing);
    assertThat(underRow.isUnderEnclosingRow()).isTrue();
    assertThat(ParallelRecordScan.plan(underRow, "T", () -> (record, workerContext) -> null)).isNull();
    assertThat(ParallelRecordScan.plannedWorkers(underRow, bucketIds)).isEqualTo(1);
  }

  // Regression: #11873
  /**
   * A predicate pushed into an index range is evaluated where the range resolves the vertices an entry names, and a vertex
   * deleted since the index answered is skipped there. A {@link RecordNotFoundException} the PREDICATE raises (a function
   * reading a record that is gone) is not that: it fails the query, as it does when the predicate runs in a Filter, instead of
   * dropping the row and answering an incomplete result. Both the range read first and the range in physical order.
   */
  @Test
  void aRecordNotFoundRaisedByAPushedPredicateFailsTheQuery() {
    CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
      @Override
      public String getName() {
        return "test.readsAGoneRecord";
      }

      @Override
      public Object execute(final Object[] args, final CommandContext context) {
        throw new RecordNotFoundException("the record the predicate reads is gone", null);
      }
    });
    try {
      for (final String query : new String[] {
          "MATCH (n:T) WHERE n.k < 100 AND test.readsAGoneRecord(n) RETURN count(n) AS c",
          "MATCH (n:T) WHERE n.k < 5000 AND test.readsAGoneRecord(n) RETURN count(n) AS c" }) {
        assertThatThrownBy(() -> column(query)).as(query).satisfies(CypherParallelLabelScanTest::isRecordNotFound);
        assertThatThrownBy(() -> sequential(query)).as(query).satisfies(CypherParallelLabelScanTest::isRecordNotFound);
      }
    } finally {
      CypherFunctionRegistry.unregister("test.readsAGoneRecord");
    }
  }

  private static void isRecordNotFound(final Throwable thrown) {
    Throwable cause = thrown;
    while (cause != null && !(cause instanceof RecordNotFoundException))
      cause = cause.getCause();
    assertThat(cause).as("a RecordNotFoundException in the cause chain of %s", thrown).isNotNull();
  }

  private List<Object> sequential(final String query) {
    return sequential(query, Map.of());
  }

  private List<Object> sequential(final String query, final Map<String, Object> parameters) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
    try {
      return column(query, parameters);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);
    }
  }

  private List<Object> column(final String query) {
    return column(query, Map.of());
  }

  private List<Object> column(final String query, final Map<String, Object> parameters) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.getProperty(row.getPropertyNames().iterator().next()));
      }
    }
    return values;
  }

  private String profile(final String query) {
    return profile(query, Map.of());
  }

  private String profile(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, parameters)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
