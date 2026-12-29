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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The cost of a {@code MATCH} that receives input rows in a statement that writes (#15799), to compare the optimizer that runs it with
 * the legacy steps that ran it before: {@value #VERTICES} vertices of {@code T} with a unique index on {@code id} and {@value #SMALL}
 * of {@code U} without index. Each shape runs with one input row, {@value #EXECUTIONS} times through the plan cache (fewer where each
 * execution scans), and with {@value #ROWS} input rows once. The last shapes are the control, the same write after a single
 * {@code MATCH}, which the optimizer planned before too.
 * <p>
 * A measured run is one transaction, rolled back once the clock has stopped, so that every run finds the same graph: neither the
 * commit nor the rollback is measured. Reports the median, the fastest and the slowest of {@value #REPEATS} runs, and asserts the rows
 * and nothing about time. Logged at SEVERE, the level the engine's test logging lets through.
 * <p>
 * {@link #matchInputRowsThenWriteOverAView()} measures the shapes that walk relationships with a Graph Analytical View ready and without
 * one (#15961), each on the optimizer and on the steps, where a {@code CALL} ahead of the first {@code MATCH} keeps it: {@value #NODES}
 * nodes with {@value #DEGREE} relationships each. The lines of one run compare the two paths, two runs compare two versions of the code.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchInputRowsWriteBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchInputRowsWriteBenchmark extends TestHelper {
  private static final int VERTICES      = 20_000;
  private static final int SMALL         = 1_000;
  private static final int ROWS          = 10_000;
  private static final int EXECUTIONS    = 5_000;
  private static final int SCANS_PER_RUN = 500;
  private static final int WARMUP        = 5;
  private static final int REPEATS       = 15;
  private static final int NODES         = 5_000;
  private static final int DEGREE        = 10;
  /** Keeps a statement on the legacy steps. */
  private static final String STEPS = LegacySteps.FIRST_CLAUSE;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE U");
    database.command("sql", "CREATE PROPERTY U.id INTEGER");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        database.newVertex("T").set("id", i).set("x", 0).save();
      for (int i = 0; i < SMALL; i++)
        database.newVertex("U").set("id", i).set("x", 0).save();
    });
  }

  @Test
  void matchInputRowsThenWrite() {
    // one input row, through the plan cache
    measure("1 row: index, SET", "UNWIND [$k] AS k MATCH (n:T {id: k}) SET n.x = k RETURN k", EXECUTIONS, 1);
    measure("1 row: index, CREATE rel", "UNWIND [$k] AS k MATCH (a:T {id: k}), (b:T {id: k + 1}) CREATE (a)-[:R]->(b) RETURN k",
        EXECUTIONS, 1);
    measure("1 row: index, MERGE rel", "UNWIND [$k] AS k MATCH (a:T {id: k}), (b:T {id: k + 1}) MERGE (a)-[:R]->(b) RETURN k",
        EXECUTIONS, 1);
    measure("1 row: index, DELETE", "UNWIND [$k] AS k MATCH (n:T {id: k}) DELETE n RETURN k", EXECUTIONS, 1);
    measure("1 row: no index, SET", "UNWIND [$k] AS k MATCH (n:U {id: k}) SET n.x = k RETURN k", SCANS_PER_RUN, 1);
    measure("1 row: MATCH WITH SET", "MATCH (n:T {id: $k}) WITH n SET n.x = 1 RETURN 1 AS one", EXECUTIONS, 1);

    // many input rows, once
    measure("10k rows: index, SET", "UNWIND range(0, 9999) AS k MATCH (n:T {id: k}) SET n.x = k RETURN k", 1, ROWS);
    measure("10k rows: index, CREATE rel",
        "UNWIND range(0, 9999) AS k MATCH (a:T {id: k}), (b:T {id: k + 1}) CREATE (a)-[:R]->(b) RETURN k", 1, ROWS);
    measure("10k rows: index, MERGE rel",
        "UNWIND range(0, 9999) AS k MATCH (a:T {id: k}), (b:T {id: k + 1}) MERGE (a)-[:R]->(b) RETURN k", 1, ROWS);
    measure("10k rows: index, DELETE", "UNWIND range(0, 9999) AS k MATCH (n:T {id: k}) DELETE n RETURN k", 1, ROWS);
    measure("10k rows: no index, SET", "UNWIND range(0, 9999) AS k MATCH (n:U {id: k % 1000}) SET n.x = k RETURN k", 1, ROWS);
    measure("10k rows: MATCH WITH SET", "MATCH (n:T) WHERE n.id < 10000 WITH n SET n.x = 1 RETURN 1 AS one", 1, ROWS);

    // control: the same write after a single MATCH
    measure("control: 1 row, SET", "MATCH (n:T {id: $k}) SET n.x = 1 RETURN 1 AS one", EXECUTIONS, 1);
    measure("control: 10k rows, SET", "MATCH (n:T) WHERE n.id < 10000 SET n.x = 1 RETURN 1 AS one", 1, ROWS);
  }

  @Test
  void matchInputRowsThenWriteOverAView() {
    for (final String definition : new String[] { "VERTEX TYPE P", "PROPERTY P.id INTEGER", "PROPERTY P.v INTEGER", "INDEX ON P (id) UNIQUE",
        "EDGE TYPE K" })
      database.command("sql", "CREATE " + definition).close();
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[NODES];
      for (int i = 0; i < NODES; i++)
        nodes[i] = database.newVertex("P").set("id", i).set("v", i % 100).save();
      for (int i = 0; i < NODES; i++)
        for (int j = 1; j <= DEGREE; j++)
          nodes[i].newEdge("K", nodes[(i + j * 7) % NODES]).save();
    });
    measureWalks("no view");
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW bench PROPERTIES (id, v) UPDATE MODE OFF").close();
    assertThat(GraphAnalyticalViewRegistry.get(database, "bench").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    measureWalks("view");
  }

  private void measureWalks(final String name) {
    final String sum = "MATCH (a:P) WITH a MATCH (a)-[:K]->(n) WITH a, sum(n.v) AS s SET a.v = s RETURN 1 AS one";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + sum)) {
      // Told and not asserted, so that the same class measures the code from before #15961, where it does not
      LogManager.instance().log(this, Level.SEVERE, "BENCH %s: the optimizer reads the view: %b", name,
          rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2).contains("+ GAV"));
    }
    // 5,000 nodes, once
    measureBothPaths(name + ": 1 hop, sum, SET", sum, 1, NODES);
    measureBothPaths(name + ": MATCH WITH count, SET", "MATCH (a:P)-[:K]->(n) WITH a, count(n) AS c SET a.v = c RETURN 1 AS one", 1, NODES);
    measureBothPaths(name + ": 2 hops, count, SET",
        "MATCH (a:P) WITH a MATCH (a)-[:K]->(b)-[:K]->(n) WITH a, count(n) AS c SET a.v = c RETURN 1 AS one", 1, NODES);
    measureBothPaths(name + ": 1 hop, SET per row", "MATCH (a:P) WITH a MATCH (a)-[:K]->(n) SET n.v = 1 RETURN 1 AS one", 1, NODES * DEGREE);
    measureBothPaths(name + ": 1 hop, count, CREATE",
        "MATCH (a:P) WITH a MATCH (a)-[:K]->(n) WITH a, count(n) AS c CREATE (:U {id: c}) RETURN 1 AS one", 1, NODES);
    // one input row, through the plan cache: one of the ten nodes reached passes the WHERE
    measureBothPaths(name + ": 1 row, 1 hop, WHERE, SET",
        "UNWIND [$k % 4000] AS k MATCH (a:P {id: k})-[:K]->(n) WHERE n.v = (k + 7) % 100 SET a.v = 1 RETURN k", EXECUTIONS, 1);
  }

  /**
   * Each execution in a transaction of its own, which is measured with it: one that holds the changes of an earlier execution gets no
   * view.
   */
  private void measureBothPaths(final String name, final String query, final int executions, final int rowsPerExecution) {
    measure(name + " [optimizer]", query, executions, rowsPerExecution, true);
    measure(name + " [steps]", STEPS + query, executions, rowsPerExecution, true);
  }

  /** Runs the statement {@code executions} times per measured run, the i-th one with {@code k = i}. */
  private void measure(final String name, final String query, final int executions, final int rowsPerExecution) {
    measure(name, query, executions, rowsPerExecution, false);
  }

  private void measure(final String name, final String query, final int executions, final int rowsPerExecution,
      final boolean transactionPerExecution) {
    final long[] times = new long[REPEATS];
    for (int i = -WARMUP; i < REPEATS; i++) {
      database.begin();
      try {
        final long begin = System.nanoTime();
        final long rows = run(query, executions, transactionPerExecution);
        final long elapsed = System.nanoTime() - begin;
        assertThat(rows).as(name).isEqualTo((long) executions * rowsPerExecution);
        if (i >= 0)
          times[i] = elapsed;
      } finally {
        database.rollback();
      }
    }
    Arrays.sort(times);
    LogManager.instance().log(this, Level.SEVERE, "BENCH %-50s median %10.3f ms, min %10.3f, max %10.3f, x%d", name,
        times[REPEATS / 2] / 1e6, times[0] / 1e6, times[REPEATS - 1] / 1e6, executions);
  }

  private long run(final String query, final int executions, final boolean transactionPerExecution) {
    long rows = 0;
    for (int i = 0; i < executions; i++) {
      if (transactionPerExecution && i > 0) {
        database.rollback();
        database.begin();
      }
      try (final ResultSet rs = database.command("opencypher", query, Map.of("k", i))) {
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
    }
    return rows;
  }
}
