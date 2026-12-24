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
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;
import java.util.logging.Level;

/**
 * The cost of a {@code MATCH} that starts from a node an earlier clause bound (#15769), to compare the legacy steps that run it
 * today with the optimizer that will: {@value #VERTICES} vertices of {@code A}, {@value #DEGREE} relationships {@code R} each. The
 * last shape is the control, the same hop written in a single {@code MATCH}. Reports the median, the fastest and the slowest of
 * {@value #REPEATS} runs, and asserts nothing about time. Logged at SEVERE, the level the engine's test logging lets through.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchFromBoundNodeBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchFromBoundNodeBenchmark extends TestHelper {
  private static final int VERTICES = 20_000;
  private static final int DEGREE   = 10;
  private static final int WARMUP   = 5;
  private static final int REPEATS  = 15;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE PROPERTY A.id INTEGER");
    database.command("sql", "CREATE INDEX ON A (id) UNIQUE");
    database.command("sql", "CREATE EDGE TYPE R");
    final MutableVertex[] vertices = new MutableVertex[VERTICES];
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        vertices[i] = database.newVertex("A").set("id", i).save();
    });
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        for (int k = 1; k <= DEGREE; k++)
          vertices[i].newEdge("R", vertices[(int) ((i * 7L + k * 7919L) % VERTICES)]).save();
    });
  }

  @Test
  void matchFromABoundNode() {
    measure("one hop from all A", "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN b.id", 1);
    measure("one hop after ORDER BY LIMIT 10", "MATCH (a:A) WITH a ORDER BY a.id LIMIT 10 MATCH (a)-[:R]->(b) RETURN b.id", 1);
    measure("two hops", "MATCH (a:A) WITH a MATCH (a)-[:R]->(b)-[:R]->(c) RETURN c.id", 1);
    measure("both ends bound", "MATCH (a:A)-[:R]->(b) WITH a, b MATCH (a)-[r:R]->(b) RETURN b.id", 1);
    measure("variable length *1..2", "MATCH (a:A) WITH a MATCH (a)-[:R*1..2]->(b) RETURN b.id", 1);
    measure("LIMIT 10 after the segment", "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN b.id LIMIT 10", 1);
    measure("one input row, cached plan", "MATCH (a:A {id: $id}) WITH a MATCH (a)-[:R]->(b) RETURN b.id", VERTICES);
    measure("control: one hop, one MATCH", "MATCH (a:A)-[:R]->(b) RETURN b.id", 1);
  }

  private void measure(final String name, final String query, final int executions) {
    for (int i = 0; i < WARMUP; i++)
      run(query, executions);
    final long[] times = new long[REPEATS];
    long rows = 0;
    for (int i = 0; i < REPEATS; i++) {
      final long begin = System.nanoTime();
      rows = run(query, executions);
      times[i] = System.nanoTime() - begin;
    }
    Arrays.sort(times);
    LogManager.instance().log(this, Level.SEVERE, "BENCH %-32s median %10.3f ms, min %10.3f, max %10.3f, x%d, %d rows", name,
        times[REPEATS / 2] / 1e6, times[0] / 1e6, times[REPEATS - 1] / 1e6, executions, rows);
  }

  private long run(final String query, final int executions) {
    long rows = 0;
    for (int i = 0; i < executions; i++)
      try (final ResultSet rs = database.query("opencypher", query, Map.of("id", i))) {
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
    return rows;
  }
}
