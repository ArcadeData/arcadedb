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
 * The cost of a property map or a {@code WHERE} on a relationship (#15593), to compare the steps that test it with the optimizer:
 * {@value #VERTICES} vertices of {@code A}, {@value #DEGREE} relationships {@code R} each with {@code w} from 0 to 99 and no index,
 * and three {@code K} with an indexed {@code w} from 0 to 999.
 * Reports the median, the fastest and the slowest of {@value #REPEATS} runs, and asserts nothing about time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchRelationshipFilterBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchRelationshipFilterBenchmark extends TestHelper {
  private static final int VERTICES           = 5_000;
  private static final int DEGREE             = 10;
  private static final int ONE_ROW_EXECUTIONS = 1_000;
  private static final int WARMUP             = 6;
  private static final int REPEATS            = 11;

  @Override
  protected void beginTest() {
    for (final String statement : new String[] { "VERTEX TYPE A", "PROPERTY A.id INTEGER", "INDEX ON A (id) UNIQUE", "EDGE TYPE R",
        "EDGE TYPE K", "PROPERTY K.w INTEGER", "INDEX ON K (w) NOTUNIQUE" })
      database.command("sql", "CREATE " + statement);
    final MutableVertex[] vertices = new MutableVertex[VERTICES];
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        vertices[i] = database.newVertex("A").set("id", i).set("g", i % 10).save();
    });
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++) {
        for (int k = 1; k <= DEGREE; k++)
          vertices[i].newEdge("R", vertices[(int) ((i * 7L + k * 7919L) % VERTICES)]).set("w", (i * 31 + k * 17) % 100).save();
        for (int k = 1; k <= 3; k++)
          vertices[i].newEdge("K", vertices[(int) ((i * 11L + k * 6007L) % VERTICES)]).set("w", (i * 13 + k * 271) % 1000).save();
      }
    });
  }

  /** From one node, where planning weighs most. */
  @Test
  void fromOneNode() {
    measure("one node, map", "MATCH (a:A {id: $id})-[r:R {w: 17}]->(b) RETURN b.id", ONE_ROW_EXECUTIONS);
    measure("one node, WHERE", "MATCH (a:A {id: $id})-[r:R WHERE r.w < 50]->(b) RETURN b.id", ONE_ROW_EXECUTIONS);
    measure("one node, two hops", "MATCH (a:A {id: $id})-[:R WHERE a.g < 5]->(b)-[s:R {w: 17}]->(c) RETURN c.id", ONE_ROW_EXECUTIONS);
    measure("both ends bound", "MATCH (a:A {id: $id}), (b:A {id: 7}) MATCH (a)-[r:R {w: 17}]->(b) RETURN r.w", ONE_ROW_EXECUTIONS);
    measure("indexed relationship", "MATCH (a:A)-[r:K {w: $id}]->(b) RETURN a.id, b.id", ONE_ROW_EXECUTIONS);
    measure("input rows", "UNWIND [1, 2, 3] AS w MATCH (a:A {id: $id})-[r:R {w: w}]->(b) RETURN b.id", ONE_ROW_EXECUTIONS);
  }

  /** From every node. */
  @Test
  void fromEveryNode() {
    measure("all, map", "MATCH (a:A)-[r:R {w: 17}]->(b) RETURN a.id, b.id", 1);
    measure("all, anonymous", "MATCH (a:A)-[:R {w: 17}]->(b) RETURN a.id, b.id", 1);
    measure("all, count", "MATCH (a:A)-[:R {w: 17}]->(b) RETURN count(*) AS c", 1);
    measure("all, WHERE", "MATCH (a:A)-[r:R WHERE r.w < 5]->(b) RETURN a.id, b.id", 1);
    measure("all, WHERE that keeps all", "MATCH (a:A)-[r:R WHERE r.w >= 0]->(b) RETURN a.id, b.id", 1);
    measure("all, undirected", "MATCH (a:A)-[r:R {w: 17}]-(b) RETURN a.id, b.id", 1);
    measure("all, key of the row", "MATCH (a:A)-[r:R WHERE r.w = a.g]->(b) RETURN a.id, b.id", 1);
    measure("two hops, both", "MATCH (a:A {g: 3})-[:R {w: 17}]->(b)-[:R {w: 33}]->(c) RETURN a.id, c.id", 1);
    measure("two hops, first", "MATCH (a:A)-[:R {w: 17}]->(b)-[:R]->(c) RETURN count(c) AS c", 1);
    measure("two hops, last", "MATCH (a:A {g: 3})-[:R]->(b)-[:R {w: 17}]->(c) RETURN count(c) AS c", 1);
    measure("input rows, all", "MATCH (a:A) WITH a MATCH (a)-[r:R {w: 17}]->(b) RETURN a.id, b.id", 1);
    measure("COUNT body", "MATCH (a:A) RETURN a.id, COUNT { MATCH (a)-[:R {w: 17}]->(b) RETURN b } AS c", 1);
    measure("OPTIONAL MATCH", "MATCH (a:A) OPTIONAL MATCH (a)-[r:R {w: 17}]->(b) RETURN a.id, b.id", 1);
    measure("no filter", "MATCH (a:A)-[r:R]->(b) RETURN a.id, r.w, b.id", 1);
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
    LogManager.instance().log(this, Level.SEVERE, "BENCH %-36s median %10.3f ms, min %10.3f, max %10.3f, x%d, %d rows", name,
        times[REPEATS / 2] / 1e6, times[0] / 1e6, times[REPEATS - 1] / 1e6, executions, rows);
  }

  private long run(final String query, final int executions) {
    long rows = 0;
    database.begin();
    try {
      for (int i = 0; i < executions; i++)
        try (final ResultSet rs = database.command("opencypher", query, Map.of("id", i))) {
          for (; rs.hasNext(); rs.next())
            ++rows;
        }
    } finally {
      database.rollback();
    }
    return rows;
  }
}
