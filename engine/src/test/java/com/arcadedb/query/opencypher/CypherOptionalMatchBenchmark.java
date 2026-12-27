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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Times statements with an {@code OPTIONAL MATCH} (#15593), with and without a graph analytical view, to compare a build before a
 * change with one after it. It asserts nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherOptionalMatchBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherOptionalMatchBenchmark extends TestHelper {
  private static final int NODES     = 5_000;
  private static final int WARMUP    = 8;
  private static final int REPEATS   = 11;
  private static final int ONE_ROW   = 1_000;

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    final MutableVertex[] as = new MutableVertex[NODES];
    final MutableVertex[] bs = new MutableVertex[NODES];
    database.transaction(() -> {
      for (int i = 0; i < NODES; i++) {
        as[i] = database.newVertex("A").set("id", i).set("v", i % 100).save();
        bs[i] = database.newVertex("B").set("id", i).set("code", i).set("v", i % 100).save();
      }
    });
    database.transaction(() -> {
      // every other A has 16 relationships, the others none
      for (int i = 0; i < NODES; i += 2)
        for (int k = 1; k <= 16; k++)
          as[i].newEdge("R", bs[(int) ((i * 7L + k * 7919L) % NODES)]).set("w", k).save();
      for (int i = 0; i < NODES; i++)
        for (int k = 1; k <= 3; k++)
          bs[i].newEdge("S", bs[(int) ((i * 11L + k * 3571L) % NODES)]).save();
    });
  }

  @Test
  void withoutAView() {
    shapes("");
  }

  @Test
  void withAView() {
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R, S) PROPERTIES (id, v) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    shapes("view, ");
  }

  private void shapes(final String prefix) {
    measure(prefix + "one hop", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "one hop, rows", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id", 1);
    measure(prefix + "one hop and WHERE", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE b.v < 10 RETURN sum(b.v), count(*)", 1);
    measure(prefix + "two hops", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c) RETURN sum(c.v), count(*)", 1);
    measure(prefix + "two clauses", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) OPTIONAL MATCH (b)-[:S]->(c) RETURN sum(c.v), count(*)", 1);
    measure(prefix + "no match at all", "MATCH (b:B) OPTIONAL MATCH (b)-[:R]->(c) RETURN count(*), count(c.v)", 5);
    measure(prefix + "relationship filter", "MATCH (a:A) OPTIONAL MATCH (a)-[r:R {w: 3}]->(b) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "count per node", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WITH a, count(b) AS c RETURN sum(c)", 5);
    measure(prefix + "collect", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, collect(b.id)", 1);
    measure(prefix + "repeated input rows", "MATCH (a:A)-[r:R]->(x) WHERE r.w <= 8 OPTIONAL MATCH (a)-[:R]->(b) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "indexed lookup", "UNWIND range(0, 9999) AS k OPTIONAL MATCH (b:B {id: k}) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "unindexed lookup", "UNWIND range(0, 9999) AS k OPTIONAL MATCH (b:B {code: k}) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "both ends bound",
        "MATCH (a:A), (b:B) WHERE a.id < 100 AND b.id < 100 OPTIONAL MATCH (a)-[r:R]->(b) RETURN sum(r.w), count(*)", 1);
    measure(prefix + "range over the row", "MATCH (a:A) WHERE a.id < 50 OPTIONAL MATCH (b:B) WHERE b.code > a.id + 4990 RETURN count(*)", 1);
    measure(prefix + "OR over the row", "MATCH (a:A) WHERE a.id < 50 OPTIONAL MATCH (b:B) WHERE b.code = a.id OR b.code = -1 RETURN count(*)", 1);
    measure(prefix + "variable length", "MATCH (a:A) WHERE a.id < 400 OPTIONAL MATCH (a)-[:R|S*1..2]->(b) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "one row, one hop", "MATCH (a:A {id: $id}) OPTIONAL MATCH (a)-[:R]->(b) RETURN sum(b.v)", ONE_ROW);
    measure(prefix + "one row, no match", "MATCH (a:A {id: $id}) OPTIONAL MATCH (a)-[:S]->(b) RETURN b.v", ONE_ROW);
    measure(prefix + "LIMIT 5", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id LIMIT 5", ONE_ROW);
    measure(prefix + "standalone", "OPTIONAL MATCH (a:A)-[:R]->(b) RETURN sum(b.v), count(*)", 1);
    measure(prefix + "subquery body", "MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:R]->(b) RETURN max(b.v) AS m } RETURN sum(m)", 1);
    measure(prefix + "MATCH after it", "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) MATCH (b)-[:S]->(c) RETURN sum(c.v), count(*)", 1);
    measure(prefix + "SET", "MATCH (a:A) OPTIONAL MATCH (a)-[:R {w: 3}]->(b) SET a.x = b.v", 1);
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
