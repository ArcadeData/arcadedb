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
import com.arcadedb.graph.Vertex;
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
 * Times MATCH clauses before a body that writes and before several MERGE (#15593), with and without a graph analytical view, to compare
 * a build before a change with one after it. Every run is rolled back. It asserts nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchBeforeWritingBodyBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchBeforeWritingBodyBenchmark extends TestHelper {
  private static final int NODES   = 2_000;
  private static final int BOTH    = 200;
  private static final int WARMUP  = 6;
  private static final int REPEATS = 9;

  /**
   * 2,000 {@code A}, 2,000 {@code B} and 200 nodes that are both, ids from 10,000 on; 8 {@code R} from each {@code A}, 3 {@code S} from
   * each {@code B}.
   */
  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "B", "N" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.transaction(() -> database.command("opencypher",
        "UNWIND range(0, " + (BOTH - 1) + ") AS i CREATE (:A:B {id: 10000 + i, v: i % 100})").close());
    final Vertex[] both = new Vertex[BOTH];
    try (final ResultSet rows = database.query("sql", "SELECT FROM A WHERE id >= 10000 ORDER BY id")) {
      for (int i = 0; i < BOTH; i++)
        both[i] = rows.next().getVertex().orElseThrow();
    }
    final MutableVertex[] as = new MutableVertex[NODES];
    final MutableVertex[] bs = new MutableVertex[NODES];
    database.transaction(() -> {
      for (int i = 0; i < NODES; i++) {
        as[i] = database.newVertex("A").set("id", i).set("v", i % 100).save();
        bs[i] = database.newVertex("B").set("id", i).set("v", i % 100).save();
      }
    });
    database.transaction(() -> {
      for (int i = 0; i < NODES; i++) {
        for (int k = 1; k <= 7; k++)
          as[i].newEdge("R", bs[(int) ((i * 7L + k * 7919L) % NODES)]).set("w", k).save();
        as[i].newEdge("R", both[i % BOTH]).set("w", 8).save();
        for (int k = 1; k <= 3; k++)
          bs[i].newEdge("S", bs[(int) ((i * 11L + k * 3571L) % NODES)]).save();
      }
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
    measure(prefix + "hop, FOREACH SET", "MATCH (a:A)-[:R]->(b) WHERE a.id < 200 FOREACH (x IN [b] | SET x.y = 1)", 5);
    measure(prefix + "scan, FOREACH CREATE", "MATCH (a:A) WHERE a.id < 500 FOREACH (x IN [1] | CREATE (:N {id: a.id}))", 5);
    measure(prefix + "hop, body SET", "MATCH (a:A)-[:R]->(b) WHERE a.id < 200 CALL (b) { SET b.y = 1 } RETURN count(*)", 5);
    measure(prefix + "hop, body CREATE", "MATCH (a:A)-[:R]->(b) WHERE a.id < 200 CALL (a) { CREATE (:N {id: a.id}) } RETURN count(*)", 5);
    measure(prefix + "far index, body SET", "MATCH (a:A)-[:R]->(b:B {id: 7}) CALL (a) { SET a.y = 1 } RETURN count(*)", 100);
    measure(prefix + "two clauses, selective last, body", "MATCH (a:A)-[:R]->(b) MATCH (b)-[:S]->(c:B {id: 6}) CALL (a) { SET a.y = 1 } RETURN count(*)", 2);
    measure(prefix + "two hops, body SET one", "MATCH (a:A)-[:R]->(b)-[:S]->(c) WHERE a.id < 50 WITH a, count(c) AS n CALL (a, n) { SET a.y = n } RETURN count(*)", 5);
    measure(prefix + "one by index, body", "MATCH (a:A {id: $id}) CALL (a) { SET a.y = 1 } RETURN a.id", 1000);
    measure(prefix + "two MERGE, by index", "MATCH (a:A {id: $id}) MERGE (n:N {id: $id}) MERGE (a)-[:S]->(n)", 500);
    measure(prefix + "two MERGE, far index", "MATCH (a:A)-[:R]->(b:B {id: 7}) MERGE (n:N {id: a.id}) MERGE (a)-[:S]->(n)", 50);
    measure(prefix + "two MERGE, scan", "MATCH (a:A) WHERE a.id < 500 MERGE (n:N {id: a.id}) MERGE (a)-[:S]->(n)", 5);
    measure(prefix + "bulk seek, two MERGE", "UNWIND range(1, 1000) AS i MATCH (a:A {id: i}), (b:B {id: i}) MERGE (a)-[:S]->(b) MERGE (b)-[:S]->(a)", 5);
    measure(prefix + "bulk seek, body", "UNWIND range(1, 1000) AS i MATCH (a:A {id: i}) CALL (a, i) { SET a.y = i }", 10);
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
    LogManager.instance().log(this, Level.SEVERE, "BENCH %-38s median %10.3f ms, min %10.3f, max %10.3f, x%d, %d rows", name,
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
