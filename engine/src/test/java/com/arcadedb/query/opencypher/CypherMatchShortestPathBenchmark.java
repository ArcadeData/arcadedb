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
import java.util.Random;
import java.util.logging.Level;

/**
 * Times shortest paths in a {@code MATCH}, to compare a build before a change with one after it (#15593). It asserts
 * nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchShortestPathBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchShortestPathBenchmark extends TestHelper {
  private static final int NODES   = 5_000;
  private static final int WARMUP  = 15;
  private static final int REPEATS = 15;
  private static final int ONE_ROW = 1_000;

  /** 5,000 {@code A} and 500 {@code B}, three {@code R} from each {@code A} on average, and a {@code T} from each to a {@code B}. */
  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE S");
    database.transaction(() -> {
      final Random random = new Random(3);
      final MutableVertex[] as = new MutableVertex[NODES];
      final MutableVertex[] bs = new MutableVertex[NODES / 10];
      for (int i = 0; i < as.length; i++)
        as[i] = database.newVertex("A").set("id", i).set("x", i % 50).set("w0", i % 10).save();
      for (int i = 0; i < bs.length; i++)
        bs[i] = database.newVertex("B").set("id", i).set("x", i % 50).save();
      for (int i = 0; i < 3 * NODES; i++)
        as[random.nextInt(NODES)].newEdge("R", as[random.nextInt(NODES)]).set("w", i % 10).save();
      for (final MutableVertex a : as)
        a.newEdge("T", bs[random.nextInt(bs.length)]).save();
      for (int i = 3; i < as.length; i += 500)
        as[i].newEdge("S", bs[0]).save();
    });
  }

  @Test
  void shortestPaths() {
    measure("both ends by an index", "MATCH p = shortestPath((a:A {id: $id})-[:R*]->(b:A {id: 5})) RETURN length(p)", ONE_ROW);
    measure("both ends bound before", "MATCH (a:A {id: $id}) MATCH (b:A {id: 5}) MATCH p = shortestPath((a)-[:R*]-(b)) RETURN length(p)",
        ONE_ROW);
    measure("both ends, all paths", "MATCH p = allShortestPaths((a:A {id: $id})-[:R*]-(b:A {id: 5})) RETURN length(p)", 100);
    measure("both ends, at most 3", "MATCH p = shortestPath((a:A {id: $id})-[:R*..3]->(b:A {id: 5})) RETURN length(p)", ONE_ROW);
    measure("a condition on the path", "MATCH p = shortestPath((a:A {id: $id})-[:R*..8]->(b:A {id: 5})) WHERE all(n IN nodes(p) WHERE n.x <> 3) RETURN length(p)",
        100);
    measure("reads a later pattern", "MATCH p = shortestPath((a:A {id: $id})-[r:R*..8]->(b:A {id: 5})), (c:B {id: 1}) WHERE all(e IN r WHERE e.w >= c.x) RETURN length(p)",
        100);
    measure("a filter on relationships", "MATCH p = shortestPath((a:A {id: $id})-[r:R* WHERE r.w > 2]->(b:A {id: 5})) RETURN length(p)",
        100);
    measure("a hop before, an end", "MATCH (c:B {id: $id})<-[:T]-(a), p = shortestPath((a)-[:R*]->(b:A {id: 5})) RETURN length(p)", 100);
    measure("a hop before, no end", "MATCH (a:A {id: $id})-[:R]->(c), p = shortestPath((a)-[:R*]->(b:A {id: 5})) RETURN c.id, length(p)",
        100);
    measure("a hop after, an end", "MATCH p = shortestPath((a:A {id: 5})-[:R*]->(b)), (b)-[:T]->(c:B {id: $id}) RETURN length(p)", 5);
    measure("a hop after, no end", "MATCH p = shortestPath((a:A {id: $id})-[:R*]->(b:A {id: 5})), (b)-[:T]->(c) RETURN c.id, length(p)",
        ONE_ROW);
    measure("a hop on both sides", "MATCH (c:B {id: $id})<-[:T]-(a), p = shortestPath((a)-[:R*]->(b)), (b)-[:T]->(d:B {id: 7}) RETURN length(p)",
        1);
    measure("a selective hop before", "MATCH (a:A) WHERE a.x = 3 WITH a MATCH (a)-[:S]->(c), p = shortestPath((a)-[:R*]->(b:A {id: 5})) RETURN length(p)", 1);
    measure("an end by a label", "MATCH p = shortestPath((a:A {id: $id})-[:R*..3]->(b:A)) RETURN count(p)", 1);
    measure("the other end by a label", "MATCH p = shortestPath((a:A)-[:R*..3]->(b:A {id: $id})) RETURN count(p)", 1);
    measure("from a list", "UNWIND range(1, 1000) AS k MATCH p = shortestPath((a:A {id: k})-[:R*]->(b:A {id: 5})) RETURN count(p)", 1);
    measure("a shared pair of ends", "MATCH (a:A {id: $id})-[:R]->(b), (a)-[:R]->(c), p = shortestPath((a)-[:R*]-(b)) RETURN count(p)",
        ONE_ROW);
    measure("LIMIT 10", "MATCH p = shortestPath((a:A {id: $id})-[:R*]->(b:A)) RETURN length(p) LIMIT 10", 100);
    measure("OPTIONAL MATCH", "MATCH (a:A) WHERE a.x = 3 OPTIONAL MATCH p = shortestPath((a)-[:R*]->(b:A {id: 5})) RETURN count(p)", 1);
    measure("in a body", "MATCH (a:A) WHERE a.x = 3 CALL (a) { MATCH p = shortestPath((a)-[:R*]->(b:A {id: 5})) RETURN length(p) AS l } RETURN sum(l)",
        1);
    measure("in an EXISTS", "MATCH (a:A) WHERE a.x = 3 AND EXISTS { MATCH shortestPath((a)-[:R*..4]->(:A {id: 5})) } RETURN count(a)",
        1);
    measure("no shortest path", "MATCH (a:A {id: $id})-[r:R*1..3]->(b) RETURN b.id, size(r)", ONE_ROW);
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
