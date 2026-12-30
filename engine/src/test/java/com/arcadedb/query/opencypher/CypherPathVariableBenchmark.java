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
 * Times statements with a named path (#15593), with and without a graph analytical view, to compare a build before a
 * change with one after it. It asserts nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherPathVariableBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherPathVariableBenchmark extends TestHelper {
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
    measure(prefix + "one hop", "MATCH p = (a:A)-[:R]->(b) RETURN p", 1);
    measure(prefix + "one hop, length", "MATCH p = (a:A)-[:R]->(b) RETURN sum(length(p))", 1);
    measure(prefix + "two hops", "MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN p", 1);
    measure(prefix + "two hops, length", "MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN sum(length(p))", 1);
    measure(prefix + "three hops", "MATCH p = (a:A)-[:R]->(b)-[:S]->(c)-[:S]->(d) WHERE a.id < 1000 RETURN p", 1);
    measure(prefix + "two hops, undirected", "MATCH p = (a:A)-[:R]-(b)-[:S]-(c) RETURN p", 1);
    measure(prefix + "named relationships", "MATCH p = (a:A)-[r:R]->(b)-[s:S]->(c) RETURN p, r, s", 1);
    measure(prefix + "far end by index", "MATCH p = (a:A)-[:R]->(b)-[:S]->(c:B {id: 77}) RETURN p", 20);
    measure(prefix + "near end by index", "MATCH p = (a:A {id: $id})-[:R]->(b)-[:S]->(c) RETURN p", ONE_ROW);
    measure(prefix + "WHERE on the middle", "MATCH p = (a:A)-[:R]->(b:B)-[:S]->(c) WHERE b.v = 3 RETURN p", 1);
    measure(prefix + "WHERE on the path", "MATCH p = (a:A)-[:R]->(b) WHERE all(n IN nodes(p) WHERE n.v < 50) RETURN p", 1);
    measure(prefix + "fixed, then variable", "MATCH p = (a:A)-[:R]->(b)-[:S*1..2]->(c) WHERE a.id < 1000 RETURN p", 1);
    measure(prefix + "variable, then fixed", "MATCH p = (a:A)-[:S|R*1..2]->(b)-[:S]->(c) WHERE a.id < 1000 RETURN p", 1);
    measure(prefix + "variable alone", "MATCH p = (a:A)-[:R|S*1..2]->(b) WHERE a.id < 1000 RETURN p", 1);
    measure(prefix + "variable alone, unread", "MATCH p = (a:A)-[:R|S*1..2]->(b) WHERE a.id < 1000 RETURN sum(b.v)", 1);
    measure(prefix + "WHERE, then a clause", "MATCH p = (a:A)-[:R]->(b) WHERE nodes(p)[0].id < 50 MATCH (b)-[:S]->(c)-[:S]->(d) RETURN sum(d.v)", 1);
    measure(prefix + "WHERE, then a node", "MATCH p = (a:A)-[:R]->(b) WHERE nodes(p)[0].id = 6 MATCH (c:B) RETURN sum(c.v)", 1);
    measure(prefix + "the next clause seeks", "MATCH p = (a:A)-[:R]->(b) MATCH (c:B {id: length(p)}) RETURN sum(c.v)", 1);
    measure(prefix + "read after two clauses", "MATCH p = (a:A)-[:R]->(b) MATCH (b)-[:S]->(c) RETURN sum(length(p))", 1);
    measure(prefix + "one node", "MATCH p = (a:A) RETURN p", 10);
    measure(prefix + "two hops, unread", "MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN sum(c.v)", 1);
    measure(prefix + "ACYCLIC", "MATCH p = ACYCLIC (a:A)-[:R]->(b)-[:S]->(c) RETURN sum(length(p))", 1);
    measure(prefix + "OPTIONAL MATCH", "MATCH (a:A) OPTIONAL MATCH p = (a)-[:R]->(b) RETURN p", 1);
    measure(prefix + "subquery body", "MATCH (a:A) CALL (a) { MATCH p = (a)-[:R]->(b) RETURN max(length(p)) AS m } RETURN sum(m)", 1);
    measure(prefix + "LIMIT 5", "MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN p LIMIT 5", ONE_ROW);
    measure(prefix + "SET", "MATCH p = (a:A)-[:R]->(b) SET a.x = length(p)", 1);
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
