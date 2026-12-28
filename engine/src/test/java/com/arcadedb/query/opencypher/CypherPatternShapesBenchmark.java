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
 * Times patterns of several clauses that share no node, relationships named again and nodes with several labels at once (#15593), with
 * and without a graph analytical view, to compare a build before a change with one after it. It asserts nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherPatternShapesBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherPatternShapesBenchmark extends TestHelper {
  private static final int NODES   = 2_000;
  private static final int BOTH    = 200;
  private static final int WARMUP  = 6;
  private static final int REPEATS = 9;
  private static final int ONE_ROW = 1_000;

  /** 2,000 {@code A}, 2,000 {@code B} and 200 nodes that are both, ids from 10,000 on; 8 {@code R} from each {@code A}, 3 {@code S} from each {@code B}. */
  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "B" }) {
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
    measure(prefix + "apart, by two indexes", "MATCH (a:A {id: $id})-[:R]->(b) MATCH (c:B {id: $id})-[:S]->(d) RETURN sum(b.v + d.v)", ONE_ROW);
    measure(prefix + "apart, joined by an index", "MATCH (a:A)-[:R]->(b) WHERE a.id < 50 MATCH (c:A)-[:R]->(d) WHERE c.id = b.id RETURN sum(d.v)", 10);
    measure(prefix + "apart, joined at the far node", "MATCH (a:A)-[:R]->(b) WHERE a.id < 10 MATCH (c:A)-[:R]->(d:B) WHERE d.id = b.id RETURN sum(c.v)", 1);
    measure(prefix + "apart, joined by a value", "MATCH (a:A)-[:R]->(b) WHERE a.id < 200 MATCH (c:A)-[:R]->(d) WHERE c.id < 200 AND c.v = b.v RETURN sum(d.v)", 1);
    measure(prefix + "apart, joined by a range", "MATCH (a:A)-[:R]->(b) WHERE a.id < 20 MATCH (c:A)-[:R]->(d) WHERE c.id < 200 AND d.v < b.v RETURN sum(d.v)", 1);
    measure(prefix + "apart, not joined", "MATCH (a:A)-[:R]->(b) MATCH (c:B {id: 6})-[:S]->(d) RETURN sum(b.v + d.v)", 1);
    measure(prefix + "apart, selective one last", "MATCH (c:A)-[:R]->(d) MATCH (a:A)-[:R]->(b) WHERE a.id = 5 AND c.id = b.id RETURN sum(d.v)", 1);
    measure(prefix + "apart, joined by a third", "MATCH (a:A)-[:R]->(b) WHERE a.id < 20 MATCH (c:B)-[:S]->(d) WHERE c.id < 40 MATCH (b)-[:S]->(d) RETURN sum(c.v)", 1);
    measure(prefix + "apart, count", "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN count(*)", 1);
    measure(prefix + "apart, LIMIT 5", "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN a.id, d.id LIMIT 5", ONE_ROW);
    measure(prefix + "commas, then a clause", "MATCH (a:A)-[:R]->(b), (c:B)-[:S]->(d) WHERE a.id < 20 AND c.id = b.id MATCH (d)-[:S]->(e) RETURN sum(e.v)", 10);
    measure(prefix + "commas, two sides, a clause", "MATCH (a:A)-[:R]->(b), (c:B)-[:S]->(d) WHERE a.id < 20 AND c.id < 20 MATCH (b)-[:S]->(e) RETURN sum(e.v)", 1);
    measure(prefix + "again, same direction", "MATCH (a:A)-[r:R]->(b) MATCH (a)-[r]->(c) RETURN sum(c.v)", 1);
    measure(prefix + "again, new nodes", "MATCH (a:A)-[r:R]->(b) MATCH (c)-[r]->(d) RETURN sum(c.v + d.v)", 1);
    measure(prefix + "again, undirected", "MATCH (a:A)-[r:R]->(b) MATCH (c)-[r]-(d) RETURN sum(c.v)", 1);
    measure(prefix + "again, one more hop", "MATCH (a:A)-[r:R]->(b) MATCH (c)-[r]->(d)-[:S]->(e) RETURN sum(e.v)", 1);
    measure(prefix + "again, by an index", "MATCH (a:A {id: $id})-[r:R]->(b) MATCH (c)-[r]->(d) RETURN sum(d.v)", ONE_ROW);
    measure(prefix + "again, no match", "MATCH (a:A)-[r:R]->(b) MATCH (b)-[r]->(c) RETURN sum(c.v)", 1);
    measure(prefix + "again, far end by an index", "MATCH (a:A)-[r:R]->(b) MATCH (c)-[r]->(d:B {id: 7}) RETURN sum(c.v)", 1);
    measure(prefix + "again, count", "MATCH (a:A)-[r:R]->(b) MATCH (c)-[r]->(d) RETURN count(*)", 1);
    measure(prefix + "bound by a WITH", "MATCH (a:A)-[r:R]->(b) WITH r MATCH (c)-[r]->(d) RETURN sum(d.v)", 1);
    measure(prefix + "bound by a list", "MATCH (a:A)-[r:R]->(b) WITH collect(r) AS all UNWIND all AS r MATCH (c)-[r]->(d) RETURN sum(d.v)", 1);
    measure(prefix + "bound in a body", "MATCH (a:A)-[r:R]->(b) WHERE EXISTS { MATCH (c {id: 7})-[r]->(d) } RETURN sum(b.v)", 1);
    measure(prefix + "bound, OPTIONAL MATCH", "MATCH (a:A)-[r:R]->(b) OPTIONAL MATCH (b)<-[r]-(c) RETURN sum(c.v)", 1);
    measure(prefix + "twice in a clause", "MATCH (a:A)-[r:R]->(b), (c)-[r]->(d) RETURN sum(d.v)", ONE_ROW);
    measure(prefix + "labels, all", "MATCH (n:A:B) RETURN sum(n.v)", 100);
    measure(prefix + "labels, a count", "MATCH (n:A:B) RETURN count(n)", 100);
    measure(prefix + "labels, small one last", "MATCH (n:A:`A~B`) RETURN sum(n.v)", 100);
    measure(prefix + "labels, by an index", "MATCH (n:A:B {id: 10005}) RETURN n.v", ONE_ROW);
    measure(prefix + "labels, WHERE", "MATCH (n:A:B) WHERE n.v = 3 RETURN n", 100);
    measure(prefix + "labels, reached", "MATCH (m:A)-[:R]->(n:A:B) RETURN sum(n.v)", 1);
    measure(prefix + "labels, reached by an index", "MATCH (m:A)-[:R]->(n:A:B {id: 10005}) RETURN sum(m.v)", 100);
    measure(prefix + "labels, start by an index", "MATCH (m:A {id: $id})-[:R]->(n:A:B) RETURN n.v", ONE_ROW);
    measure(prefix + "labels, in two clauses", "MATCH (n:A) MATCH (n:B) RETURN sum(n.v)", 100);
    measure(prefix + "labels, alternatives and one", "MATCH (n:A|B) MATCH (n:A) RETURN sum(n.v)", 10);
    measure(prefix + "labels, OPTIONAL MATCH", "MATCH (m:A) OPTIONAL MATCH (m)-[:R]->(n:A:B) RETURN sum(n.v)", 1);
    measure(prefix + "labels, from a row", "UNWIND range(10000, 10199) AS x MATCH (n:A:B {id: x}) RETURN sum(n.v)", 10);
    measure(prefix + "labels, SET", "MATCH (n:A:B) SET n.x = 1", 10);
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
