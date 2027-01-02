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
 * Times quantified groups, {@code (a)((m)-[r:R]->(n)){1,3}(b)}, to compare a build before a change with one after it (#15593). It asserts
 * nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherQuantifiedPathBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherQuantifiedPathBenchmark extends TestHelper {
  private static final int NODES   = 5_000;
  private static final int WARMUP  = 5;
  private static final int REPEATS = 9;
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
    });
  }

  @Test
  void groups() {
    measure("left end by an index", "MATCH (a:A {id: $id})((m)-[r:R]->(n)){1,3}(b) RETURN b.id, size(r)", ONE_ROW);
    measure("left end, a condition", "MATCH (a:A {id: $id})((m)-[r:R]->(n) WHERE r.w > 4){1,3}(b:A) RETURN b.id", ONE_ROW);
    measure("left end, two conditions", "MATCH (a:A {id: $id})((m)-[r:R]->(n) WHERE r.w > 1 AND n.id > m.id){1,4}(b) RETURN b.id", ONE_ROW);
    measure("left end, two hops", "MATCH (a:A {id: $id})((m)-[r:R]->(n)-[s:R]->(o)){1,2}(b) RETURN b.id, size(s)", ONE_ROW);
    measure("both ends by an index", "MATCH (a:A {id: $id})((m)-[r:R]->(n)){1,3}(b:A {id: 5}) RETURN size(r)", ONE_ROW);
    measure("right end by an index", "MATCH (a:A)((m)-[r:R]->(n)){1,3}(b:A {id: $id}) RETURN a.id, size(r)", 1);
    measure("right end, a condition", "MATCH (a:A)((m)-[r:R]->(n) WHERE r.w > 4){1,3}(b:A {id: $id}) RETURN a.id", 1);
    measure("right end, the path", "MATCH p = (a:A)((m)-[r:R]->(n)){1,3}(b:A {id: $id}) RETURN length(p)", 1);
    measure("right end, of a row", "MATCH (b:A {id: $id}) MATCH (a:A)((m)-[r:R]->(n)){1,2}(b) RETURN a.id", 1);
    measure("right end, reads the left", "MATCH (a:A)((m)-[r:R {w: a.w0}]->(n)){1,3}(b:A {id: $id}) RETURN a.id", 1);
    measure("reads the left, no bound", "MATCH (a:A)((m)-[r:R {w: a.w0}]->(n))+(b:A {id: $id}) RETURN a.id", 1);
    measure("reads the left, many", "MATCH (a:A)((m)-[r:R {w: a.w0}]->(n)){1,10}(b:A {id: $id}) RETURN a.id", 1);
    measure("then a hop, by an index", "MATCH (a:A)((m)-[r:R]->(n)){1,2}(b)-[:T]->(c:B {id: $id}) RETURN a.id", 1);
    measure("after a hop, by an index", "MATCH (c:B {id: $id})<-[:T]-(a)((m)-[r:R]->(n)){1,3}(b) RETURN b.id", 100);
    measure("ACYCLIC, right end", "MATCH p = ACYCLIC (a:A)((m)-[r:R]->(n) WHERE r.w > 1){1,3}(b:A {id: $id}) RETURN length(p)", 1);
    measure("every start", "MATCH (a:A)((m)-[r:R]->(n) WHERE r.w > 4){1,3}(b:A) RETURN count(*)", 1);
    measure("every start, the lists", "MATCH (a:A)((m)-[r:R]->(n)){1,2}(b:A) RETURN sum(size(r) + size(n))", 1);
    measure("a predicate on the far end", "MATCH (a:A)((m)-[r:R]->(n)){1,2}(b:A) WHERE b.x = 7 RETURN count(*)", 1);
    measure("a self-join of a node", "MATCH (a:A)((m)-[r:R]->(n)){1,3}(a) RETURN count(*)", 1);
    measure("LIMIT 10", "MATCH (a:A)((m)-[r:R]->(n)){1,3}(b:A) RETURN b.id LIMIT 10", ONE_ROW);
    measure("from a list", "UNWIND range(1, 1000) AS k MATCH (a:A {id: k})((m)-[r:R]->(n)){1,3}(b) RETURN count(b)", 1);
    measure("OPTIONAL MATCH", "MATCH (a:A) WHERE a.x = 3 OPTIONAL MATCH (a)((m)-[r:R]->(n) WHERE r.w > 4){1,3}(b) RETURN count(b)", 1);
    measure("in a body", "MATCH (a:A) WHERE a.x = 3 CALL (a) { MATCH (a)((m)-[r:R]->(n)){1,3}(b) RETURN count(b) AS c } RETURN sum(c)", 1);
    measure("no group", "MATCH (a:A {id: $id})-[r:R*1..3]->(b) RETURN b.id, size(r)", ONE_ROW);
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
