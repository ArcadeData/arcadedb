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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Random;
import java.util.logging.Level;

/**
 * Times the last shapes of a {@code MATCH} the optimizer refused, to compare a build before a change with one after it (#15593). It
 * asserts nothing on time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchLastRoutesBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchLastRoutesBenchmark extends TestHelper {
  private static final int NODES   = 5_000;
  private static final int WARMUP  = 15;
  private static final int REPEATS = 15;
  private static final int ONE_ROW = 1_000;

  @TempDir
  Path   directory;
  private String csv;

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
  void lastRoutes() throws IOException {
    final StringBuilder lines = new StringBuilder("id\n");
    for (int i = 0; i < ONE_ROW; i++)
      lines.append(i).append('\n');
    csv = Files.writeString(directory.resolve("ids.csv"), lines).toUri().toString();
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS, true);
    measure("filter, left end", "MATCH (a:A {id: $id})-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c) RETURN c.id", ONE_ROW);
    measure("filter, right end", "MATCH (a:A)-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c:A {id: $id}) RETURN a.id", 5);
    measure("filter, no end", "MATCH (a:A)-[r:R]->(b)-[s:R {w: r.w}]->(c) RETURN count(*)", 1);
    measure("filter, no end, long", "MATCH (a:A)-[r:R]->(b)-[s:R]->(c)-[t:R WHERE t.w = r.w]->(d) RETURN count(*)", 1);
    measure("filter of a walk, left end", "MATCH (a:A {id: $id})-[:R]->(b)-[s:R*1..3 WHERE s.w > a.w0]->(c) RETURN c.id", 100);
    measure("filter of a walk, right end", "MATCH (a:A)-[s:R*1..3 WHERE s.w > b.w0]->(b:A {id: $id}) RETURN a.id", 5);
    measure("filter of a walk, both ends",
        "MATCH (a:A {id: 5}), (b:A {id: $id}) MATCH (a)-[s:R*1..4 WHERE s.w > b.w0]->(b) RETURN count(*)", 100);
    measure("filter in an OPTIONAL MATCH",
        "MATCH (a:A) WHERE a.x = 3 OPTIONAL MATCH (a)-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c) RETURN count(c)", 1);
    measure("filter in an EXISTS",
        "MATCH (a:A) WHERE a.x = 3 AND EXISTS { MATCH (a)-[r:R]->()-[s:R WHERE s.w > r.w]->() } RETURN count(a)", 1);
    measure("parts, a filter", "MATCH (a:A {id: $id})-[r:R {w: 1}]->(b), (c:B {id: 3})<-[s:T]-(d) RETURN b.id, d.id", ONE_ROW);
    measure("parts, a filter reads one",
        "MATCH (a:A {id: $id})-[r:R]->(b), (c:B {id: 3})<-[s:T]-(d)-[t:R WHERE t.w < a.w0]->(e) RETURN e.id", 100);
    measure("parts, multi-hop", "MATCH (a:A {id: $id})-[:R]->(b), (c:B {id: 3})<-[:T]-(d) MATCH (b)-[:R]->(e) RETURN e.id, d.id", ONE_ROW);
    measure("parts, multi-hop, labels", "MATCH (a:A)-[:S]->(b), (c:B {id: $id})<-[:T]-(d)-[:R]->(e) RETURN count(*)", 100);
    measure("parts, one gives a key",
        "MATCH (a:A {id: $id})-[:R]->(b), (c:B {id: b.x})<-[s:T WHERE s.y IS NULL]-(d) RETURN d.id", 100);
    measure("parts, no filter, a key", "MATCH (a:A {id: $id})-[:R]->(b), (c:B {id: b.x})<-[:T]-(d) RETURN d.id", 100);
    measure("parts, counted", "MATCH (a:A {id: $id})-[r:R]->(b)-[s:R WHERE s.w < 20]->(d), (c:B {id: 3}) RETURN count(*)", ONE_ROW);
    measure("parts, counted, no filter", "MATCH (a:A {id: $id})-[:R]->(b), (c:B {id: 3}) WHERE b.x >= 0 RETURN count(*)", ONE_ROW);
    measure("parts, counted, large", "MATCH (a:A)-[r:R]->(b)-[s:R]->(d), (c:B) WHERE d.x > 2 RETURN count(*)", 1);
    measure("joins on a path", "MATCH p = (a:A {id: $id})-[:R*1..3]->(b), (d:B {id: length(p)}) RETURN d.id", 100);
    measure("joins on a path, range", "MATCH p = (a:A {id: $id})-[:R*1..2]->(b), (d:B) WHERE d.id < length(p) RETURN d.id", 5);
    measure("a name bound later",
        "MATCH (a:A {id: $id}) WHERE EXISTS { MATCH (b:B {id: 11}) WHERE b.x > 0 } MATCH (a)-[:R]->(b) RETURN b.id", ONE_ROW);
    measure("a group name twice", "MATCH (a:A {id: $id})((m)-[r:R]->(n)){1,2}(b) MATCH (b)((m)-[r:R]->(n)){1,1}(c) RETURN c.id", 100);
    measure("a group name twice, size",
        "MATCH (a:A {id: $id})((m)-[r:R]->(n)){1,2}(b) WHERE size(r) = 2 MATCH (b)((m)-[r:R]->(n)){1,1}(c) RETURN size(r)", 100);
    measure("a list of relationships", "MATCH (a:A {id: $id})-[r:R*1..3]->(b) WITH a, r MATCH (a)-[r*]->(c) RETURN c.id", 100);
    measure("a list, the far end", "MATCH (a:A {id: $id})-[r:R*1..2]->(b) WITH b, r MATCH (c:A)-[r*]->(b) RETURN c.id", 1);
    measure("a CSV line",
        "LOAD CSV WITH HEADERS FROM $csv AS row MATCH (a:A {id: toInteger(row.id)})-[r:R WHERE r.w <> linenumber()]->(b) RETURN b.id", 1);
    measure("a CSV line, a label",
        "LOAD CSV WITH HEADERS FROM $csv AS row WITH row LIMIT 20 MATCH (a:B) WHERE a.x = linenumber() RETURN a.id", 1);
    measure("in a body",
        "MATCH (a:A) WHERE a.x = 3 CALL (a) { MATCH (a)-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c) RETURN count(c) AS n } RETURN sum(n)", 1);
    measure("before a write", "MATCH (a:A {id: $id})-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c) SET c.y = 1", 100);
    measure("none of these", "MATCH (a:A {id: $id})-[r:R]->(b)-[s:R]->(c) WHERE s.w > r.w RETURN c.id", ONE_ROW);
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
        try (final ResultSet rs = database.command("opencypher", query, Map.of("id", i, "csv", csv))) {
          for (; rs.hasNext(); rs.next())
            ++rows;
        }
    } finally {
      database.rollback();
    }
    return rows;
  }
}
