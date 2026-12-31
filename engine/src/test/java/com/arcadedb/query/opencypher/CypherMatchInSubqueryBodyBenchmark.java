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
 * The cost of a {@code MATCH} in the body of a {@code CALL { }}, {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }} (#15593),
 * to compare the steps that run it with the optimizer: {@value #VERTICES} vertices of {@code A}, {@value #DEGREE} relationships
 * {@code R} each, and as many of {@code T}, one for each {@code A} by {@code id} (indexed) and by {@code code} (not indexed). Each
 * shape runs for one outer row, {@value #ONE_ROW_EXECUTIONS} times, where planning the body weighs most, and for many outer rows.
 * Reports the median, the fastest and the slowest of {@value #REPEATS} runs, and asserts nothing about time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchInSubqueryBodyBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchInSubqueryBodyBenchmark extends TestHelper {
  private static final int VERTICES           = 10_000;
  private static final int DEGREE             = 10;
  private static final int ONE_ROW_EXECUTIONS = 1_000;
  private static final int WARMUP             = 8;
  private static final int REPEATS            = 15;

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "T" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    final MutableVertex[] vertices = new MutableVertex[VERTICES];
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++) {
        vertices[i] = database.newVertex("A").set("id", i).set("code", i).set("v", i % 100).save();
        database.newVertex("T").set("id", i).set("code", i).set("v", i % 100).save();
      }
    });
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        for (int k = 1; k <= DEGREE; k++)
          vertices[i].newEdge("R", vertices[(int) ((i * 7L + k * 7919L) % VERTICES)]).save();
    });
  }

  @Test
  void matchInASubqueryBody() {
    shape("CALL expand", "CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN x");
    shape("CALL two hops", "CALL (a) { MATCH (a)-[:R]->(b)-[:R]->(c) WHERE c.v = 7 RETURN c.id AS x } RETURN x");
    shape("CALL indexed lookup", "CALL (a) { MATCH (t:T {id: a.id}) RETURN t.v AS x } RETURN x");
    shape("CALL unindexed lookup", "CALL (a) { MATCH (t:T {code: a.code}) RETURN t.v AS x } RETURN x");
    shape("CALL constant key", "CALL (a) { MATCH (t:T {v: 7}) RETURN max(t.id + a.id) AS x } RETURN x");
    shape("CALL distinct walk", "CALL (a) { MATCH (a)-[:R*1..2]->(b) RETURN DISTINCT b } RETURN count(b) AS x");
    shape("CALL list of keys", "CALL (a) { MATCH (t:T) WHERE t.id IN [a.id, a.id + 1] RETURN t.v AS x } RETURN x");
    shape("EXISTS expand", "WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.v = 7 } RETURN a.id AS x");
    shape("EXISTS indexed lookup", "WHERE EXISTS { MATCH (t:T {id: a.id}) WHERE t.v < 50 } RETURN a.id AS x");
    shape("EXISTS unindexed lookup", "WHERE EXISTS { MATCH (t:T {code: a.code}) WHERE t.v < 50 } RETURN a.id AS x");
    shape("EXISTS uncorrelated", "WHERE EXISTS { MATCH (t:T) WHERE t.v = 3 } RETURN a.id AS x");
    shape("COUNT expand and filter", "RETURN COUNT { MATCH (a)-[:R]->(b) WHERE b.v < 50 } AS x");
    shape("COLLECT expand", "RETURN COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS x");
    shape("COLLECT indexed lookup", "RETURN COLLECT { MATCH (t:T {id: a.id}) RETURN t.v } AS x");
  }

  private void shape(final String name, final String tail) {
    // A lookup with no index reads the whole label: a tenth of the executions tells as much
    measure(name + ", 1 row", "MATCH (a:A {id: $id}) " + tail, name.contains("unindexed") || name.contains("constant") ? ONE_ROW_EXECUTIONS / 10 : ONE_ROW_EXECUTIONS);
    measure(name + ", many rows", "MATCH (a:A) " + tail, 1);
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
