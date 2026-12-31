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
 * The cost of a {@code MATCH} in the body of a subquery in a statement that writes (#15593), to compare the steps
 * that run it with the optimizer: {@value #VERTICES} vertices of {@code A}, {@value #DEGREE} relationships
 * {@code R} each, and as many of {@code T}, one for each {@code A} by {@code id} (indexed) and by {@code code} (not indexed). Each
 * shape runs for one outer row, {@value #ONE_ROW_EXECUTIONS} times, where planning the body weighs most, and for many outer rows,
 * in a transaction that is rolled back.
 * Reports the median, the fastest and the slowest of {@value #REPEATS} runs, and asserts nothing about time.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchInWritingBodyBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchInWritingBodyBenchmark extends TestHelper {
  private static final int VERTICES           = 10_000;
  private static final int DEGREE             = 10;
  private static final int ONE_ROW_EXECUTIONS = 1_000;
  private static final int WARMUP             = 6;
  private static final int REPEATS            = 11;

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "T" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE VERTEX TYPE W");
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

  /** Bodies that only read, in a statement that writes. */
  @Test
  void bodiesThatRead() {
    shape("CALL expand, SET", "CALL (a) { MATCH (a)-[:R]->(b) RETURN count(b) AS x } SET a.w = x");
    shape("CALL indexed lookup, SET", "CALL (a) { MATCH (t:T {id: a.id}) RETURN t.v AS x } SET a.w = x");
    shape("CALL unindexed lookup, SET", "CALL (a) { MATCH (t:T {code: a.code}) RETURN t.v AS x } SET a.w = x");
    shape("EXISTS expand, SET", "WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.v = 7 } SET a.w = 1");
    shape("COUNT expand and filter, SET", "SET a.w = COUNT { MATCH (a)-[:R]->(b) WHERE b.v < 50 }");
    shape("COLLECT expand, CREATE", "CREATE (:W {l: COLLECT { MATCH (a)-[:R]->(b) RETURN b.id }})");
  }

  /** Bodies that write themselves. */
  @Test
  void bodiesThatWrite() {
    shape("CALL indexed lookup and SET", "CALL (a) { MATCH (t:T {id: a.id}) SET t.w = a.v }");
    shape("CALL unindexed lookup and SET", "CALL (a) { MATCH (t:T {code: a.code}) SET t.w = a.v }");
    shape("CALL expand and SET", "CALL (a) { MATCH (a)-[:R]->(b) WHERE b.v = 7 SET b.w = a.v }");
    shape("CALL two hops and SET", "CALL (a) { MATCH (a)-[:R]->(b)-[:R]->(c) WHERE c.v = 7 SET c.w = a.v }");
    shape("CALL lookup and CREATE", "CALL (a) { MATCH (t:T {id: a.id}) CREATE (:W {v: t.v}) }");
    shape("CALL lookup and MERGE", "CALL (a) { MATCH (t:T {id: a.id}) MERGE (w:T {id: t.id + 1}) ON MATCH SET w.w = 1 }");
  }

  /** An unindexed lookup reads the whole label for each outer row, so it runs for fewer. */
  private void shape(final String name, final String tail) {
    final boolean unindexed = name.contains("unindexed");
    measure(name + ", 1 row", "MATCH (a:A {id: $id}) " + tail, unindexed ? ONE_ROW_EXECUTIONS / 10 : ONE_ROW_EXECUTIONS);
    measure(name + ", many rows", "MATCH (a:A) " + (unindexed ? "WHERE a.id < 100 " : "") + tail, 1);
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
