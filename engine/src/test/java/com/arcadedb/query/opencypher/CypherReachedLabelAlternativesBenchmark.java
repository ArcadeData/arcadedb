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
 * The cost of patterns with label alternatives on a node reached by expansion (#15731), to compare the plans that run them:
 * {@value #VERTICES} vertices over three types, {@value #DEGREE} relationships each. The patterns to {@code B|C} are the ones that
 * move; the same shapes to {@code B} alone are the control. Reports the median, the fastest and the slowest of {@value #REPEATS}
 * runs, and asserts nothing about time. Logged at SEVERE, the level the engine's test logging lets through.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherReachedLabelAlternativesBenchmark -Dgroups=benchmark
 * -DexcludedGroups= -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is
 * cleared.
 */
@Tag("benchmark")
class CypherReachedLabelAlternativesBenchmark extends TestHelper {
  private static final int      VERTICES = 60_000;
  private static final int      DEGREE   = 5;
  private static final int      WARMUP   = 10;
  private static final int      REPEATS  = 15;
  private static final String[] TYPES    = { "A", "B", "C" };
  // A statement of a few microseconds is repeated inside one measure, or the clock is what is measured
  private static final int      SEEKS    = 2_000;

  @Override
  protected void beginTest() {
    for (final String type : TYPES) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".uuid INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (uuid) UNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    final MutableVertex[] vertices = new MutableVertex[VERTICES];
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        vertices[i] = database.newVertex(TYPES[i % TYPES.length]).set("id", i, "uuid", i).save();
    });
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        for (int k = 1; k <= DEGREE; k++)
          vertices[i].newEdge("R", vertices[(int) ((i * 7L + k * 7919L) % VERTICES)]).set("w", k).save();
    });
  }

  @Test
  void labelAlternativesOnAReachedNode() {
    measure("one hop to B|C", "MATCH (a:A)-[:R]->(b:B|C) RETURN b.id", 1);
    measure("one hop to B|C, counted", "MATCH (a:A)-[:R]->(:B|C) RETURN count(*) AS c", 1);
    measure("two hops to B|C", "MATCH (a:A)-[:R]->(b:B|C)-[:R]->(c:B|C) RETURN c.id", 1);
    measure("variable length from a seek", "MATCH (a:A {uuid: $u})-[:R*1..3]->(b:B|C) RETURN b.id", SEEKS / 10);
    measure("distinct ends", "MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN count(DISTINCT b) AS c", 1);
    measure("control: one hop to B", "MATCH (a:A)-[:R]->(b:B) RETURN b.id", 1);
    measure("control: one hop, counted", "MATCH (a:A)-[:R]->(:B) RETURN count(*) AS c", 1);
    measure("control: two hops to B", "MATCH (a:A)-[:R]->(b:B)-[:R]->(c:B) RETURN c.id", 1);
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
    LogManager.instance().log(this, Level.SEVERE, "BENCH %-28s median %10.3f ms, min %10.3f, max %10.3f, x%d, %d rows", name,
        times[REPEATS / 2] / 1e6, times[0] / 1e6, times[REPEATS - 1] / 1e6, executions, rows);
  }

  private long run(final String query, final int executions) {
    long rows = 0;
    for (int i = 0; i < executions; i++)
      // a multiple of three is the uuid of an A, which the variable-length shape starts from
      try (final ResultSet rs = database.query("opencypher", query, Map.of("u", i * 3 % VERTICES))) {
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
    return rows;
  }
}
