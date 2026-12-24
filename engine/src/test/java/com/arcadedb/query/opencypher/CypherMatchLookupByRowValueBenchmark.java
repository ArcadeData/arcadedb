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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.logging.Level;

/**
 * The cost of a {@code MATCH} after another clause with a part of its pattern that holds no node of the input rows (#15778), to
 * compare the legacy steps that run it today with the optimizer that will: {@value #VERTICES} vertices of {@code T} with a unique
 * index on {@code id}, as many of {@code C} (composite index) and of {@code A} ({@value #DEGREE} relationships {@code R} each),
 * {@value #SMALL} of {@code U} (no index) and of {@code Q} (index, for a label disjunction). Each shape runs with one input row,
 * {@value #VERTICES} times through the plan cache (fewer where each execution scans), and with {@value #ROWS} input rows once. The last
 * shapes are the control, the same lookup by parameter in a single {@code MATCH}. Reports the median, the fastest and the slowest of
 * {@value #REPEATS} runs, and asserts nothing about time. Logged at SEVERE, the level the engine's test logging lets through.
 * <p>
 * Run it with {@code mvn -o test -pl engine -am -Dtest=CypherMatchLookupByRowValueBenchmark -Dgroups=benchmark -DexcludedGroups=
 * -Dsurefire.failIfNoSpecifiedTests=false}: the poms exclude the {@code benchmark} tag unless the property is cleared.
 */
@Tag("benchmark")
class CypherMatchLookupByRowValueBenchmark extends TestHelper {
  private static final int VERTICES       = 20_000;
  private static final int SMALL          = 1_000;
  private static final int ROWS           = 10_000;
  private static final int DEGREE         = 10;
  private static final int SCANS_PER_RUN  = 1_000;
  private static final int CSV_PER_RUN    = 2_000;
  private static final int WARMUP         = 5;
  private static final int REPEATS        = 15;

  private static final IntFunction<Map<String, Object>> NO_PARAMETERS = i -> Map.of();

  private final String[] rids = new String[VERTICES];

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE U");
    database.command("sql", "CREATE PROPERTY U.id INTEGER");
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.id INTEGER");
    database.command("sql", "CREATE INDEX ON Q (id) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE PROPERTY C.k1 INTEGER");
    database.command("sql", "CREATE PROPERTY C.k2 INTEGER");
    database.command("sql", "CREATE INDEX ON C (k1, k2) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE PROPERTY A.id INTEGER");
    database.command("sql", "CREATE INDEX ON A (id) UNIQUE");
    database.command("sql", "CREATE EDGE TYPE R");
    final MutableVertex[] as = new MutableVertex[VERTICES];
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++) {
        rids[i] = database.newVertex("T").set("id", i).save().getIdentity().toString();
        database.newVertex("C").set("k1", i % 200).set("k2", i / 200).save();
        as[i] = database.newVertex("A").set("id", i).save();
      }
      for (int i = 0; i < SMALL; i++) {
        database.newVertex("U").set("id", i).save();
        database.newVertex("Q").set("id", i * 2).save();
      }
    });
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        for (int k = 1; k <= DEGREE; k++)
          as[i].newEdge("R", as[(int) ((i * 7L + k * 7919L) % VERTICES)]).save();
    });
  }

  @Test
  void matchLookupByRowValue() throws IOException {
    final String oneLine = csv("one.csv", 1);
    final String tenThousandLines = csv("ten-thousand.csv", ROWS);
    final List<String> manyRids = new ArrayList<>(ROWS);
    final List<Integer> manyIds = new ArrayList<>(ROWS);
    for (int i = 0; i < ROWS; i++) {
      manyRids.add(rids[i]);
      manyIds.add(i);
    }

    // one input row, through the plan cache
    measure("1 row: inline map", "UNWIND [$k] AS k MATCH (n:T {id: k}) RETURN n.id", VERTICES, NO_PARAMETERS);
    measure("1 row: WHERE equality", "UNWIND [$k] AS k MATCH (n:T) WHERE n.id = k RETURN n.id", VERTICES, NO_PARAMETERS);
    measure("1 row: composite key", "UNWIND [$k] AS k MATCH (n:C {k1: k % 200, k2: k / 200}) RETURN n.k1", VERTICES, NO_PARAMETERS);
    measure("1 row: IN list of 10", "UNWIND [$k] AS k MATCH (n:T) WHERE n.id IN range(k, k + 9) RETURN n.id", VERTICES, NO_PARAMETERS);
    measure("1 row: range", "UNWIND [$k] AS k MATCH (n:T) WHERE n.id >= k AND n.id < k + 10 RETURN n.id", VERTICES, NO_PARAMETERS);
    measure("1 row: no index", "UNWIND [$k] AS k MATCH (n:U {id: k}) RETURN n.id", SCANS_PER_RUN, NO_PARAMETERS);
    measure("1 row: no key", "WITH $k AS x MATCH (n:U) RETURN n.id", SCANS_PER_RUN, NO_PARAMETERS);
    measure("1 row: LOAD CSV", "LOAD CSV WITH HEADERS FROM '" + oneLine + "' AS row MATCH (n:T {id: toInteger(row.id)}) RETURN n.id",
        CSV_PER_RUN, NO_PARAMETERS);
    measure("1 row: record id", "UNWIND [$rid] AS r MATCH (n) WHERE id(n) = r RETURN n.id", VERTICES, i -> Map.of("rid", rids[i]));
    measure("1 row: label disjunction", "UNWIND [$k] AS k MATCH (n:T|Q {id: k}) RETURN n.id", VERTICES, NO_PARAMETERS);
    measure("1 row: free hop", "UNWIND [$k] AS k MATCH (a:A {id: k})-[:R]->(b) RETURN b.id", VERTICES, NO_PARAMETERS);

    // many input rows, once
    measure("10k rows: inline map", "UNWIND range(0, 9999) AS k MATCH (n:T {id: k}) RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: WHERE equality", "UNWIND range(0, 9999) AS k MATCH (n:T) WHERE n.id = k RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: composite key", "UNWIND range(0, 9999) AS k MATCH (n:C {k1: k % 200, k2: k / 200}) RETURN n.k1", 1, NO_PARAMETERS);
    measure("10k rows: IN list of 10", "UNWIND range(0, 9999) AS k MATCH (n:T) WHERE n.id IN range(k, k + 9) RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: range", "UNWIND range(0, 9999) AS k MATCH (n:T) WHERE n.id >= k AND n.id < k + 10 RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: no index", "UNWIND range(0, 9999) AS k MATCH (n:U {id: k}) RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: no key", "UNWIND range(0, 9999) AS x MATCH (n:U) RETURN count(n)", 1, NO_PARAMETERS);
    measure("10k rows: LOAD CSV",
        "LOAD CSV WITH HEADERS FROM '" + tenThousandLines + "' AS row MATCH (n:T {id: toInteger(row.id)}) RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: record id", "UNWIND $rids AS r MATCH (n) WHERE id(n) = r RETURN n.id", 1, i -> Map.of("rids", manyRids));
    measure("10k rows: label disjunction", "UNWIND range(0, 9999) AS k MATCH (n:T|Q {id: k}) RETURN n.id", 1, NO_PARAMETERS);
    measure("10k rows: free hop", "UNWIND range(0, 9999) AS k MATCH (a:A {id: k})-[:R]->(b) RETURN b.id", 1, NO_PARAMETERS);

    // a LIMIT after the MATCH
    measure("LIMIT 10: inline map", "UNWIND range(0, 9999) AS k MATCH (n:T {id: k}) RETURN n.id LIMIT 10", 1, NO_PARAMETERS);
    measure("LIMIT 10: no index", "UNWIND range(0, 9999) AS k MATCH (n:U {id: k}) RETURN n.id LIMIT 10", 1, NO_PARAMETERS);
    measure("LIMIT 10: no key", "UNWIND range(0, 9999) AS x MATCH (n:U) RETURN n.id LIMIT 10", 1, NO_PARAMETERS);

    // control: the same lookup by parameter, in a single MATCH
    measure("control: 1 row by parameter", "MATCH (n:T {id: $k}) RETURN n.id", VERTICES, NO_PARAMETERS);
    measure("control: 10k rows by parameter", "MATCH (n:T) WHERE n.id IN $ids RETURN n.id", 1, i -> Map.of("ids", manyIds));
  }

  /** Runs the query {@code executions} times per measured run, the i-th one with the parameters given for i plus {@code k = i}. */
  private void measure(final String name, final String query, final int executions,
      final IntFunction<Map<String, Object>> parameters) {
    for (int i = 0; i < WARMUP; i++)
      run(query, executions, parameters);
    final long[] times = new long[REPEATS];
    long rows = 0;
    for (int i = 0; i < REPEATS; i++) {
      final long begin = System.nanoTime();
      rows = run(query, executions, parameters);
      times[i] = System.nanoTime() - begin;
    }
    Arrays.sort(times);
    LogManager.instance().log(this, Level.SEVERE, "BENCH %-32s median %10.3f ms, min %10.3f, max %10.3f, x%d, %d rows", name,
        times[REPEATS / 2] / 1e6, times[0] / 1e6, times[REPEATS - 1] / 1e6, executions, rows);
  }

  private long run(final String query, final int executions, final IntFunction<Map<String, Object>> parameters) {
    long rows = 0;
    for (int i = 0; i < executions; i++) {
      final Map<String, Object> params = new HashMap<>(parameters.apply(i));
      params.put("k", i);
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
    }
    return rows;
  }

  /** Writes a CSV file of {@code lines} ids, from 0, and returns its URL. */
  private String csv(final String name, final int lines) throws IOException {
    final Path directory = Path.of("./target/test-data/" + getClass().getSimpleName());
    Files.createDirectories(directory);
    final StringBuilder content = new StringBuilder("id\n");
    for (int i = 0; i < lines; i++)
      content.append(i).append('\n');
    final Path file = directory.resolve(name);
    Files.writeString(file, content.toString());
    return file.toAbsolutePath().toUri().toString();
  }
}
