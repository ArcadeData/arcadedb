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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code WHERE k IN :list} over an index opens one cursor per value of the list, and {@code FetchFromIndexStep} took each pending
 * cursor from the head of an ArrayList, which shifted all the others. A list of m values cost m * m / 2 copies: 200,000 values took
 * 2 s, against 68 ms for a scan of the same rows.
 */
class InListIndexLookupTest extends TestHelper {
  private static final int ROWS = 1_000;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.k INTEGER");
      database.command("sql", "CREATE INDEX ON T (k) NOTUNIQUE");
      // k is indexed, u holds the same value and is not: the scan on u is the answer the index must give
      for (int i = 0; i < ROWS; i++)
        database.newDocument("T").set("i", i, "k", i % 500, "u", i % 500).save();
    });
  }

  // Regression: #14564
  @Test
  void aLongInListOverTheIndexAnswersAsTheScan() {
    final List<Integer> values = new ArrayList<>();
    // duplicates, keys no record holds, and the keys in reverse order
    for (int v = 20_000; v >= -100; v -= 3)
      values.add(v);
    for (int v = 0; v < 500; v += 7)
      values.add(v);

    final List<Integer> indexed = rows("SELECT i FROM T WHERE k IN :l ORDER BY i", values);
    final List<Integer> scanned = rows("SELECT i FROM T WHERE u IN :l ORDER BY i", values);
    assertThat(indexed.isEmpty()).isFalse();
    assertThat(indexed).isEqualTo(scanned);

    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT i FROM T WHERE k IN :l", Map.of("l", values))) {
      assertThat(rs.next().<String>getProperty("executionPlanAsString").contains("FETCH FROM INDEX")).isTrue();
    }
  }

  // Regression: #14564
  @Test
  void eachValueOfTheListIsReadOnce() {
    final List<Integer> values = new ArrayList<>();
    for (int v = 0; v < 500; v++)
      values.add(v);

    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM T WHERE k IN :l", Map.of("l", values))) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo((long) ROWS);
    }
  }

  // Regression: #14564
  @Test
  @Tag("slow")
  void aListOf600kValuesIsLinear() {
    final List<Integer> values = new ArrayList<>(600_000);
    for (int v = 0; v < 600_000; v++)
      values.add(v);
    // warm up the planner and the index pages on a short list
    rows("SELECT i FROM T WHERE k IN :l", values.subList(0, 1_000));

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    final List<Integer> found = rows("SELECT i FROM T WHERE k IN :l", values);
    stopwatch.assertStayedUnder(10_000,
        "600,000 index cursors taken from the head of the pending list in O(1) each, not by shifting the rest"
            + " (15 s before, 0.7 s after, on a server; a CI runner took 6 s after)");
    assertThat(found).hasSize(ROWS);
  }

  private List<Integer> rows(final String query, final List<Integer> values) {
    final List<Integer> result = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query, Map.of("l", values))) {
      while (rs.hasNext())
        result.add(rs.next().<Integer>getProperty("i"));
    }
    return result;
  }
}
