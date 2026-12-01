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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The keys of an index on a DURATION property are ordered by their components (months, days, seconds, nanoseconds), where durations
 * are ordered by average length ({@code PT24H} before {@code P1D}, {@code P31D} before {@code P1M}). A range predicate, an
 * {@code ORDER BY ... LIMIT} and a {@code min()}/{@code max()} read through that index therefore answered differently from the scan of
 * the same values: the property {@code du} below is indexed, {@code dp} holds the same values and is not.
 */
class DurationIndexMatchesScanTest extends TestHelper {
  private static final String[] VALUES = { "PT1H", "P1D", "P1M", "P30D", "P1DT-1H", "PT24H", "P31D", "PT25H", "PT-1H", "PT0S", "P1Y", "PT720H" };

  @BeforeEach
  void fixture() {
    database.command("sql", "CREATE DOCUMENT TYPE Span");
    database.command("sql", "CREATE PROPERTY Span.du DURATION");
    database.command("sql", "CREATE PROPERTY Span.dp DURATION");
    database.command("sql", "CREATE INDEX ON Span (du) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < VALUES.length; i++)
        database.command("sql", "INSERT INTO Span SET id = ?, du = ?, dp = ?", i, VALUES[i], VALUES[i]);
    });
  }

  @Test
  void rangePredicatesAnswerWhatTheScanAnswers() {
    for (final String bound : VALUES)
      for (final String operator : new String[] { "<", "<=", ">", ">=" })
        assertThat(ids("SELECT id FROM Span WHERE du " + operator + " '" + bound + "'"))
            .as("du %s '%s'", operator, bound)
            .isEqualTo(ids("SELECT id FROM Span WHERE dp " + operator + " '" + bound + "'"));
  }

  @Test
  void betweenAnswersWhatTheScanAnswers() {
    for (final String from : VALUES)
      for (final String to : VALUES)
        assertThat(ids("SELECT id FROM Span WHERE du BETWEEN '" + from + "' AND '" + to + "'"))
            .as("du BETWEEN '%s' AND '%s'", from, to)
            .isEqualTo(ids("SELECT id FROM Span WHERE dp BETWEEN '" + from + "' AND '" + to + "'"));
  }

  @Test
  void orderByWithALimitAnswersTheOrderOfTheScan() {
    for (final String direction : new String[] { "ASC", "DESC" })
      for (final int limit : new int[] { 3, 12 })
        assertThat(orderedIds("SELECT id FROM Span ORDER BY du " + direction + " LIMIT " + limit))
            .as("ORDER BY du %s LIMIT %d", direction, limit)
            .isEqualTo(orderedIds("SELECT id FROM Span ORDER BY dp " + direction + " LIMIT " + limit));
  }

  @Test
  void theEndsAreTheEndsOfTheScan() {
    assertThat(single("SELECT max(du) AS v FROM Span")).isEqualTo(single("SELECT max(dp) AS v FROM Span"));
    assertThat(single("SELECT min(du) AS v FROM Span")).isEqualTo(single("SELECT min(dp) AS v FROM Span"));
  }

  @Test
  void aWholeKeyLookupStillUsesTheIndex() {
    assertThat(plan("SELECT id FROM Span WHERE du = 'PT1H'")).contains("FETCH FROM INDEX");
    assertThat(ids("SELECT id FROM Span WHERE du = 'PT1H'")).isEqualTo(ids("SELECT id FROM Span WHERE dp = 'PT1H'"));
    assertThat(ids("SELECT id FROM Span WHERE du IN ['PT1H', 'P1M', 'P30D']")).isEqualTo(ids("SELECT id FROM Span WHERE dp IN ['PT1H', 'P1M', 'P30D']"));
  }

  private List<Integer> ids(final String sql) {
    final List<Integer> ids = orderedIds(sql);
    ids.sort(Integer::compare);
    return ids;
  }

  private List<Integer> orderedIds(final String sql) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet result = database.query("sql", sql)) {
      while (result.hasNext())
        ids.add(((Number) result.next().getProperty("id")).intValue());
    }
    return ids;
  }

  private Object single(final String sql) {
    try (final ResultSet result = database.query("sql", sql)) {
      return String.valueOf(result.next().<Object>getProperty("v"));
    }
  }

  private String plan(final String sql) {
    try (final ResultSet result = database.query("sql", "EXPLAIN " + sql)) {
      return result.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
