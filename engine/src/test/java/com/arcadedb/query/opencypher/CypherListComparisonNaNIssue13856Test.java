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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13856: comparing two lists with {@code <}, {@code <=}, {@code >} or {@code >=} read "not less" at the first pair of elements that
 * differ as "greater", so a pair that cannot be ordered at all (NaN) made {@code [1] > [NaN]} true. Neo4j answers null for every ordering of
 * lists that meet NaN where they differ, and the answer of the first pair that can be ordered when an earlier one decides.
 */
class CypherListComparisonNaNIssue13856Test extends TestHelper {
  private static final String NAN = "(0.0/0.0)";

  @Test
  void aListMeetingNaNHasNoOrderAtThatPosition() {
    for (final String operator : new String[] { "<", "<=", ">", ">=" }) {
      assertThat(scalar("RETURN [1] " + operator + " [" + NAN + "] AS v")).as("[1] " + operator + " [NaN]").isNull();
      assertThat(scalar("RETURN [" + NAN + "] " + operator + " [1] AS v")).as("[NaN] " + operator + " [1]").isNull();
      assertThat(scalar("RETURN [" + NAN + "] " + operator + " [" + NAN + "] AS v")).as("[NaN] " + operator + " [NaN]").isNull();
      assertThat(scalar("RETURN [1, 2] " + operator + " [1, " + NAN + "] AS v")).as("[1, 2] " + operator + " [1, NaN]").isNull();
      assertThat(scalar("RETURN [[1]] " + operator + " [[" + NAN + "]] AS v")).as("[[1]] " + operator + " [[NaN]]").isNull();
    }
  }

  @Test
  void anEarlierPairThatDecidesStillDecides() {
    assertThat(scalar("RETURN [2, 2] > [1, " + NAN + "] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [2, 2] < [1, " + NAN + "] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [0, " + NAN + "] < [1, 2] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [0, " + NAN + "] >= [1, 2] AS v")).isEqualTo(false);
  }

  @Test
  void equalityOfListsHoldingNaNIsUnchanged() {
    assertThat(scalar("RETURN [" + NAN + "] = [" + NAN + "] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [" + NAN + "] <> [" + NAN + "] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1] = [" + NAN + "] AS v")).isEqualTo(false);
  }

  @Test
  void orderedListsAreStillOrdered() {
    assertThat(scalar("RETURN [1, 2, 3] < [1, 2, 4] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1, 2, 3] > [1, 2, 4] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [1, 3] > [1, 2, 3] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1, 3] >= [1, 2, 3] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1, 3] <= [1, 2, 3] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN ['b'] > ['a'] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [true] > [false] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [[2]] > [[1]] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1.5] > [1] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1] >= [1.0] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1] > [1.0] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [1, 2] > [1] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [] <= [] AS v")).isEqualTo(true);
  }

  @Test
  void aFilterOnAListOrderingThatIsNullKeepsNothing() {
    try (final ResultSet resultSet = database.query("opencypher", "UNWIND [[1], [2]] AS l WITH l WHERE l > [" + NAN + "] RETURN count(*) AS v")) {
      assertThat(resultSet.next().<Long>getProperty("v")).isEqualTo(0L);
    }
  }

  /**
   * Each nesting level used to ask =, < and then > of the nested pair, each recursing on its own, so the work grew as 3^depth: depth 30
   * did not finish. The timeout is a hang detector, not a latency bound.
   */
  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void deeplyNestedListsAreOrderedInLinearTime() {
    final int depth = 30;
    assertThat(scalar("RETURN " + nested("2", depth) + " > " + nested("1", depth) + " AS v")).isEqualTo(true);
    assertThat(scalar("RETURN " + nested("2", depth) + " < " + nested("1", depth) + " AS v")).isEqualTo(false);
    assertThat(scalar("RETURN " + nested("1", depth) + " >= " + nested("1", depth) + " AS v")).isEqualTo(true);
    assertThat(scalar("RETURN " + nested("2", depth) + " > " + nested(NAN, depth) + " AS v")).isNull();
  }

  /**
   * The list elements are compared through comparators shared by every query, whose temporal memos key a java.util.Date by its
   * millis: a java.sql.Timestamp moved below the millisecond between two queries was answered from the memo with its old value.
   */
  @Test
  void aTimestampMovedBelowTheMillisecondIsComparedAgain() {
    final Timestamp timestamp = new Timestamp(0L);
    timestamp.setNanos(100_000);
    final String query = "RETURN $xs = [datetime('1970-01-01T00:00:00.000100Z')] AS v";
    assertThat(scalar(query, Map.of("xs", List.of(timestamp)))).isEqualTo(true);
    timestamp.setNanos(200_000);
    assertThat(scalar(query, Map.of("xs", List.of(timestamp)))).isEqualTo(false);
  }

  private static String nested(final String value, final int depth) {
    return "[".repeat(depth) + value + "]".repeat(depth);
  }

  private Object scalar(final String query, final Map<String, Object> parameters) {
    try (final ResultSet resultSet = database.query("opencypher", query, parameters)) {
      return resultSet.next().getProperty("v");
    }
  }

  private Object scalar(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      final Result row = resultSet.next();
      return row.getProperty("v");
    }
  }
}
