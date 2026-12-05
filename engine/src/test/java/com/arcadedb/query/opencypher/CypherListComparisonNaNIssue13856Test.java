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

  private Object scalar(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      final Result row = resultSet.next();
      return row.getProperty("v");
    }
  }
}
