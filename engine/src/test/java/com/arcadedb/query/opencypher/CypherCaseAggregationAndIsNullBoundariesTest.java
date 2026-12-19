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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins what the mutation batch on CaseExpression and IsNullExpression found untested: an aggregation that appears only in the WHEN condition of a CASE decides
 * the branch from the aggregated value, and IS NULL is true for null only (an empty list, string or map and the falsy values are not null). Every answer below was
 * read from a live Neo4j 5.26.33.
 */
class CypherCaseAggregationAndIsNullBoundariesTest extends TestHelper {
  @Test
  void anAggregationOnlyInTheWhenConditionPicksTheBranchFromTheAggregatedValue() {
    assertThat(column("UNWIND [1,2,3] AS x RETURN CASE WHEN count(*) > 2 THEN 'many' ELSE 'few' END AS v")).containsExactly("many");
    assertThat(column("UNWIND [1,2] AS x RETURN CASE WHEN count(*) > 2 THEN 'many' ELSE 'few' END AS v")).containsExactly("few");
    assertThat(column("UNWIND [1,2,3] AS x RETURN CASE count(*) WHEN 3 THEN 'three' ELSE 'other' END AS v")).containsExactly("three");
  }

  @Test
  void anAggregationInTheThenOrElseBranchIsComputedOverTheGroup() {
    assertThat(column("UNWIND [1,2,3] AS x RETURN CASE WHEN false THEN 0 ELSE count(*) END AS v")).containsExactly(3L);
    assertThat(column("UNWIND [1,2,3] AS x RETURN CASE WHEN false THEN 0 ELSE count(*) + 1 END AS v")).containsExactly(4L);
    assertThat(column("UNWIND [1,2,3] AS x RETURN CASE WHEN true THEN count(*) * 2 ELSE 0 END AS v")).containsExactly(6L);
    assertThat(column("UNWIND [1,2,3] AS x RETURN CASE WHEN true THEN count(*) ELSE 0 END AS v")).containsExactly(3L);
  }

  @Test
  void isNullIsTrueForNullOnly() {
    assertThat(row("WITH [] AS v RETURN v IS NULL AS a, v IS NOT NULL AS b")).containsExactly(false, true);
    assertThat(row("WITH '' AS v RETURN v IS NULL AS a, v IS NOT NULL AS b")).containsExactly(false, true);
    assertThat(row("WITH {} AS v RETURN v IS NULL AS a, v IS NOT NULL AS b")).containsExactly(false, true);
    assertThat(row("WITH 0 AS v RETURN v IS NULL AS a, v IS NOT NULL AS b")).containsExactly(false, true);
    assertThat(row("WITH false AS v RETURN v IS NULL AS a, v IS NOT NULL AS b")).containsExactly(false, true);
    assertThat(row("WITH null AS v RETURN v IS NULL AS a, v IS NOT NULL AS b")).containsExactly(true, false);
  }

  @Test
  void aNotANumberIsNotNull() {
    try (final ResultSet rs = database.command("opencypher", "RETURN $v IS NULL AS a, $v IS NOT NULL AS b", Map.of("v", Double.NaN))) {
      final var r = rs.next();
      assertThat(r.<Object>getProperty("a")).isEqualTo(false);
      assertThat(r.<Object>getProperty("b")).isEqualTo(true);
    }
  }

  private List<Object> column(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return rs.stream().map(r -> r.<Object>getProperty("v")).toList();
    }
  }

  private List<Object> row(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      final var r = rs.next();
      return List.of(r.<Object>getProperty("a"), r.<Object>getProperty("b"));
    }
  }
}
