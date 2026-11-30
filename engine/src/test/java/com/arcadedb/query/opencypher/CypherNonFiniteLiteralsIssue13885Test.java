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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13885: {@code Infinity}, {@code inf} and {@code NaN} are literals, as in Neo4j; they were read as variables and refused.
 */
class CypherNonFiniteLiteralsIssue13885Test extends TestHelper {

  @Test
  void infinityInEveryCase() {
    for (final String spelling : new String[] { "Infinity", "infinity", "INFINITY", "inf", "INF", "Inf" })
      assertThat(value("RETURN " + spelling + " AS v")).as(spelling).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void negativeInfinityAndArithmetic() {
    assertThat(value("RETURN -Infinity AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(value("RETURN [x IN [1] | x * Infinity][0] AS v")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(value("RETURN 1 / Infinity AS v")).isEqualTo(0.0);
    assertThat(value("RETURN Infinity > 1e308 AS v")).isEqualTo(true);
  }

  @Test
  void nanIsNotEqualToAnythingNotEvenItself() {
    assertThat((Double) value("RETURN nan AS v")).isNaN();
    assertThat((Double) value("RETURN NaN AS v")).isNaN();
    assertThat(value("RETURN NaN = NaN AS v")).isEqualTo(false);
  }

  @Test
  void aFunctionOfTheLiteral() {
    assertThat(value("RETURN toString(Infinity) AS v")).isEqualTo("Infinity");
    assertThat(value("RETURN toFloat('Infinity') AS v")).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void aKeywordIsStillAPropertyOrMapKey() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Key {inf: 7, nan: 8})").close());

    assertThat(((Number) value("MATCH (n:Key) RETURN n.inf AS v")).intValue()).isEqualTo(7);
    assertThat(((Number) value("MATCH (n:Key) RETURN n.nan AS v")).intValue()).isEqualTo(8);
    assertThat(((Number) value("RETURN {nan: 1}.nan AS v")).intValue()).isEqualTo(1);
    assertThat(((Number) value("MATCH (n:Key {inf: 7}) RETURN n.nan AS v")).intValue()).isEqualTo(8);
  }

  @Test
  void theKeywordWinsOverAVariableOfTheSameNameAsInNeo4j() {
    assertThat((Double) value("WITH 1 AS nan RETURN nan AS v")).isNaN();
    assertThat(value("WITH 1 AS inf RETURN inf AS v")).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void otherNamesAreStillVariables() {
    assertThat(((Number) value("WITH 5 AS information RETURN information AS v")).intValue()).isEqualTo(5);
    assertThat(((Number) value("WITH 5 AS nano RETURN nano AS v")).intValue()).isEqualTo(5);
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
