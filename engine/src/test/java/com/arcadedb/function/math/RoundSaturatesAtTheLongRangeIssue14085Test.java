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
package com.arcadedb.function.math;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14085: {@code round()} of a double beyond the long range saturates at the long range, the
 * way the reference implementation saturates.
 * <p>
 * The expected values are the ones the reference implementation answers, measured on the live Neo4j 2025.10.1
 * (Cypher 5.25) before the issue was filed:
 * <ul>
 *   <li>{@code round(1.0e19)} is {@code 9.223372036854776E18}, which is {@link Long#MAX_VALUE} read as a double</li>
 *   <li>{@code round(-1.0e19)} is {@code -9.223372036854776E18}</li>
 *   <li>{@code round(1.0e19, 0)} saturates too, while a precision of one or more decimals answers the value</li>
 * </ul>
 */
class RoundSaturatesAtTheLongRangeIssue14085Test extends TestHelper {

  private static final double SATURATED = 9.223372036854776E18;

  @Test
  void aDoubleBeyondTheLongRangeSaturates() {
    assertThat(round(1.0e19)).isEqualTo(SATURATED);
    assertThat(round(-1.0e19)).isEqualTo(-SATURATED);
    assertThat(round(9.3e18)).isEqualTo(SATURATED);
    assertThat(round(Double.MAX_VALUE)).isEqualTo(SATURATED);
    assertThat(round(-Double.MAX_VALUE)).isEqualTo(-SATURATED);
    assertThat(round(0x1p63)).isEqualTo(SATURATED);
  }

  @Test
  void aDoubleInsideTheLongRangeIsAnsweredAsItIs() {
    assertThat(round(1.0e18)).isEqualTo(1.0e18);
    assertThat(round(0x1p52 + 1)).isEqualTo(0x1p52 + 1);
    assertThat(round(2.5)).isEqualTo(3.0);
    assertThat(round(-2.5)).isEqualTo(-2.0);
    assertThat(round(0.4)).isEqualTo(0.0);
  }

  @Test
  void aPrecisionOfZeroSaturatesToo() {
    assertThat(round(1.0e19, 0)).isEqualTo(SATURATED);
    assertThat(round(-1.0e19, 0)).isEqualTo(-SATURATED);
  }

  @Test
  void aPrecisionOfOneOrMoreAnswersTheValue() {
    // the reference implementation rounds those to the decimals asked for, and a whole number stays itself
    assertThat(round(1.0e19, 1)).isEqualTo(1.0e19);
    assertThat(round(1.0e19, 2)).isEqualTo(1.0e19);
    // an explicit mode rounds the value and not the long range
    assertThat(round(1.0e19, 0, "HALF_UP")).isEqualTo(1.0e19);
    assertThat(round(1.0e19, 0, "CEILING")).isEqualTo(1.0e19);
  }

  private double round(final double value) {
    return query("RETURN round($v) AS r", value);
  }

  private double round(final double value, final int precision) {
    return query("RETURN round($v, $p) AS r", value, precision);
  }

  private double round(final double value, final int precision, final String mode) {
    return query("RETURN round($v, $p, $m) AS r", value, precision, mode);
  }

  private double query(final String statement, final Object... params) {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("v", params[0]);
    parameters.put("p", params.length > 1 ? params[1] : 0);
    parameters.put("m", params.length > 2 ? params[2] : "HALF_UP");
    try (final ResultSet rs = database.query("opencypher", statement, parameters)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().<Number>getProperty("r").doubleValue();
    }
  }
}
