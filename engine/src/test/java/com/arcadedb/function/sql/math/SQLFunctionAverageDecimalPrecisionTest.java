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
package com.arcadedb.function.sql.math;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.MathExpression.Operator;
import com.arcadedb.utility.NumberUtils;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14933: avg() over DECIMAL values divided at a fixed scale of 10, so the mean of a single 1E-12
 * was 0E-10 and 1.23456789012345 lost its last digits. The mean is now sum / count as the {@code /} operator divides it: the
 * exact quotient when it terminates, otherwise DECIMAL128.
 */
class SQLFunctionAverageDecimalPrecisionTest extends TestHelper {

  @Test
  void decimalAverageMatchesSumOverCount() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.m DECIMAL");
    database.transaction(() -> {
      for (final String value : new String[] { "0.000000000001", "0.000000000003", "1.23456789012345" })
        database.command("sql", "INSERT INTO T SET m = ?", new BigDecimal(value));
    });

    try (final ResultSet rs = database.query("sql", "SELECT avg(m) AS a, sum(m) / count(m) AS q FROM T")) {
      final Result row = rs.next();
      final BigDecimal avg = row.getProperty("a");
      assertThat(avg).isEqualTo(row.<BigDecimal>getProperty("q"));
      assertThat(avg).isEqualTo(new BigDecimal("1.23456789012745").divide(new BigDecimal(3), MathContext.DECIMAL128));
    }

    // THE MEAN OF ONE VALUE IS THAT VALUE
    final Map<String, String> perGroup = new HashMap<>();
    try (final ResultSet rs = database.query("sql", "SELECT m, avg(m) AS a FROM T GROUP BY m")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        perGroup.put(row.<BigDecimal>getProperty("m").toString(), row.<BigDecimal>getProperty("a").toString());
      }
    }
    assertThat(perGroup).containsEntry("1E-12", "1E-12").containsEntry("3E-12", "3E-12")
        .containsEntry("1.23456789012345", "1.23456789012345");
  }

  @Test
  void exactAverageStaysExact() {
    // A SUM WIDER THAN DECIMAL128'S 34 DIGITS WHOSE MEAN TERMINATES KEEPS EVERY DIGIT
    final BigDecimal wide = new BigDecimal("12345678901234567890.123456789012345678902");
    final SQLFunctionAverage avg = new SQLFunctionAverage();
    avg.config(new Object[] { "v" });
    avg.aggregate(null, new Object[] { wide }, null);
    avg.aggregate(null, new Object[] { wide }, null);
    assertThat(avg.getResult()).isEqualTo(wide);

    // 10 / 3 STILL KEEPS ITS FRACTIONAL DIGITS (#4518), NOW AT DECIMAL128
    assertThat(new SQLFunctionAverage().execute(null, null, null, new Object[] { new BigDecimal("10"), BigDecimal.ZERO, BigDecimal.ZERO },
        null)).isEqualTo(new BigDecimal("10").divide(new BigDecimal(3), MathContext.DECIMAL128));

    // A MONEY COLUMN KEEPS ITS SCALE
    assertThat(new SQLFunctionAverage().execute(null, null, null, new Object[] { new BigDecimal("1.50"), new BigDecimal("2.50") }, null))
        .hasToString("2.00");
  }

  @Test
  void sumWithScaleOutOfRangeIsRefusedAsSlashRefusesIt() {
    // A SUM WHOSE SCALE IS FURTHER FROM THE COUNT'S THAN THE / OPERATOR ALIGNS IS REFUSED BY avg() TOO, INSTEAD OF BEING
    // DIVIDED AT A FIXED SCALE, WHICH WRITES OUT EVERY DIGIT OF A HUGE NUMBER
    final BigDecimal huge = BigDecimal.ONE.scaleByPowerOfTen(NumberUtils.MAX_DECIMAL_SCALE_SPREAD + 1);
    assertThatThrownBy(() -> Operator.SLASH.apply(huge, BigDecimal.valueOf(2))).isInstanceOf(ArithmeticErrorException.class);
    assertThatThrownBy(() -> new SQLFunctionAverage().execute(null, null, null, new Object[] { huge, huge }, null))
        .isInstanceOf(ArithmeticErrorException.class);

    // AT THE BOUND THE MEAN IS STILL EXACT
    final BigDecimal atBound = BigDecimal.ONE.scaleByPowerOfTen(NumberUtils.MAX_DECIMAL_SCALE_SPREAD);
    assertThat(new SQLFunctionAverage().execute(null, null, null, new Object[] { atBound, atBound }, null)).isEqualTo(atBound);
  }
}
