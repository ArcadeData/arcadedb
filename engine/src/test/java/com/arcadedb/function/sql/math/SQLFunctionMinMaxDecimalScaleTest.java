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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14932: {@code min()}/{@code max()} over two or more DECIMAL values answered the value stripped of
 * its trailing zeros ({@code 200} as {@code 2E+2}, {@code 1.50} as {@code 1.5}), because the fold kept the operands that
 * {@link Type#castComparableNumber} strips for an equality. The answer is the value a row holds; a mixed column still meets in
 * its common type.
 */
class SQLFunctionMinMaxDecimalScaleTest extends TestHelper {

  @Test
  void aggregateKeepsTheScaleOfTheRow() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.d DECIMAL");
    database.transaction(() -> {
      for (final String value : new String[] { "100.00", "200", "1.50" })
        database.command("sql", "INSERT INTO D SET d = ?", new BigDecimal(value));
    });

    try (final ResultSet rs = database.query("sql", "SELECT max(d) AS mx, min(d) AS mn FROM D")) {
      final Result row = rs.next();
      assertThat(row.<BigDecimal>getProperty("mx").toString()).isEqualTo("200");
      assertThat(row.<BigDecimal>getProperty("mn").toString()).isEqualTo("1.50");
    }

    final List<String> perRow = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT max(d, 5) AS mx FROM D ORDER BY d")) {
      while (rs.hasNext())
        perRow.add(rs.next().<BigDecimal>getProperty("mx").toString());
    }
    assertThat(perRow).containsExactly("5", "100.00", "200");
  }

  @Test
  void foldKeepsTheScaleOfTheWinner() {
    final SQLFunctionMax max = new SQLFunctionMax();
    final SQLFunctionMin min = new SQLFunctionMin();
    max.config(new Object[] { "v" });
    min.config(new Object[] { "v" });
    for (final String value : new String[] { "1.50", "200", "100.00", "1.500" }) {
      max.aggregate(null, new Object[] { new BigDecimal(value) }, null);
      min.aggregate(null, new Object[] { new BigDecimal(value) }, null);
    }
    assertThat(max.getResult().toString()).isEqualTo("200");
    // A TIE KEEPS THE FIRST VALUE, AS BEFORE
    assertThat(min.getResult().toString()).isEqualTo("1.50");
  }

  @Test
  void mixedOperandsStillMeetInTheirCommonType() {
    assertThat(new SQLFunctionMax().execute(null, null, null, new Object[] { new BigDecimal("100.00"), 5 }, null).toString()).isEqualTo(
        "100.00");
    assertThat(new SQLFunctionMax().execute(null, null, null, new Object[] { new BigDecimal("1.50"), 5 }, null)).isEqualTo(
        new BigDecimal("5"));
    assertThat(new SQLFunctionMin().execute(null, null, null, new Object[] { List.of(new BigDecimal("2.50"), 7L) }, null).toString())
        .isEqualTo("2.50");
    // INTEGER AND DOUBLE STILL ANSWER A DOUBLE
    assertThat(new SQLFunctionMax().execute(null, null, null, new Object[] { 5, 2.5d }, null)).isEqualTo(5.0d);
    assertThat(new SQLFunctionMin().execute(null, null, null, new Object[] { 5, 2.5d }, null)).isEqualTo(2.5d);
  }

  @Test
  void anIntegerWidenedToDecimalKeepsItsScale() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.d DECIMAL");
    database.transaction(() -> {
      for (final String value : new String[] { "100.00", "200", "1.50" })
        database.command("sql", "INSERT INTO D SET d = ?", new BigDecimal(value));
    });

    // 150 IS STRIPPED TO 1.5E+2: THE INTEGER OPERAND IS WIDENED TO DECIMAL AND MUST KEEP ITS OWN SCALE
    final List<String> maxPerRow = new ArrayList<>();
    final List<String> minPerRow = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT max(d, 150) AS mx, min(d, 150) AS mn FROM D ORDER BY d")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        maxPerRow.add(row.getProperty("mx").toString());
        minPerRow.add(row.getProperty("mn").toString());
      }
    }
    assertThat(maxPerRow).containsExactly("150", "150", "200");
    assertThat(minPerRow).containsExactly("1.50", "100.00", "150");
  }

  @Test
  void aggregateOverMixedNumericKindsKeepsTheScaleOfTheWinner() {
    // NO DECLARED PROPERTY: THE COLUMN HOLDS AN INTEGER AND DECIMALS, WHICH THE FOLD MEETS IN DECIMAL
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO M SET v = ?", new BigDecimal("1.50"));
      database.command("sql", "INSERT INTO M SET v = ?", 200);
      database.command("sql", "INSERT INTO M SET v = ?", new BigDecimal("0.10"));
    });

    try (final ResultSet rs = database.query("sql", "SELECT max(v) AS mx, min(v) AS mn FROM M")) {
      final Result row = rs.next();
      assertThat(row.getProperty("mx").toString()).isEqualTo("200");
      assertThat(row.getProperty("mn").toString()).isEqualTo("0.10");
    }

    // THE SAME FOLD, THE INTEGER FIRST
    final SQLFunctionMax max = new SQLFunctionMax();
    final SQLFunctionMin min = new SQLFunctionMin();
    max.config(new Object[] { "v" });
    min.config(new Object[] { "v" });
    for (final Object value : new Object[] { 200, new BigDecimal("1.50"), 300.0d }) {
      max.aggregate(null, new Object[] { value }, null);
      min.aggregate(null, new Object[] { value }, null);
    }
    assertThat(max.getResult().toString()).isEqualTo("300.0");
    assertThat(min.getResult().toString()).isEqualTo("1.50");
  }
}
