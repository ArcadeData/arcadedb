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
package com.arcadedb.query.sql.method.conversion;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * A decimal read from text is held to a width: text longer than {@code NumberUtils.MAX_DECIMAL_TEXT_LENGTH} characters, or
 * with a scale beyond {@code NumberUtils.MAX_DECIMAL_SCALE} in either direction, is not a decimal the conversions answer (the
 * same bound the JSON number tokens and the {@code decimal_value} of the gRPC API already apply). The arithmetic operators bring
 * the scales of their two operands to a common one, so their work grows with the gap between the scales: a gap beyond a bound is
 * refused, wherever the decimal came from.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DecimalTextBoundsTest extends TestHelper {

  /** Text a decimal cannot be read from: a scale beyond the bound, in either direction, written in more than one way. */
  private static final String[] BEYOND_THE_BOUNDS = { "1e999999999", "1E+999999999", "-1e-999999999", "1e100000000", "1e-100000000",
      "1e2001", "1e-2001", "0.5e-2000", "1e٩٩٩٩٩٩٩٩٩", "1e00000000000000000000999999999" };

  /**
   * The statement either answers or fails: it must not still be running. Only a hang detector, sized far above what the bounded
   * work takes, so it cannot be told apart from the unbounded one by the machine's mood.
   */
  private static final long HANG_DETECTOR_SECONDS = 60;

  @Test
  void asDecimalAnswersNullForTextBeyondTheBounds() {
    final SQLMethodAsDecimal method = new SQLMethodAsDecimal();
    for (final String text : BEYOND_THE_BOUNDS)
      assertThat(method.execute(text, null, null, null)).as(text).isNull();
    assertThat(method.execute("1".repeat(5000), null, null, null)).as("5000 digits").isNull();
  }

  @Test
  void asDecimalStillReadsTheDecimalsDataHolds() {
    final SQLMethodAsDecimal method = new SQLMethodAsDecimal();
    assertThat(method.execute("12.50", null, null, null)).isEqualTo(new BigDecimal("12.50"));
    assertThat(method.execute("  -7e3 ", null, null, null)).isEqualTo(new BigDecimal("-7e3"));
    assertThat(method.execute("99999999999999999999", null, null, null)).isEqualTo(new BigDecimal("99999999999999999999"));
    assertThat(method.execute("1e1000", null, null, null)).isEqualTo(new BigDecimal("1e1000"));
    assertThat(method.execute("1e-1000", null, null, null)).isEqualTo(new BigDecimal("1e-1000"));
  }

  @Test
  void arithmeticOnTheDecimalOfTextBeyondTheBoundsAnswersAtOnce() throws Exception {
    for (final String text : BEYOND_THE_BOUNDS)
      for (final String operator : new String[] { "+", "-", "%", "/" }) {
        assertThat(evaluate("SELECT '" + text + "'.asDecimal() " + operator + " 1 AS r", null)).as(text + " " + operator + " 1").isNull();
        assertThat(evaluate("SELECT 1 " + operator + " '" + text + "'.asDecimal() AS r", null)).as("1 " + operator + " " + text).isNull();
      }
  }

  @Test
  void arithmeticOnTheDecimalOfBoundedTextStillCalculates() throws Exception {
    assertThat((BigDecimal) evaluate("SELECT '1.25'.asDecimal() + 1 AS r", null)).isEqualByComparingTo("2.25");
    assertThat((BigDecimal) evaluate("SELECT '1.25'.asDecimal() - 1 AS r", null)).isEqualByComparingTo("0.25");
    assertThat((BigDecimal) evaluate("SELECT '7.5'.asDecimal() % 2 AS r", null)).isEqualByComparingTo("1.5");
    assertThat((BigDecimal) evaluate("SELECT '1e1000'.asDecimal() + 1 AS r", null)).isEqualByComparingTo(
        BigDecimal.TEN.pow(1000).add(BigDecimal.ONE));
    assertThat((BigDecimal) evaluate("SELECT '1e-1000'.asDecimal() + 1 AS r", null)).isEqualByComparingTo(
        BigDecimal.ONE.add(new BigDecimal("1e-1000")));
  }

  @Test
  void convertToDecimalAnswersNullForTextBeyondTheBounds() throws Exception {
    for (final String text : BEYOND_THE_BOUNDS)
      assertThat(evaluate("SELECT '" + text + "'.convert('decimal') AS r", null)).as(text).isNull();
    assertThat((BigDecimal) evaluate("SELECT '12.5'.convert('decimal') AS r", null)).isEqualByComparingTo("12.5");
  }

  @Test
  void convertOfTextBeyondTheBoundsIsRefusedByTheTypeAndNullWhenLenient() {
    for (final String text : BEYOND_THE_BOUNDS) {
      assertThat(Type.convertOrNull(database, text, BigDecimal.class)).as(text).isNull();
      assertThatThrownBy(() -> Type.convert(database, text, BigDecimal.class, null)).as(text).isInstanceOf(NumberFormatException.class);
    }
    assertThat(Type.convert(database, "12.5", BigDecimal.class)).isEqualTo(new BigDecimal("12.5"));
  }

  @Test
  void aDecimalPropertyRefusesTextBeyondTheBoundsAndTakesTheRest() {
    database.getSchema().createDocumentType("DecimalBounds").createProperty("amount", Type.DECIMAL);

    for (final String text : BEYOND_THE_BOUNDS)
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO DecimalBounds SET amount = '" + text + "'")))
          .as(text).isInstanceOf(Exception.class);
    assertThat(database.countType("DecimalBounds", false)).isZero();

    database.transaction(() -> database.command("sql", "INSERT INTO DecimalBounds SET amount = '12.50'"));
    try (final ResultSet rs = database.query("sql", "SELECT amount FROM DecimalBounds")) {
      assertThat(rs.next().<BigDecimal>getProperty("amount")).isEqualByComparingTo("12.50");
    }
  }

  @Test
  void arithmeticOnDecimalsWhoseScalesAreFarApartIsRefusedWhateverTheirOrigin() {
    // decimals that do not come from text at all (a binary parameter, a stored value): the operator is the one place left to ask
    final List<Map<String, Object>> farApart = List.of(Map.of("v", new BigDecimal("1e999999999")),
        Map.of("v", new BigDecimal("1e-999999999")), Map.of("v", new BigDecimal("1e100000000")),
        Map.of("v", new BigDecimal("1e-100000000")), Map.of("v", new BigDecimal("1e4001")), Map.of("v", new BigDecimal("1e-4001")));

    for (final String sql : new String[] { "SELECT :v + 1 AS r", "SELECT 1 + :v AS r", "SELECT :v - 1 AS r", "SELECT 1 - :v AS r",
        "SELECT :v % 3 AS r", "SELECT 3 % :v AS r", "SELECT 1 / :v AS r", "SELECT :v / 1 AS r" })
      for (final Map<String, Object> parameters : farApart)
        assertThatThrownBy(() -> evaluate(sql, parameters)).as(sql + " " + parameters).isInstanceOf(ArithmeticErrorException.class);
  }

  @Test
  void arithmeticOnDecimalsWhoseScalesAreCloseStillCalculates() throws Exception {
    // the same scale on both sides needs no alignment, however wide it is; a product of wide scales is no alignment either
    final BigDecimal wide = new BigDecimal("1e999999999");
    assertThat((BigDecimal) evaluate("SELECT :v + :v AS r", Map.of("v", wide))).isEqualByComparingTo(new BigDecimal("2e999999999"));
    assertThat((BigDecimal) evaluate("SELECT :v * 2 AS r", Map.of("v", wide))).isEqualByComparingTo(new BigDecimal("2e999999999"));
    assertThat((BigDecimal) evaluate("SELECT :a + :b AS r", Map.of("a", new BigDecimal("1e1000"), "b", new BigDecimal("1e-1000"))))
        .isEqualByComparingTo(BigDecimal.TEN.pow(1000).add(new BigDecimal("1e-1000")));
  }

  /** Runs the statement on a thread of its own, so an unbounded one fails this test instead of hanging the run. */
  private Object evaluate(final String sql, final Map<String, Object> parameters) throws Exception {
    return withinHangDetector(() -> {
      try (final ResultSet rs = parameters == null ? database.query("sql", sql) : database.query("sql", sql, parameters)) {
        return rs.next().getProperty("r");
      }
    });
  }

  private static <T> T withinHangDetector(final Callable<T> work) throws Exception {
    final CompletableFuture<T> result = new CompletableFuture<>();
    final Thread worker = new Thread(() -> {
      try {
        result.complete(work.call());
      } catch (final Throwable e) {
        result.completeExceptionally(e);
      }
    }, "decimal-bounds-worker");
    // a statement that never finishes must not keep the JVM of the whole test run alive
    worker.setDaemon(true);
    worker.start();
    try {
      return result.get(HANG_DETECTOR_SECONDS, TimeUnit.SECONDS);
    } catch (final TimeoutException e) {
      return fail("the statement was still running after " + HANG_DETECTOR_SECONDS + " seconds");
    } catch (final ExecutionException e) {
      if (e.getCause() instanceof Exception cause)
        throw cause;
      throw e;
    }
  }
}
