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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SQL temporal calls that answered HTTP 500 (a raw JDK exception): {@code precision()} with the documented units week, month and
 * year, and on a DATE; {@code duration(n, unit)} whose amount overflows a duration in any unit but week; and the {@code date.*}
 * functions given a datetime past the epoch-millisecond range.
 */
class TemporalFunctionErrorsTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.command("sql", "CREATE PROPERTY D.d DATE");
      database.command("sql", "CREATE PROPERTY D.t DATETIME");
      // a Wednesday
      database.command("sql", "INSERT INTO D SET d = '2021-02-03', t = '2021-02-03 12:34:56.789'");
    });
  }

  // Regression: #14882
  @Test
  void precisionTruncatesADatetimeToTheWeekMonthAndYear() {
    assertThat(value("SELECT t.precision('day') AS v FROM D")).isEqualTo(LocalDateTime.of(2021, 2, 3, 0, 0));
    // the ISO week, starting on Monday, as date.field(t, 'week') counts it
    assertThat(value("SELECT t.precision('week') AS v FROM D")).isEqualTo(LocalDateTime.of(2021, 2, 1, 0, 0));
    assertThat(value("SELECT t.precision('month') AS v FROM D")).isEqualTo(LocalDateTime.of(2021, 2, 1, 0, 0));
    assertThat(value("SELECT t.precision('year') AS v FROM D")).isEqualTo(LocalDateTime.of(2021, 1, 1, 0, 0));
  }

  // Regression: #14882
  @Test
  void precisionTruncatesADate() {
    assertThat(value("SELECT d.precision('day') AS v FROM D")).isEqualTo(LocalDate.of(2021, 2, 3));
    assertThat(value("SELECT d.precision('second') AS v FROM D")).isEqualTo(LocalDate.of(2021, 2, 3));
    assertThat(value("SELECT d.precision('week') AS v FROM D")).isEqualTo(LocalDate.of(2021, 2, 1));
    assertThat(value("SELECT d.precision('month') AS v FROM D")).isEqualTo(LocalDate.of(2021, 2, 1));
    assertThat(value("SELECT d.precision('year') AS v FROM D")).isEqualTo(LocalDate.of(2021, 1, 1));
  }

  // Regression: #14882
  @Test
  void precisionOfNullIsNull() {
    assertThat(value("SELECT null.precision('second') AS v FROM D")).isNull();
    // the unit is still the caller's argument to get right
    assertThat(failureOf("SELECT null.precision('lightyear') AS v FROM D")).startsWith("VALIDATION");
  }

  // Regression: #14882
  @Test
  void durationOverflowIsRefusedForEveryUnit() {
    for (final String unit : new String[] { "week", "day", "hour", "minute" })
      assertThat(failureOf("SELECT duration(9223372036854775807, '" + unit + "') AS v")).as(unit).startsWith("VALIDATION")
          .contains("overflows the range of a duration");
    assertThat(failureOf("SELECT duration(106751991167301, 'day') AS v")).startsWith("VALIDATION");
    assertThat(failureOf("SELECT duration(-9223372036854775807, 'day') AS v")).startsWith("VALIDATION");
    // the largest amounts that fit still answer
    assertThat(failureOf("SELECT duration(106751991167300, 'day') AS v")).isEqualTo("OK");
    assertThat(failureOf("SELECT duration(9223372036854775807, 'millisecond') AS v")).isEqualTo("OK");
  }

  // Regression: #14882
  @Test
  void dateFunctionsRefuseADatetimePastTheEpochMillisecondRange() {
    final String far = "date('+999999999-12-31T23:59:59')";
    for (final String sql : new String[] { "SELECT date.field(" + far + ", 'year') AS v",
        "SELECT date.toISO8601(" + far + ") AS v", "SELECT date.add(" + far + ", 1, 'd') AS v",
        "SELECT date.format(" + far + ", 'ms') AS v", "SELECT date.fromISO8601('+999999999-12-31T23:59:59Z') AS v",
        "SELECT date.format(9223372036854775807, 'd') AS v" })
      assertThat(failureOf(sql)).as(sql).startsWith("VALIDATION");
    // a datetime inside the range still answers
    assertThat(failureOf("SELECT date.field(date('2021-02-03T12:00:00'), 'year') AS v")).isEqualTo("OK");
  }

  private Object value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("v");
    }
  }

  /** "OK" when the statement ran, otherwise the category of its failure followed by the exception. */
  private String failureOf(final String sql) {
    try (final ResultSet rs = database.command("sql", sql)) {
      while (rs.hasNext())
        rs.next().toJSON();
      return "OK";
    } catch (final Throwable e) {
      if (database.isTransactionActive())
        database.rollback();
      return ErrorCategory.of(e) + " " + e.getClass().getSimpleName() + ": " + e.getMessage();
    }
  }
}
