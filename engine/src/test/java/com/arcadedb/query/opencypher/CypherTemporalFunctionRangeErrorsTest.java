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
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.DateTimeException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A field of a {@code truncate()} adjustment map outside its range (second 61, month 13, day 32) and a {@code duration.between()}
 * of two datetimes at the ends of the year range are refused with the engine's own caller-error exceptions, as the temporal
 * constructors and the temporal arithmetic refuse the same mistakes. A bare {@link DateTimeException} was a server fault: HTTP
 * 500 "Internal error" over HTTP, an internal error on every other wire.
 */
class CypherTemporalFunctionRangeErrorsTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(strings = {
      "date.truncate('day', date('2015-07-21'), {month: 13})",
      "date.truncate('day', date('2015-07-21'), {day: 32})",
      "date.truncate('year', date('2015-07-21'), {dayOfWeek: 8})",
      "localtime.truncate('hour', localtime('10:30:15'), {second: 61})",
      "time.truncate('hour', time('10:30:15+01:00'), {minute: 60})",
      "time.truncate('day', time('10:30:15+01:00'), {hour: 25})",
      "localdatetime.truncate('hour', localdatetime('2015-07-21T10:30:15'), {second: 61})",
      "localdatetime.truncate('year', localdatetime('2015-07-21T10:30:15'), {month: 0})",
      "datetime.truncate('hour', datetime('2015-07-21T10:30:15+01:00'), {hour: 25})",
      "datetime.truncate('year', datetime('2015-07-21T10:30:15[Europe/Paris]'), {day: 32})" })
  void anOutOfRangeAdjustmentFieldIsTheCallersMistake(final String expression) {
    assertThatThrownBy(() -> evaluate(expression)).as(expression).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("truncate()").hasMessageContaining("Invalid value for");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "duration.between(datetime('-999999999-01-01T00:00Z'), datetime('+999999999-12-31T23:59:59.999999999-18:00'))",
      "duration.inDays(datetime('-999999999-01-01T00:00Z'), datetime('+999999999-12-31T23:59:59.999999999-18:00'))",
      "duration.inMonths(datetime('+999999999-12-31T23:59:59.999999999Z'), datetime('-999999999-01-01T00:00+18:00'))",
      "duration.inSeconds(datetime('-999999999-01-01T00:00Z'), datetime('+999999999-12-31T23:59:59.999999999-18:00'))" })
  void aDurationAcrossTheEndsOfTheYearRangeIsAnArithmeticError(final String expression) {
    assertThatThrownBy(() -> evaluate(expression)).as(expression).isInstanceOf(ArithmeticErrorException.class)
        .hasMessageContaining("Temporal overflow");
  }

  @Test
  void adjustmentsInsideTheirRangeStillApply() {
    assertThat(evaluate("date.truncate('month', date('2015-07-21'), {day: 31})")).isEqualTo("2015-07-31");
    assertThat(evaluate("localtime.truncate('hour', localtime('10:30:15'), {second: 59})")).isEqualTo("10:00:59");
    assertThat(evaluate("localdatetime.truncate('day', localdatetime('2015-07-21T10:30:15'), {hour: 23, minute: 59})"))
        .isEqualTo("2015-07-21T23:59:00");
    assertThat(evaluate("datetime.truncate('day', datetime('2015-07-21T10:30:15+01:00'), {hour: 23})")).isEqualTo("2015-07-21T23:00:00+01:00");
    assertThat(evaluate("duration.inDays(date('2015-07-21'), date('2015-07-28'))")).isEqualTo("P7D");
  }

  private String evaluate(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN toString(" + expression + ") AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
