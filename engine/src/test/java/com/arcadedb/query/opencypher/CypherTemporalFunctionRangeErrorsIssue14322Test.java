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
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14322: a {@code truncate()} adjustment field outside its range and a {@code duration.*} of two values whose distance leaves
 * the java.time range are the caller's error (as the temporal constructors and the temporal arithmetic answer), not a bare
 * {@code DateTimeException} that every wire reports as an internal server error.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTemporalFunctionRangeErrorsIssue14322Test extends TestHelper {
  private static final String MIN_DATETIME = "datetime('-999999999-01-01T00:00Z')";
  private static final String MAX_DATETIME = "datetime('+999999999-12-31T23:59:59.999999999-18:00')";

  @Test
  void aTruncateAdjustmentOutOfRangeIsACallerError() {
    for (final String expression : new String[] { //
        "date.truncate('day', date('2015-07-21'), {month: 13})", //
        "date.truncate('day', date('2015-07-21'), {day: 32})", //
        "localtime.truncate('hour', localtime('10:30:15'), {second: 61})", //
        "time.truncate('day', time('10:30:15+01:00'), {hour: 25})", //
        "localdatetime.truncate('hour', localdatetime('2015-07-21T10:30:15'), {minute: 60})", //
        "datetime.truncate('year', datetime('2015-07-21T10:30:15+01:00'), {day: 32})" })
      assertThatThrownBy(() -> value("RETURN " + expression + " AS v")).as(expression)//
          .isInstanceOf(CommandSemanticException.class)//
          .satisfies(e -> assertThat(ErrorCategory.of(e)).isNotEqualTo(ErrorCategory.SERVER));
  }

  @Test
  void aDurationAcrossTheEndsOfTheYearRangeIsAnOverflow() {
    for (final String function : new String[] { "duration.between", "duration.inDays", "duration.inMonths", "duration.inSeconds" }) {
      final String expression = function + "(" + MIN_DATETIME + ", " + MAX_DATETIME + ")";
      assertThatThrownBy(() -> value("RETURN " + expression + " AS v")).as(expression)//
          .isInstanceOf(ArithmeticErrorException.class)//
          .satisfies(e -> assertThat(ErrorCategory.of(e)).isNotEqualTo(ErrorCategory.SERVER));
    }
  }

  @Test
  void inRangeValuesAreStillAnswered() {
    assertThat(value("RETURN toString(date.truncate('day', date('2015-07-21'), {month: 12})) AS v")).isEqualTo("2015-12-21");
    assertThat(value("RETURN toString(localtime.truncate('hour', localtime('10:30:15'), {second: 59})) AS v")).isEqualTo("10:00:59");
    assertThat(value("RETURN toString(duration.inDays(date('2015-07-21'), date('2015-07-31'))) AS v")).isEqualTo("P10D");
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
