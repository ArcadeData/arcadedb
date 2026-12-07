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

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13915: the components of a temporal value are read case-insensitively in Neo4j ({@code date().YEAR} is the year); the accessors
 * switched on the exact lower-camel spelling, and since #13811 any other spelling was a type error. The neo4j JDBC driver's EXTRACT translation writes
 * {@code $d.SECOND}.
 */
class CypherTemporalComponentNameCaseIssue13915Test extends TestHelper {
  private static final Map<String, List<String>> COMPONENTS = new LinkedHashMap<>();

  static {
    COMPONENTS.put("date('2020-03-04')", List.of("year", "quarter", "month", "week", "weekYear", "day", "ordinalDay", "dayOfWeek", "weekDay", "dayOfQuarter"));
    COMPONENTS.put("localdatetime('2020-03-04T10:20:30.5')",
        List.of("year", "month", "day", "hour", "minute", "second", "millisecond", "microsecond", "nanosecond", "dayOfWeek"));
    COMPONENTS.put("datetime('2020-03-04T10:20:30.5+02:00')",
        List.of("year", "hour", "second", "nanosecond", "timezone", "offset", "offsetMinutes", "offsetSeconds", "epochSeconds", "epochMillis"));
    COMPONENTS.put("time('10:20:30+02:00')", List.of("hour", "minute", "second", "millisecond", "timezone", "offset", "offsetMinutes", "offsetSeconds"));
    COMPONENTS.put("localtime('10:20:30.5')", List.of("hour", "minute", "second", "millisecond", "microsecond", "nanosecond"));
    COMPONENTS.put("duration('P1Y2M3W4DT5H6M7.5S')",
        List.of("years", "quarters", "months", "weeks", "days", "hours", "minutes", "seconds", "milliseconds", "nanoseconds", "monthsOfYear", "minutesOfHour",
            "secondsOfMinute", "millisecondsOfSecond", "nanosecondsOfSecond", "daysOfWeek"));
  }

  @Test
  void everySpellingOfAComponentNameAnswersTheComponent() {
    for (final Map.Entry<String, List<String>> entry : COMPONENTS.entrySet()) {
      for (final String name : entry.getValue()) {
        final Object expected = value(entry.getKey() + "." + name);
        assertThat(expected).as(entry.getKey() + "." + name).isNotNull();
        for (final String spelling : new String[] { name.toUpperCase(Locale.ROOT), Character.toUpperCase(name.charAt(0)) + name.substring(1) })
          assertThat(value(entry.getKey() + "." + spelling)).as(entry.getKey() + "." + spelling).isEqualTo(expected);
      }
    }
  }

  @Test
  void anUpperCaseComponentOfAParameterIsRead() {
    try (final ResultSet rs = database.query("opencypher", "RETURN $now.SECOND AS s, $now.Hour AS h",
        Map.of("now", LocalDateTime.of(2026, 11, 30, 4, 19, 16)))) {
      final var row = rs.next();
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(16L);
      assertThat(row.<Number>getProperty("h").longValue()).isEqualTo(4L);
    }
  }

  @Test
  void anUpperCaseComponentIsReadByTheMapIndexForm() {
    assertThat(value("date('2020-03-04')['YEAR']")).isEqualTo(2020L);
    assertThat(value("duration('PT90M')['MinutesOfHour']")).isEqualTo(30L);
  }

  @Test
  void anUnknownComponentIsStillATypeErrorWhateverItsCase() {
    for (final String name : new String[] { "name", "NAME", "Years", "FOO" })
      assertThatThrownBy(() -> value("date('2020-03-04')." + name)).as(name).hasMessageContaining("No such field: " + name);
    // a component of another temporal kind, in another case: a date has no hour, a time no year
    assertThatThrownBy(() -> value("date('2020-03-04').HOUR")).hasMessageContaining("No such field: HOUR");
    assertThatThrownBy(() -> value("localtime('10:20:30').Year")).hasMessageContaining("No such field: Year");
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
