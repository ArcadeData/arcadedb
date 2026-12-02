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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issues #13915 and #13923: the components of a temporal value are read case-insensitively in Neo4j ({@code date().YEAR} is the year); the accessors
 * switched on the exact lower-camel spelling and answered null for any other. The neo4j JDBC driver's EXTRACT translation writes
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
        Map.of("now", java.time.LocalDateTime.of(2026, 11, 30, 4, 19, 16)))) {
      final var row = rs.next();
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(16L);
      assertThat(row.<Number>getProperty("h").longValue()).isEqualTo(4L);
    }
  }

  /** Issue #13923: the keys of the map that builds a temporal value are read the same way. */
  @Test
  void everySpellingOfAConstructorKeyBuildsTheSameValue() {
    final String[][] pairs = {
        { "datetime({epochMillis: 1700000000000})", "datetime({epochmillis: 1700000000000})", "datetime({EPOCHMILLIS: 1700000000000})" },
        { "datetime({year: 2020, month: 3, timezone: 'UTC'})", "datetime({year: 2020, MONTH: 3, Timezone: 'UTC'})" },
        { "date({year: 2020, week: 3, dayOfWeek: 2})", "date({YEAR: 2020, WEEK: 3, DAYOFWEEK: 2})" },
        { "localdatetime({year: 2020, month: 2, day: 3, hour: 3, minute: 4, second: 5, millisecond: 6})",
            "localdatetime({Year: 2020, MONTH: 2, Day: 3, HOUR: 3, Minute: 4, SECOND: 5, MilliSecond: 6})" },
        { "time({hour: 3, minute: 4, timezone: '+01:00'})", "time({Hour: 3, MINUTE: 4, TimeZone: '+01:00'})" },
        { "localtime({hour: 3, minute: 4, second: 5, nanosecond: 7})", "localtime({HOUR: 3, Minute: 4, SECOND: 5, NANOSECOND: 7})" },
        { "duration({days: 2, hours: 5})", "duration({DAYS: 2, Hours: 5})" },
        { "duration({minutes: 90, seconds: 30, milliseconds: 5})", "duration({MINUTES: 90, SECONDS: 30, MILLISECONDS: 5})" },
        { "datetime.truncate('day', datetime('2020-05-06T10:11:12Z'), {hour: 3, timezone: '+01:00'})",
            "datetime.truncate('day', datetime('2020-05-06T10:11:12Z'), {HOUR: 3, Timezone: '+01:00'})" },
        { "time.truncate('hour', time('10:11:12+02:00'), {minute: 5, timezone: '+01:00'})",
            "time.truncate('hour', time('10:11:12+02:00'), {MINUTE: 5, TimeZone: '+01:00'})" },
        { "date.truncate('month', date('2020-05-06'), {day: 9})", "date.truncate('month', date('2020-05-06'), {DAY: 9})" },
        { "localdatetime.truncate('day', localdatetime('2020-05-06T10:11:12'), {hour: 3})",
            "localdatetime.truncate('day', localdatetime('2020-05-06T10:11:12'), {Hour: 3})" } };
    for (final String[] spellings : pairs) {
      final Object expected = value(spellings[0]);
      assertThat(expected).as(spellings[0]).isNotNull();
      for (int i = 1; i < spellings.length; i++)
        assertThat(value(spellings[i])).as(spellings[i]).isEqualTo(expected);
    }
  }

  @Test
  void anUnknownKeyIsStillRefusedWhateverItsCase() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> value("date({YEAR: 2020, FOO: 3})")).hasMessageContaining("FOO");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> value("duration({DAYZ: 2})")).hasMessageContaining("DAYZ");
  }

  @Test
  void aTimezoneOnlyMapIsReadWhateverTheCaseOfItsKey() {
    for (final String function : new String[] { "date", "datetime", "localdatetime", "localtime", "time" })
      assertThat(value(function + "({TIMEZONE: 'UTC'})")).as(function).isNotNull();
  }

  @Test
  void twoSpellingsOfOneKeyAreRefused() {
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> value("duration({seconds: 1, SECONDS: 2})")).hasMessageContaining("re-assign seconds");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> value("date({year: 2020, YEAR: 2021})")).hasMessageContaining("re-assign year");
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
