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

import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for Cypher temporal values: ISO week fields of date.fields(), calendar fields outside their range, values
 * moved out of the java.time range, the week/quarter/ordinal fields of a temporal map and the ISO 8601 text parsing, each
 * answered as Neo4j 5 answers it.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherTemporalRegressionTest {
  /**
   * Issue #7044, a follow-up to #4554: {@code date.field(ts, 'weekofyear')} was corrected to use
   * {@code WeekFields.ISO.weekOfWeekBasedYear()}, but its sibling {@code date.fields(dateStr)} - registered
   * on the very next line of {@code CypherFunctionRegistry} - kept using {@code WeekFields.ISO.weekOfYear()},
   * which reports {@code 0} for the partial week that precedes the first full week of the calendar year.
   * The two functions therefore disagreed about the same instant under the same key name.
   * <p>
   * Both functions are stateless registry entries, so they are reachable from openCypher <i>and</i> from SQL;
   * these tests pin the ISO-8601 answer on both surfaces.
   *
   * @author Roberto Franchini (r.franchini@arcadedata.com)
   */
  @Nested
  class DateFieldsIsoWeek extends TestHelper {

    // Regression: #7044
    /** 2023-01-01 is a Sunday: ISO week 52 of the week-based-year 2022, never week 0. */
    @Test
    void dateFieldsReportsIsoWeekOverCypher() {
      final ResultSet rs = database.query("opencypher", "RETURN date.fields('2023-01-01T00:00:00') AS f");
      assertThat(rs.hasNext()).isTrue();

      final Map<String, Object> fields = rs.next().getProperty("f");
      assertThat(fields).containsEntry("weekOfYear", 52L);
      assertThat(fields).containsEntry("weekBasedYear", 2022L);
      assertThat(fields).containsEntry("year", 2023L);
      assertThat(fields).containsEntry("dayOfYear", 1L);
    }

    // Regression: #7044
    /** The same function over SQL, since the stateless registry backs both query engines. */
    @Test
    void dateFieldsReportsIsoWeekOverSql() {
      final ResultSet rs = database.query("sql", "SELECT date.fields('2023-01-01T00:00:00') AS f");
      assertThat(rs.hasNext()).isTrue();

      final Map<String, Object> fields = rs.next().getProperty("f");
      assertThat(fields).containsEntry("weekOfYear", 52L);
      assertThat(fields).containsEntry("weekBasedYear", 2022L);
    }

  }

  /**
   * Regression test for #11655: a calendar field outside the range of its year, quarter or week is refused as the caller's error, as Neo4j's DateValueTest
   * expects (parse("2017W53") throws: 2017 has 52 ISO weeks). Week 53 of a 52-week year and a dayOfQuarter past the end of its
   * quarter rolled over into the next year or quarter, and the other out-of-range fields failed with a DateTimeException that
   * answered as an internal error.
   */
  @Nested
  class TemporalFieldRange extends TestHelper {

    // Regression: #11655
    @Test
    void aFieldBeyondItsYearOrQuarterIsRefusedInsteadOfRollingOver() {
      for (final String expression : new String[] { "date('2017W53')", "date('2017-W53')", "date('2017-W53-7')",
          "date({year: 2017, week: 53})", "date({year: 2017, week: 53, dayOfWeek: 3})", "localdatetime('2017-W53-1T10:00')",
          "datetime('2017-W53-1T10:00Z')", "datetime({year: 2017, week: 53, dayOfWeek: 1})",
          "date({year: 2017, quarter: 1, dayOfQuarter: 91})", "localdatetime({year: 2017, quarter: 1, dayOfQuarter: 95})",
          "date({date: date('2017-01-15'), dayOfQuarter: 91})" })
        assertRefused(expression);
    }

    // Regression: #11655
    @Test
    void anOutOfRangeFieldIsTheCallersError() {
      for (final String expression : new String[] { "date({year: 2017, week: 54})", "date({year: 2015, week: 0})",
          "date({year: 2017, week: 52, dayOfWeek: 8})", "date({year: 2017, ordinalDay: 366})", "date({year: 2017, month: 2, day: 29})",
          "date({year: 2017, quarter: 5})", "localtime({hour: 25})", "time({hour: 10, minute: 61})",
          "localdatetime({year: 2017, month: 13, day: 1})", "datetime({year: 2017, month: 2, day: 30})" })
        assertRefused(expression);
    }

    // Regression: #11655
    @Test
    void anOutOfRangeSubSecondFieldIsTheCallersError() {
      // The sub-second fields are range-checked by TemporalUtil with an IllegalArgumentException, not a DateTimeException (#11655)
      for (final String constructor : new String[] { "localtime", "time", "localdatetime", "datetime" })
        for (final String field : new String[] { "nanosecond: 1000000000", "microsecond: 1000000", "millisecond: 1000" })
          assertRefused(constructor + "({year: 2017, month: 1, day: 1, hour: 10, " + field + "})");
    }

    // Regression: #11655
    @Test
    void theLastValidValueOfEachFieldIsAccepted() {
      assertThat(date("date('2015W53')")).isEqualTo("2015-12-28");
      assertThat(date("date('2015-W53-7')")).isEqualTo("2016-01-03");
      assertThat(date("date({year: 2015, week: 53, dayOfWeek: 7})")).isEqualTo("2016-01-03");
      assertThat(date("date('2017-W52-7')")).isEqualTo("2017-12-31");
      assertThat(date("date({year: 2017, quarter: 1, dayOfQuarter: 90})")).isEqualTo("2017-03-31");
      assertThat(date("date({year: 2016, quarter: 1, dayOfQuarter: 91})")).isEqualTo("2016-03-31");
      assertThat(date("date({year: 2017, quarter: 3, dayOfQuarter: 92})")).isEqualTo("2017-09-30");
      assertThat(date("date({date: date('2017-01-15'), dayOfQuarter: 90})")).isEqualTo("2017-03-31");
      assertThat(date("date('2016-366')")).isEqualTo("2016-12-31");
    }

    private void assertRefused(final String expression) {
      assertThatThrownBy(() -> date(expression)).as(expression).isInstanceOf(CommandSemanticException.class);
    }

    private String date(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "RETURN toString(" + expression + ") AS v")) {
        return rs.next().getProperty("v");
      }
    }
  }

  /**
   * Issue #12706: a date or datetime moved by a duration out of the java.time range, and the epochMillis of a datetime past the long range,
   * answered the raw {@code DateTimeException} / {@code ArithmeticException} of java.time, which the HTTP layer answers as a 500. They are the
   * caller's values, an {@link ArithmeticErrorException} like every other overflow of a temporal value.
   */
  @Nested
  class TemporalRangeOverflow extends TestHelper {
    // Regression: #12706
    @Test
    void aDateMovedPastTheSupportedYearsIsAnArithmeticError() {
      assertOverflow("RETURN date('2020-01-01') + duration('P1000000000Y') AS v");
      assertOverflow("RETURN duration('P1000000000Y') + date('2020-01-01') AS v");
      assertOverflow("RETURN date('+999999999-12-31') + duration('P1D') AS v");
      assertOverflow("RETURN date('-999999999-01-01') - duration('P1D') AS v");
      assertOverflow("RETURN date('2020-01-01') + duration({months: 9223372036854775807}) AS v");
      assertOverflow("RETURN date('2020-01-01') + duration({days: 999999999999}) AS v");
    }

    // Regression: #12706
    @Test
    void aDatetimeMovedPastTheSupportedRangeIsAnArithmeticError() {
      assertOverflow("RETURN datetime('2020-01-01T00:00Z') + duration('P1000000000Y') AS v");
      assertOverflow("RETURN datetime('2020-01-01T00:00Z') - duration({months: 9223372036854775807}) AS v");
      assertOverflow("RETURN datetime('2020-01-01T00:00Z') + duration({seconds: 9223372036854775807}) AS v");
      assertOverflow("RETURN localdatetime('2020-01-01T00:00') + duration({days: 999999999999}) AS v");
    }

    // Regression: #12706
    @Test
    void aStoredDateOrDatetimeMovedPastTheSupportedRangeIsAnArithmeticError() {
      // The way the issue reaches a real database: a stored DATE / DATETIME property plus a duration.
      database.getSchema().createVertexType("Issue12706").createProperty("d", Type.DATE);
      database.getSchema().getType("Issue12706").createProperty("dt", Type.DATETIME);
      database.transaction(() -> database.newVertex("Issue12706").set("d", LocalDate.of(2020, 1, 1))
          .set("dt", LocalDateTime.of(2020, 1, 1, 0, 0)).save());

      assertOverflow("MATCH (n:Issue12706) RETURN n.d + duration('P1000000000Y') AS v");
      assertOverflow("MATCH (n:Issue12706) RETURN duration('P1000000000Y') + n.d AS v");
      assertOverflow("MATCH (n:Issue12706) RETURN n.d - duration({days: 999999999999}) AS v");
      assertOverflow("MATCH (n:Issue12706) RETURN n.dt + duration('P1000000000Y') AS v");
      assertOverflow("MATCH (n:Issue12706) RETURN n.dt - duration({months: 9223372036854775807}) AS v");

      assertThat(single("MATCH (n:Issue12706) RETURN n.d + duration('P1M') AS v").toString()).isEqualTo("2020-02-01");
      assertThat(single("MATCH (n:Issue12706) RETURN n.dt + duration('PT1H') AS v").toString()).isEqualTo("2020-01-01T01:00");
    }

    // Regression: #12706
    @Test
    void aJavaTimeParameterMovedPastTheSupportedRangeIsAnArithmeticError() {
      assertParameterOverflow("RETURN $d + duration('P1D') AS v", LocalDate.MAX);
      assertParameterOverflow("RETURN duration('P1D') + $d AS v", LocalDate.MAX);
      assertParameterOverflow("RETURN $d - duration('P1D') AS v", LocalDate.MIN);
      assertParameterOverflow("RETURN $d + duration('P1D') AS v", LocalDateTime.MAX);
      assertParameterOverflow("RETURN $d - duration({months: 9223372036854775807}) AS v", LocalDateTime.of(2020, 1, 1, 0, 0));

      assertThat(single("RETURN $d - duration('P1D') AS v", "d", LocalDate.MAX).toString()).isEqualTo("+999999999-12-30");
      assertThat(single("RETURN $d + duration('PT1H') AS v", "d", LocalDateTime.of(2020, 1, 1, 0, 0)).toString())
          .isEqualTo("2020-01-01T01:00");
    }

    // Regression: #12706
    @Test
    void theOverflowKeepsTheJavaTimeCause() {
      assertThatThrownBy(() -> single("RETURN date('+999999999-12-31') + duration('P1D') AS v"))
          .isInstanceOf(ArithmeticErrorException.class).hasCauseInstanceOf(DateTimeException.class);
      assertThatThrownBy(() -> single("RETURN datetime('+999999999-01-01T00:00Z').epochMillis AS v"))
          .isInstanceOf(ArithmeticErrorException.class).hasCauseInstanceOf(ArithmeticException.class);
    }

    // Regression: #12706
    @Test
    void epochMillisPastTheLongRangeIsAnArithmeticError() {
      assertOverflow("RETURN datetime('+999999999-01-01T00:00Z').epochMillis AS v");
    }

    // Regression: #12706
    @Test
    void arithmeticInsideTheRangeIsUnchanged() {
      assertThat(single("RETURN date('2020-01-31') + duration('P1M') AS v").toString()).isEqualTo("2020-02-29");
      assertThat(single("RETURN date('2020-01-01') - duration('P1000000000Y') AS v").toString()).isEqualTo("-999997980-01-01");
      assertThat(single("RETURN datetime('2020-01-01T00:00Z') + duration('PT1.5S') AS v").toString()).isEqualTo("2020-01-01T00:00:01.500Z");
      assertThat(single("RETURN datetime('2020-01-01T00:00Z').epochMillis AS v")).isEqualTo(1577836800000L);
    }

    private void assertOverflow(final String query) {
      assertThatThrownBy(() -> single(query)).as(query).isInstanceOf(ArithmeticErrorException.class);
    }

    private void assertParameterOverflow(final String query, final Object value) {
      assertThatThrownBy(() -> single(query, "d", value)).as(query + " with $d = " + value).isInstanceOf(ArithmeticErrorException.class);
    }

    private Object single(final String query, final Object... params) {
      try (final ResultSet rs = database.command("opencypher", query, params)) {
        return rs.next().getProperty("v");
      }
    }
  }

  /**
   * Issue #12297: the openCypher temporal maps dropped the week, quarter, ordinal fields next to a {@code datetime:} base and in
   * a {@code truncate()} adjustment map, read a base of the wrong kind (or a String, or null) and a missing year as January 1 of
   * the current year, and dropped one field of a contradictory set. Every expected value below is Neo4j 5's.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TemporalMapFields extends TestHelper {

    // Regression: #12297
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // fields that were dropped next to a datetime: base
        "datetime({datetime: localdatetime('2015-07-21T21:40:32.142'), week: 2})                                     | 2015-01-06T21:40:32.142Z",
        "localdatetime({datetime: localdatetime('2015-07-21T21:40:32.142'), dayOfWeek: 7})                           | 2015-07-26T21:40:32.142",
        "localdatetime({datetime: localdatetime('2015-07-21T21:40:32.142'), ordinalDay: 33})                         | 2015-02-02T21:40:32.142",
        "localdatetime({datetime: localdatetime('2015-07-21T21:40:32.142'), quarter: 1})                             | 2015-01-21T21:40:32.142",
        "datetime({datetime: datetime('2020-03-07T02:30:15.5+01:00[Europe/Paris]'), quarter: 4, dayOfQuarter: 3})    | 2020-10-03T02:30:15.5+02:00[Europe/Paris]",
        // and in a truncate() adjustment map
        "date.truncate('weekYear', date('2021-01-01'), {week: 2})                                                    | 2020-01-06",
        "date.truncate('year', date('2021-05-15'), {quarter: 3})                                                     | 2021-07-01",
        "date.truncate('quarter', date('2021-05-15'), {dayOfQuarter: 40})                                            | 2021-05-10",
        "date.truncate('year', date('2021-05-15'), {ordinalDay: 40})                                                 | 2021-02-09",
        "datetime.truncate('year', datetime('2020-03-07T02:30:15.5+01:00[Europe/Paris]'), {ordinalDay: 100, hour: 3}) | 2020-04-09T03:00:00+02:00[Europe/Paris]",
        "date.truncate('year', date('2021-05-15'), {week: 3})                                                        | 2020-01-17",
        "date.truncate('year', date('2021-05-15'), {week: 3, dayOfWeek: 2})                                          | 2020-01-14",
        "date.truncate('year', date('2021-05-15'), {quarter: 3, dayOfQuarter: 2})                                    | 2021-07-02",
        "date.truncate('month', date('2021-05-15'), {dayOfWeek: 1})                                                  | 2021-04-26",
        "date.truncate('month', date('2021-05-15'), {day: null})                                                     | 2021-05-01",
        "localdatetime.truncate('year', localdatetime('2021-05-15T10:11'), {quarter: 2, hour: 1})                    | 2021-04-01T01:00:00",
        "localdatetime.truncate('day', localdatetime('2021-05-15T10:11'), {week: 2})                                 | 2021-01-16T00:00:00",
        "localtime.truncate('hour', localtime('10:11'), {hour: null})                                                | 00:00:00",
        // controls that already matched
        "date({date: date('2021-05-15'), week: 2})                                                                   | 2021-01-16",
        "date.truncate('month', date('2021-05-15'), {day: 31})                                                       | 2021-05-31",
        // a base value: fields apply in order, a day past the end of the month is clamped
        "date({date: date('2020-02-29'), year: 2021})                                                                | 2021-02-28",
        "date({date: date('2024-02-29'), year: 2023, month: 3})                                                      | 2023-03-28",
        "date({date: date('2024-01-31'), month: 2})                                                                  | 2024-02-29",
        "date({date: date('2024-05-31'), quarter: 1})                                                                | 2024-02-29",
        "date({date: date('2024-05-31'), year: 2020, week: 53})                                                      | 2021-01-01",
        "date({date: date('2024-05-31'), year: 2020, ordinalDay: 60})                                                | 2020-02-29",
        "date({date: date('2024-02-29'), dayOfWeek: 1})                                                              | 2024-02-26",
        "date({date: localdatetime('2021-05-15T10:00')})                                                             | 2021-05-15",
        "datetime({date: datetime('2021-05-15T10:00Z')})                                                             | 2021-05-15T00:00:00Z",
        // a null field is given, as its smallest value
        "date({year: 2020, month: null})                                                                             | 2020-01-01",
        "date({year: 2020, month: 2, day: null})                                                                     | 2020-02-01",
        "date({year: 2020, week: 2, dayOfWeek: null})                                                                | 2020-01-06",
        "localtime({hour: null, minute: 3})                                                                          | 00:03:00",
        "localtime({hour: 1, minute: 2, second: 3, millisecond: null})                                               | 01:02:03",
        // complete field sets without a base
        "date({year: 2020})                                                                                          | 2020-01-01",
        "date({year: 2020, week: 3})                                                                                 | 2020-01-13",
        "date({year: 2020, quarter: 3})                                                                              | 2020-07-01",
        "localdatetime({year: 2020, ordinalDay: 2, hour: 1})                                                         | 2020-01-02T01:00:00",
        "localdatetime({year: 2020, week: 2, dayOfWeek: 3, hour: 1})                                                 | 2020-01-08T01:00:00",
        "datetime({year: 2020, timezone: '+01:00'})                                                                  | 2020-01-01T00:00:00+01:00",
        "datetime({epochSeconds: 1, timezone: '+01:00'})                                                             | 1970-01-01T01:00:01+01:00",
        "datetime({epochMillis: 1500})                                                                               | 1970-01-01T00:00:01.5Z",
        // with a timezone, the fields apply in the zone of the base, which then moves to the timezone at the same instant
        "datetime({datetime: datetime('2021-05-15T10:00+02:00'), timezone: '+01:00', hour: 3})                      | 2021-05-15T02:00:00+01:00",
        "datetime({datetime: datetime('2021-05-15T00:30+02:00'), timezone: '+01:00', day: 3})                       | 2021-05-02T23:30:00+01:00",
        "datetime({datetime: localdatetime('2021-05-15T10:00'), timezone: '+01:00', hour: 3})                       | 2021-05-15T03:00:00+01:00",
        "datetime({date: date('2021-05-15'), time: time('10:00+02:00'), timezone: '+01:00', hour: 3})               | 2021-05-15T02:00:00+01:00",
        "time({time: time('10:00+02:00'), timezone: '+01:00', hour: 3})                                             | 02:00:00+01:00",
        "time({time: localtime('10:00'), timezone: '+01:00', hour: 3})                                              | 03:00:00+01:00",
        // a local base: its overridden local date-time is read in the zone, so the gap of March 28 does not move March 29
        "datetime({datetime: localdatetime('2021-03-28T02:30'), timezone: 'Europe/Berlin', day: 29})                | 2021-03-29T02:30:00+02:00[Europe/Berlin]",
        "datetime({datetime: localdatetime('2021-03-28T02:30'), timezone: 'Europe/Berlin'})                         | 2021-03-28T03:30:00+02:00[Europe/Berlin]",
        // the Neo4j accessor name of dayOfQuarter
        "date('2021-05-15').quarterDay                                                                               | 45",
        "localdatetime('2021-05-15T10:00').quarterDay                                                                | 45" })
    void resolvesAsNeo4j(final String expression, final String expected) {
      assertThat(cypher(expression)).as(expression).isEqualTo(expected);
    }

    // Regression: #12297
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // a base of the wrong kind, a String or null
        "datetime({datetime: date('2021-05-15')})                                         | Cannot get the time of",
        "datetime({datetime: date('2021-05-15'), month: 2})                               | Cannot get the time of",
        "date({date: '2020-07-01'})                                                       | Cannot construct date from",
        "datetime({datetime: '2020-07-01T00:00Z'})                                        | Cannot construct date time from",
        "date({date: null})                                                               | Cannot construct date from",
        "date({date: localtime('10:00')})                                                 | Cannot get the date of",
        "date({date: duration('P1D')})                                                    | Cannot construct date from",
        "time({time: date('2021-05-15')})                                                 | Cannot get the time of",
        "localdatetime({datetime: localtime('10:00')})                                    | Cannot get the date of",
        "localtime({time: null})                                                          | Cannot construct time from",
        // a missing year or hour
        "date({month: 3})                                                                 | year must be specified",
        "date({week: 2})                                                                  | year must be specified",
        "localtime({minute: 3})                                                           | hour must be specified",
        "localdatetime({time: localtime('10:00')})                                        | year must be specified",
        // contradictory or incomplete field sets
        "date({year: 2020, quarter: 1, month: 2})                                         | Cannot assign quarter to calendar date",
        "date({year: 2020, quarter: 1, day: 2})                                           | Cannot assign",
        "date({year: 2020, month: 2, ordinalDay: 3})                                      | Cannot assign ordinalDay to calendar date",
        "date({year: 2020, week: 2, day: 3})                                              | Cannot assign day to week date",
        "date({date: date('2024-05-31'), month: 1, week: 2})                              | Cannot assign month to week date",
        "date.truncate('year', date('2021-05-15'), {quarter: 3, month: 2})                | Cannot assign quarter to calendar date",
        "date({year: 2020, dayOfWeek: 3})                                                 | dayOfWeek cannot be specified without week",
        "date({year: 2020, day: 3})                                                       | day cannot be specified without month",
        "date({year: 2020, dayOfQuarter: 3})                                              | dayOfQuarter cannot be specified without quarter",
        "localtime({hour: 1, second: 3})                                                  | second cannot be specified without minute",
        "localtime({hour: 1, millisecond: 3})                                             | subsecond cannot be specified without minute",
        "localtime({hour: 1, minute: 2, millisecond: 3})                                  | subsecond cannot be specified without second",
        "localdatetime({year: 2020, hour: 3})                                             | month must be specified",
        "localdatetime({year: 2020, month: 3, hour: 3, second: 2})                        | day must be specified",
        "localdatetime({year: 2020, week: 2, hour: 1})                                    | dayOfWeek must be specified",
        "localdatetime({date: date('2020-01-02'), minute: 3})                             | hour must be specified",
        "datetime({date: date('2021-05-15'), datetime: datetime('2000-01-01T00:00Z')})   | datetime cannot be selected together with date or time",
        "datetime({epochSeconds: 1, datetime: datetime('2020-01-01T00:00Z')})            | epochSeconds cannot be selected together with datetime",
        "datetime({epochSeconds: 1, date: date('2020-01-01')})                            | epochSeconds cannot be selected together with date or time",
        // keys a constructor does not take, and values that are no integer
        "date({year: 2020, foo: 3})                                                       | No such field: foo",
        "date({year: 2020, hour: 3})                                                      | Not supported: hour",
        "localtime({hour: 1, year: 2020})                                                 | Not supported: year",
        "date.truncate('day', date('2021-05-15'), {hour: 2})                              | Not supported: hour",
        "date({date: date('2021-05-15'), timezone: '+01:00'})                             | Cannot assign time zone",
        "localtime.truncate('hour', localtime('10:11'), {timezone: '+01:00'})             | Cannot assign time zone",
        "date({})                                                                         | At least one temporal unit must be specified",
        "date({year: '2020'})                                                             | year must be an integer value",
        "date({year: 2020, month: 2.5})                                                   | Invalid value for month",
        "datetime({epochSeconds: 1.5})                                                    | Invalid value for epochSeconds",
        "datetime({epochSeconds: '1'})                                                    | Cannot construct date time from",
        "datetime({epochSeconds: null})                                                   | Cannot construct date time from",
        "duration({days: null})                                                           | days must be a number value",
        "duration({days: '1'})                                                            | days must be a number value",
        "duration({days: 1, foo: 1})                                                      | Unknown field: foo",
        // an invalid or null timezone is a client error
        "date({timezone: 'Not/AZone'})                                                    | date()",
        "datetime({timezone: 'Not/AZone'})                                                | datetime()",
        "time.truncate('hour', time('10:11Z'), {timezone: 'nope'})                        | time.truncate() timezone is not a valid",
        "time.truncate('hour', time('10:11Z'), {timezone: null})                          | time.truncate() timezone cannot be null",
        "datetime.truncate('hour', datetime('2021-05-15T10:11Z'), {timezone: null})       | datetime.truncate() timezone cannot be null",
        "datetime({year: 2020, timezone: null})                                           | Cannot convert to ZoneId",
        // ranges
        "date({date: date('2020-05-15'), month: -2147483648})                             | Invalid value for month",
        "date({year: 2021, quarter: 5})                                                   | QuarterOfYear",
        "date({year: 2021, ordinalDay: 366})                                              | 366",
        "date({year: 2015, quarter: 1, dayOfQuarter: 91})                                 | Quarter 1 of 2015 only has 90 days" })
    void isRefusedAsNeo4jRefusesIt(final String expression, final String message) {
      assertThatThrownBy(() -> cypher(expression)).as(expression).hasStackTraceContaining(message);
    }

    // Regression: #12297
    @Test
    void aTimezoneAloneIsTheCurrentValueInThatZone() {
      assertThat(cypher("date({timezone: 'Europe/Paris'}) = date.statement('Europe/Paris')")).isEqualTo("true");
      assertThat(cypher("datetime({timezone: 'Europe/Paris'}) = datetime.statement('Europe/Paris')")).isEqualTo("true");
      assertThat(cypher("localtime({timezone: 'Europe/Paris'}) = localtime.statement('Europe/Paris')")).isEqualTo("true");
      assertThat(cypher("time({timezone: '+05:00'}) = time.statement('+05:00')")).isEqualTo("true");
      assertThat(cypher("localdatetime({timezone: 'Europe/Paris'}) = localdatetime.statement('Europe/Paris')")).isEqualTo("true");
    }

    private String cypher(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "RETURN toString(" + expression + ") AS v")) {
        return rs.next().getProperty("v");
      }
    }
  }

  /**
   * Issue #12298: the openCypher temporal text parsing replaced an offset that contradicts the zone the text names (so the value
   * named another instant), refused ISO 8601 forms Neo4j accepts and accepted forms Neo4j refuses. Every expected value below is
   * Neo4j 5's.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TemporalParsing extends TestHelper {

    // Regression: #12298
    @ParameterizedTest
    @ValueSource(strings = { //
        "datetime('2015-07-21T21:40:32.142-04:00[Europe/London]')", //
        "datetime('2020-03-08T03:30-05:00[America/New_York]')", //
        "datetime('2020-03-08T02:30-05:00[America/New_York]')", //
        "datetime('2020-03-08T02:30-04:00[America/New_York]')", //
        "datetime('2020-06-01T00:00+00:00[Etc/GMT-14]')", //
        "datetime('2015-07-21T21:40Z[Europe/London]')" })
    void anOffsetThatContradictsTheZoneIsRefused(final String expression) {
      assertThatThrownBy(() -> cypher(expression)).as(expression).hasStackTraceContaining("Timezone and offset do not match");
    }

    // Regression: #12298
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // an offset that agrees with the zone is kept, the second 01:30 of a fall-back day included
        "datetime('2020-11-01T01:30-05:00[America/New_York]')    | 2020-11-01T01:30:00-05:00[America/New_York]",
        "datetime('2020-11-01T01:30-04:00[America/New_York]')    | 2020-11-01T01:30:00-04:00[America/New_York]",
        "datetime('2015-07-21T21:40+01:00[Europe/London]')       | 2015-07-21T21:40:00+01:00[Europe/London]",
        "datetime('2015-07-21T21:40+0100[Europe/London]')        | 2015-07-21T21:40:00+01:00[Europe/London]",
        "datetime('2015-07-21T21:40+01[Europe/London]')          | 2015-07-21T21:40:00+01:00[Europe/London]",
        // a local time the zone skips moves forward by the gap
        "datetime('2020-03-08T02:30[America/New_York]')          | 2020-03-08T03:30:00-04:00[America/New_York]",
        // ISO forms Neo4j accepts
        "date('2015-Q3')                                         | 2015-07-01",
        "date('2015-Q3-05')                                      | 2015-07-05",
        "date('2015Q305')                                        | 2015-07-05",
        "date('2015-Q4-92')                                      | 2015-12-31",
        "date('+2015-07-21')                                     | 2015-07-21",
        "date('-2015-07-21')                                     | -2015-07-21",
        "date('+12015-07-21')                                    | +12015-07-21",
        "date('2015-7-21')                                       | 2015-07-21",
        "date('2015-07-1')                                       | 2015-07-01",
        "date('2015-1-1')                                        | 2015-01-01",
        "date('2015-W1')                                         | 2014-12-29",
        "date('2015-W1-2')                                       | 2014-12-30",
        "date('2015W1')                                          | 2014-12-29",
        "date('2015W302')                                        | 2015-07-21",
        "date('2015-202')                                        | 2015-07-21",
        "date('+2015-W30')                                       | 2015-07-20",
        "date('+2015-Q3')                                        | 2015-07-01",
        "date('+2015')                                           | 2015-01-01",
        "localtime('21:40:32,142')                               | 21:40:32.142",
        "localtime('214032,5')                                   | 21:40:32.5",
        "localtime('21:4')                                       | 21:04:00",
        "localtime('2:40')                                       | 02:40:00",
        "localtime('2')                                          | 02:00:00",
        "localtime('21:40:3')                                    | 21:40:03",
        "localtime('T21:40')                                     | 21:40:00",
        "localtime('T214032')                                    | 21:40:32",
        "time('21:40-01')                                        | 21:40:00-01:00",
        "time('21:40z')                                          | 21:40:00Z",
        "time('21:40:32,142+01:00')                              | 21:40:32.142+01:00",
        "time('T21:40Z')                                         | 21:40:00Z",
        "datetime('2015-07-21t21:40Z')                           | 2015-07-21T21:40:00Z",
        "datetime('2015-07-21T21:40[europe/london]')             | 2015-07-21T21:40:00+01:00[Europe/London]",
        "datetime('2015-07-21T21:40[EUROPE/LONDON]')             | 2015-07-21T21:40:00+01:00[Europe/London]",
        "datetime('2015-07-21T21:40[Z]')                         | 2015-07-21T21:40:00Z",
        "datetime('2015-Q3-05T21:40Z')                           | 2015-07-05T21:40:00Z",
        "datetime('+2015-07-21T21:40Z')                          | 2015-07-21T21:40:00Z",
        "datetime('2015-7-21T2:4Z')                              | 2015-07-21T02:04:00Z",
        "datetime('2015-07-21T21:40:32,142Z')                    | 2015-07-21T21:40:32.142Z",
        "datetime('2015-07-21T21Z')                              | 2015-07-21T21:00:00Z",
        "datetime('2015-07-21')                                  | 2015-07-21T00:00:00Z",
        "localdatetime('2015-Q3-05T21:40')                       | 2015-07-05T21:40:00",
        "localdatetime('2015-07-21t21:40')                       | 2015-07-21T21:40:00",
        "localdatetime('2015-7-21T2:40')                         | 2015-07-21T02:40:00",
        "localdatetime('2015-07-21T21:40:32,5')                  | 2015-07-21T21:40:32.5",
        // forms that already worked
        "date('2015-07')                                         | 2015-07-01",
        "date('2015')                                            | 2015-01-01",
        "localtime('2140')                                       | 21:40:00",
        "time('21:40-0130')                                      | 21:40:00-01:30",
        "localtime('21:40:32.123456789')                         | 21:40:32.123456789" })
    void parsesAsNeo4j(final String expression, final String expected) {
      assertThat(cypher(expression)).as(expression).isEqualTo(expected);
    }

    // Regression: #12298
    @ParameterizedTest
    @ValueSource(strings = { //
        "localtime('21:40:32.')", "time('21:40:32.')", "datetime('2015-07-21T21:40:32.')", "localdatetime('2015-07-21T21:40:32.')",
        "time('21:40-01:30:15')", "datetime('2015-07-21T21:40-01:30:15')", //
        "datetime('2015-07-21T21:40[+01:00]')", "datetime('2015-07-21T21:40[UTC+01:00]')", //
        "date('2015-q3')", "date('2015-w30')", "date('2015-7')", "date('12015-07-21')", "date('2015-Q1-91')", "date('2015-Q5')",
        "localtime('t21:40')", "localtime('21:40:32.1234567891')", "localtime('21:40Z')", "localtime('21:40+01:00')", //
        "datetime('2015-07-21TT21:40Z')", "datetime('2015-07-21Z')", "datetime('2015-07-21[Europe/London]')", //
        "localdatetime('2015-07-21T21:40Z')", "localdatetime('2015-07-21T21:40[Europe/London]')", //
        "date('2015-07-21T21:40')", "date('2015-07-21Z')" })
    void aFormNeo4jRefusesIsRefused(final String expression) {
      assertThatThrownBy(() -> cypher(expression)).as(expression).isNotNull();
    }

    // Regression: #12298
    @Test
    void aZoneNameOnATimeIsRefused() {
      assertThatThrownBy(() -> cypher("time('21:40[Europe/London]')")).hasStackTraceContaining("named time zone");
      assertThatThrownBy(() -> cypher("time('21:40+01:00[Europe/London]')")).hasStackTraceContaining("named time zone");
    }

    // Regression: #12298
    @Test
    void theInstantTheTextStatesIsKept() {
      // The two used to be 5 hours apart: the -04:00 was replaced by London's +01:00
      assertThat(cypher("datetime('2015-07-21T21:40+01:00[Europe/London]').epochSeconds - datetime('2015-07-21T21:40+01:00').epochSeconds"))
          .isEqualTo("0");
    }

    // Regression: #12298
    @Test
    void aZonedDateTimePropertyRefusesAnOffsetThatContradictsTheZone() {
      database.command("sql", "CREATE DOCUMENT TYPE Z");
      database.command("sql", "CREATE PROPERTY Z.zd " + Type.ZONED_DATETIME.name());
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sql", "INSERT INTO Z SET zd = '2015-07-21T21:40:32.142-04:00[Europe/London]'"))).hasStackTraceContaining(
          "Timezone and offset do not match");
      // A form only the general parser reads (an offset with seconds, a space before the time) is checked as well
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sql", "INSERT INTO Z SET zd = '2015-07-21T21:40:32-04:00:00[Europe/London]'"))).hasStackTraceContaining(
          "Timezone and offset do not match");
      assertThat(database.countType("Z", false)).isZero();

      database.transaction(() -> database.command("sql", "INSERT INTO Z SET zd = '2015-07-21T21:40:32.142+01:00[Europe/London]'"));
      try (final ResultSet rs = database.query("sql", "SELECT zd FROM Z")) {
        final ZonedDateTime stored = rs.next().getProperty("zd");
        assertThat(stored.toString()).isEqualTo("2015-07-21T21:40:32.142+01:00[Europe/London]");
      }
    }

    private String cypher(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "RETURN toString(" + expression + ") AS v")) {
        return rs.next().getProperty("v");
      }
    }
  }

  // Regression: #13811
  /**
   * Issue #13811: a property access on a temporal value answered null where Neo4j 5.26 raises a type error. A temporal value has a
   * fixed set of fields, and a name that is not one of them is a type error there, the same way a property access on a number or a
   * string is refused here.
   */
  @Nested
  class TemporalPropertyAccess extends TestHelper {
    @Test
    void anUnknownFieldOfADateTimeIsATypeError() {
      assertThatThrownBy(() -> single("RETURN datetime('2020-01-01T00:00:00').name AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
    }

    @Test
    void anUnknownFieldOfEveryTemporalTypeIsATypeError() {
      for (final String temporal : new String[] { "date('2020-01-01')", "time('10:00:00')", "localdatetime('2020-01-01T00:00:00')",
          "localtime('10:00:00')", "duration('PT1H')" })
        assertThatThrownBy(() -> single("RETURN " + temporal + ".name AS v"))
            .as("%s.name", temporal)
            .isInstanceOf(TypeMismatchException.class)
            .hasMessageContaining("No such field: name");
    }

    @Test
    void anUnknownFieldOfAStoredTemporalIsATypeError() {
      database.command("opencypher", "CREATE (:Issue13811 {t: datetime('2020-01-01T00:00:00'), d: date('2020-01-01')})");

      assertThatThrownBy(() -> single("MATCH (n:Issue13811) RETURN n.t.name AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
      assertThatThrownBy(() -> single("MATCH (n:Issue13811) RETURN n.d.name AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
    }

    @Test
    void theFieldsOfATemporalKeepAnswering() {
      assertThat(single("RETURN datetime('2020-01-01T00:00:00').year AS v")).isEqualTo(2020L);
      assertThat(single("RETURN date('2020-01-01').year AS v")).isEqualTo(2020L);
      assertThat(single("RETURN time('10:30:00').hour AS v")).isEqualTo(10L);
      assertThat(single("RETURN localdatetime('2020-01-01T00:00:00').year AS v")).isEqualTo(2020L);
      assertThat(single("RETURN localtime('10:30:00').hour AS v")).isEqualTo(10L);
      assertThat(single("RETURN duration('P1Y2M3DT4H').months AS v")).isEqualTo(14L);
    }

    @Test
    void anUnknownFieldThroughASubscriptIsATypeError() {
      assertThatThrownBy(() -> single("RETURN datetime('2020-01-01T00:00:00')['name'] AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
      assertThatThrownBy(() -> single("RETURN duration('PT1H')['name'] AS v"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
    }

    @Test
    void aKnownFieldThroughASubscriptAnswersTheField() {
      assertThat(single("RETURN datetime('2020-01-01T00:00:00')['year'] AS v")).isEqualTo(2020L);
      assertThat(single("RETURN date('2020-03-01')['month'] AS v")).isEqualTo(3L);
      assertThat(single("RETURN duration('P1Y2M')['months'] AS v")).isEqualTo(14L);
    }

    @Test
    void anUnknownFieldOfATemporalParameterIsATypeError() {
      final Map<String, Object> params = Map.of("p", LocalDateTime.of(2020, 1, 1, 0, 0), "z",
          ZonedDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneId.of("UTC")), "d", LocalDate.of(2020, 1, 1));

      for (final String query : new String[] { "RETURN $p.name AS v", "RETURN $z.name AS v", "RETURN $d.name AS v",
          "RETURN $p['name'] AS v" })
        assertThatThrownBy(() -> single(query, params))
            .as(query)
            .isInstanceOf(TypeMismatchException.class)
            .hasMessageContaining("No such field: name");
    }

    @Test
    void aKnownFieldOfATemporalParameterAnswersTheField() {
      final Map<String, Object> params = Map.of("p", LocalDateTime.of(2020, 1, 1, 0, 0), "z",
          ZonedDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneId.of("UTC")), "d", LocalDate.of(2020, 1, 1));

      assertThat(single("RETURN $p.year AS v", params)).isEqualTo(2020L);
      assertThat(single("RETURN $z.year AS v", params)).isEqualTo(2020L);
      assertThat(single("RETURN $d.year AS v", params)).isEqualTo(2020L);
      assertThat(single("RETURN $p['year'] AS v", params)).isEqualTo(2020L);
    }

    @Test
    void aTemporalWithoutTheFieldAskedForKeepsItsOwnError() {
      // date() built from a time reads the year of a value that has none: the error is the one of date(), not one about a field.
      assertThatThrownBy(() -> single("RETURN date(time('10:00:00')) AS v"))
          .isNotInstanceOf(TypeMismatchException.class);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        return rs.next().getProperty("v");
      }
    }

    private Object single(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.command("opencypher", query, params)) {
        return rs.next().getProperty("v");
      }
    }
  }

  // Regression: #13816
  /**
   * Issue #13816: a stored localdatetime was equal to a zoned datetime with the same wall clock, while Neo4j 5.26 keeps
   * the two temporal types apart: a localdatetime never equals a datetime. The stored value was read as an instant in UTC
   * and compared by instant, so a filter on a timestamp column matched rows Neo4j does not match.
   */
  @Nested
  class LocalDateTimeVsZonedDateTime {
    private static final String LOCAL = "localdatetime('2024-01-15T12:30:45')";
    private static final String ZONED = "datetime('2024-01-15T12:30:45')";

    /** The query helpers every nested class below uses. */
    abstract static class Queries extends TestHelper {
      protected Object single(final String query) {
        try (final ResultSet rs = database.query("opencypher", query)) {
          final Result r = rs.next();
          return r.getProperty("v");
        }
      }

      protected long count(final String query) {
        try (final ResultSet rs = database.query("opencypher", query)) {
          final Result r = rs.next();
          return ((Number) r.getProperty("c")).longValue();
        }
      }

      protected List<String> names(final String query) {
        final List<String> names = new ArrayList<>();
        try (final ResultSet rs = database.query("opencypher", query)) {
          while (rs.hasNext()) {
            final Result r = rs.next();
            names.add(r.getProperty("name"));
          }
        }
        return names;
      }
    }

    @Nested
    class StoredValues extends Queries {

      @Test
      void aStoredLocalDateTimeNeverEqualsAZonedDateTime() {
        database.getSchema().createVertexType("Event");
        database.transaction(() -> {
          database.newVertex("Event").set("name", "local", "at", LocalDateTime.of(2024, 1, 15, 12, 30, 45)).save();
          database.newVertex("Event").set("name", "zoned", "at", ZonedDateTime.of(2024, 1, 15, 12, 30, 45, 0, ZoneOffset.UTC)).save();
        });

        // Neo4j 5.26: a localdatetime and a datetime are two types, never equal
        assertThat(count("MATCH (e:Event) WHERE e.at = " + ZONED + " RETURN count(e) AS c")).isEqualTo(1);
        assertThat(count("MATCH (e:Event) WHERE e.at = " + LOCAL + " RETURN count(e) AS c")).isEqualTo(1);
        assertThat(names("MATCH (e:Event) WHERE e.at = " + ZONED + " RETURN e.name AS name")).containsExactly("zoned");
        assertThat(names("MATCH (e:Event) WHERE e.at = " + LOCAL + " RETURN e.name AS name")).containsExactly("local");

        // The two stored values against each other
        assertThat(single("MATCH (e:Event) WHERE e.name = 'local' WITH e.at AS at MATCH (f:Event) WHERE f.name = 'zoned' "
            + "RETURN at = f.at AS v")).isEqualTo(false);

        // A local datetime and a zoned datetime are not comparable either: the row of the local datetime is filtered out
        assertThat(count("MATCH (e:Event) WHERE e.at < datetime('2024-01-16T12:30:45') RETURN count(e) AS c")).isEqualTo(1);
      }

      @Test
      void aLocalDateTimeOfTheQueryStillNeverEqualsAZonedDateTime() {
        assertThat(single("RETURN " + LOCAL + " = " + ZONED + " AS v")).isEqualTo(false);
        assertThat(single("RETURN " + LOCAL + " <> " + ZONED + " AS v")).isEqualTo(true);
        assertThat(single("RETURN " + LOCAL + " = " + LOCAL + " AS v")).isEqualTo(true);
      }
    }
  }

  /**
   * A {@code truncate()} adjustment field outside its range and a {@code duration.*} of two values whose distance leaves the java.time range are the
   * caller's error (as the temporal constructors and the temporal arithmetic answer), not a bare {@code DateTimeException} that every wire reports as an
   * internal server error.
   */
  // Regression: #14322
  @Nested
  class TemporalFunctionRangeErrors extends TestHelper {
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
}
