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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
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
 * Neo4j reads the component names of a temporal value, and the keys of the map a temporal constructor or {@code point()} takes,
 * case-insensitively.
 */
class CypherTemporalAndPointKeyCaseTest extends TestHelper {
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

  // reference spelling, then other spellings of the same call
  private static final List<String[]> CONSTRUCTORS = List.of(
      new String[] { "datetime({epochMillis: 1700000000000})", "datetime({epochmillis: 1700000000000})",
          "datetime({EPOCHMILLIS: 1700000000000})" },
      new String[] { "datetime({epochSeconds: 1700000000})", "datetime({EPOCHSECONDS: 1700000000})" },
      new String[] { "datetime({year: 2020, month: 3, timezone: 'UTC'})", "datetime({year: 2020, MONTH: 3, Timezone: 'UTC'})" },
      new String[] { "datetime({timezone: 'UTC', datetime: datetime('2020-01-02T03:04:05Z')})",
          "datetime({TimeZone: 'UTC', DATETIME: datetime('2020-01-02T03:04:05Z')})" },
      new String[] { "date({year: 2020, week: 3, dayOfWeek: 2})", "date({YEAR: 2020, WEEK: 3, DAYOFWEEK: 2})" },
      new String[] { "date({date: date('2020-02-03'), day: 9})", "date({DATE: date('2020-02-03'), Day: 9})" },
      new String[] { "localdatetime({year: 2020, month: 2, day: 3, hour: 3, minute: 4, second: 5, millisecond: 6})",
          "localdatetime({Year: 2020, MONTH: 2, Day: 3, HOUR: 3, Minute: 4, SECOND: 5, MilliSecond: 6})" },
      new String[] { "time({hour: 3, minute: 4, timezone: '+01:00'})", "time({Hour: 3, MINUTE: 4, TimeZone: '+01:00'})" },
      new String[] { "localtime({hour: 3, minute: 4, second: 5, nanosecond: 7})",
          "localtime({HOUR: 3, Minute: 4, SECOND: 5, NANOSECOND: 7})" },
      new String[] { "duration({days: 2, hours: 5})", "duration({DAYS: 2, Hours: 5})" },
      new String[] { "duration({days: 2})", "duration({Days: 2})", "duration({DAYS: 2})" },
      new String[] { "duration({minutes: 90, seconds: 30, milliseconds: 5})", "duration({MINUTES: 90, SECONDS: 30, MILLISECONDS: 5})" },
      new String[] { "duration({days: 1.5})", "duration({DAYS: 1.5})" });

  // reference spelling, then other spellings of the adjustment map of a truncate()
  private static final List<String[]> TRUNCATIONS = List.of(
      new String[] { "date.truncate('month', date('2020-05-17'), {day: 2})", "date.truncate('month', date('2020-05-17'), {DAY: 2})" },
      new String[] { "localtime.truncate('hour', localtime('10:11:12'), {minute: 5})",
          "localtime.truncate('hour', localtime('10:11:12'), {Minute: 5})" },
      new String[] { "time.truncate('hour', time('10:11:12Z'), {minute: 5, timezone: '+02:00'})",
          "time.truncate('hour', time('10:11:12Z'), {MINUTE: 5, TimeZone: '+02:00'})" },
      new String[] { "localdatetime.truncate('day', localdatetime('2020-05-17T10:11:12'), {hour: 3})",
          "localdatetime.truncate('day', localdatetime('2020-05-17T10:11:12'), {HOUR: 3})" },
      new String[] { "datetime.truncate('day', datetime('2020-05-17T10:11:12Z'), {hour: 3, timezone: 'Europe/Rome'})",
          "datetime.truncate('day', datetime('2020-05-17T10:11:12Z'), {Hour: 3, TIMEZONE: 'Europe/Rome'})" });

  // The lower-case spelling and every other spelling of the same map: each pair must build the same point
  private static final String[][] SPELLINGS = {
      { "{x: 1, y: 2}", "{X: 1, Y: 2}", "{X: 1, y: 2}", "{x: 1, Y: 2}" },
      { "{x: 1, y: 2, z: 3}", "{x: 1, y: 2, Z: 3}", "{X: 1, Y: 2, Z: 3}" },
      { "{longitude: 2, latitude: 1}", "{Longitude: 2, Latitude: 1}", "{LONGITUDE: 2, LATITUDE: 1}", "{longitude: 2, LaTiTuDe: 1}" },
      { "{longitude: 2, latitude: 1, height: 3}", "{longitude: 2, latitude: 1, Height: 3}", "{Longitude: 2, Latitude: 1, HEIGHT: 3}" },
      { "{x: 1, y: 2, crs: 'wgs-84'}", "{x: 1, y: 2, CRS: 'wgs-84'}", "{x: 1, y: 2, Crs: 'wgs-84'}" },
      { "{x: 1, y: 2, srid: 4326}", "{x: 1, y: 2, SRID: 4326}", "{x: 1, y: 2, Srid: 4326}" },
      { "{x: 1, y: 2, z: 3, srid: 4979}", "{x: 1, y: 2, Z: 3, SRID: 4979}" },
      { "{x: 1, y: 2, z: 3, crs: 'cartesian-3d'}", "{X: 1, Y: 2, Z: 3, CRS: 'cartesian-3d'}" },
  };

  /*
   * Issue #13915: the components of a temporal value are read case-insensitively in Neo4j ({@code date().YEAR} is the year); the accessors
   * switched on the exact lower-camel spelling, and since #13811 any other spelling was a type error. The neo4j JDBC driver's EXTRACT translation writes
   * {@code $d.SECOND}.
   */

  // Regression: #13915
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

  // Regression: #13915
  @Test
  void anUpperCaseComponentOfAParameterIsRead() {
    try (final ResultSet rs = database.query("opencypher", "RETURN $now.SECOND AS s, $now.Hour AS h",
        Map.of("now", LocalDateTime.of(2026, 11, 30, 4, 19, 16)))) {
      final var row = rs.next();
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(16L);
      assertThat(row.<Number>getProperty("h").longValue()).isEqualTo(4L);
    }
  }

  // Regression: #13915
  @Test
  void anUpperCaseComponentIsReadByTheMapIndexForm() {
    assertThat(value("date('2020-03-04')['YEAR']")).isEqualTo(2020L);
    assertThat(value("duration('PT90M')['MinutesOfHour']")).isEqualTo(30L);
  }

  // Regression: #13915
  @Test
  void anUnknownComponentIsStillATypeErrorWhateverItsCase() {
    for (final String name : new String[] { "name", "NAME", "Years", "FOO" })
      assertThatThrownBy(() -> value("date('2020-03-04')." + name)).as(name).hasMessageContaining("No such field: " + name);
    // a component of another temporal kind, in another case: a date has no hour, a time no year
    assertThatThrownBy(() -> value("date('2020-03-04').HOUR")).hasMessageContaining("No such field: HOUR");
    assertThatThrownBy(() -> value("localtime('10:20:30').Year")).hasMessageContaining("No such field: Year");
  }

  /*
   * Issue #13923: the keys of the map a temporal constructor takes ({@code datetime({epochmillis: ...})},
   * {@code date({YEAR: 2020})}, {@code duration({DAYS: 2})}) and of the adjustment map of {@code truncate()} are read
   * case-insensitively, as Neo4j reads them. Any spelling but the exact lower-camel one used to be refused ("No such field",
   * "Unknown field"), which broke the neo4j-migrations tool whose own Cypher migration writes {@code datetime({epochmillis: ...})}.
   */

  // Regression: #13923
  @Test
  void everySpellingOfAConstructorKeyReadsAsTheKey() {
    for (final String[] spellings : CONSTRUCTORS)
      assertEveryCallAnswersTheFirst(spellings);
  }

  // Regression: #13923
  @Test
  void everySpellingOfATruncateAdjustmentKeyReadsAsTheKey() {
    for (final String[] spellings : TRUNCATIONS)
      assertEveryCallAnswersTheFirst(spellings);
  }

  // Regression: #13923
  @Test
  void aTimezoneOnlyMapOfAnyCaseIsTheCurrentValueInThatZone() {
    // the map holding only a timezone is the clock in that zone, not a map with no year
    assertThat(evaluate("datetime({TimeZone: 'Europe/Rome'}).timezone")).isEqualTo("Europe/Rome");
    assertThat(evaluate("localtime({TIMEZONE: 'Europe/Rome'}) IS NOT NULL")).isEqualTo(true);
  }

  // Regression: #13923
  @Test
  void anUnknownKeyIsStillRefused() {
    assertThatThrownBy(() -> evaluate("date({YEARR: 2020})")).hasMessageContaining("No such field");
    assertThatThrownBy(() -> evaluate("duration({DAYZ: 2})")).hasMessageContaining("Unknown field");
    assertThatThrownBy(() -> evaluate("date.truncate('month', date('2020-05-17'), {DAYZ: 2})")).hasMessageContaining("No such field");
  }

  // Regression: #13923
  @Test
  void aKeyOfTheOtherHalfIsStillNotSupported() {
    assertThatThrownBy(() -> evaluate("date({YEAR: 2020, HOUR: 3})")).hasMessageContaining("Not supported");
  }

  // Regression: #13923
  @Test
  void twoSpellingsOfOneKeyAreRefusedInsteadOfOneOverwritingTheOther() {
    assertThatThrownBy(() -> evaluate("date({year: 2020, YEAR: 2021})")).hasMessageContaining("Duplicate field");
    assertThatThrownBy(() -> evaluate("duration({days: 1, DAYS: 2})")).hasMessageContaining("Duplicate field");
  }

  /*
   * Issue #15229: the map of {@code point()} is read case-insensitively, as Neo4j reads it. {@code point({X: 1, Y: 2})} was refused,
   * and a {@code Z}, {@code Height}, {@code CRS} or {@code SRID} in another letter case was silently dropped, so a 3D or WGS-84 point
   * was built as a 2D cartesian one. Two spellings of one field are a duplicate, as in Neo4j, and a key that is no field of a point is
   * still ignored.
   */

  // Regression: #15229
  @Test
  void everyKeyInAnotherLetterCaseBuildsTheSamePoint() {
    for (final String[] spellings : SPELLINGS) {
      final Object expected = value("point(" + spellings[0] + ")");
      assertThat(expected).as(spellings[0]).isNotNull();
      for (int i = 1; i < spellings.length; i++)
        assertThat(value("point(" + spellings[i] + ")")).as(spellings[i]).isEqualTo(expected);
    }
  }

  // Regression: #15229
  @Test
  void anUpperCaseZMakesA3DPoint() {
    final Map<?, ?> point = (Map<?, ?>) value("point({x: 1, y: 2, Z: 3})");
    assertThat(point.get("z")).isEqualTo(3.0);
    assertThat(point.get("crs")).isEqualTo("cartesian-3d");
    assertThat(point.get("srid")).isEqualTo(9157);
  }

  // Regression: #15229
  @Test
  void anUpperCaseHeightMakesAWgs843DPoint() {
    final Map<?, ?> point = (Map<?, ?>) value("point({latitude: 1.0, longitude: 2.0, Height: 3.0})");
    assertThat(point.get("height")).isEqualTo(3.0);
    assertThat(point.get("crs")).isEqualTo("wgs-84-3d");
    assertThat(point.get("srid")).isEqualTo(4979);
  }

  // Regression: #15229
  @Test
  void anUpperCaseCrsOrSridMakesAWgs84Point() {
    final Map<?, ?> byCrs = (Map<?, ?>) value("point({x: 1, y: 2, CRS: 'wgs-84'})");
    assertThat(byCrs.get("crs")).isEqualTo("wgs-84");
    assertThat(byCrs.get("srid")).isEqualTo(4326);
    assertThat(byCrs.get("longitude")).isEqualTo(1.0);

    final Map<?, ?> bySrid = (Map<?, ?>) value("point({x: 1, y: 2, SRID: 4326})");
    assertThat(bySrid.get("crs")).isEqualTo("wgs-84");
    assertThat(bySrid.get("srid")).isEqualTo(4326);
  }

  // Regression: #15229
  @Test
  void theLetterCaseOfAKeyDoesNotDecideBetweenAnErrorAndAValue() {
    // the dimension of the srid does not match the 2D coordinates: refused with either spelling, never silently a 2D point
    assertThatThrownBy(() -> value("point({x: 1, y: 2, srid: 9157})")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("do not match the dimension of srid 9157");
    assertThatThrownBy(() -> value("point({x: 1, y: 2, SRID: 9157})")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("do not match the dimension of srid 9157");
  }

  // Regression: #15229
  @Test
  void twoSpellingsOfOneFieldAreADuplicate() {
    for (final String map : new String[] { "{x: 1, y: 2, X: 3}", "{x: 1, y: 2, z: 3, Z: 4}", "{longitude: 1, Longitude: 2, latitude: 3}",
        "{x: 1, y: 2, srid: 7203, SRID: 7203}", "{x: 1, y: 2, crs: 'cartesian', CRS: 'cartesian'}" })
      assertThatThrownBy(() -> value("point(" + map + ")")).as(map).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Duplicate field");
  }

  // Regression: #15229
  @Test
  void aKeyThatIsNoFieldOfAPointIsStillIgnored() {
    final Object expected = value("point({x: 1, y: 2})");
    assertThat(value("point({x: 1, y: 2, foo: 3})")).isEqualTo(expected);
    assertThat(value("point({x: 1, y: 2, Foo: 3})")).isEqualTo(expected);
    // two spellings of a name that is no field are not a duplicate: neither is read
    assertThat(value("point({x: 1, y: 2, foo: 3, FOO: 4})")).isEqualTo(expected);
  }

  // Regression: #15229
  @Test
  void aMapWithoutAnyCoordinateIsStillRefused() {
    assertThatThrownBy(() -> value("point({Z: 3, CRS: 'cartesian'})")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("point() map must contain x/y or longitude/latitude properties");
  }

  // Regression: #15229
  @Test
  void aNullCoordinateUnderAnotherSpellingIsANullPoint() {
    assertThat(value("point({X: null, y: 2})")).isNull();
    assertThat(value("point({Longitude: 1, latitude: null})")).isNull();
  }

  // Regression: #15229
  @Test
  void aStoredPointKeepsItsThirdCoordinate() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Place {loc: point({x: 1, y: 2, Z: 3})})").close());
    try (final ResultSet result = database.query("opencypher", "MATCH (p:Place) RETURN p.loc.z AS z, p.loc.crs AS crs")) {
      final Result row = result.next();
      assertThat(row.<Object>getProperty("z")).isEqualTo(3.0);
      assertThat(row.<Object>getProperty("crs")).isEqualTo("cartesian-3d");
    }
  }

  // Regression: #15229
  @Test
  void aPointOfAnotherSpellingIsNotEqualToTheTwoDimensionalOneAndHasADistance() {
    assertThat(value("point({x: 0, y: 0, Z: 0}) = point({x: 0, y: 0})")).isEqualTo(false);
    assertThat(value("point.distance(point({x: 0, y: 0, Z: 0}), point({x: 0, y: 0, z: 10}))")).isEqualTo(10.0);
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }

  private void assertEveryCallAnswersTheFirst(final String[] spellings) {
    final Object expected = evaluate(spellings[0]);
    assertThat(expected).as(spellings[0]).isNotNull();
    for (int i = 1; i < spellings.length; i++)
      assertThat(evaluate(spellings[i])).as(spellings[i]).hasToString(expected.toString());
  }

  private Object evaluate(final String expression) {
    try (final ResultSet result = database.command("opencypher", "RETURN " + expression + " AS v")) {
      return result.next().getProperty("v");
    }
  }
}
