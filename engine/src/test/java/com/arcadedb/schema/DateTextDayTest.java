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
package com.arcadedb.schema;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16381.
 * <p>
 * A DATE stores a day. With {@code arcadedb.dateImplementation} set to {@link Date} or {@link Calendar} a text written into a DATE
 * property was read as a DATETIME is, at the midnight of the default time zone of the JVM, and the record stored the UTC day of that
 * instant: the day before east of UTC, and the day after for a text with a late time of day west of it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DateTextDayTest extends TestHelper {
  private static final List<String> IMPLEMENTATIONS = List.of("java.util.Date", "java.util.Calendar", "java.time.LocalDate",
      "java.time.LocalDateTime");
  private static final List<String> ZONES           = List.of("Europe/Rome", "America/New_York", "UTC", "Pacific/Kiritimati");
  private static final LocalDate    DAY             = LocalDate.of(2026, 3, 1);

  private TimeZone defaultZone;

  @BeforeEach
  void keepDefaultZone() {
    defaultZone = TimeZone.getDefault();
  }

  @AfterEach
  void restoreSettings() {
    TimeZone.setDefault(defaultZone);
    GlobalConfiguration.DATE_IMPLEMENTATION.reset();
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.reset();
  }

  static List<Object[]> implementationsAndZones() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : IMPLEMENTATIONS)
      for (final String zone : ZONES)
        cases.add(new Object[] { implementation, zone });
    return cases;
  }

  /** Every way a text reaches the property stores the day the text names. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("implementationsAndZones")
  void aTextIsStoredAsTheDayItNames(final String implementation, final String zone) {
    declare(implementation, zone, null);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close();
      database.command("sql", "INSERT INTO A SET id = 2, v = ?", "2026-03-01").close();
      database.command("sql", "INSERT INTO A SET id = 3, v = :v", Map.of("v", "2026-03-01")).close();
      final MutableDocument document = database.newDocument("A");
      document.set("id", 4);
      document.set("v", "2026-03-01");
      document.save();
      database.command("sql", "INSERT INTO A CONTENT {\"id\": 5, \"v\": \"2026-03-01\"}").close();
      database.newDocument("A").fromMap(Map.of("id", 6, "v", "2026-03-01")).save();
      database.newDocument("A").fromJSON(new JSONObject().put("id", 7).put("v", "2026-03-01")).save();
      database.command("sql", "INSERT INTO A SET id = 8, v = '2020-01-01'").close();
      database.command("sql", "UPDATE A SET v = '2026-03-01' WHERE id = 8").close();
      // the midnight, and the last second, of the day
      database.command("sql", "INSERT INTO A SET id = 9, v = '2026-03-01 00:00:00'").close();
      database.command("sql", "INSERT INTO A SET id = 10, v = '2026-03-01 23:59:59'").close();
      database.command("sql", "INSERT INTO A SET id = 11, v = '2026-03-01T23:59:59'").close();

      // the record of the transaction answers the value it stores
      assertThat(daysAs(implementation)).as("before the commit").hasSize(11).containsOnly(DAY);
    });

    assertThat(daysAs(implementation)).as("as " + implementation).hasSize(11).containsOnly(DAY);
    assertThat(daysAs("java.time.LocalDate")).as("as the default implementation").hasSize(11).containsOnly(DAY);
    reopenDatabase();
    use(implementation);
    assertThat(daysAs(implementation)).as("after a reopen").hasSize(11).containsOnly(DAY);
  }

  /**
   * A text with an offset names an instant, which no zone of the JVM moves: it keeps the reading it had, the UTC day of the instant
   * for the classes that hold one, and the day as written for a {@link LocalDate}.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("implementationsAndZones")
  void aTextWithAnOffsetKeepsItsReading(final String implementation, final String zone) {
    declare(implementation, zone, null);
    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01T23:30:00-11:00'").close();
      database.command("sql", "INSERT INTO A SET id = 2, v = '2026-03-01T00:30:00+14:00'").close();
      database.command("sql", "INSERT INTO A SET id = 3, v = '2026-03-01T10:00:00Z'").close();
    });
    if ("java.time.LocalDate".equals(implementation))
      assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY, DAY, DAY);
    else
      assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY.plusDays(1), DAY.minusDays(1), DAY);
  }

  /** The zone of the database does not move the day either. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "java.util.Date", "java.util.Calendar" })
  void theZoneOfTheDatabaseDoesNotMoveTheDay(final String implementation) {
    declare(implementation, "America/Los_Angeles", null);
    for (final String zone : List.of("Asia/Tokyo", "Pacific/Honolulu")) {
      database.getSchema().setTimeZone(TimeZone.getTimeZone(zone));
      database.transaction(() -> {
        database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close();
        database.command("sql", "INSERT INTO A SET id = 2, v = '2026-03-01 23:30:00'").close();
      });
    }
    assertThat(daysAs("java.time.LocalDate")).hasSize(4).containsOnly(DAY);
  }

  /** The text is read with the formats of the schema, as the other implementations read it. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("implementationsAndZones")
  void aTextInTheFormatOfTheSchemaIsStoredAsItsDay(final String implementation, final String zone) {
    declare(implementation, zone, null);
    database.getSchema().setDateFormat("dd/MM/yyyy");
    database.getSchema().setDateTimeFormat("dd/MM/yyyy HH:mm");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, v = '01/03/2026'").close();
      database.command("sql", "INSERT INTO A SET id = 2, v = '01/03/2026 23:30'").close();
    });
    assertThat(daysAs("java.time.LocalDate")).hasSize(2).containsOnly(DAY);
  }

  /** The key of the index is the day too: the entry is found by the value the record reads back, and removed with it. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("implementationsZonesAndIndexes")
  void theIndexHoldsTheDayOfTheText(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close();
      database.command("sql", "INSERT INTO A SET id = 2, v = '2026-02-01'").close();
      // the entry of the first day goes with the update of the same transaction
      database.command("sql", "UPDATE A SET v = '2026-03-02' WHERE id = 2").close();
      assertThat(count("v = ?", valueOf(implementation, DAY))).isEqualTo(1);
      assertThat(count("v = ?", valueOf(implementation, LocalDate.of(2026, 2, 1)))).isZero();
    });

    assertThat(count("v = ?", valueOf(implementation, DAY))).isEqualTo(1);
    assertThat(count("v = ?", valueOf(implementation, DAY.plusDays(1)))).isEqualTo(1);
    assertThat(count("v = ?", valueOf(implementation, DAY.minusDays(1)))).isZero();
    assertThat(count("v >= ? AND v <= ?", valueOf(implementation, DAY), valueOf(implementation, DAY))).isEqualTo(1);
    assertThat(count("v IN [?]", valueOf(implementation, DAY))).isEqualTo(1);
    assertThat(entries()).isEqualTo(2);

    database.transaction(() -> database.command("sql", "DELETE FROM A WHERE id = 1").close());
    assertThat(entries()).isEqualTo(1);
    assertThat(count("v = ?", valueOf(implementation, DAY))).isZero();
    try (final ResultSet check = database.command("sql", "CHECK DATABASE")) {
      assertThat(check.next().<Object>getProperty("warnings")).asString().isEqualTo("[]");
    }
  }

  static List<Object[]> implementationsZonesAndIndexes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final Object[] implementationAndZone : implementationsAndZones())
      for (final String index : List.of("NOTUNIQUE", "UNIQUE", "NOTUNIQUE_HASH", "UNIQUE_HASH"))
        cases.add(new Object[] { implementationAndZone[0], implementationAndZone[1], index });
    return cases;
  }

  /** A day written as a text and the same day written as a value are one key. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("uniqueIndexes")
  void aUniqueIndexTakesTheDayOfATextOnce(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close());
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "INSERT INTO A SET id = 2, v = ?", valueOf(implementation, DAY)).close())).isInstanceOf(
        DuplicatedKeyException.class);
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "INSERT INTO A SET id = 3, v = '2026-03-01 23:30:00'").close())).isInstanceOf(
        DuplicatedKeyException.class);
    // the day before and the day after are other keys
    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 4, v = ?", valueOf(implementation, DAY.minusDays(1))).close();
      database.command("sql", "INSERT INTO A SET id = 5, v = ?", valueOf(implementation, DAY.plusDays(1))).close();
    });
    assertThat(entries()).isEqualTo(3);
  }

  static List<Object[]> uniqueIndexes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final Object[] implementationAndZone : implementationsAndZones())
      for (final String index : List.of("UNIQUE", "UNIQUE_HASH"))
        cases.add(new Object[] { implementationAndZone[0], implementationAndZone[1], index });
    return cases;
  }

  /** A MIN and a MAX that name a day bound the day, whichever form the value is written in. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("implementationsAndZones")
  void theBoundsOfADateAreDays(final String implementation, final String zone) {
    declare(implementation, zone, null);
    database.command("sql", "ALTER PROPERTY A.v MIN '2026-03-01'").close();
    database.command("sql", "ALTER PROPERTY A.v MAX '2026-03-02'").close();

    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close();
      database.command("sql", "INSERT INTO A SET id = 2, v = '2026-03-02'").close();
      database.command("sql", "INSERT INTO A SET id = 3, v = ?", valueOf(implementation, DAY)).close();
      database.command("sql", "INSERT INTO A SET id = 4, v = ?", valueOf(implementation, DAY.plusDays(1))).close();
    });
    for (final Object outside : new Object[] { "2026-02-28", "2026-03-03", "2026-02-28 23:59:59", valueOf(implementation, DAY.minusDays(1)),
        valueOf(implementation, DAY.plusDays(2)) })
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 9, v = ?", outside).close()))
          .as(String.valueOf(outside)).isInstanceOf(ValidationException.class);
    assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY, DAY.plusDays(1), DAY, DAY.plusDays(1));
  }

  /** A value that still carries a time of day is bound by the day it stores. */
  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({ "java.util.Date, Europe/Rome", "java.util.Calendar, America/New_York", "java.util.Date, UTC" })
  void aValueWithATimeOfDayIsBoundByItsDay(final String implementation, final String zone) {
    declare(implementation, zone, null);
    database.command("sql", "ALTER PROPERTY A.v MAX '2026-03-01'").close();
    final Date noon = Date.from(Instant.parse("2026-03-01T12:00:00Z"));
    final Object value;
    if ("java.util.Calendar".equals(implementation)) {
      final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
      calendar.setTime(noon);
      value = calendar;
    } else
      value = noon;
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, v = ?", value).close());
    assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY);
  }

  /** A text that is no date is refused. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "java.util.Date", "java.util.Calendar", "java.time.LocalDate" })
  void aTextThatIsNoDateIsRefused(final String implementation) {
    declare(implementation, "Europe/Rome", null);
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, v = ?", "not a date").close()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(daysAs("java.time.LocalDate")).isEmpty();
  }

  /**
   * Only the zone changes. The text is still read by the parser of these two classes: a date that does not exist is moved on, a
   * two-digit year is placed in the century around now, and a zone the pattern of the schema reads is the zone of the text.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("instantImplementationsAndZones")
  void theTextIsReadAsItWasButForTheZone(final String implementation, final String zone) {
    declare(implementation, zone, null);
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, v = '2026-02-30'").close());

    database.getSchema().setDateFormat("dd/MM/yy");
    database.getSchema().setDateTimeFormat("dd/MM/yyyy HH:mm z");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 2, v = '01/03/99'").close();
      database.command("sql", "INSERT INTO A SET id = 3, v = '01/03/26'").close();
      // half past midnight at +14:00 is the morning of the day before in UTC
      database.command("sql", "INSERT INTO A SET id = 4, v = '01/03/2026 00:30 GMT+14:00'").close();
      database.command("sql", "INSERT INTO A SET id = 5, v = '01/03/2026 23:30 GMT-11:00'").close();
      database.command("sql", "INSERT INTO A SET id = 6, v = '01/03/2026 10:00 UTC'").close();
    });
    assertThat(daysAs("java.time.LocalDate")).containsExactly(LocalDate.of(2026, 3, 2), LocalDate.of(1999, 3, 1), DAY, DAY.minusDays(1),
        DAY.plusDays(1), DAY);
  }

  static List<Object[]> instantImplementationsAndZones() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : List.of("java.util.Date", "java.util.Calendar"))
      for (final String zone : ZONES)
        cases.add(new Object[] { implementation, zone });
    return cases;
  }

  /** A bound with a time of day bounds the day too: a value written as the text of its own bound is inside it. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("instantImplementationsAndZones")
  void aBoundWithATimeOfDayIsItsDay(final String implementation, final String zone) {
    declare(implementation, zone, null);
    database.command("sql", "ALTER PROPERTY A.v MIN '2026-03-01 12:00:00'").close();
    database.command("sql", "ALTER PROPERTY A.v MAX '2026-03-02 12:00:00'").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01 12:00:00'").close();
      database.command("sql", "INSERT INTO A SET id = 2, v = '2026-03-01'").close();
      database.command("sql", "INSERT INTO A SET id = 3, v = '2026-03-02 12:00:00'").close();
      database.command("sql", "INSERT INTO A SET id = 4, v = '2026-03-02 23:00:00'").close();
      database.command("sql", "INSERT INTO A SET id = 5, v = ?", valueOf(implementation, DAY)).close();
    });
    for (final String outside : List.of("2026-02-28 23:00:00", "2026-03-03"))
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 9, v = ?", outside).close()))
          .as(outside).isInstanceOf(ValidationException.class);
    assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY, DAY, DAY.plusDays(1), DAY.plusDays(1), DAY);
  }

  /** A bound the declaration accepts never fails a write: the first instant a {@link Date} holds is a MIN every day is above. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("instantImplementationsAndZones")
  void theFirstInstantOfADateIsAReadableBound(final String implementation, final String zone) {
    declare(implementation, zone, null);
    final String first = Instant.ofEpochMilli(Long.MIN_VALUE).toString();
    assertThat(first).isEqualTo("-292275055-05-16T16:47:04.192Z");
    database.command("sql", "ALTER PROPERTY A.v MIN '" + first + "'").close();
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close());
    assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY);
  }

  /** A bound written as a number stays the epoch milliseconds it was read as. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("instantImplementationsAndZones")
  void aNumericBoundIsEpochMilliseconds(final String implementation, final String zone) {
    declare(implementation, zone, null);
    final long noon = DAY.atTime(12, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
    database.command("sql", "ALTER PROPERTY A.v MIN '" + noon + "'").close();
    database.command("sql", "ALTER PROPERTY A.v MAX '" + noon + "'").close();
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, v = '2026-03-01'").close());
    for (final String outside : List.of("2026-02-28", "2026-03-02"))
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 9, v = ?", outside).close()))
          .as(outside).isInstanceOf(ValidationException.class);
    assertThat(daysAs("java.time.LocalDate")).containsExactly(DAY);
  }

  /** The conversion itself: the UTC midnight of the day for a DATE property, and what it was for anything else. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "Europe/Rome", "America/New_York", "UTC" })
  void onlyADatePropertyReadsTheTextAsADay(final String zone) {
    declare("java.util.Date", zone, null);
    database.command("sql", "CREATE PROPERTY A.t DATETIME").close();
    final Property date = database.getSchema().getType("A").getProperty("v");
    final Property dateTime = database.getSchema().getType("A").getProperty("t");
    final Date midnightUtc = Date.from(DAY.atStartOfDay().toInstant(ZoneOffset.UTC));
    final Date midnightOfTheZone = Date.from(DAY.atStartOfDay(TimeZone.getTimeZone(zone).toZoneId()).toInstant());

    assertThat(Type.convert(database, "2026-03-01", Date.class, date)).isEqualTo(midnightUtc);
    assertThat(Type.convert(database, "2026-03-01 23:30:00", Date.class, date)).isEqualTo(midnightUtc);
    assertThat(((Calendar) Type.convert(database, "2026-03-01", Calendar.class, date)).getTime()).isEqualTo(midnightUtc);
    // a number keeps its reading: a count of days
    assertThat(Type.convert(database, String.valueOf(DAY.toEpochDay()), Date.class, date)).isEqualTo(midnightUtc);
    // a DATETIME, and a conversion with no property, stay anchored to the zone of the JVM
    assertThat(Type.convert(database, "2026-03-01", Date.class, dateTime)).isEqualTo(midnightOfTheZone);
    assertThat(Type.convert(database, "2026-03-01 00:00:00", Date.class, dateTime)).isEqualTo(midnightOfTheZone);
    assertThat(Type.convert(database, "2026-03-01", Date.class)).isEqualTo(midnightOfTheZone);
  }

  /** A DATETIME held as a {@link Date} is not touched: its text is the instant it names in the zone of the JVM. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({ "Europe/Rome", "America/New_York", "UTC" })
  void aDateTimeKeepsItsInstant(final String zone) {
    declare("java.util.Date", zone, null);
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(Date.class);
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(Date.class);
    database.command("sql", "CREATE PROPERTY A.t DATETIME").close();
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, t = '2026-03-01 00:00:00'").close());
    reopenDatabase();
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(Date.class);
    try (final ResultSet rows = database.query("sql", "SELECT t FROM A")) {
      assertThat(rows.next().<Date>getProperty("t")).isEqualTo(
          Date.from(LocalDateTime.of(2026, 3, 1, 0, 0).atZone(TimeZone.getTimeZone(zone).toZoneId()).toInstant()));
    }
  }

  private static Class<?> classOf(final String implementation) {
    try {
      return Class.forName(implementation);
    } catch (final ClassNotFoundException e) {
      throw new IllegalArgumentException(implementation, e);
    }
  }

  private void declare(final String implementation, final String zone, final String index) {
    TimeZone.setDefault(TimeZone.getTimeZone(zone));
    database.getSchema().setTimeZone(TimeZone.getTimeZone(zone));
    use(implementation);
    database.command("sql", "CREATE DOCUMENT TYPE A").close();
    database.command("sql", "CREATE PROPERTY A.id INTEGER").close();
    database.command("sql", "CREATE PROPERTY A.v DATE").close();
    if (index != null)
      database.command("sql", "CREATE INDEX ON A (v) " + index).close();
  }

  private void use(final String implementation) {
    final Class<?> javaClass = classOf(implementation);
    GlobalConfiguration.DATE_IMPLEMENTATION.setValue(javaClass);
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    serializer.setDateImplementation(javaClass);
  }

  /** The days of the records, by id, read with the DATE held as {@code implementation}; the setting is put back afterwards. */
  private List<LocalDate> daysAs(final String implementation) {
    final Class<?> current = ((DatabaseInternal) database).getSerializer().getDateImplementation();
    use(implementation);
    try (final ResultSet rows = database.query("sql", "SELECT v FROM A ORDER BY id")) {
      final List<LocalDate> days = new ArrayList<>();
      while (rows.hasNext()) {
        final Result row = rows.next();
        final Object value = row.getProperty("v");
        assertThat(value).isInstanceOf(classOf(implementation));
        days.add(switch (value) {
          case LocalDate day -> day;
          case LocalDateTime dateTime -> {
            assertThat(dateTime.toLocalTime().toSecondOfDay()).isZero();
            yield dateTime.toLocalDate();
          }
          case Date date -> dayOfUtcMidnight(date.getTime());
          case Calendar calendar -> dayOfUtcMidnight(calendar.getTimeInMillis());
          default -> throw new IllegalStateException("Unexpected " + value.getClass());
        });
      }
      return days;
    } finally {
      use(current.getName());
    }
  }

  private static LocalDate dayOfUtcMidnight(final long millis) {
    final LocalDateTime utc = LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC);
    assertThat(utc.toLocalTime().toSecondOfDay()).as("time of day of " + utc).isZero();
    return utc.toLocalDate();
  }

  /** The day as a value of the class the setting names. */
  private static Object valueOf(final String implementation, final LocalDate day) {
    final long millis = day.atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
    return switch (implementation) {
      case "java.util.Date" -> new Date(millis);
      case "java.util.Calendar" -> {
        final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"));
        calendar.setTimeInMillis(millis);
        yield calendar;
      }
      case "java.time.LocalDate" -> day;
      default -> day.atStartOfDay();
    };
  }

  private long count(final String condition, final Object... values) {
    try (final ResultSet rows = database.query("sql", "SELECT count(*) AS n FROM A WHERE " + condition, values)) {
      return rows.next().<Long>getProperty("n");
    }
  }

  private long entries() {
    return database.getSchema().getType("A").getAllIndexes(false).iterator().next().countEntries();
  }
}
