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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16391.
 * <p>
 * A DATE stores a day. With {@code arcadedb.dateImplementation} set to {@link Date} or {@link Calendar} a text compared with a DATE
 * property was read as a DATETIME is, at the midnight of the default time zone of the JVM, while the property holds the UTC midnight
 * of its day: off UTC the text equalled no record, and a range missed or took the day itself. The text is the day it names, as it
 * is when it is written into the property (issue #16381), whichever way the condition is answered: a scan, or an index.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DateTextComparisonTest extends TestHelper {
  private static final List<String> IMPLEMENTATIONS = List.of("java.util.Date", "java.util.Calendar", "java.time.LocalDate",
      "java.time.LocalDateTime");
  private static final List<String> ZONES           = List.of("Europe/Rome", "America/New_York", "UTC", "Pacific/Kiritimati");
  /** No index, each kind of index on the property alone, and the property as the second and as the first key of a composite one. */
  private static final List<String> INDEXES         = List.of("none", "NOTUNIQUE", "NOTUNIQUE_HASH", "k,v NOTUNIQUE", "v,k NOTUNIQUE",
      "k,v NOTUNIQUE_HASH");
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

  static List<Object[]> implementationsZonesAndIndexes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : IMPLEMENTATIONS)
      for (final String zone : ZONES)
        for (final String index : INDEXES)
          cases.add(new Object[] { implementation, zone, index });
    return cases;
  }

  static List<Object[]> instantImplementationsZonesAndIndexes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : List.of("java.util.Date", "java.util.Calendar"))
      for (final String zone : ZONES)
        for (final String index : INDEXES)
          cases.add(new Object[] { implementation, zone, index });
    return cases;
  }

  static List<Object[]> dayImplementationsZonesAndIndexes() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : List.of("java.util.Date", "java.util.Calendar", "java.time.LocalDate"))
      for (final String zone : ZONES)
        for (final String index : INDEXES)
          cases.add(new Object[] { implementation, zone, index });
    return cases;
  }

  /** Every operator reads the text as the day it names, as a literal and as a parameter. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("implementationsZonesAndIndexes")
  void aTextIsComparedAsTheDayItNames(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    insertDays(implementation);

    for (final String form : List.of("literal", "positional", "named")) {
      assertThat(count(form, "v = #", "2026-03-01")).as(form + " =").isEqualTo(4);
      assertThat(count(form, "v <> #", "2026-03-01")).as(form + " <>").isEqualTo(2);
      assertThat(count(form, "v != #", "2026-03-01")).as(form + " !=").isEqualTo(2);
      assertThat(count(form, "v < #", "2026-03-01")).as(form + " <").isEqualTo(1);
      assertThat(count(form, "v <= #", "2026-03-01")).as(form + " <=").isEqualTo(5);
      assertThat(count(form, "v > #", "2026-03-01")).as(form + " >").isEqualTo(1);
      assertThat(count(form, "v >= #", "2026-03-01")).as(form + " >=").isEqualTo(5);
      assertThat(count(form, "v BETWEEN # AND #", "2026-03-01", "2026-03-01")).as(form + " BETWEEN the day").isEqualTo(4);
      assertThat(count(form, "v BETWEEN # AND #", "2026-02-28", "2026-03-02")).as(form + " BETWEEN three days").isEqualTo(6);
      assertThat(count(form, "v BETWEEN # AND #", "2026-03-02", "2026-03-05")).as(form + " BETWEEN later days").isEqualTo(1);
      assertThat(count(form, "v >= # AND v < #", "2026-03-01", "2026-03-02")).as(form + " >= AND <").isEqualTo(4);
      assertThat(count(form, "v > # AND v <= #", "2026-02-28", "2026-03-01")).as(form + " > AND <=").isEqualTo(4);
      assertThat(count(form, "v IN [#]", "2026-03-01")).as(form + " IN").isEqualTo(4);
      assertThat(count(form, "v IN [#, #]", "2026-02-28", "2026-03-01")).as(form + " IN two days").isEqualTo(5);
      assertThat(count(form, "v NOT IN [#]", "2026-03-01")).as(form + " NOT IN").isEqualTo(2);
      assertThat(count(form, "v <=> #", "2026-03-01")).as(form + " <=>").isEqualTo(4);
      // a day no record holds
      assertThat(count(form, "v = #", "2026-03-05")).as(form + " = no record").isZero();
      assertThat(count(form, "v IN [#]", "2026-03-05")).as(form + " IN no record").isZero();

      // the property in parentheses reads what the property reads
      assertThat(count(form, "(v) = #", "2026-03-01")).as(form + " (v) =").isEqualTo(4);
      assertThat(count(form, "(v) >= #", "2026-03-01")).as(form + " (v) >=").isEqualTo(5);
      assertThat(count(form, "(v) BETWEEN # AND #", "2026-03-01", "2026-03-01")).as(form + " (v) BETWEEN").isEqualTo(4);
      assertThat(count(form, "(v) IN [#]", "2026-03-01")).as(form + " (v) IN").isEqualTo(4);
      assertThat(count(form, "# = (v)", "2026-03-01")).as(form + " = (v) mirrored").isEqualTo(4);
      // a list that holds a text that is no date beside one that is
      assertThat(count(form, "v IN [#, #]", "not a date", "2026-03-01")).as(form + " IN with no date").isEqualTo(4);
      assertThat(count(form, "v NOT IN [#, #]", "not a date", "2026-03-01")).as(form + " NOT IN with no date").isEqualTo(2);

      // the text on the left
      assertThat(count(form, "# = v", "2026-03-01")).as(form + " = mirrored").isEqualTo(4);
      assertThat(count(form, "# <> v", "2026-03-01")).as(form + " <> mirrored").isEqualTo(2);
      assertThat(count(form, "# > v", "2026-03-01")).as(form + " > mirrored").isEqualTo(1);
      assertThat(count(form, "# >= v", "2026-03-01")).as(form + " >= mirrored").isEqualTo(5);
      assertThat(count(form, "# < v", "2026-03-01")).as(form + " < mirrored").isEqualTo(1);
      assertThat(count(form, "# <= v", "2026-03-01")).as(form + " <= mirrored").isEqualTo(5);
    }

    // a list that is a parameter
    try (final ResultSet rows = database.query("sql", "SELECT count(*) AS n FROM A WHERE k = 1 AND v IN ?", List.of("2026-03-01", "2026-03-02"))) {
      assertThat(rows.next().<Long>getProperty("n")).isEqualTo(5);
    }
    // the day read from the record is the day the condition answered
    try (final ResultSet rows = database.query("sql", "SELECT id FROM A WHERE k = 1 AND v = '2026-03-01' ORDER BY id")) {
      assertThat(rows.stream().map(row -> row.<Integer>getProperty("id")).toList()).containsExactly(1, 2, 3, 4);
    }
    try (final ResultSet rows = database.query("sql", "SELECT CASE v WHEN '2026-03-01' THEN 'day' ELSE 'other' END AS c FROM A ORDER BY id")) {
      assertThat(rows.stream().map(row -> row.<String>getProperty("c")).toList()).containsExactly("day", "day", "day", "day", "other",
          "other");
    }
    try (final ResultSet rows = database.query("sql", "SELECT CASE '2026-03-01' WHEN v THEN 'day' ELSE 'other' END AS c FROM A ORDER BY id")) {
      assertThat(rows.stream().map(row -> row.<String>getProperty("c")).toList()).containsExactly("day", "day", "day", "day", "other",
          "other");
    }

    // the texts of the rows of a sub-query
    database.command("sql", "CREATE DOCUMENT TYPE Texts").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Texts SET s = '2026-03-01'").close();
      database.command("sql", "INSERT INTO Texts SET s = '2026-03-02'").close();
      database.command("sql", "INSERT INTO Texts SET s = 'not a date'").close();
    });
    assertThat(countOf("A", "k = 1 AND v IN (SELECT s FROM Texts)")).as("IN a sub-query").isEqualTo(5);
    assertThat(countOf("A", "k = 1 AND v NOT IN (SELECT s FROM Texts)")).as("NOT IN a sub-query").isEqualTo(1);

    // a list read from the record is read again on every record
    database.command("sql", "CREATE DOCUMENT TYPE Lists").close();
    database.command("sql", "CREATE PROPERTY Lists.v DATE").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Lists SET v = ?, texts = ['2026-03-01', 'x']", valueOf(implementation, DAY)).close();
      database.command("sql", "INSERT INTO Lists SET v = ?, texts = ['2026-03-02', 'x']", valueOf(implementation, DAY)).close();
      database.command("sql", "INSERT INTO Lists SET v = ?, texts = ['x', '2026-03-02']", valueOf(implementation, DAY.plusDays(1))).close();
      database.command("sql", "INSERT INTO Lists SET v = ?, texts = ['x']", valueOf(implementation, DAY)).close();
    });
    assertThat(countOf("Lists", "v IN texts")).as("IN a list of the record").isEqualTo(2);
    assertThat(countOf("Lists", "v NOT IN texts")).as("NOT IN a list of the record").isEqualTo(2);

    // an UPDATE and a DELETE find the records the SELECT finds
    database.transaction(() -> {
      try (final ResultSet updated = database.command("sql", "UPDATE A SET k = 2 WHERE v = '2026-03-01'")) {
        assertThat(updated.next().<Number>getProperty("count").longValue()).as("UPDATE").isEqualTo(4);
      }
      try (final ResultSet deleted = database.command("sql", "DELETE FROM A WHERE v >= '2026-03-01' AND k = 2")) {
        assertThat(deleted.next().<Number>getProperty("count").longValue()).as("DELETE").isEqualTo(4);
      }
    });
    assertThat(countOf("A", "v <> '2026-03-01'")).isEqualTo(2);
  }

  /**
   * A text with a time of day is cut to its day, as it is when it is written into the property, and as the default
   * {@link LocalDate} reads it.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("dayImplementationsZonesAndIndexes")
  void aTextWithATimeOfDayIsItsDay(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    insertDays(implementation);

    for (final String form : List.of("literal", "positional", "named"))
      for (final String text : List.of("2026-03-01 00:00:00", "2026-03-01 10:00:00", "2026-03-01 23:59:59", "2026-03-01T23:59:59")) {
        final String what = form + " " + text;
        assertThat(count(form, "v = #", text)).as(what + " =").isEqualTo(4);
        assertThat(count(form, "v <> #", text)).as(what + " <>").isEqualTo(2);
        assertThat(count(form, "v < #", text)).as(what + " <").isEqualTo(1);
        assertThat(count(form, "v <= #", text)).as(what + " <=").isEqualTo(5);
        assertThat(count(form, "v > #", text)).as(what + " >").isEqualTo(1);
        assertThat(count(form, "v >= #", text)).as(what + " >=").isEqualTo(5);
        assertThat(count(form, "v BETWEEN # AND #", text, text)).as(what + " BETWEEN").isEqualTo(4);
        assertThat(count(form, "v IN [#]", text)).as(what + " IN").isEqualTo(4);
        assertThat(count(form, "# = v", text)).as(what + " = mirrored").isEqualTo(4);
      }
  }

  /**
   * A text with an offset names an instant, which no zone of the JVM moves. It is the day that text is stored as: the UTC day of the
   * instant for the two classes that hold one, so a record written with a text is found by the same text.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void aTextWithAnOffsetIsTheDayItIsStoredAs(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    insertDays(implementation);
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 7, k = 1, v = '2026-03-01T23:30:00-11:00'").close());

    for (final String form : List.of("literal", "positional")) {
      // half past eleven in the evening at -11:00 is the morning of the day after in UTC
      assertThat(count(form, "v = #", "2026-03-01T23:30:00-11:00")).as(form + " =").isEqualTo(2);
      assertThat(count(form, "v > #", "2026-03-01T23:30:00-11:00")).as(form + " >").isZero();
      assertThat(count(form, "v >= #", "2026-03-01T23:30:00-11:00")).as(form + " >=").isEqualTo(2);
      assertThat(count(form, "v IN [#]", "2026-03-01T23:30:00-11:00")).as(form + " IN").isEqualTo(2);
      assertThat(count(form, "v = #", "2026-03-01T00:30:00+14:00")).as(form + " = the day before").isEqualTo(1);
      assertThat(count(form, "v = #", "2026-03-01T10:00:00Z")).as(form + " = Z").isEqualTo(4);
    }
  }

  /** The text is read with the formats of the schema, and a text that is an integral number as the count of days a DATE reads. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void aTextIsReadAsAWriteReadsIt(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    insertDays(implementation);
    assertThat(count("literal", "v = #", String.valueOf(DAY.toEpochDay()))).as("a count of days").isEqualTo(4);
    assertThat(count("literal", "v = #", "not a date")).as("no date").isZero();
    assertThat(count("literal", "v <> #", "not a date")).as("no date").isEqualTo(6);
    assertThat(count("literal", "v > #", "not a date")).as("no date").isZero();
    assertThat(count("literal", "v IN [#]", "not a date")).as("no date").isZero();

    database.getSchema().setDateFormat("dd/MM/yyyy");
    database.getSchema().setDateTimeFormat("dd/MM/yyyy HH:mm");
    for (final String text : List.of("01/03/2026", "01/03/2026 23:30")) {
      assertThat(count("literal", "v = #", text)).as(text + " =").isEqualTo(4);
      assertThat(count("positional", "v <= #", text)).as(text + " <=").isEqualTo(5);
      assertThat(count("named", "v BETWEEN # AND #", text, text)).as(text + " BETWEEN").isEqualTo(4);
    }
  }

  /** The zone of the database does not move the day either. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void theZoneOfTheDatabaseDoesNotMoveTheDay(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    insertDays(implementation);
    for (final String databaseZone : List.of("Asia/Tokyo", "Pacific/Honolulu")) {
      database.getSchema().setTimeZone(TimeZone.getTimeZone(databaseZone));
      assertThat(count("literal", "v = #", "2026-03-01")).as(databaseZone).isEqualTo(4);
      assertThat(count("positional", "v >= #", "2026-03-01 23:30:00")).as(databaseZone).isEqualTo(5);
    }
  }

  /**
   * A DATETIME held as a {@link Date} keeps the instant its text names in the zone of the JVM, also next to a DATE compared with the
   * same text in the same statement.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void aDateTimeKeepsItsInstant(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    final Class<?> javaClass = classOf(implementation);
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(javaClass);
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(javaClass);
    database.command("sql", "CREATE PROPERTY A.t DATETIME").close();
    if (!"none".equals(index))
      database.command("sql", "CREATE INDEX ON A (t) " + index.substring(index.lastIndexOf(' ') + 1)).close();

    final TimeZone jvm = TimeZone.getTimeZone(zone);
    database.transaction(() -> {
      // the midnight of the JVM, and the midnight of UTC, of the same day
      database.command("sql", "INSERT INTO A SET id = 1, k = 1, v = '2026-03-01', t = '2026-03-01 00:00:00'").close();
      database.command("sql", "INSERT INTO A SET id = 2, k = 1, v = '2026-03-01', t = ?",
          new Date(DAY.atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli())).close();
      database.command("sql", "INSERT INTO A SET id = 3, k = 1, v = '2026-03-02', t = '2026-03-01 00:00:00'").close();
    });
    final int offset = jvm.getOffset(DAY.atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli());
    final int atJvmMidnight = offset == 0 ? 3 : 2;

    for (final String form : List.of("literal", "positional", "named")) {
      assertThat(count(form, "t = #", "2026-03-01 00:00:00")).as(form + " t =").isEqualTo(atJvmMidnight);
      assertThat(count(form, "t = #", "2026-03-01")).as(form + " t = a day").isEqualTo(atJvmMidnight);
      assertThat(count(form, "# = t", "2026-03-01")).as(form + " t = a day, mirrored").isEqualTo(atJvmMidnight);
      assertThat(count(form, "t IN [#]", "2026-03-01")).as(form + " t IN").isEqualTo(atJvmMidnight);
      assertThat(count(form, "t BETWEEN # AND #", "2026-03-01", "2026-03-01")).as(form + " t BETWEEN").isEqualTo(atJvmMidnight);
      // the midnight of UTC is after the midnight of a JVM east of it, and before the one of a JVM west of it
      assertThat(count(form, "t >= #", "2026-03-01")).as(form + " t >=").isEqualTo(offset >= 0 ? 3 : 2);
      assertThat(count(form, "t <= #", "2026-03-01")).as(form + " t <=").isEqualTo(offset <= 0 ? 3 : 2);
      assertThat(count(form, "t > #", "2026-03-01")).as(form + " t >").isEqualTo(offset > 0 ? 1 : 0);
      assertThat(count(form, "t < #", "2026-03-01")).as(form + " t <").isEqualTo(offset < 0 ? 1 : 0);
      // the same text against the DATE and against the DATETIME
      assertThat(count(form, "v = # AND t = #", "2026-03-01", "2026-03-01")).as(form + " v AND t").isEqualTo(atJvmMidnight - 1);
      assertThat(count(form, "t = # AND v = #", "2026-03-01", "2026-03-01")).as(form + " t AND v").isEqualTo(atJvmMidnight - 1);
      assertThat(count(form, "v = # OR t = #", "2026-03-02", "2026-03-01")).as(form + " v OR t").isEqualTo(atJvmMidnight == 3 ? 3 : 2);
    }
    // a row that answers v from a value of its own, the DATETIME, and not from its record
    assertThat(countOf("(SELECT *, t AS v FROM A)", "v = '2026-03-01'")).as("a projection over the record").isEqualTo(atJvmMidnight);
  }

  /**
   * An entry of a seek widened for a number is checked against the condition on its keys, with no record: the text is the day there
   * too, or the check drops the entry the seek found.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("implementationsAndZones")
  void theKeysOfAWidenedSeekAreCheckedAsTheRecordIs(final String implementation, final String zone) {
    declare(implementation, zone, "none");
    database.command("sql", "CREATE PROPERTY A.m DECIMAL").close();
    database.command("sql", "CREATE DOCUMENT TYPE Plain").close();
    database.command("sql", "CREATE PROPERTY Plain.v DATE").close();
    database.command("sql", "CREATE PROPERTY Plain.m DECIMAL").close();
    database.command("sql", "CREATE INDEX ON A (v, m) NOTUNIQUE").close();
    database.transaction(() -> {
      for (final String type : List.of("A", "Plain")) {
        database.command("sql", "INSERT INTO " + type + " SET v = ?, m = 0.3", valueOf(implementation, DAY)).close();
        database.command("sql", "INSERT INTO " + type + " SET v = ?, m = 0.3", valueOf(implementation, DAY.plusDays(1))).close();
        database.command("sql", "INSERT INTO " + type + " SET v = ?, m = 0.5", valueOf(implementation, DAY)).close();
      }
    });
    for (final Object number : new Object[] { 0.3d, 0.3f, new BigDecimal("0.3") })
      for (final String condition : List.of("v = '2026-03-01' AND m = ?", "v = '2026-03-01' AND m >= ?", "v >= '2026-03-01' AND m = ?"))
        assertThat(countOf("A", condition, number)).as(condition + " with " + number.getClass().getSimpleName()).isEqualTo(
            countOf("Plain", condition, number));
    assertThat(countOf("A", "v = '2026-03-01' AND m = ?", new BigDecimal("0.3"))).isEqualTo(1);
  }

  static List<Object[]> implementationsAndZones() {
    final List<Object[]> cases = new ArrayList<>();
    for (final String implementation : IMPLEMENTATIONS)
      for (final String zone : ZONES)
        cases.add(new Object[] { implementation, zone });
    return cases;
  }

  /** A property nothing declares holds what it was given: a text compared with it is read as it was. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void anUndeclaredPropertyIsNotADate(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    final Class<?> javaClass = classOf(implementation);
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(javaClass);
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(javaClass);
    final Date jvmMidnight = Date.from(DAY.atStartOfDay(TimeZone.getTimeZone(zone).toZoneId()).toInstant());
    database.transaction(() -> database.command("sql", "INSERT INTO A SET id = 1, k = 1, v = '2026-03-01', u = ?", jvmMidnight).close());
    assertThat(count("literal", "u = #", "2026-03-01")).isEqualTo(1);
    assertThat(count("positional", "u >= #", "2026-03-01")).isEqualTo(1);
  }

  /** The property of a supertype, of an embedded document and of a projection is the DATE it is declared as. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void theDeclarationIsFoundWhereverThePropertyIs(final String implementation, final String zone, final String index) {
    declare(implementation, zone, index);
    database.command("sql", "CREATE DOCUMENT TYPE B EXTENDS A").close();
    database.command("sql", "CREATE DOCUMENT TYPE Holder").close();
    database.command("sql", "CREATE PROPERTY Holder.a EMBEDDED OF A").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO B SET id = 1, k = 1, v = '2026-03-01'").close();
      database.command("sql", "INSERT INTO A SET id = 2, k = 1, v = '2026-03-01'").close();
      database.command("sql", "INSERT INTO A SET id = 3, k = 1, v = '2026-03-02'").close();
      database.command("sql", "INSERT INTO Holder SET a = {\"@type\": \"A\", \"id\": 4, \"k\": 1, \"v\": \"2026-03-01\"}").close();
      database.command("sql", "INSERT INTO Holder SET a = {\"@type\": \"A\", \"id\": 5, \"k\": 1, \"v\": \"2026-03-02\"}").close();
    });

    assertThat(count("literal", "v = #", "2026-03-01")).as("polymorphic").isEqualTo(2);
    assertThat(countOf("B", "v = '2026-03-01'")).as("the subtype").isEqualTo(1);
    assertThat(countOf("B", "v >= ?", "2026-03-01")).as("the subtype").isEqualTo(1);
    assertThat(countOf("Holder", "a.v = '2026-03-01'")).as("embedded").isEqualTo(1);
    assertThat(countOf("Holder", "a.v <= ?", "2026-03-01")).as("embedded").isEqualTo(1);
    assertThat(countOf("Holder", "a.v IN ['2026-03-01']")).as("embedded").isEqualTo(1);
    assertThat(countOf("Holder", "a.v BETWEEN '2026-03-01' AND '2026-03-01'")).as("embedded").isEqualTo(1);
    assertThat(countOf("(SELECT FROM A)", "v = '2026-03-01'")).as("a sub-query of records").isEqualTo(2);
  }

  /**
   * In openCypher a string is no date, and for these two classes it answered no record, in any zone: the lookups it shares with SQL
   * still answer nothing for a text, as its scan does.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("instantImplementationsZonesAndIndexes")
  void openCypherDoesNotReadATextAsADate(final String implementation, final String zone, final String index) {
    TimeZone.setDefault(TimeZone.getTimeZone(zone));
    database.getSchema().setTimeZone(TimeZone.getTimeZone(zone));
    use(implementation);
    database.command("sql", "CREATE VERTEX TYPE A").close();
    database.command("sql", "CREATE PROPERTY A.id INTEGER").close();
    database.command("sql", "CREATE PROPERTY A.k INTEGER").close();
    database.command("sql", "CREATE PROPERTY A.v DATE").close();
    createIndex(index);
    database.transaction(() -> {
      database.command("sql", "INSERT INTO A SET id = 1, k = 1, v = ?", valueOf(implementation, DAY)).close();
      database.command("sql", "INSERT INTO A SET id = 2, k = 1, v = ?", valueOf(implementation, DAY.plusDays(1))).close();
    });

    for (final String condition : List.of("n.v = '2026-03-01'", "n.v = $text", "n.v IN ['2026-03-01']", "n.k = 1 AND n.v = '2026-03-01'"))
      try (final ResultSet rows = database.query("opencypher", "MATCH (n:A) WHERE " + condition + " RETURN count(n) AS n",
          Map.of("text", "2026-03-01"))) {
        assertThat(rows.next().<Number>getProperty("n").longValue()).as(condition).isZero();
      }
    try (final ResultSet rows = database.query("opencypher", "MATCH (n:A {v: '2026-03-01'}) RETURN count(n) AS n")) {
      assertThat(rows.next().<Number>getProperty("n").longValue()).isZero();
    }
    try (final ResultSet rows = database.query("opencypher", "MATCH (n:A) WHERE n.v = date('2026-03-01') RETURN count(n) AS n")) {
      assertThat(rows.next().<Number>getProperty("n").longValue()).isEqualTo(1);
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
    database.command("sql", "CREATE PROPERTY A.k INTEGER").close();
    database.command("sql", "CREATE PROPERTY A.v DATE").close();
    createIndex(index);
  }

  private void createIndex(final String index) {
    if ("none".equals(index))
      return;
    final int space = index.indexOf(' ');
    if (space < 0)
      database.command("sql", "CREATE INDEX ON A (v) " + index).close();
    else
      database.command("sql", "CREATE INDEX ON A (" + index.substring(0, space) + ") " + index.substring(space + 1)).close();
  }

  private void use(final String implementation) {
    final Class<?> javaClass = classOf(implementation);
    GlobalConfiguration.DATE_IMPLEMENTATION.setValue(javaClass);
    ((DatabaseInternal) database).getSerializer().setDateImplementation(javaClass);
  }

  /** Four records of the day, one of the day before and one of the day after, written as values of the class of the setting. */
  private void insertDays(final String implementation) {
    database.transaction(() -> {
      for (int id = 1; id <= 4; ++id)
        database.command("sql", "INSERT INTO A SET id = ?, k = 1, v = ?", id, valueOf(implementation, DAY)).close();
      database.command("sql", "INSERT INTO A SET id = 5, k = 1, v = ?", valueOf(implementation, DAY.minusDays(1))).close();
      database.command("sql", "INSERT INTO A SET id = 6, k = 1, v = ?", valueOf(implementation, DAY.plusDays(1))).close();
    });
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

  /**
   * The records of A that {@code condition} answers, with {@code k = 1} before it so that a composite index is used too. Each
   * {@code #} of the condition is one of the texts, written as a literal, as a positional parameter or as a named one.
   */
  private long count(final String form, final String condition, final String... texts) {
    final StringBuilder sql = new StringBuilder("SELECT count(*) AS n FROM A WHERE k = 1 AND ");
    final Map<String, Object> named = new HashMap<>();
    int text = 0;
    for (int i = 0; i < condition.length(); ++i) {
      final char c = condition.charAt(i);
      if (c != '#')
        sql.append(c);
      else if ("literal".equals(form))
        sql.append('\'').append(texts[text++]).append('\'');
      else if ("positional".equals(form)) {
        sql.append('?');
        ++text;
      } else {
        sql.append(":p").append(text);
        named.put("p" + text, texts[text++]);
      }
    }
    try (final ResultSet rows = "named".equals(form) ?
        database.query("sql", sql.toString(), named) :
        "positional".equals(form) ? database.query("sql", sql.toString(), (Object[]) texts) : database.query("sql", sql.toString())) {
      return rows.next().<Long>getProperty("n");
    }
  }

  private long countOf(final String target, final String condition, final Object... values) {
    try (final ResultSet rows = database.query("sql", "SELECT count(*) AS n FROM " + target + " WHERE " + condition, values)) {
      return rows.next().<Long>getProperty("n");
    }
  }
}
