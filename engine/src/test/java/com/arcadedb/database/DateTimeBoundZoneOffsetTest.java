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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15352: the MIN and MAX of a property whose values are held as a {@link LocalDateTime} (DATETIME_SECOND, DATETIME_MICROS,
 * DATETIME_NANOS, and DATETIME under the default {@code arcadedb.dateTimeImplementation=java.time.LocalDateTime}) or a
 * {@link LocalDate} (DATE) were compared as {@link Date}s: the bound text was read in the database's zone, the stored value as a
 * UTC wall clock. On a database whose zone is not UTC the same text named two instants an offset apart, so a value equal to its
 * bound was refused on one side and a value past it was accepted on the other.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DateTimeBoundZoneOffsetTest extends TestHelper {
  private static final String MIN = "2020-01-01 00:00:00";
  private static final String MAX = "2020-01-01 12:00:00";

  static Stream<Arguments> zonesAndTypes() {
    return Stream.of("Europe/Rome", "America/New_York", "Asia/Tokyo", "America/Los_Angeles")
        .flatMap(zone -> Stream.of("DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS").map(type -> Arguments.of(zone, type)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("zonesAndTypes")
  void aValueGivenAsTextIsComparedWithTheBoundInTheFrameItIsStoredIn(final String zone, final String type) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    declare(type);

    assertThat(insert(MIN)).as("the MIN itself").isTrue();
    assertThat(insert(MAX)).as("the MAX itself").isTrue();
    assertThat(insert("2020-01-01 06:00:00")).as("between").isTrue();

    assertThat(insert("2019-12-31 23:59:59")).as("one second below the MIN").isFalse();
    assertThat(insert("2020-01-01 12:00:01")).as("one second above the MAX").isFalse();
    assertThat(insert("2019-12-31 20:00:00")).as("hours below the MIN").isFalse();
    assertThat(insert("2020-01-01 15:00:00")).as("hours above the MAX").isFalse();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("zonesAndTypes")
  void aValueGivenAsALocalDateTimeIsComparedWithTheBoundAsItsWallClock(final String zone, final String type) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    declare(type);

    assertThat(save(LocalDateTime.of(2020, 1, 1, 0, 0, 0))).as("the MIN itself").isTrue();
    assertThat(save(LocalDateTime.of(2020, 1, 1, 12, 0, 0))).as("the MAX itself").isTrue();
    assertThat(save(LocalDateTime.of(2019, 12, 31, 23, 59, 59))).as("one second below the MIN").isFalse();
    assertThat(save(LocalDateTime.of(2020, 1, 1, 12, 0, 1))).as("one second above the MAX").isFalse();
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York" })
  void theSubSecondDigitsOfTheIssueAreComparedInTheSameFrame(final String zone) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.at DATETIME_NANOS");
    database.command("sql", "ALTER PROPERTY T.at MIN '2020-01-01 00:00:00.000000500'");
    database.command("sql", "ALTER PROPERTY T.at MAX '2020-01-01 00:00:00.000000900'");

    assertThat(insert("2020-01-01 00:00:00.000000900")).as("the MAX itself, the reproduction of the issue").isTrue();
    assertThat(insert("2020-01-01 00:00:00.000000500")).as("the MIN itself").isTrue();
    assertThat(insert("2020-01-01 00:00:00.000000901")).as("one nanosecond above the MAX").isFalse();
    assertThat(insert("2020-01-01 00:00:00.000000499")).as("one nanosecond below the MIN").isFalse();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("zonesAndTypes")
  void aBoundSetOverStoredRecordsIsCheckedInTheSameFrame(final String zone, final String type) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.at " + type);
    assertThat(insert(MIN)).isTrue();
    assertThat(insert(MAX)).isTrue();

    // the stored values are exactly the bounds: accepted
    database.command("sql", "ALTER PROPERTY T.at MIN '" + MIN + "'");
    database.command("sql", "ALTER PROPERTY T.at MAX '" + MAX + "'");
    assertThat(database.getSchema().getType("T").getProperty("at").getMax()).isEqualTo(MAX);

    // a stored value one second past the bound, on either side: refused
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.at MAX '2020-01-01 11:59:59'"))
        .isInstanceOf(ValidationException.class);
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.at MIN '2020-01-01 00:00:01'"))
        .isInstanceOf(ValidationException.class);
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York" })
  void aDatetimeHeldAsALocalDateTimeIsComparedInTheSameFrame(final String zone) {
    // java.time.LocalDateTime is the default datetime implementation
    assertThat(((DatabaseInternal) database).getSerializer().getDateTimeImplementation()).isEqualTo(LocalDateTime.class);
    database.getSchema().setZoneId(ZoneId.of(zone));
    declare("DATETIME");

    assertThat(insert(MIN)).as("the MIN itself").isTrue();
    assertThat(insert(MAX)).as("the MAX itself").isTrue();
    assertThat(insert("2019-12-31 23:59:59")).as("one second below the MIN").isFalse();
    assertThat(insert("2020-01-01 12:00:01")).as("one second above the MAX").isFalse();
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York" })
  void aDatetimeHeldAsADateKeepsItsBoundsExact(final String zone) {
    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.getSerializer().setDateTimeImplementation(Date.class);
    try {
      database.getSchema().setZoneId(ZoneId.of(zone));
      declare("DATETIME");

      assertThat(insert(MIN)).as("the MIN itself").isTrue();
      assertThat(insert(MAX)).as("the MAX itself").isTrue();
      assertThat(insert("2019-12-31 23:59:59")).as("one second below the MIN").isFalse();
      assertThat(insert("2020-01-01 12:00:01")).as("one second above the MAX").isFalse();
    } finally {
      internal.getSerializer().setDateTimeImplementation(LocalDateTime.class);
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York" })
  void anEpochMillisecondBoundIsStillAnInstant(final String zone) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.at DATETIME_MICROS");
    // 2020-01-01T12:00:00Z
    database.command("sql", "ALTER PROPERTY T.at MAX '1577880000000'");

    assertThat(save(LocalDateTime.of(2020, 1, 1, 12, 0, 0))).as("the MAX itself, as a UTC wall clock").isTrue();
    assertThat(save(LocalDateTime.of(2020, 1, 1, 12, 0, 0, 1_000))).as("one microsecond above the MAX").isFalse();
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York", "Asia/Tokyo", "America/Los_Angeles" })
  void aDateHeldAsALocalDateIsComparedWithTheBoundAsTheDayWritten(final String zone) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    declare("DATE", "2020-01-01", "2020-01-31");

    assertThat(insert("2020-01-01")).as("the MIN itself").isTrue();
    assertThat(insert("2020-01-31")).as("the MAX itself").isTrue();
    assertThat(insert("2020-01-15")).as("between").isTrue();
    assertThat(insert("2019-12-31")).as("one day below the MIN").isFalse();
    assertThat(insert("2020-02-01")).as("one day above the MAX").isFalse();
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York" })
  void aDateHeldAsALocalDateTimeIsComparedWithTheBoundAsTheDayWritten(final String zone) {
    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.getSerializer().setDateImplementation(LocalDateTime.class);
    try {
      database.getSchema().setZoneId(ZoneId.of(zone));
      declare("DATE", "2020-01-01", "2020-01-31");

      assertThat(insert("2020-01-01")).as("the MIN itself").isTrue();
      assertThat(insert("2020-01-31")).as("the MAX itself").isTrue();
      assertThat(insert("2019-12-31")).as("one day below the MIN").isFalse();
      assertThat(insert("2020-02-01")).as("one day above the MAX").isFalse();
    } finally {
      internal.getSerializer().setDateImplementation(LocalDate.class);
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "Europe/Rome", "America/New_York" })
  void aBoundWithAnOffsetNamesTheInstantTheWritePathStores(final String zone) {
    database.getSchema().setZoneId(ZoneId.of(zone));
    // 12:00 UTC: a value written with the same text, or as the UTC wall clock, is the bound itself
    declare("DATETIME_MICROS", "2020-01-01T00:00:00Z", "2020-01-01T13:00:00+01:00");

    assertThat(insert("2020-01-01T13:00:00+01:00")).as("the MAX itself, the same text").isTrue();
    assertThat(save(LocalDateTime.of(2020, 1, 1, 12, 0, 0))).as("the MAX itself, as a UTC wall clock").isTrue();
    assertThat(save(LocalDateTime.of(2020, 1, 1, 12, 0, 0, 1_000))).as("one microsecond above the MAX").isFalse();
    assertThat(insert("2020-01-01T00:00:00Z")).as("the MIN itself").isTrue();
    assertThat(save(LocalDateTime.of(2019, 12, 31, 23, 59, 59))).as("one second below the MIN").isFalse();
  }

  private void declare(final String type) {
    declare(type, MIN, MAX);
  }

  private void declare(final String type, final String min, final String max) {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.at " + type);
    database.command("sql", "ALTER PROPERTY T.at MIN '" + min + "'");
    database.command("sql", "ALTER PROPERTY T.at MAX '" + max + "'");
  }

  private boolean insert(final String text) {
    try {
      database.transaction(() -> database.command("sql", "INSERT INTO T SET at = ?", text));
      return true;
    } catch (final ValidationException e) {
      return false;
    }
  }

  private boolean save(final Object value) {
    try {
      database.transaction(() -> database.newDocument("T").set("at", value).save());
      return true;
    } catch (final ValidationException e) {
      return false;
    }
  }
}
