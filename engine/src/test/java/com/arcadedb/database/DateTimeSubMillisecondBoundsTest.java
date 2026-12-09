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
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The MIN and MAX of a DATETIME_MICROS or DATETIME_NANOS property were compared as {@code java.util.Date}s, so a value within the
 * same millisecond as its bound was accepted on either side of it: with a MAX of {@code .000000900} the value {@code .000000901}
 * (or {@code .000999999}) was stored, with a MIN of {@code .000000500} the value {@code .000000499} was.
 */
class DateTimeSubMillisecondBoundsTest extends TestHelper {
  private static final String MIN_NANOS  = "2020-01-01 00:00:00.000000500";
  private static final String MAX_NANOS  = "2020-01-01 00:00:00.000000900";
  private static final String MIN_MICROS = "2020-01-01 00:00:00.000500";
  private static final String MAX_MICROS = "2020-01-01 00:00:00.000900";

  /**
   * The bounds are read in the database's zone and the values below are written as UTC instants, so the database is pinned to UTC:
   * this test is about the digits below the millisecond, not about the zone, and must not depend on the zone of the JVM running it.
   */
  @Override
  protected void beginTest() {
    database.getSchema().setZoneId(ZoneOffset.UTC);
  }

  @Test
  void nanosecondBoundsAreEnforcedBelowTheMillisecond() {
    database.command("sql", "CREATE DOCUMENT TYPE Nanos");
    database.command("sql", "CREATE PROPERTY Nanos.at DATETIME_NANOS");
    database.command("sql", "ALTER PROPERTY Nanos.at MIN '" + MIN_NANOS + "'");
    database.command("sql", "ALTER PROPERTY Nanos.at MAX '" + MAX_NANOS + "'");

    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 500))).as("the MIN itself").isTrue();
    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 900))).as("the MAX itself").isTrue();
    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 700))).as("between").isTrue();

    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 499))).as("one nanosecond below the MIN").isFalse();
    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 901))).as("one nanosecond above the MAX").isFalse();
    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 999_999))).as("last nanosecond of the millisecond").isFalse();
    assertThat(save("Nanos", LocalDateTime.of(2019, 12, 31, 23, 59, 59, 999_999_999))).as("a millisecond below").isFalse();
    assertThat(save("Nanos", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 1_000_000))).as("the next millisecond").isFalse();
  }

  @Test
  void aBoundAndAValueGivenAsTextAreComparedTheSameWay() {
    database.command("sql", "CREATE DOCUMENT TYPE Text");
    database.command("sql", "CREATE PROPERTY Text.at DATETIME_NANOS");
    database.command("sql", "ALTER PROPERTY Text.at MAX '" + MAX_NANOS + "'");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Text SET at = '2020-01-01 00:00:00.000000901'")))
        .isInstanceOf(ValidationException.class);
    database.transaction(() -> database.command("sql", "INSERT INTO Text SET at = '2020-01-01 00:00:00.000000900'"));
  }

  @Test
  void microsecondBoundsAreEnforcedBelowTheMillisecond() {
    database.command("sql", "CREATE DOCUMENT TYPE Micros");
    database.command("sql", "CREATE PROPERTY Micros.at DATETIME_MICROS");
    database.command("sql", "ALTER PROPERTY Micros.at MIN '" + MIN_MICROS + "'");
    database.command("sql", "ALTER PROPERTY Micros.at MAX '" + MAX_MICROS + "'");

    assertThat(save("Micros", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 500_000))).as("the MIN itself").isTrue();
    assertThat(save("Micros", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 900_000))).as("the MAX itself").isTrue();

    assertThat(save("Micros", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 499_000))).as("one microsecond below the MIN").isFalse();
    assertThat(save("Micros", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 901_000))).as("one microsecond above the MAX").isFalse();
  }

  @Test
  void aBoundAddedOverStoredRecordsIsCheckedBelowTheMillisecondToo() {
    database.command("sql", "CREATE DOCUMENT TYPE Stored");
    database.command("sql", "CREATE PROPERTY Stored.at DATETIME_NANOS");
    assertThat(save("Stored", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 1))).isTrue();
    assertThat(save("Stored", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 2))).isTrue();

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Stored.at MAX '2020-01-01 00:00:00.000000001'"))
        .isInstanceOf(ValidationException.class);
  }

  @Test
  void aMillisecondTypeKeepsItsBoundsExact() {
    database.command("sql", "CREATE DOCUMENT TYPE Millis");
    database.command("sql", "CREATE PROPERTY Millis.at DATETIME");
    database.command("sql", "ALTER PROPERTY Millis.at MAX '2020-01-01 00:00:00.001'");

    assertThat(save("Millis", new Date(1_577_836_800_001L))).as("the MAX itself").isTrue();
    assertThat(save("Millis", new Date(1_577_836_800_002L))).as("one millisecond above the MAX").isFalse();
  }

  @Test
  void aValueWithNoDigitsBelowTheMillisecondIsComparedAsZeroOfThem() {
    database.command("sql", "CREATE DOCUMENT TYPE MillisValueMin");
    database.command("sql", "CREATE PROPERTY MillisValueMin.at DATETIME_NANOS");
    database.command("sql", "ALTER PROPERTY MillisValueMin.at MIN '" + MIN_NANOS + "'");

    assertThat(save("MillisValueMin", new Date(1_577_836_800_000L))).as("a Date in the millisecond of the MIN, before it").isFalse();
    assertThat(save("MillisValueMin", 1_577_836_800_000L)).as("milliseconds in the millisecond of the MIN, before it").isFalse();
    assertThat(save("MillisValueMin", new Date(1_577_836_800_001L))).as("a Date in the next millisecond").isTrue();

    database.command("sql", "CREATE DOCUMENT TYPE MillisValueMax");
    database.command("sql", "CREATE PROPERTY MillisValueMax.at DATETIME_NANOS");
    database.command("sql", "ALTER PROPERTY MillisValueMax.at MAX '" + MAX_NANOS + "'");

    assertThat(save("MillisValueMax", new Date(1_577_836_800_000L))).as("a Date in the millisecond of the MAX, before it").isTrue();
    assertThat(save("MillisValueMax", 1_577_836_800_000L)).as("milliseconds in the millisecond of the MAX, before it").isTrue();
    assertThat(save("MillisValueMax", new Date(1_577_836_800_001L))).as("a Date in the next millisecond").isFalse();
  }

  @Test
  void aNanosecondBoundOnAMicrosecondPropertyIsComparedAtItsNanoseconds() {
    database.command("sql", "CREATE DOCUMENT TYPE MicrosNanoBound");
    database.command("sql", "CREATE PROPERTY MicrosNanoBound.at DATETIME_MICROS");
    database.command("sql", "ALTER PROPERTY MicrosNanoBound.at MAX '" + MAX_NANOS + "'");

    assertThat(save("MicrosNanoBound", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 0))).as("below the MAX").isTrue();
    assertThat(save("MicrosNanoBound", LocalDateTime.of(2020, 1, 1, 0, 0, 0, 1_000))).as("the first microsecond above the MAX").isFalse();
  }

  private boolean save(final String type, final Object value) {
    try {
      database.transaction(() -> database.newDocument(type).set("at", value).save());
      return true;
    } catch (final ValidationException e) {
      return false;
    }
  }
}
