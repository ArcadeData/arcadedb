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
package com.arcadedb.function.sql.time;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code date(<millis>)} reads the instant as a UTC wall clock, like a DATETIME property, {@code date(<text>, <format>)} and
 * {@code sysdate()}, whatever the zone of the JVM: {@code asLong()} returns the number it was given and the text is that
 * instant in UTC.
 */
class SqlDateFromMillisZoneTest extends TestHelper {
  private static final String[] ZONES = { "UTC", "America/New_York", "Asia/Kolkata", "Pacific/Auckland" };
  private static final long[]   MILLIS = { 0L, 1577836800000L, 1720000000000L, 1710000000000L, -1000L };

  private TimeZone saved;

  @BeforeEach
  void saveZone() {
    saved = TimeZone.getDefault();
  }

  @AfterEach
  void restoreZone() {
    TimeZone.setDefault(saved);
  }

  @Test
  void asLongReturnsTheMillisItWasGiven() {
    for (final String zone : ZONES) {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      for (final long millis : MILLIS)
        assertThat(single("SELECT date(" + millis + ").asLong() AS v", "v")).as(zone + " " + millis).isEqualTo(millis);
    }
  }

  @Test
  void formatShowsTheInstantInUtc() {
    for (final String zone : ZONES) {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      assertThat(single("SELECT date(1577836800000).format('yyyy-MM-dd HH:mm:ss') AS v", "v")).as(zone).isEqualTo("2020-01-01 00:00:00");
      assertThat(single("SELECT date(1720000000000).format('yyyy-MM-dd HH:mm:ss') AS v", "v")).as(zone).isEqualTo("2024-07-03 09:46:40");
    }
  }

  @Test
  void theNumberFormAgreesWithTheDateTimePropertyAndTheTextForm() {
    database.command("sql", "CREATE DOCUMENT TYPE DT");
    database.command("sql", "CREATE PROPERTY DT.t DATETIME");
    database.transaction(() -> database.command("sql", "INSERT INTO DT SET t = 1577836800000"));
    for (final String zone : ZONES) {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      final long property = (Long) single("SELECT t.asLong() AS v FROM DT", "v");
      assertThat(single("SELECT date(1577836800000).asLong() AS v", "v")).as(zone).isEqualTo(property);
      assertThat(single("SELECT date('2020-01-01 00:00:00', 'yyyy-MM-dd HH:mm:ss').asLong() AS v", "v")).as(zone).isEqualTo(property);
    }
  }

  private Object single(final String sql, final String column) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final Result row = rs.next();
      return row.getProperty(column);
    }
  }
}
