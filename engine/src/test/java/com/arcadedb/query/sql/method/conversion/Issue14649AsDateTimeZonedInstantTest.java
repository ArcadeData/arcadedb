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
package com.arcadedb.query.sql.method.conversion;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.DateUtils;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14649: with {@code arcadedb.dateTimeImplementation} set to {@code java.time.ZonedDateTime} or {@code java.time.Instant},
 * {@code number.asDateTime()} answered the number, and {@code date()}, {@code sysdate()} and {@code string.asDateTime()} answered
 * a {@code LocalDateTime}. {@code DateUtils.getDate()} had no arm for these two classes. Each call now answers the configured
 * class, at the same instant, with a zone-less value read at UTC.
 */
class Issue14649AsDateTimeZonedInstantTest extends TestHelper {
  private static final long          MILLIS  = 1_704_103_230_000L;
  private static final Instant       INSTANT = Instant.ofEpochMilli(MILLIS);
  private static final ZonedDateTime ZONED   = ZonedDateTime.ofInstant(INSTANT, ZoneOffset.UTC);

  @Test
  void zonedDateTimeImplementation() {
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(ZonedDateTime.class);

    assertThat(value("SELECT :ms.asDateTime() AS v")).isEqualTo(ZONED);
    assertThat(value("SELECT '2024-01-01 10:00:30'.asDateTime() AS v")).isEqualTo(ZONED);
    assertThat(value("SELECT date(:ms) AS v")).isEqualTo(ZONED);
    assertThat(value("SELECT sysdate() AS v")).isInstanceOf(ZonedDateTime.class);
    // a value already in the configured class keeps its zone
    assertThat(((ZonedDateTime) value("SELECT sysdate('Europe/Rome') AS v")).getZone()).isEqualTo(ZoneId.of("Europe/Rome"));
    assertThat(value("SELECT :ms.asDateTime().format('yyyy-MM-dd HH:mm') AS v")).isEqualTo("2024-01-01 10:00");
  }

  @Test
  void instantImplementation() {
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(Instant.class);

    assertThat(value("SELECT :ms.asDateTime() AS v")).isEqualTo(INSTANT);
    assertThat(value("SELECT '2024-01-01 10:00:30'.asDateTime() AS v")).isEqualTo(INSTANT);
    assertThat(value("SELECT date(:ms) AS v")).isEqualTo(INSTANT);
    assertThat(value("SELECT sysdate() AS v")).isInstanceOf(Instant.class);
    assertThat(value("SELECT :ms.asDateTime().asLong() AS v")).isEqualTo(MILLIS);
  }

  /**
   * {@code date(millis)} read the number in the JVM's zone while {@code date()}, {@code sysdate()} and
   * {@code number.asDateTime()} read an instant as a UTC wall clock, so on any JVM not in UTC it named another instant, under
   * every {@code dateTimeImplementation}.
   */
  @Test
  void dateOfMillisIsTheSameInstantOnAnyJvmZone() {
    final TimeZone previousZone = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("Asia/Seoul"));
      assertThat(value("SELECT date(:ms) AS v")).isEqualTo(LocalDateTime.ofInstant(INSTANT, ZoneOffset.UTC));
      assertThat(value("SELECT date(:ms).asLong() AS v")).isEqualTo(MILLIS);

      ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(Instant.class);
      assertThat(value("SELECT date(:ms) AS v")).isEqualTo(INSTANT);
    } finally {
      TimeZone.setDefault(previousZone);
    }
  }

  @Test
  void conversionKeepsTheNanosecondsAndReadsAZoneLessValueAtUtc() {
    final LocalDateTime local = LocalDateTime.of(2024, 1, 1, 10, 0, 30, 123_456_789);
    assertThat(DateUtils.getDate(local, Instant.class)).isEqualTo(local.toInstant(ZoneOffset.UTC));
    assertThat(DateUtils.getDate(local, ZonedDateTime.class)).isEqualTo(local.atZone(ZoneOffset.UTC));
    assertThat(DateUtils.getDate(LocalDate.of(2024, 1, 1), Instant.class)).isEqualTo(Instant.parse("2024-01-01T00:00:00Z"));
    assertThat(DateUtils.getDate(new Date(MILLIS), ZonedDateTime.class)).isEqualTo(ZONED);
    assertThat(DateUtils.getDate(MILLIS, Instant.class)).isEqualTo(INSTANT);
  }

  private Object value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql, Map.of("ms", MILLIS))) {
      return rs.next().getProperty("v");
    }
  }
}
