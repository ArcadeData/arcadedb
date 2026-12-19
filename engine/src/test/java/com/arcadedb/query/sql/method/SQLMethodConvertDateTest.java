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
package com.arcadedb.query.sql.method;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.method.conversion.SQLMethodConvert;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.utility.DateUtils;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.Date;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14884: {@code convert('date')} converted to DATE's default Java type, {@code java.util.Date}, an
 * instant, so it answered a DATETIME that kept the time of day, and read a number as epoch milliseconds where a DATE property reads
 * a count of days.
 */
class SQLMethodConvertDateTest extends TestHelper {
  private static final LocalDate DAY = LocalDate.of(2020, 1, 2);

  @Test
  void aTextBecomesADate() {
    try (final ResultSet rs = database.query("sql",
        "SELECT '2020-01-02'.convert('date') AS d, '2020-01-02'.convert('date').type() AS t, '2020-01-02 10:30:00'.convert('date') AS dt")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("d")).isEqualTo(DAY);
      assertThat(row.<Object>getProperty("t")).isEqualTo("DATE");
      assertThat(row.<Object>getProperty("dt")).isEqualTo(DAY);
    }
  }

  @Test
  void aNumberIsReadAsADatePropertyReadsIt() {
    assertThat(convert(18263)).isEqualTo(DAY);
    assertThat(convert(18263L * 86_400_000L)).isEqualTo(DAY);
  }

  @Test
  void aNumericTextIsReadAsTheNumberIs() {
    assertThat(convert("18263")).isEqualTo(DAY);
    assertThat(convert(String.valueOf(18263L * 86_400_000L))).isEqualTo(DAY);
  }

  @Test
  void aDateTimeValueKeepsOnlyItsDay() {
    assertThat(convert(new Date(18263L * 86_400_000L + 37_800_000L))).isEqualTo(DAY);
    assertThat(convert(LocalDateTime.of(2020, 1, 2, 10, 30))).isEqualTo(DAY);
  }

  @Test
  void aValueThatIsNoDateAnswersNull() {
    assertThat(convert("not a date")).isNull();
    assertThat(convert(true)).isNull();
    assertThat(convert("99999999999999999999999")).isNull();
  }

  @Test
  void aNumberNoDateCanHoldAnswersNull() {
    assertThat(convert(1e30)).isNull();
    assertThat(convert(Double.NaN)).isNull();
    assertThat(convert(BigInteger.TEN.pow(30))).isNull();
    assertThat(convert(Long.MIN_VALUE)).isNull();
  }

  @Test
  void noContextAnswersALocalDate() {
    final SQLMethodConvert method = new SQLMethodConvert();
    assertThat(method.execute("2020-01-02 10:30:00", null, null, new Object[] { "date" })).isEqualTo(DAY);
    assertThat(method.execute(18263, null, null, new Object[] { "date" })).isEqualTo(DAY);
    assertThat(method.execute("not a date", null, null, new Object[] { "date" })).isNull();
  }

  @Test
  void theConvertedValueEqualsTheDateProperty() {
    database.getSchema().createDocumentType("P").createProperty("d", Type.DATE);
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET d = '2020-01-02', s = '2020-01-02 10:30:00', n = 18263, m = '1577923200000'"));
    try (final ResultSet rs = database.query("sql",
        "SELECT (d = s.convert('date')) AS eqText, (d = n.convert('date')) AS eqDays, (d = m.convert('date')) AS eqMillisText FROM P")) {
      final Result row = rs.next();
      assertThat(row.<Boolean>getProperty("eqText")).isTrue();
      assertThat(row.<Boolean>getProperty("eqDays")).isTrue();
      assertThat(row.<Boolean>getProperty("eqMillisText")).isTrue();
    }
  }

  @Test
  void aNumericTextIsReadAsADatePropertyWrittenTheSameTextReadsIt() {
    database.getSchema().createDocumentType("Q").createProperty("d", Type.DATE);
    database.transaction(() -> database.command("sql", "INSERT INTO Q SET d = '1577923200000'"));
    try (final ResultSet rs = database.query("sql", "SELECT d, '1577923200000'.convert('date') AS c FROM Q")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("d")).isEqualTo(DAY);
      assertThat(row.<Object>getProperty("c")).isEqualTo(row.<Object>getProperty("d"));
    }
  }

  @Test
  void everyConfiguredDateImplementationIsAnswered() {
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    final Class<?> previous = serializer.getDateImplementation();
    try {
      serializer.setDateImplementation(LocalDateTime.class);
      assertThat(convert(18263)).isEqualTo(DAY.atStartOfDay());
      assertThat(convert("2020-01-02 10:30:00")).isEqualTo(DAY.atStartOfDay());

      serializer.setDateImplementation(Calendar.class);
      final Object calendar = convert("2020-01-02 10:30:00");
      assertThat(calendar).isInstanceOf(Calendar.class);
      assertThat(((Calendar) calendar).getTimeInMillis()).isEqualTo(18263L * 86_400_000L);
      // a day a Calendar cannot hold as milliseconds in a long
      assertThat(convert(LocalDate.of(300_000_000, 1, 1))).isNull();
    } finally {
      serializer.setDateImplementation(previous);
    }
  }

  @Test
  void theConfiguredDateImplementationIsAnswered() {
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    final Class<?> previous = serializer.getDateImplementation();
    try {
      serializer.setDateImplementation(Date.class);
      assertThat(convert(18263)).isEqualTo(new Date(18263L * 86_400_000L));
      assertThat(convert("2020-01-02 10:30:00")).isEqualTo(new Date(18263L * 86_400_000L));
    } finally {
      serializer.setDateImplementation(previous);
    }
  }

  private Object convert(final Object value) {
    try (final ResultSet rs = database.query("sql", "SELECT :v.convert('date') AS r", Map.of("v", value))) {
      return rs.next().getProperty("r");
    }
  }

  // ---- with arcadedb.dateTimeImplementation set to ZonedDateTime or Instant, number.asDateTime() answered the number, and date(),
  // sysdate() and string.asDateTime() answered a LocalDateTime: each call answers the configured class, at the same instant

  private static final long          MILLIS  = 1_704_103_230_000L;
  private static final Instant       INSTANT = Instant.ofEpochMilli(MILLIS);
  private static final ZonedDateTime ZONED   = ZonedDateTime.ofInstant(INSTANT, ZoneOffset.UTC);

  // Regression: #14649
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

  // Regression: #14649
  @Test
  void instantImplementation() {
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(Instant.class);

    assertThat(value("SELECT :ms.asDateTime() AS v")).isEqualTo(INSTANT);
    assertThat(value("SELECT '2024-01-01 10:00:30'.asDateTime() AS v")).isEqualTo(INSTANT);
    assertThat(value("SELECT date(:ms) AS v")).isEqualTo(INSTANT);
    assertThat(value("SELECT sysdate() AS v")).isInstanceOf(Instant.class);
    assertThat(value("SELECT :ms.asDateTime().asLong() AS v")).isEqualTo(MILLIS);
  }

  // Regression: #14649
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

  // Regression: #14649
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
