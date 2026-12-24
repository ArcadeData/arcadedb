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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.method.conversion.SQLMethodConvert;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15445: {@code convert('datetime_second')} and {@code convert('datetime_micros')} answered a
 * {@link LocalDateTime} that kept every fractional digit of the value, so it never equalled a property of that type written the same
 * value, which holds whole seconds or microseconds.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SQLMethodConvertDateTimePrecisionTest extends TestHelper {

  @Test
  void aTextIsTruncatedToThePrecisionOfTheType() {
    assertThat(convert("2020-01-02 10:30:00.123456", "datetime_second")).isEqualTo(LocalDateTime.of(2020, 1, 2, 10, 30));
    assertThat(convert("2020-01-02 10:30:00.123456789", "datetime_micros")).isEqualTo(
        LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_000));
    // the nanosecond type holds every digit, and the millisecond one (a java.util.Date) never held more than milliseconds
    assertThat(convert("2020-01-02 10:30:00.123456789", "datetime_nanos")).isEqualTo(
        LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_789));
  }

  @Test
  void aValueAlreadyAtThePrecisionIsUnchanged() {
    assertThat(convert("2020-01-02 10:30:00", "datetime_second")).isEqualTo(LocalDateTime.of(2020, 1, 2, 10, 30));
    assertThat(convert("2020-01-02 10:30:00.123456", "datetime_micros")).isEqualTo(
        LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_000));
  }

  @Test
  void aValueBefore1970IsFlooredAsTheStoredOneIs() {
    assertThat(convert("1969-12-31 23:59:59.5", "datetime_second")).isEqualTo(LocalDateTime.of(1969, 12, 31, 23, 59, 59));
    assertThat(convert("1969-12-31 23:59:59.123456789", "datetime_micros")).isEqualTo(
        LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123_456_000));
  }

  @Test
  void everyKindOfSourceIsTruncated() {
    final LocalDateTime expected = LocalDateTime.of(2020, 1, 2, 10, 30);
    assertThat(convert(LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_789), "datetime_second")).isEqualTo(expected);
    assertThat(convert(Instant.parse("2020-01-02T10:30:00.123456789Z"), "datetime_second")).isEqualTo(expected);
    assertThat(convert(new Date(expected.toInstant(ZoneOffset.UTC).toEpochMilli() + 123), "datetime_second")).isEqualTo(
        expected);
    assertThat(convert(expected.toInstant(ZoneOffset.UTC).toEpochMilli() + 123, "datetime_second")).isEqualTo(expected);
    assertThat(convert(Instant.parse("2020-01-02T10:30:00.123456789Z"), "datetime_micros")).isEqualTo(
        LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_000));
  }

  @Test
  void noContextIsTruncatedToo() {
    final SQLMethodConvert method = new SQLMethodConvert();
    assertThat(method.execute(LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_789), null, null,
        new Object[] { "datetime_second" })).isEqualTo(LocalDateTime.of(2020, 1, 2, 10, 30));
    assertThat(method.execute(LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_789), null, null,
        new Object[] { "DATETIME_MICROS" })).isEqualTo(LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_000));
    assertThat(method.execute("not a date", null, null, new Object[] { "datetime_second" })).isNull();
  }

  @Test
  void theConvertedValueEqualsThePropertyWrittenTheSameValue() {
    final DocumentType type = database.getSchema().createDocumentType("P");
    type.createProperty("sec", Type.DATETIME_SECOND);
    type.createProperty("mic", Type.DATETIME_MICROS);
    database.transaction(() -> {
      database.command("sql", "INSERT INTO P SET sec = ?, mic = ?, s = ?", "2020-01-02 10:30:00.123456",
          "2020-01-02 10:30:00.123456789", "2020-01-02 10:30:00.123456");
      database.command("sql", "INSERT INTO P SET sec = ?, mic = ?, s = ?", "1969-12-31 23:59:59.5",
          "1969-12-31 23:59:59.123456789", "1969-12-31 23:59:59.5");
      database.command("sql", "INSERT INTO P SET sec = ?, mic = ?, s = ?", "2020-01-02 10:30:00", "2020-01-02 10:30:00.123456",
          "2020-01-02 10:30:00");
    });

    try (final ResultSet rs = database.query("sql",
        "SELECT sec, s.convert('datetime_second') AS cSec, (sec = s.convert('datetime_second')) AS eqSec FROM P")) {
      int rows = 0;
      while (rs.hasNext()) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("cSec")).isEqualTo(row.<Object>getProperty("sec"));
        assertThat(row.<Boolean>getProperty("eqSec")).isTrue();
        ++rows;
      }
      assertThat(rows).isEqualTo(3);
    }

    // the same text written into the DATETIME_MICROS property and converted with convert('datetime_micros')
    database.transaction(() -> database.command("sql", "UPDATE P SET t = '2020-01-02 10:30:00.123456789', mic = '2020-01-02 10:30:00.123456789'"));
    try (final ResultSet rs = database.query("sql",
        "SELECT mic, t.convert('datetime_micros') AS cMic, (mic = t.convert('datetime_micros')) AS eqMic FROM P")) {
      int rows = 0;
      while (rs.hasNext()) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("mic")).isEqualTo(LocalDateTime.of(2020, 1, 2, 10, 30, 0, 123_456_000));
        assertThat(row.<Object>getProperty("cMic")).isEqualTo(row.<Object>getProperty("mic"));
        assertThat(row.<Boolean>getProperty("eqMic")).isTrue();
        ++rows;
      }
      assertThat(rows).isEqualTo(3);
    }
  }

  private Object convert(final Object value, final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT :v.convert(:t) AS r", Map.of("v", value, "t", type))) {
      return rs.next().getProperty("r");
    }
  }
}
