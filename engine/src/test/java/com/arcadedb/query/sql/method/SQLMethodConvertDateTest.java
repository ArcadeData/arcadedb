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
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.Map;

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
}
