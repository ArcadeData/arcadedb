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
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinarySerializer;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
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
  void aValueThatIsNoDateAnswersNull() {
    assertThat(convert("not a date")).isNull();
  }

  @Test
  void theConvertedValueEqualsTheDateProperty() {
    database.getSchema().createDocumentType("P").createProperty("d", Type.DATE);
    database.transaction(() -> database.command("sql", "INSERT INTO P SET d = '2020-01-02', s = '2020-01-02 10:30:00', n = 18263"));
    try (final ResultSet rs = database.query("sql", "SELECT (d = s.convert('date')) AS eqText, (d = n.convert('date')) AS eqDays FROM P")) {
      final Result row = rs.next();
      assertThat(row.<Boolean>getProperty("eqText")).isTrue();
      assertThat(row.<Boolean>getProperty("eqDays")).isTrue();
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
