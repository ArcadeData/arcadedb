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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinarySerializer;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14648: {@code asDate()} truncated a string receiver to its day and answered a DATE, but returned a
 * DATETIME or a {@code java.util.Date} receiver unchanged and read a number as epoch milliseconds, keeping the time of day and the
 * DATETIME type. {@code GROUP BY at.asDate()} gave one group per row and {@code WHERE at.asDate() = '2024-01-01'.asDate()} matched
 * nothing.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SQLMethodAsDateTest extends TestHelper {
  private static final LocalDate DAY = LocalDate.of(2024, 1, 1);

  private void createLog() {
    final DocumentType log = database.getSchema().createDocumentType("Log");
    log.createProperty("at", Type.DATETIME);
    database.transaction(() -> {
      database.command("sql",
          "INSERT INTO Log SET id = 1, at = '2024-01-01 08:00:00', ms = 1704096000000, s = '2024-01-01 08:00:00'");
      database.command("sql",
          "INSERT INTO Log SET id = 2, at = '2024-01-01 17:30:00', ms = 1704130200000, s = '2024-01-01 17:30:00'");
    });
  }

  @Test
  void everyReceiverAnswersTheDayAsADate() {
    createLog();
    try (final ResultSet rs = database.query("sql",
        "SELECT s.asDate() AS a, at.asDate() AS b, ms.asDate() AS c, s.asDate().type() AS ta, at.asDate().type() AS tb, "
            + "ms.asDate().type() AS tc FROM Log ORDER BY id")) {
      int rows = 0;
      while (rs.hasNext()) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("a")).isEqualTo(DAY);
        assertThat(row.<Object>getProperty("b")).isEqualTo(DAY);
        assertThat(row.<Object>getProperty("c")).isEqualTo(DAY);
        assertThat(row.<Object>getProperty("ta")).isEqualTo("DATE");
        assertThat(row.<Object>getProperty("tb")).isEqualTo("DATE");
        assertThat(row.<Object>getProperty("tc")).isEqualTo("DATE");
        ++rows;
      }
      assertThat(rows).isEqualTo(2);
    }
  }

  @Test
  void groupByTheDayGivesOneGroup() {
    createLog();
    for (final String receiver : new String[] { "s", "at", "ms" }) {
      try (final ResultSet rs = database.query("sql", "SELECT " + receiver + ".asDate() AS day, count(*) AS n FROM Log GROUP BY day")) {
        final List<Result> groups = new ArrayList<>();
        rs.forEachRemaining(groups::add);
        assertThat(groups).as(receiver).hasSize(1);
        assertThat(groups.getFirst().<Object>getProperty("day")).as(receiver).isEqualTo(DAY);
        assertThat(groups.getFirst().<Long>getProperty("n")).as(receiver).isEqualTo(2L);
      }
    }
  }

  @Test
  void whereOnTheDayMatchesEveryRowOfThatDay() {
    createLog();
    for (final String receiver : new String[] { "s", "at", "ms" })
      try (final ResultSet rs = database.query("sql",
          "SELECT id FROM Log WHERE " + receiver + ".asDate() = '2024-01-01'.asDate() ORDER BY id")) {
        assertThat(rs.stream().map(r -> r.<Integer>getProperty("id")).toList()).as(receiver).containsExactly(1, 2);
      }
  }

  @Test
  void aNumberIsReadAsADatePropertyReadsIt() {
    // a count of epoch days, the milliseconds of a UTC midnight, and epoch milliseconds within a day
    assertThat(asDate(19723)).isEqualTo(DAY);
    assertThat(asDate(19723L)).isEqualTo(DAY);
    assertThat(asDate(19723L * 86_400_000L)).isEqualTo(DAY);
    assertThat(asDate(1_704_130_200_000L)).isEqualTo(DAY);
  }

  @Test
  void aTemporalReceiverKeepsOnlyItsDay() {
    assertThat(asDate(LocalDateTime.of(2024, 1, 1, 17, 30))).isEqualTo(DAY);
    assertThat(asDate(DAY)).isEqualTo(DAY);
    assertThat(asDate(new Date(1_704_130_200_000L))).isEqualTo(DAY);
    assertThat(asDate(Instant.ofEpochMilli(1_704_130_200_000L))).isEqualTo(DAY);
    assertThat(asDate(ZonedDateTime.of(2024, 1, 1, 17, 30, 0, 0, ZoneOffset.UTC))).isEqualTo(DAY);
    assertThat(asDate(OffsetDateTime.of(2024, 1, 1, 17, 30, 0, 0, ZoneOffset.UTC))).isEqualTo(DAY);
    final Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(1_704_130_200_000L);
    assertThat(asDate(calendar)).isEqualTo(DAY);
  }

  @Test
  void aDatetimeReceiverEqualsTheDatePropertyWrittenTheSameValue() {
    database.getSchema().createDocumentType("P").createProperty("d", Type.DATE);
    database.getSchema().getType("P").createProperty("at", Type.DATETIME);
    database.transaction(() -> database.command("sql", "INSERT INTO P SET d = '2024-01-01 23:59:59', at = '2024-01-01 23:59:59'"));
    try (final ResultSet rs = database.query("sql", "SELECT (d = at.asDate()) AS eq, d, at.asDate() AS ad FROM P")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("ad")).isEqualTo(row.<Object>getProperty("d"));
      assertThat(row.<Boolean>getProperty("eq")).isTrue();
    }
  }

  @Test
  void aDatabaseZoneOtherThanUtcKeepsTheDayWritten() {
    final ZoneId previous = database.getSchema().getZoneId();
    try {
      database.getSchema().setZoneId(ZoneId.of("Asia/Tokyo"));
      database.getSchema().createDocumentType("Z").createProperty("at", Type.DATETIME);
      database.transaction(() -> database.command("sql", "INSERT INTO Z SET at = '2024-01-01 03:00:00'"));
      try (final ResultSet rs = database.query("sql", "SELECT at.asDate() AS ad FROM Z")) {
        assertThat(rs.next().<Object>getProperty("ad")).isEqualTo(DAY);
      }
    } finally {
      database.getSchema().setZoneId(previous);
    }
  }

  @Test
  void theConfiguredDateImplementationIsAnswered() {
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    final Class<?> previousDate = serializer.getDateImplementation();
    final Class<?> previousDateTime = serializer.getDateTimeImplementation();
    try {
      serializer.setDateImplementation(Date.class);
      serializer.setDateTimeImplementation(Date.class);
      createLog();
      final Date midnight = new Date(19723L * 86_400_000L);
      try (final ResultSet rs = database.query("sql", "SELECT s.asDate() AS a, at.asDate() AS b, ms.asDate() AS c FROM Log")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.<Object>getProperty("a")).isEqualTo(midnight);
          assertThat(row.<Object>getProperty("b")).isEqualTo(midnight);
          assertThat(row.<Object>getProperty("c")).isEqualTo(midnight);
        }
      }
      try (final ResultSet rs = database.query("sql", "SELECT at.asDate() AS day, count(*) AS n FROM Log GROUP BY day")) {
        final Result group = rs.next();
        assertThat(group.<Long>getProperty("n")).isEqualTo(2L);
        assertThat(rs.hasNext()).isFalse();
      }
    } finally {
      serializer.setDateImplementation(previousDate);
      serializer.setDateTimeImplementation(previousDateTime);
    }
  }

  @Test
  void anExplicitFormatStillReadsTheString() {
    assertThat(asDate("2024-01-01")).isEqualTo(DAY);
    try (final ResultSet rs = database.query("sql", "SELECT '01/01/2024'.asDate('dd/MM/yyyy') AS r")) {
      assertThat(rs.next().<Object>getProperty("r")).isEqualTo(DAY);
    }
    assertThat(asDate("not a date")).isNull();
  }

  private Object asDate(final Object value) {
    try (final ResultSet rs = database.query("sql", "SELECT :v.asDate() AS r", Map.of("v", value))) {
      return rs.next().getProperty("r");
    }
  }
}
