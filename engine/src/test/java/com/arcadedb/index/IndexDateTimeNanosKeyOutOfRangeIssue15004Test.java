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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #15004: a DATETIME / DATETIME_SECOND / DATETIME_MICROS index compared a lookup key with a nanosecond
 * digit against its keys as nanosecond counts, which saturate outside 1677-2262, so every stored value outside that range on
 * one side compared equal to the key. The index answered rows the scan does not, and DELETE removed them.
 */
class IndexDateTimeNanosKeyOutOfRangeIssue15004Test extends TestHelper {
  private static final int[] YEARS = { 400, 1600, 2024, 3000 };

  @ParameterizedTest
  @ValueSource(strings = { "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS" })
  void anIndexLookupWithANanosecondKeyAnswersAsTheScan(final String type) {
    database.transaction(() -> {
      for (final String name : new String[] { "I", "S" }) {
        database.command("sql", "CREATE DOCUMENT TYPE " + name);
        database.command("sql", "CREATE PROPERTY " + name + ".v " + type);
        database.command("sql", "CREATE PROPERTY " + name + ".y INTEGER");
        for (final int year : YEARS)
          database.command("sql", "INSERT INTO " + name + " SET y = ?, v = ?", year, LocalDateTime.of(year, 1, 1, 0, 0));
      }
      database.command("sql", "CREATE INDEX ON I (v) NOTUNIQUE");
    });

    assertSameAsScan("v = '0500-06-15 00:00:00.000000001'");
    assertSameAsScan("v IN ['0500-06-15 00:00:00.000000001']");
    assertSameAsScan("v = ?", new Object[] { LocalDateTime.of(500, 6, 15, 0, 0, 0, 1) });
    assertSameAsScan("v < '1000-01-01 00:00:00.000000001'", 400);
    assertSameAsScan("v >= '1000-01-01 00:00:00.000000001'", 1600, 2024, 3000);
    assertSameAsScan("v = '2500-06-15 00:00:00.999999999'");
    assertSameAsScan("v > '2500-06-15 00:00:00.999999999'", 3000);
    assertSameAsScan("v <= '2500-06-15 00:00:00.999999999'", 400, 1600, 2024);
    assertSameAsScan("v = '1600-01-01 00:00:00'", 1600);
    assertThat(years("SELECT y FROM I ORDER BY v")).containsExactly(400, 1600, 2024, 3000);

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM I WHERE v = '0500-06-15 00:00:00.000000001'")) {
        assertThat(((Number) rs.next().getProperty("count")).longValue()).isZero();
      }
    });
    assertThat(years("SELECT y FROM I")).containsExactlyInAnyOrder(400, 1600, 2024, 3000);
  }

  /** Two date-times outside the nanosecond range on one side compared equal once either operand carried a nanosecond. */
  @Test
  void dateTimesOutsideTheNanosecondRangeCompareByTheirInstant() {
    final BinaryComparator comparator = new BinaryComparator();
    final LocalDateTime year400 = LocalDateTime.of(400, 1, 1, 0, 0);
    final LocalDateTime key = LocalDateTime.of(500, 6, 15, 0, 0, 0, 1);
    final LocalDateTime year3000 = LocalDateTime.of(3000, 1, 1, 0, 0);
    final LocalDateTime laterKey = LocalDateTime.of(2500, 6, 15, 0, 0, 0, 999_999_999);

    for (final byte type : new byte[] { BinaryTypes.TYPE_DATETIME, BinaryTypes.TYPE_DATETIME_SECOND,
        BinaryTypes.TYPE_DATETIME_MICROS, BinaryTypes.TYPE_DATETIME_NANOS }) {
      assertThat(comparator.compare(year400, type, key, type)).isNegative();
      assertThat(comparator.compare(key, type, year400, type)).isPositive();
      assertThat(comparator.compare(year3000, type, laterKey, type)).isPositive();
      assertThat(comparator.compare(key, type, key, type)).isZero();
      assertThat(comparator.compare(key, type, key.plusNanos(1), type)).isNegative();
      assertThat(comparator.compare(key, type, key.toInstant(ZoneOffset.UTC), type)).isZero();
      assertThat(comparator.compare(year400, type, Date.from(key.toInstant(ZoneOffset.UTC)), type)).isNegative();
    }

    assertThat(BinaryComparator.compareTo(year400, key.toInstant(ZoneOffset.UTC))).isNegative();
    assertThat(BinaryComparator.compareTo(key.toInstant(ZoneOffset.UTC), year400)).isPositive();
    assertThat(BinaryComparator.compareTo(Instant.parse("3000-01-01T00:00:00Z"), laterKey)).isPositive();
    assertThat(BinaryComparator.compareTo(Date.from(year400.toInstant(ZoneOffset.UTC)), key)).isNegative();
  }

  private void assertSameAsScan(final String where, final Integer... expected) {
    assertSameAsScan(where, new Object[0], expected);
  }

  private void assertSameAsScan(final String where, final Object[] args, final Integer... expected) {
    assertThat(years("SELECT y FROM S WHERE " + where, args)).as("scan: " + where).containsExactlyInAnyOrder(expected);
    assertThat(years("SELECT y FROM I WHERE " + where, args)).as("index: " + where).containsExactlyInAnyOrder(expected);
  }

  private List<Integer> years(final String query, final Object... args) {
    try (final ResultSet rs = database.query("sql", query, args)) {
      return rs.stream().map(r -> r.<Integer>getProperty("y")).toList();
    }
  }
}
