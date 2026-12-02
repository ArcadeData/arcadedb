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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14885: with a custom {@code arcadedb.dateFormat} / {@code arcadedb.dateTimeFormat}, {@code =}, {@code <>}, {@code !=},
 * {@code <=>}, {@code IN} and {@code NOT IN} read a string compared with a DATE or a DATETIME in the database format, as {@code <},
 * {@code >} and {@code BETWEEN} do and as the index lookup does: a scan answered 0 rows where the index answered 1.
 */
class CustomDateFormatEqualityIssue14885Test extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE E");
    database.command("sql", "CREATE PROPERTY E.d DATE");
    database.command("sql", "CREATE PROPERTY E.t DATETIME");
    database.command("sql", "CREATE PROPERTY E.s STRING");
    database.command("sql", "CREATE PROPERTY E.ts STRING");
    database.command("sql", "CREATE PROPERTY E.ds LIST OF DATE");
    database.command("sql", "CREATE PROPERTY E.m MAP OF DATE");
    database.command("sql", "ALTER DATABASE `arcadedb.dateFormat` 'dd/MM/yyyy'");
    database.command("sql", "ALTER DATABASE `arcadedb.dateTimeFormat` 'dd/MM/yyyy HH:mm:ss'");
    database.transaction(() -> {
      // 2020-06-05: read as 6 May by an ISO or a month-first reading, so only the database format matches
      database.command("sql", "INSERT INTO E SET d = '05/06/2020', t = '05/06/2020 13:45:00', s = '05/06/2020', ts = '05/06/2020 13:45:00', ds = ['05/06/2020'], m = {'k': '05/06/2020'}");
      database.command("sql", "INSERT INTO E SET d = '07/06/2020', t = '07/06/2020 08:00:00', s = 'x', ts = 'x', ds = ['07/06/2020'], m = {'k': '07/06/2020'}");
    });
  }

  @Test
  void dateEqualityReadsTheDatabaseFormat() {
    assertThat(projection("d = '05/06/2020'")).isTrue();
    assertThat(projection("d == '05/06/2020'")).isTrue();
    assertThat(projection("d <=> '05/06/2020'")).isTrue();
    assertThat(projection("d <> '05/06/2020'")).isFalse();
    assertThat(projection("d != '05/06/2020'")).isFalse();
    assertThat(projection("d IN ['05/06/2020']")).isTrue();
    assertThat(projection("d IN ['01/01/2001', '05/06/2020']")).isTrue();
    assertThat(projection("d NOT IN ['05/06/2020']")).isFalse();
    assertThat(projection("d = s")).isTrue();
    assertThat(projection("'05/06/2020' = d")).isTrue();
    assertThat(projection("d IN [s]")).isTrue();
    assertThat(projection("d IN (SELECT s FROM E WHERE s <> 'x')")).isTrue();
    // ISO text still matches
    assertThat(projection("d = '2020-06-05'")).isTrue();
  }

  @Test
  void dateTimeEqualityReadsTheDatabaseFormat() {
    assertThat(projection("t = '05/06/2020 13:45:00'")).isTrue();
    assertThat(projection("t <> '05/06/2020 13:45:00'")).isFalse();
    assertThat(projection("t IN ['05/06/2020 13:45:00']")).isTrue();
    assertThat(projection("t NOT IN ['05/06/2020 13:45:00']")).isFalse();
    assertThat(projection("t = ts")).isTrue();
    assertThat(projection("t = '2020-06-05 13:45:00'")).isTrue();
  }

  @Test
  void containsReadsTheDatabaseFormat() {
    assertThat(projection("ds CONTAINS '05/06/2020'")).isTrue();
    assertThat(projection("ds CONTAINSANY ['05/06/2020']")).isTrue();
    assertThat(projection("ds CONTAINSALL ['05/06/2020']")).isTrue();
    assertThat(projection("ds CONTAINS '07/06/2020'")).isFalse();
    assertThat(projection("m CONTAINSVALUE '05/06/2020'")).isTrue();
    assertThat(count("SELECT count(*) AS c FROM E WHERE ds CONTAINS '05/06/2020'")).isEqualTo(1L);
  }

  @Test
  void parameterReadsTheDatabaseFormat() {
    assertThat(count("SELECT count(*) AS c FROM E WHERE d = ?", "05/06/2020")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM E WHERE t = ?", "05/06/2020 13:45:00")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM E WHERE d IN ?", List.of("05/06/2020"))).isEqualTo(1L);
  }

  @Test
  void scanAndIndexAgree() {
    final String[] where = { "d = '05/06/2020'", "d <> '05/06/2020'", "d IN ['05/06/2020']", "d NOT IN ['05/06/2020']",
        "t = '05/06/2020 13:45:00'", "t <> '05/06/2020 13:45:00'", "t IN ['05/06/2020 13:45:00']",
        "t NOT IN ['05/06/2020 13:45:00']" };
    final long[] expected = { 1L, 1L, 1L, 1L, 1L, 1L, 1L, 1L };

    final long[] scan = new long[where.length];
    for (int i = 0; i < where.length; i++)
      scan[i] = count("SELECT count(*) AS c FROM E WHERE " + where[i]);
    assertThat(scan).containsExactly(expected);

    database.command("sql", "CREATE INDEX ON E (d) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON E (t) NOTUNIQUE");
    final long[] indexed = new long[where.length];
    for (int i = 0; i < where.length; i++)
      indexed[i] = count("SELECT count(*) AS c FROM E WHERE " + where[i]);
    assertThat(indexed).containsExactly(scan);
  }

  private boolean projection(final String condition) {
    try (final ResultSet rs = database.query("sql", "SELECT (" + condition + ") AS r FROM E WHERE s <> 'x'")) {
      final Boolean r = rs.next().getProperty("r");
      return Boolean.TRUE.equals(r);
    }
  }

  private long count(final String sql, final Object... args) {
    try (final ResultSet rs = database.query("sql", sql, args)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
