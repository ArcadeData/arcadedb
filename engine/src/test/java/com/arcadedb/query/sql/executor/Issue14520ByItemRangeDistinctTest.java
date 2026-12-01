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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14520
 * <p>
 * A range served by a single-property BY ITEM / BY KEY / BY VALUE index returns a record once, as without the index, and an
 * UPDATE over it writes the record once. The index holds one entry per item, and the record was met once per matching item.
 */
class Issue14520ByItemRangeDistinctTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.l LIST OF INTEGER");
      database.command("sql", "CREATE INDEX ON T (l BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE M");
      database.command("sql", "CREATE PROPERTY M.m MAP");
      database.command("sql", "CREATE INDEX ON M (m BY VALUE) NOTUNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE K");
      database.command("sql", "CREATE PROPERTY K.m MAP");
      database.command("sql", "CREATE INDEX ON K (m BY KEY) NOTUNIQUE");
      database.command("sql", "INSERT INTO T SET id = 1, l = [1, 2, 3]");
      database.command("sql", "INSERT INTO M SET id = 1, m = {'a': 1, 'b': 2, 'c': 3}");
      database.command("sql", "INSERT INTO K SET id = 1, m = {'a': 1, 'b': 2, 'c': 3}");
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT id FROM T WHERE l < 5",
      "SELECT id FROM T WHERE l >= 1",
      "SELECT id FROM T WHERE l BETWEEN 1 AND 3",
      "SELECT id FROM M WHERE m BETWEEN 1 AND 3",
      "SELECT id FROM K WHERE m BETWEEN 'a' AND 'c'" })
  void aRangeOverTheItemsReturnsTheRecordOnce(final String query) {
    assertThat(rows(query)).isEqualTo(1);
  }

  @Test
  void countStarCountsTheRecordOnce() {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS n FROM T WHERE l < 5")) {
      assertThat(rs.next().<Number>getProperty("n").longValue()).isEqualTo(1L);
    }
  }

  @Test
  void anUpdateOverTheItemsWritesTheRecordOnce() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE T SET c = ifnull(c, 0) + 1 WHERE l < 5")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(1L);
      }
    });
    try (final ResultSet rs = database.query("sql", "SELECT c FROM T")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(1);
    }
  }

  private int rows(final String query) {
    int n = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }
}
