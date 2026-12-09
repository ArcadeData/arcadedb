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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15025: a BY ITEM / BY KEY / BY VALUE index with {@code NULL_STRATEGY INDEX} holds an entry per element and none for a
 * null or missing collection, yet {@code p IS NULL} was answered by its null key and found nothing. SELECT, UPDATE and DELETE
 * must answer the records whose collection is null or missing, as a scan does.
 */
class Issue15025IsNullOnCollectionIndexTest extends TestHelper {

  @ParameterizedTest
  @CsvSource(quoteCharacter = '"', delimiter = '|', value = { "ByItem|LIST|BY ITEM|['a']|['b', null]",
      "ByKey|MAP|BY KEY|{'k':'v'}|{'k2':null}", "ByValue|MAP|BY VALUE|{'k':'v'}|{'k2':null}" })
  void isNullThroughCollectionIndexAgreesWithScan(final String type, final String propertyType, final String modifier,
      final String value, final String valueHoldingNull) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".p " + propertyType);
      database.command("sql", "CREATE INDEX ON " + type + " (p " + modifier + ") NOTUNIQUE NULL_STRATEGY INDEX");
      database.command("sql", "INSERT INTO " + type + " SET id = 1, p = " + value);
      database.command("sql", "INSERT INTO " + type + " SET id = 2, p = null");
      database.command("sql", "INSERT INTO " + type + " SET id = 3");
      // A collection that HOLDS a null is not a null collection: a null element must not be taken for one
      database.command("sql", "INSERT INTO " + type + " SET id = 4, p = " + valueHoldingNull);
    });

    assertThat(ids("SELECT id FROM " + type + " WHERE p IS NULL ORDER BY id")).containsExactly(2, 3);
    assertThat(ids("SELECT id FROM " + type + " WHERE NOT (p IS NOT NULL) ORDER BY id")).containsExactly(2, 3);
    // The index cannot name the records whose collection is null: the condition is answered by a scan
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM " + type + " WHERE p IS NULL")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("FETCH FROM INDEX");
    }

    database.transaction(() -> assertThat(count(
        database.command("sql", "UPDATE " + type + " SET touched = true WHERE p IS NULL"))).isEqualTo(2L));
    assertThat(ids("SELECT id FROM " + type + " WHERE touched = true ORDER BY id")).containsExactly(2, 3);

    database.transaction(() -> assertThat(count(database.command("sql", "DELETE FROM " + type + " WHERE p IS NULL"))).isEqualTo(2L));
    assertThat(ids("SELECT id FROM " + type + " ORDER BY id")).containsExactly(1, 4);
  }

  private List<Integer> ids(final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }

  private static long count(final ResultSet rs) {
    try (rs) {
      final Result result = rs.next();
      return result.<Number>getProperty("count").longValue();
    }
  }
}
