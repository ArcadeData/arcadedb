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
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A range served by a single-property BY ITEM / BY KEY / BY VALUE index returns a record once, as without the index, and an UPDATE
 * over it writes the record once. The index holds one entry per item, and the record was met once per matching item.
 */
class ByItemIndexDistinctTest extends TestHelper {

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

  private static Stream<String> rangeQueries() {
    return Stream.of(
        "SELECT id FROM T WHERE l < 5",
        "SELECT id FROM T WHERE l >= 1",
        "SELECT id FROM T WHERE l BETWEEN 1 AND 3",
        "SELECT id FROM M WHERE m BETWEEN 1 AND 3",
        "SELECT id FROM K WHERE m BETWEEN 'a' AND 'c'");
  }

  // Regression: #14520
  @ParameterizedTest
  @MethodSource("rangeQueries")
  void aRangeOverTheItemsReturnsTheRecordOnce(final String query) {
    assertThat(rows(query)).isEqualTo(1);
  }

  // Regression: #14520
  /**
   * The checks above would also pass if the planner stopped choosing the index: they pin the index being the one that serves the
   * range, and the DISTINCT step that follows its entries.
   */
  @ParameterizedTest
  @MethodSource("rangeQueries")
  void theIndexServesTheRangeAndItsEntriesAreMadeDistinct(final String query) {
    final String plan;
    try (final ResultSet rs = database.query("sql", query)) {
      plan = rs.getExecutionPlan().get().prettyPrint(0, 3);
    }
    assertThat(plan).contains("FETCH FROM INDEX").contains("DISTINCT");
  }

  // Regression: #14520
  @Test
  void everyRecordIsReturnedOnceWhateverItsNumberOfMatchingItems() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET id = 2, l = [1, 1, 2]");
      database.command("sql", "INSERT INTO T SET id = 3, l = [10, 11]");
      database.command("sql", "INSERT INTO T SET id = 4, l = []");
      database.command("sql", "INSERT INTO T SET id = 5, l = [4, 20, 4]");
    });

    assertThat(ids("SELECT id FROM T WHERE l < 5")).containsExactly(1, 2, 5);
    assertThat(ids("SELECT id FROM T WHERE l >= 10")).containsExactly(3, 5);
    assertThat(ids("SELECT id FROM T WHERE l BETWEEN 2 AND 11")).containsExactly(1, 2, 3, 5);
    assertThat(ids("SELECT id FROM T WHERE l > 0 AND l < 3")).containsExactly(1, 2);
    // a lookup of an item the record holds twice (an equality `l = 1` compares the whole list, issue #15219)
    assertThat(ids("SELECT id FROM T WHERE l CONTAINS 1")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM T WHERE l CONTAINS 4")).containsExactly(5);
  }

  // Regression: #14520
  @Test
  void aUniqueIndexOnTheItemsReturnsTheRecordOnceToo() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE U");
      database.command("sql", "CREATE PROPERTY U.l LIST OF INTEGER");
      database.command("sql", "CREATE INDEX ON U (l BY ITEM) UNIQUE");
      database.command("sql", "INSERT INTO U SET id = 1, l = [1, 2, 3]");
      database.command("sql", "INSERT INTO U SET id = 2, l = [7, 8]");
    });

    assertThat(ids("SELECT id FROM U WHERE l < 5")).containsExactly(1);
    assertThat(ids("SELECT id FROM U WHERE l BETWEEN 1 AND 8")).containsExactly(1, 2);
  }

  // Regression: #14520
  @Test
  void aMapHoldingTheSameValueTwiceIsReturnedOnce() {
    database.transaction(() -> database.command("sql", "INSERT INTO M SET id = 2, m = {'a': 1, 'b': 1, 'c': 9}"));

    assertThat(ids("SELECT id FROM M WHERE m BETWEEN 1 AND 3")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM M WHERE m >= 9")).containsExactly(2);
  }

  // Regression: #14520
  @Test
  void aLimitCountsRecordsNotIndexEntries() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE L");
      database.command("sql", "CREATE PROPERTY L.l LIST OF INTEGER");
      database.command("sql", "CREATE INDEX ON L (l BY ITEM) NOTUNIQUE");
      // the first two entries of the range, in key order, are both the first record's
      database.command("sql", "INSERT INTO L SET id = 1, l = [2, 3]");
      database.command("sql", "INSERT INTO L SET id = 2, l = [4]");
    });

    assertThat(ids("SELECT id FROM L WHERE l BETWEEN 2 AND 4 LIMIT 2")).containsExactly(1, 2);
  }

  // Regression: #14520
  /**
   * A guard rather than a reproduction: the union of the OR branches already removes the duplicates, so this one passed before the
   * fix too. It keeps the branch served by the BY ITEM index from returning the record twice if that union ever stops doing so.
   */
  @Test
  void anOrOfTwoIndexedBranchesReturnsTheRecordOnce() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE O");
      database.command("sql", "CREATE PROPERTY O.l LIST OF INTEGER");
      database.command("sql", "CREATE PROPERTY O.n INTEGER");
      database.command("sql", "CREATE INDEX ON O (l BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON O (n) NOTUNIQUE");
      database.command("sql", "INSERT INTO O SET id = 1, n = 1, l = [1, 2, 3]");
      database.command("sql", "INSERT INTO O SET id = 2, n = 99, l = [50]");
      database.command("sql", "INSERT INTO O SET id = 3, n = 3, l = [60]");
    });

    assertThat(ids("SELECT id FROM O WHERE l < 5 OR n = 99")).containsExactly(1, 2);
  }

  // Regression: #14520
  @Test
  void countStarCountsTheRecordOnce() {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS n FROM T WHERE l < 5")) {
      assertThat(rs.next().<Number>getProperty("n").longValue()).isEqualTo(1L);
    }
  }

  // Regression: #14520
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

  private List<Integer> ids(final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    Collections.sort(ids);
    return ids;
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
