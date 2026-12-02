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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14903: a sub-query operand of a comparison that answers one row of one column compares as that value, as arithmetic
 * already read it, and one that answers one record compares as that record. {@code n = (SELECT max(n) FROM D)} matched nothing
 * while {@code n = (SELECT max(n) FROM D) + 0} matched the row. A sub-query of no row, of several rows or of several columns is
 * still the list it is.
 */
class ScalarSubqueryComparisonIssue14903Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.command("sql", "CREATE DOCUMENT TYPE I");
      database.command("sql", "CREATE PROPERTY I.n INTEGER");
      database.command("sql", "CREATE INDEX ON I (n) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE EDGE TYPE E");
      for (int i = 0; i < 4; i++) {
        database.command("sql", "INSERT INTO D SET n = ?", i);
        database.command("sql", "INSERT INTO I SET n = ?", i);
        // two properties: a record row is compared as the record, not as one of its properties
        database.command("sql", "CREATE VERTEX V SET n = ?, name = ?", i, "v" + i);
      }
      database.command("sql", "INSERT INTO D SET n = null");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE n = 0) TO (SELECT FROM V WHERE n = 1)");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE n = 1) TO (SELECT FROM V WHERE n = 2)");
    });
  }

  @Test
  void everyComparisonOperatorReadsTheValue() {
    assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) FROM D)")).containsExactly(3);
    assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) FROM D) + 0")).containsExactly(3);
    assertThat(ns("SELECT n FROM D WHERE n >= (SELECT max(n) FROM D)")).containsExactly(3);
    assertThat(ns("SELECT n FROM D WHERE n > (SELECT min(n) FROM D)")).containsExactly(1, 2, 3);
    assertThat(ns("SELECT n FROM D WHERE n < (SELECT max(n) FROM D)")).containsExactly(0, 1, 2);
    assertThat(ns("SELECT n FROM D WHERE n <= (SELECT min(n) FROM D)")).containsExactly(0);
    assertThat(ns("SELECT n FROM D WHERE n <> (SELECT max(n) FROM D)")).containsExactly(0, 1, 2);
    assertThat(ns("SELECT n FROM D WHERE n != (SELECT max(n) FROM D)")).containsExactly(0, 1, 2);
    assertThat(ns("SELECT n FROM D WHERE n BETWEEN (SELECT min(n) + 1 FROM D) AND (SELECT max(n) - 1 FROM D)")).containsExactly(1, 2);
  }

  @Test
  void theSideTheSubqueryIsWrittenOnDoesNotMatter() {
    assertThat(ns("SELECT n FROM D WHERE (SELECT max(n) FROM D) = n")).containsExactly(3);
    assertThat(ns("SELECT n FROM D WHERE (SELECT max(n) FROM D) > n")).containsExactly(0, 1, 2);
    assertThat(ns("SELECT n FROM D WHERE n = ((SELECT max(n) FROM D))")).containsExactly(3);
  }

  @Test
  void aRecordRowComparesAsTheRecord() {
    assertThat(ns("SELECT n FROM D WHERE @rid = (SELECT @rid FROM D WHERE n = 2)")).containsExactly(2);
    assertThat(ns("SELECT n FROM V WHERE @rid = (SELECT FROM V WHERE n = 1)")).containsExactly(1);
    assertThat(ns("SELECT n FROM V WHERE @rid <> (SELECT FROM V WHERE n = 1)")).containsExactly(0, 2, 3);
  }

  @Test
  void updateAndDeleteSeeTheValue() {
    database.transaction(() -> {
      assertThat(count("UPDATE D SET hit = true WHERE n = (SELECT max(n) FROM D)")).isEqualTo(1L);
      assertThat(count("DELETE FROM E WHERE @out = (SELECT FROM V WHERE n = 0)")).isEqualTo(1L);
    });
    assertThat(ns("SELECT n FROM D WHERE hit = true")).containsExactly(3);
    assertThat(ns("SELECT out.n AS n FROM E")).containsExactly(1);
  }

  @Test
  void anIndexedPropertyAnswersAsTheScan() {
    assertThat(ns("SELECT n FROM I WHERE n = (SELECT max(n) FROM I)")).containsExactly(3);
    assertThat(ns("SELECT n FROM I WHERE n >= (SELECT max(n) - 1 FROM I)")).containsExactly(2, 3);
    assertThat(ns("SELECT n FROM I WHERE n BETWEEN (SELECT min(n) + 1 FROM I) AND (SELECT max(n) - 1 FROM I)")).containsExactly(1, 2);
  }

  @Test
  void aNullValueIsUnknown() {
    assertThat(ns("SELECT n FROM D WHERE n = (SELECT n FROM D WHERE n IS NULL)")).isEmpty();
    assertThat(ns("SELECT n FROM D WHERE NOT (n = (SELECT n FROM D WHERE n IS NULL))")).isEmpty();
  }

  /** No row, several rows or several columns: the operand is still the list of rows, which no integer equals. */
  @ParameterizedTest
  @ValueSource(strings = { "SELECT n FROM D WHERE n > 9", "SELECT n FROM D WHERE n > 1", "SELECT n, 1 AS x FROM D WHERE n = 2" })
  void anyOtherAnswerIsStillTheListOfRows(final String subquery) {
    assertThat(ns("SELECT n FROM D WHERE n = (" + subquery + ")")).isEmpty();
  }

  @Test
  void theModifierFormsAreUnchanged() {
    assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) AS m FROM D).m[0]")).containsExactly(3);
    assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) AS m FROM D)[0].m")).containsExactly(3);
    assertThat(ns("SELECT n FROM D WHERE n IN (SELECT n FROM D WHERE n > 1)")).containsExactly(2, 3);
  }

  private List<Integer> ns(final String sql) {
    final List<Integer> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      rs.forEachRemaining(r -> values.add(r.<Integer>getProperty("n")));
    }
    values.sort(null);
    return values;
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.command("sql", sql)) {
      return rs.next().<Number>getProperty("count").longValue();
    }
  }
}
