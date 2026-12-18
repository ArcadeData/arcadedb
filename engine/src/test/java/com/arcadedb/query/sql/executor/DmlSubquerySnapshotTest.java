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
import com.arcadedb.database.Identifiable;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.SQLQueryEngine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A $parent sub-query in the WHERE of an UPDATE or a DELETE, and any sub-query in a SET, ran per record while the statement wrote,
 * so it saw the records the statement had already changed, and the same UPDATE answered differently with an index (which
 * materialized the source first) than with a scan. The rows are now chosen, and an uncorrelated SET sub-query computed, before the
 * first write; the SET sub-query also runs once instead of once per record.
 */
class DmlSubquerySnapshotTest extends TestHelper {
  private static final String        COUNTED = "issue14870Counted";
  private final        AtomicInteger calls   = new AtomicInteger();

  @Override
  protected void beginTest() {
    functions().register(new SQLFunctionAbstract(COUNTED) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        calls.incrementAndGet();
        return params[0];
      }

      @Override
      public String getSyntax() {
        return COUNTED + "(<value>)";
      }
    });

    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE H");
      database.command("sql", "CREATE DOCUMENT TYPE HI");
      database.command("sql", "CREATE PROPERTY HI.f INTEGER");
      database.command("sql", "CREATE INDEX ON HI (f) NOTUNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE U");
      database.command("sql", "CREATE PROPERTY U.k INTEGER");
      database.command("sql", "CREATE INDEX ON U (k) UNIQUE");
      for (int k = 1; k <= 6; k++) {
        database.newDocument("H").set("k", k).set("f", 0).save();
        database.newDocument("HI").set("k", k).set("f", 0).save();
        database.newDocument("U").set("k", k).save();
      }
    });
  }

  @Override
  protected void endTest() {
    functions().unregister(COUNTED);
  }

  // Regression: #14870
  @Test
  void correlatedWhereOfUpdateAnswersTheSameOnScanAndIndex() {
    for (final String type : List.of("H", "HI")) {
      final long updated = count(
          "UPDATE " + type + " SET f = 1 WHERE f = 0 AND (SELECT count(*) AS c FROM " + type + " WHERE f = 1 AND k < $parent.$current.k).c[0] = 0");
      assertThat(updated).as(type).isEqualTo(6);
      assertThat(ints("SELECT f AS v FROM " + type + " ORDER BY k")).as(type).containsExactly(1, 1, 1, 1, 1, 1);
    }
  }

  // Regression: #14870
  @Test
  void correlatedWhereOfDeleteSeesTheRecordsBeforeTheStatement() {
    assertThat(count("DELETE FROM H WHERE (SELECT count(*) AS c FROM H WHERE k < $parent.$current.k).c[0] < 2")).isEqualTo(2);
    assertThat(ints("SELECT k AS v FROM H ORDER BY k")).containsExactly(3, 4, 5, 6);

    assertThat(count("DELETE FROM HI WHERE f = 0 AND (SELECT count(*) AS c FROM HI WHERE k < $parent.$current.k).c[0] < 2")).isEqualTo(2);
    assertThat(ints("SELECT k AS v FROM HI ORDER BY k")).containsExactly(3, 4, 5, 6);
  }

  // Regression: #14870
  @Test
  void correlatedWhereWithLimitUpdatesTheFirstMatches() {
    assertThat(count("UPDATE H SET f = 1 WHERE (SELECT count(*) AS c FROM H WHERE f = 1 AND k <> $parent.$current.k).c[0] = 0 LIMIT 2")).isEqualTo(2);
    assertThat(ints("SELECT k AS v FROM H WHERE f = 1 ORDER BY k")).hasSize(2);
  }

  // Regression: #14870
  @Test
  void uncorrelatedSetSubqueryReadsTheRecordsBeforeTheStatement() {
    assertThat(count("UPDATE H SET r = ifnull((SELECT max(r) AS m FROM H)[0].m, 0) + 1")).isEqualTo(6);
    assertThat(ints("SELECT r AS v FROM H ORDER BY k")).containsExactly(1, 1, 1, 1, 1, 1);
  }

  // Regression: #14870
  @Test
  void uncorrelatedSetSubqueryRunsOnce() {
    calls.set(0);
    assertThat(count("UPDATE H SET r = (SELECT issue14870Counted(k) AS m FROM H WHERE k = 6)[0].m")).isEqualTo(6);
    assertThat(calls.get()).as("the SET sub-query ran once, not once per record").isEqualTo(1);
    assertThat(ints("SELECT r AS v FROM H ORDER BY k")).containsExactly(6, 6, 6, 6, 6, 6);
  }

  // Regression: #14870
  @Test
  void setAndWhereSubqueriesKeepTheirOwnValues() {
    assertThat(count("UPDATE H SET r = (SELECT max(k) AS m FROM H)[0].m WHERE k = (SELECT min(k) AS m FROM H)[0].m")).isEqualTo(1);
    assertThat(ints("SELECT r AS v FROM H WHERE r IS NOT NULL")).containsExactly(6);
    assertThat(ints("SELECT k AS v FROM H WHERE r IS NOT NULL")).containsExactly(1);
  }

  // Regression: #14870
  @Test
  void uncorrelatedSetSubqueryWithReturnAfterAndUpsert() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE H SET r = (SELECT max(k) AS m FROM H)[0].m RETURN AFTER WHERE k = 2")) {
        assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(6);
        assertThat(rs.hasNext()).isFalse();
      }
    });
    assertThat(count("UPDATE U SET k = 7, r = (SELECT max(k) AS m FROM U)[0].m UPSERT WHERE k = 7")).isEqualTo(1);
    assertThat(ints("SELECT r AS v FROM U WHERE k = 7")).containsExactly(6);
  }

  // Regression: #14870
  @Test
  void correlatedSetSubqueryStillRunsPerRecord() {
    calls.set(0);
    assertThat(count("UPDATE H SET r = (SELECT issue14870Counted(k) AS m FROM H WHERE k = $parent.$current.k)[0].m")).isEqualTo(6);
    assertThat(calls.get()).isEqualTo(6);
    assertThat(ints("SELECT r AS v FROM H ORDER BY k")).containsExactly(1, 2, 3, 4, 5, 6);
  }

  // Regression: #14870
  @Test
  void aStatementWithoutCorrelatedSubqueryIsNotMaterialized() {
    assertThat(plan("EXPLAIN UPDATE H SET f = 1 WHERE k > 2")).doesNotContain("MATERIALIZE");
    assertThat(plan("EXPLAIN DELETE FROM H WHERE k > 2")).doesNotContain("MATERIALIZE");
    assertThat(plan("EXPLAIN DELETE FROM H WHERE k = (SELECT min(k) AS m FROM H)[0].m")).doesNotContain("MATERIALIZE");
    assertThat(plan("EXPLAIN UPDATE H SET r = (SELECT max(k) AS m FROM H)[0].m")).doesNotContain("MATERIALIZE").contains("LET (once)");
    assertThat(plan("EXPLAIN DELETE FROM H WHERE (SELECT count(*) AS c FROM H WHERE k < $parent.$current.k).c[0] < 2")).contains(
        "MATERIALIZE");
  }

  private long count(final String sql) {
    final long[] count = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", sql)) {
        count[0] = rs.next().<Number>getProperty("count").longValue();
      }
    });
    return count[0];
  }

  private List<Integer> ints(final String sql) {
    final List<Integer> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      rs.forEachRemaining(r -> values.add(r.<Number>getProperty("v").intValue()));
    }
    return values;
  }

  private String plan(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }

  private DefaultSQLFunctionFactory functions() {
    return ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory();
  }
}
