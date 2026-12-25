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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A SELECT on a super type planned while the type had no record of its own reads its sub types' indexes alone. The plan is still
 * cached, but a copy taken from the cache is planned again once the type has a record of its own, so the record is found.
 */
class PlanCacheEmptySuperTypeTest extends TestHelper {
  // Regression: #14905
  @Test
  void aCachedPlanSeesTheRecordsTheSuperTypeGetsLater() {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE DOCUMENT TYPE B EXTENDS A");
    database.command("sql", "CREATE PROPERTY B.x INTEGER");
    database.command("sql", "CREATE INDEX ON B (x) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO B SET k = 2, x = 2"));

    assertThat(keys("SELECT k FROM A WHERE x = 2", Map.of())).containsExactlyInAnyOrder(2);
    assertThat(count("SELECT count(*) AS c FROM A WHERE x = 2")).isEqualTo(1);
    assertThat(keys("SELECT k FROM A WHERE x = :v", Map.of("v", 2))).containsExactlyInAnyOrder(2);

    database.transaction(() -> database.command("sql", "INSERT INTO A SET k = 1, x = 2"));

    assertThat(keys("SELECT k FROM A WHERE x = 2", Map.of())).containsExactlyInAnyOrder(1, 2);
    assertThat(count("SELECT count(*) AS c FROM A WHERE x = 2")).isEqualTo(2);
    assertThat(keys("SELECT k FROM A WHERE x = :v", Map.of("v", 2))).containsExactlyInAnyOrder(1, 2);
  }

  // Regression: #14905
  @Test
  void aCachedPlanSeesTheRecordsOfAnEmptyMiddleType() {
    // P <- M <- L, the index on L only: the plan reads L's index for P through M, which had no record of its own either
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE M EXTENDS P");
    database.command("sql", "CREATE DOCUMENT TYPE L EXTENDS M");
    database.command("sql", "CREATE PROPERTY L.name STRING");
    database.command("sql", "CREATE INDEX ON L (name) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO L SET k = 3, name = 'n'"));

    assertThat(keys("SELECT k FROM P WHERE name = 'n'", Map.of())).containsExactlyInAnyOrder(3);
    assertThat(keys("SELECT k FROM P WHERE name = :n", Map.of("n", "n"))).containsExactlyInAnyOrder(3);

    database.transaction(() -> database.command("sql", "INSERT INTO M SET k = 4, name = 'n'"));

    assertThat(keys("SELECT k FROM P WHERE name = 'n'", Map.of())).containsExactlyInAnyOrder(3, 4);
    assertThat(keys("SELECT k FROM P WHERE name = :n", Map.of("n", "n"))).containsExactlyInAnyOrder(3, 4);
  }

  // Regression: #14905
  @Test
  void aCachedPlanSeesTheRecordsTheTransactionInsertedIntoTheSuperType() {
    database.command("sql", "CREATE DOCUMENT TYPE U");
    database.command("sql", "CREATE DOCUMENT TYPE W EXTENDS U");
    database.command("sql", "CREATE PROPERTY W.x INTEGER");
    database.command("sql", "CREATE INDEX ON W (x) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO W SET k = 5, x = 2"));

    assertThat(keys("SELECT k FROM U WHERE x = 2", Map.of())).containsExactlyInAnyOrder(5);
    assertThat(keys("SELECT k FROM U WHERE x = :v", Map.of("v", 2))).containsExactlyInAnyOrder(5);

    database.begin();
    try {
      database.command("sql", "INSERT INTO U SET k = 6, x = 2");
      assertThat(keys("SELECT k FROM U WHERE x = 2", Map.of())).containsExactlyInAnyOrder(5, 6);
      assertThat(keys("SELECT k FROM U WHERE x = :v", Map.of("v", 2))).containsExactlyInAnyOrder(5, 6);
    } finally {
      database.rollback();
    }
    assertThat(keys("SELECT k FROM U WHERE x = 2", Map.of())).containsExactlyInAnyOrder(5);
    assertThat(keys("SELECT k FROM U WHERE x = :v", Map.of("v", 2))).containsExactlyInAnyOrder(5);
  }

  // Regression: #14905
  @Test
  void thePlanOfAnEmptySuperTypeIsStillTakenFromTheCache() {
    database.command("sql", "CREATE DOCUMENT TYPE C");
    database.command("sql", "CREATE DOCUMENT TYPE D EXTENDS C");
    database.command("sql", "CREATE PROPERTY D.x INTEGER");
    database.command("sql", "CREATE INDEX ON D (x) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET k = 7, x = 2"));

    final String sql = "SELECT k FROM C WHERE x = :v";
    final ExecutionPlanCache cache = ((DatabaseInternal) database).getExecutionPlanCache();
    keys(sql, Map.of("v", 2));
    final long puts = cache.getPutCount();
    final long hits = cache.getHitCount();
    for (int i = 0; i < 4; i++)
      assertThat(keys(sql, Map.of("v", 2))).containsExactlyInAnyOrder(7);
    assertThat(cache.getPutCount() - puts).as("plans stored again while C has no record of its own").isZero();
    assertThat(cache.getHitCount() - hits).as("plans taken from the cache").isEqualTo(4);

    // a record of its own: the cached plan no longer answers, the statement is planned and stored again
    database.transaction(() -> database.command("sql", "INSERT INTO C SET k = 8, x = 2"));
    assertThat(keys(sql, Map.of("v", 2))).containsExactlyInAnyOrder(7, 8);
    assertThat(cache.getPutCount() - puts).as("plans stored after C got a record of its own").isEqualTo(1);
    assertThat(cache.getHitCount() - hits).as("a plan refused as stale is not a hit").isEqualTo(4);
  }

  // Regression: #14905
  @Test
  void aCachedPlanThatCannotBeReplacedLeavesTheCache() {
    database.command("sql", "CREATE DOCUMENT TYPE E");
    database.command("sql", "CREATE DOCUMENT TYPE F EXTENDS E");
    database.command("sql", "CREATE PROPERTY F.x INTEGER");
    database.command("sql", "CREATE INDEX ON F (x) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO F SET k = 9, x = 2"));

    final String sql = "SELECT k FROM E WHERE x = 2";
    final ExecutionPlanCache cache = ((DatabaseInternal) database).getExecutionPlanCache();
    assertThat(keys(sql, Map.of())).containsExactlyInAnyOrder(9);
    assertThat(cache.contains(sql)).isTrue();

    // the next execution plans again and puts the new plan in place of the stale one; until then the stale plan is gone
    database.transaction(() -> database.command("sql", "INSERT INTO E SET k = 10, x = 2"));
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    assertThat(cache.get(sql, context)).isNull();
    assertThat(cache.contains(sql)).as("a stale plan is evicted, not copied and checked again by every execution").isFalse();
    assertThat(keys(sql, Map.of())).containsExactlyInAnyOrder(9, 10);
  }

  // Regression: #14905
  @Test
  void aSiblingThatGivesTheIndexUpRecordsNoEmptyType() {
    // G <- H <- I, the index on I only, and G <- J without one: the index path of G is given up for a scan, so the plan does not
    // depend on H being empty and stays cached once H has a record of its own
    database.command("sql", "CREATE DOCUMENT TYPE G");
    database.command("sql", "CREATE DOCUMENT TYPE H EXTENDS G");
    database.command("sql", "CREATE DOCUMENT TYPE I EXTENDS H");
    database.command("sql", "CREATE DOCUMENT TYPE J EXTENDS G");
    database.command("sql", "CREATE PROPERTY I.x INTEGER");
    database.command("sql", "CREATE INDEX ON I (x) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO I SET k = 11, x = 2");
      database.command("sql", "INSERT INTO J SET k = 12, x = 2");
    });

    final String sql = "SELECT k FROM G WHERE x = :v";
    final ExecutionPlanCache cache = ((DatabaseInternal) database).getExecutionPlanCache();
    assertThat(keys(sql, Map.of("v", 2))).containsExactlyInAnyOrder(11, 12);
    assertThat(cache.contains(sql)).isTrue();

    database.transaction(() -> database.command("sql", "INSERT INTO H SET k = 13, x = 2"));
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    assertThat(cache.get(sql, context)).as("the scan plan does not rest on H being empty").isNotNull();
    assertThat(keys(sql, Map.of("v", 2))).containsExactlyInAnyOrder(11, 12, 13);
  }

  // Regression: #14905
  @Test
  void aCachedUpdateOrDeleteSeesTheRecordsTheSuperTypeGetsLater() {
    database.command("sql", "CREATE DOCUMENT TYPE N");
    database.command("sql", "CREATE DOCUMENT TYPE O EXTENDS N");
    database.command("sql", "CREATE PROPERTY O.x INTEGER");
    database.command("sql", "CREATE INDEX ON O (x) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO O SET k = 14, x = 2"));

    // both source plans are planned and cached while N has no record of its own
    final String update = "UPDATE N SET done = 1 WHERE x = :v";
    final String delete = "DELETE FROM N WHERE x = :v";
    database.transaction(() -> database.command("sql", update, Map.of("v", 2)));
    database.transaction(() -> database.command("sql", delete, Map.of("v", 5)));

    database.transaction(() -> {
      database.command("sql", "INSERT INTO N SET k = 15, x = 2");
      database.command("sql", "INSERT INTO N SET k = 16, x = 5");
    });

    database.transaction(() -> database.command("sql", update, Map.of("v", 2)));
    assertThat(keys("SELECT k FROM N WHERE done = 1", Map.of())).containsExactlyInAnyOrder(14, 15);

    database.transaction(() -> database.command("sql", delete, Map.of("v", 5)));
    assertThat(keys("SELECT k FROM N", Map.of())).containsExactlyInAnyOrder(14, 15);
  }

  private List<Integer> keys(final String sql, final Map<String, Object> params) {
    final List<Integer> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, params)) {
      while (rs.hasNext())
        keys.add(rs.next().<Number>getProperty("k").intValue());
    }
    return keys;
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
