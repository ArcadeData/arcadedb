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
 * Issue #14905: a SELECT on a super type planned while the type had no record of its own reads its sub types' indexes alone. The plan
 * is still cached, but a copy taken from the cache is planned again once the type has a record of its own, so the record is found.
 */
class Issue14905PlanCacheEmptySuperTypeTest extends TestHelper {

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

    database.transaction(() -> database.command("sql", "INSERT INTO M SET k = 4, name = 'n'"));

    assertThat(keys("SELECT k FROM P WHERE name = 'n'", Map.of())).containsExactlyInAnyOrder(3, 4);
  }

  @Test
  void aCachedPlanSeesTheRecordsTheTransactionInsertedIntoTheSuperType() {
    database.command("sql", "CREATE DOCUMENT TYPE U");
    database.command("sql", "CREATE DOCUMENT TYPE W EXTENDS U");
    database.command("sql", "CREATE PROPERTY W.x INTEGER");
    database.command("sql", "CREATE INDEX ON W (x) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO W SET k = 5, x = 2"));

    assertThat(keys("SELECT k FROM U WHERE x = 2", Map.of())).containsExactlyInAnyOrder(5);

    database.begin();
    try {
      database.command("sql", "INSERT INTO U SET k = 6, x = 2");
      assertThat(keys("SELECT k FROM U WHERE x = 2", Map.of())).containsExactlyInAnyOrder(5, 6);
    } finally {
      database.rollback();
    }
    assertThat(keys("SELECT k FROM U WHERE x = 2", Map.of())).containsExactlyInAnyOrder(5);
  }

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
