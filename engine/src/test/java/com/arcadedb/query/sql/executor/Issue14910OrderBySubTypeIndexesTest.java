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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14910: a SELECT with ORDER BY on a super type with no record of its own, read from its sub types' indexes, returned the
 * sub types' rows one sub type after the other: each index search claimed the order, and the claim also outlived a fan-out that
 * was given up for a scan.
 */
class Issue14910OrderBySubTypeIndexesTest extends TestHelper {

  @Test
  void everySubTypeIndexed() {
    createHierarchy("CREATE INDEX ON B (x) NOTUNIQUE", "CREATE INDEX ON C (x) NOTUNIQUE");
    insert("B", 2, 4);
    insert("C", 1, 3);
    assertOrdered();
  }

  @Test
  void subTypeWithoutIndexScansAndSorts() {
    createHierarchy("CREATE INDEX ON B (x) NOTUNIQUE");
    insert("B", 2, 4);
    insert("C", 1, 3);
    assertOrdered();
  }

  @Test
  void subTypeIndexedOnAnotherProperty() {
    createHierarchy("CREATE PROPERTY C.y INTEGER", "CREATE INDEX ON B (x) NOTUNIQUE", "CREATE INDEX ON C (y) NOTUNIQUE");
    insert("B", 2, 4);
    insert("C", 1, 3);
    assertOrdered();
  }

  @Test
  void nestedEmptySubType() {
    createHierarchy("CREATE DOCUMENT TYPE D EXTENDS C", "CREATE DOCUMENT TYPE E EXTENDS C", "CREATE INDEX ON B (x) NOTUNIQUE",
        "CREATE INDEX ON D (x) NOTUNIQUE", "CREATE INDEX ON E (x) NOTUNIQUE");
    insert("B", 2);
    insert("D", 1, 4);
    insert("E", 3);
    assertOrdered();
  }

  @Test
  void singleSubTypeKeepsTheIndexOrder() {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE DOCUMENT TYPE B EXTENDS A");
    database.command("sql", "CREATE PROPERTY B.x INTEGER");
    database.command("sql", "CREATE INDEX ON B (x) NOTUNIQUE");
    insert("B", 3, 1, 4, 2);
    assertOrdered();
    // one sub type answers in the index order: no sort is planned on top of it
    final String plan = database.query("sql", "EXPLAIN SELECT x FROM A WHERE x > 0 ORDER BY x").getExecutionPlan().get()
        .prettyPrint(0, 2);
    assertThat(plan).doesNotContain("ORDER BY");
  }

  @Test
  void perRecordLetResidualGivesTheIndexUpAndSorts() {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE DOCUMENT TYPE B EXTENDS A");
    database.command("sql", "CREATE PROPERTY B.x INTEGER");
    database.command("sql", "CREATE INDEX ON B (x) NOTUNIQUE");
    insert("B", 3, 1, 4, 2);
    // the residual reads a per-record LET: the sub type's index search is given up for a scan, which has to sort
    for (int run = 0; run < 2; run++) {
      assertThat(xs("SELECT x FROM A LET $v = x WHERE x > 0 AND $v > 0 ORDER BY x")).containsExactly(1, 2, 3, 4);
      assertThat(xs("SELECT x FROM A LET $v = x WHERE x > 0 AND $v > 0 ORDER BY x DESC")).containsExactly(4, 3, 2, 1);
    }
  }

  private void createHierarchy(final String... statements) {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE DOCUMENT TYPE B EXTENDS A");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS A");
    database.command("sql", "CREATE PROPERTY B.x INTEGER");
    database.command("sql", "CREATE PROPERTY C.x INTEGER");
    for (final String statement : statements)
      database.command("sql", statement);
  }

  private void insert(final String type, final int... values) {
    database.transaction(() -> {
      for (final int value : values)
        database.command("sql", "INSERT INTO " + type + " SET x = ?", value);
    });
  }

  private void assertOrdered() {
    // twice: the second run takes a copy of the cached plan
    for (int run = 0; run < 2; run++) {
      assertThat(xs("SELECT x FROM A WHERE x > 0 ORDER BY x")).containsExactly(1, 2, 3, 4);
      assertThat(xs("SELECT x FROM A WHERE x > 0 ORDER BY x DESC")).containsExactly(4, 3, 2, 1);
      assertThat(xs("SELECT x FROM A WHERE x > 0 AND x < 100 ORDER BY x DESC")).containsExactly(4, 3, 2, 1);
      assertThat(xs("SELECT x FROM A WHERE x > 0 ORDER BY x LIMIT 2")).containsExactly(1, 2);
      assertThat(xs("SELECT x FROM A WHERE x > 0 ORDER BY x SKIP 1 LIMIT 2")).containsExactly(2, 3);
      assertThat(xs("SELECT x AS c FROM A WHERE x > 0 ORDER BY c DESC LIMIT 3")).containsExactly(4, 3, 2);
    }
  }

  private List<Integer> xs(final String query) {
    final List<Integer> result = new ArrayList<>();
    try (final ResultSet rows = database.query("sql", query)) {
      while (rows.hasNext()) {
        final Result row = rows.next();
        result.add(row.hasProperty("x") ? row.<Integer>getProperty("x") : row.<Integer>getProperty("c"));
      }
    }
    return result;
  }
}
