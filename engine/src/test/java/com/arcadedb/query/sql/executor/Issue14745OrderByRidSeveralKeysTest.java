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
 * Regression test for issue #14745: an ORDER BY of several keys whose {@code @rid} key is not projected read {@code @rid} off the
 * projected row, which has no identity, instead of the generated column the planner projected it into, so every key was null and
 * the rows came back ordered by the other keys only.
 */
class Issue14745OrderByRidSeveralKeysTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("P", 1);
    database.transaction(() -> {
      for (int k = 1; k <= 4; k++)
        database.newDocument("P").set("k", k).set("g", k % 2).save();
    });
  }

  @Test
  void ridDescendingThenAnotherKey() {
    assertThat(keys("SELECT k FROM P ORDER BY @rid DESC, k")).containsExactly(4, 3, 2, 1);
    assertThat(keys("SELECT k FROM P WHERE k > 0 ORDER BY @rid DESC, k")).containsExactly(4, 3, 2, 1);
    assertThat(keys("SELECT k FROM P ORDER BY @rid DESC, k LIMIT 2")).containsExactly(4, 3);
  }

  @Test
  void ridAsSecondKey() {
    assertThat(keys("SELECT k FROM P ORDER BY g, @rid DESC")).containsExactly(4, 2, 3, 1);
  }

  @Test
  void agreesWithTheProjectedRid() {
    assertThat(keys("SELECT k FROM P ORDER BY @rid DESC, k")).isEqualTo(keys("SELECT k, @rid AS r FROM P ORDER BY r DESC, k"));
    assertThat(keys("SELECT k FROM P ORDER BY @rid DESC, k")).isEqualTo(keys("SELECT FROM P ORDER BY @rid DESC, k"));
  }

  @Test
  void singleRidKeyStillUsesTheReversedScan() {
    assertThat(keys("SELECT k FROM P ORDER BY @rid DESC")).containsExactly(4, 3, 2, 1);
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT k FROM P ORDER BY @rid DESC")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("ORDER BY");
    }
  }

  @Test
  void generatedColumnDoesNotLeak() {
    try (final ResultSet rs = database.query("sql", "SELECT k FROM P ORDER BY @rid DESC, k")) {
      assertThat(rs.next().getPropertyNames()).containsExactly("k");
    }
  }

  private List<Integer> keys(final String query) {
    final List<Integer> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("k"));
    }
    return keys;
  }
}
