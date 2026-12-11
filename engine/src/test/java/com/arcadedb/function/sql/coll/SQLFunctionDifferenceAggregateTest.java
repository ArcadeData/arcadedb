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
package com.arcadedb.function.sql.coll;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * difference() works as an aggregate when it is given one argument, as the function documents ({@code SELECT difference(tags) FROM
 * book}): the items of the first value less the items of every value after it. It had the inline mode only, so the aggregate
 * answered null whatever the rows held.
 */
class SQLFunctionDifferenceAggregateTest extends TestHelper {
  @Override
  protected void beginTest() {
    // one bucket: the rows are read in the order they were written, which is the order the aggregate subtracts in
    database.command("sql", "CREATE DOCUMENT TYPE Book BUCKETS 1").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Book SET n = 1, tags = [1, 2, 3]").close();
      database.command("sql", "INSERT INTO Book SET n = 2, tags = [2, 3, 4]").close();
      database.command("sql", "INSERT INTO Book SET n = 3, tags = [3, 4, 5]").close();
      database.command("sql", "INSERT INTO Book SET n = 4, tags = null").close();
      database.command("sql", "INSERT INTO Book SET n = 5, tags = [3]").close();
    });
  }

  @Test
  void theAggregateIsTheFirstValueLessTheOthers() {
    assertThat(aggregate("SELECT difference(tags) AS d FROM Book WHERE n <= 3")).isEqualTo(Set.of(1));
    assertThat(aggregate("SELECT difference(tags) AS d FROM Book WHERE n = 1")).isEqualTo(Set.of(1, 2, 3));
    assertThat(aggregate("SELECT difference(tags) AS d FROM Book WHERE n IN [1, 2]")).isEqualTo(Set.of(1));
  }

  @Test
  void aNullRowIsSkippedAndAScalarIsOneItem() {
    assertThat(aggregate("SELECT difference(tags) AS d FROM Book WHERE n IN [1, 4, 5]")).isEqualTo(Set.of(1, 2));
    assertThat(aggregate("SELECT difference(n) AS d FROM Book WHERE n <= 3")).isEqualTo(Set.of(1));
    assertThat(aggregate("SELECT difference(n) AS d FROM Book WHERE n = 3")).isEqualTo(Set.of(3));
  }

  @Test
  void theAggregateRunsPerGroup() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Book SET n = 6, g = 'a', tags = ['x', 'y']").close();
      database.command("sql", "INSERT INTO Book SET n = 7, g = 'a', tags = ['y']").close();
      database.command("sql", "INSERT INTO Book SET n = 8, g = 'b', tags = ['z']").close();
    });
    try (final ResultSet rs = database.query("sql", "SELECT g, difference(tags) AS d FROM Book WHERE n >= 6 GROUP BY g ORDER BY g")) {
      assertThat(rs.next().<Set<Object>>getProperty("d")).isEqualTo(Set.of("x"));
      assertThat(rs.next().<Set<Object>>getProperty("d")).isEqualTo(Set.of("z"));
    }
  }

  @Test
  void theInlineFormIsUnchanged() {
    try (final ResultSet rs = database.query("sql", "SELECT difference([1, 2, 3], [2], [3]) AS d")) {
      assertThat(rs.next().<Set<Object>>getProperty("d")).isEqualTo(Set.of(1));
    }
  }

  private Set<Object> aggregate(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("d");
    }
  }
}
