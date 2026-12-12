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
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code indexvalues:}, {@code indexvaluesasc:} and {@code indexvaluesdesc:} targets kept the whole token, prefix included,
 * as the index name and left the parsed name null: SELECT and DELETE failed with a {@code NullPointerException} when the planner
 * copied the FROM clause, and TRAVERSE looked the index up as {@code indexvalues:<name>} (issue #15030).
 */
class Issue15030IndexValuesTargetTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE PROPERTY T.n INTEGER");
    database.command("sql", "CREATE INDEX byN ON T (n) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET n = 2");
      database.command("sql", "INSERT INTO T SET n = 3");
      database.command("sql", "INSERT INTO T SET n = 1");
    });
  }

  @Test
  void selectReturnsTheRecordsOfTheIndexInKeyOrder() {
    assertThat(values("SELECT FROM indexvalues:byN")).containsExactly(1, 2, 3);
    assertThat(values("SELECT FROM indexvaluesasc:byN")).containsExactly(1, 2, 3);
    assertThat(values("SELECT FROM indexvaluesdesc:byN")).containsExactly(3, 2, 1);
  }

  @Test
  void traverseStartsFromTheRecordsOfTheIndex() {
    assertThat(values("TRAVERSE out() FROM indexvalues:byN")).containsExactlyInAnyOrder(1, 2, 3);
    assertThat(values("TRAVERSE out() FROM indexvaluesdesc:byN")).containsExactlyInAnyOrder(1, 2, 3);
  }

  @Test
  void deleteRemovesTheRecordsOfTheIndex() {
    database.transaction(() -> database.command("sql", "DELETE FROM indexvalues:byN"));
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void deleteDescendingRemovesTheRecordsOfTheIndex() {
    database.transaction(() -> database.command("sql", "DELETE FROM indexvaluesdesc:byN"));
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void aMissingIndexIsRefusedAsNotFound() {
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM indexvalues:nope").close()).isInstanceOf(SchemaException.class)
        .hasMessageContaining("nope").hasMessageNotContaining("indexvalues:");
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM indexvaluesdesc:nope").close()).isInstanceOf(
        SchemaException.class);
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM indexvalues:nope"))).isInstanceOf(
        SchemaException.class);
  }

  private List<Integer> values(final String sql) {
    final List<Integer> result = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        result.add(rs.next().getProperty("n"));
    }
    return result;
  }
}
