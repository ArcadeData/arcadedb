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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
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

  @Test
  void deleteAscendingRemovesTheRecordsOfTheIndex() {
    database.transaction(() -> database.command("sql", "DELETE FROM indexvaluesasc:byN"));
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void deleteAppliesItsWhereClauseToTheRecordsOfTheIndex() {
    for (final String target : new String[] { "indexvalues", "indexvaluesasc", "indexvaluesdesc" }) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("sql", "DELETE FROM " + target + ":byN WHERE n > 1")) {
          assertThat(rs.next().<Long>getProperty("count")).isEqualTo(2L);
        }
      });
      assertThat(values("SELECT FROM T")).containsExactly(1);
      database.transaction(() -> {
        database.command("sql", "INSERT INTO T SET n = 2");
        database.command("sql", "INSERT INTO T SET n = 3");
      });
    }
  }

  /** An index CREATE INDEX names by itself is {@code Type[property]}, which only a back-tick quoted name can spell. */
  @Test
  void aBackTickQuotedNameReachesAnIndexWithItsDefaultName() {
    database.command("sql", "CREATE DOCUMENT TYPE U");
    database.command("sql", "CREATE PROPERTY U.n INTEGER");
    database.command("sql", "CREATE INDEX ON U (n) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO U SET n = 20");
      database.command("sql", "INSERT INTO U SET n = 10");
    });

    assertThat(values("SELECT FROM indexvalues:`U[n]`")).containsExactly(10, 20);
    assertThat(values("SELECT FROM indexvaluesasc:`U[n]`")).containsExactly(10, 20);
    assertThat(values("SELECT FROM indexvaluesdesc:`U[n]`")).containsExactly(20, 10);
    assertThat(values("SELECT FROM indexvaluesdesc:`byN`")).containsExactly(3, 2, 1);

    database.transaction(() -> database.command("sql", "DELETE FROM indexvaluesdesc:`U[n]` WHERE n = 10"));
    assertThat(values("SELECT FROM U")).containsExactly(20);

    assertThatThrownBy(() -> database.query("sql", "SELECT FROM indexvalues:`U[nope]`").close()).isInstanceOf(SchemaException.class)
        .hasMessageContaining("U[nope]");
  }

  /** A hash index has no key order to walk: the three statements refuse it the same way, as an error of the statement. */
  @Test
  void anIndexWithoutKeyOrderIsRefusedTheSameWayByEveryStatement() {
    database.command("sql", "CREATE VERTEX TYPE H");
    database.command("sql", "CREATE PROPERTY H.n INTEGER");
    database.command("sql", "CREATE INDEX hashN ON H (n) UNIQUE_HASH");
    database.transaction(() -> database.command("sql", "INSERT INTO H SET n = 1"));

    for (final String target : new String[] { "indexvalues", "indexvaluesasc", "indexvaluesdesc" }) {
      assertThatThrownBy(() -> database.query("sql", "SELECT FROM " + target + ":hashN").close()).isInstanceOf(
          CommandSemanticException.class).hasMessageContaining("hashN").hasMessageContaining("does not allow iteration on values");
      assertThatThrownBy(() -> database.query("sql", "TRAVERSE out() FROM " + target + ":hashN").close()).isInstanceOf(
          CommandSemanticException.class).hasMessageContaining("does not allow iteration on values");
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM " + target + ":hashN"))).isInstanceOf(
          CommandSemanticException.class).hasMessageContaining("does not allow iteration on values");
    }
    assertThat(database.countType("H", false)).isEqualTo(1L);
  }

  /** The index of one bucket of a hash index is no range index: named directly, it is refused instead of failing a cast. */
  @Test
  void theBucketIndexOfAHashIndexIsRefusedAsATarget() {
    database.command("sql", "CREATE VERTEX TYPE H");
    database.command("sql", "CREATE PROPERTY H.n INTEGER");
    database.command("sql", "CREATE INDEX hashN ON H (n) UNIQUE_HASH");
    final String bucketIndex = ((TypeIndex) database.getSchema().getIndexByName("hashN")).getIndexesOnBuckets()[0].getName();

    assertThatThrownBy(() -> database.query("sql", "SELECT FROM indexvalues:`" + bucketIndex + "`").close()).isInstanceOf(
        CommandSemanticException.class).hasMessageContaining(bucketIndex);
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM index:`" + bucketIndex + "` WHERE key = 1").close()).isInstanceOf(
        CommandSemanticException.class).hasMessageContaining(bucketIndex);
    assertThatThrownBy(() -> database.query("sql", "TRAVERSE out() FROM indexvaluesdesc:`" + bucketIndex + "`").close()).isInstanceOf(
        CommandSemanticException.class).hasMessageContaining(bucketIndex);
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "DELETE FROM indexvalues:`" + bucketIndex + "`"))).isInstanceOf(
        CommandSemanticException.class).hasMessageContaining(bucketIndex);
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
