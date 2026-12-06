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
package com.arcadedb.index.hash;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for #14794: a HASH index over a STRING key of a property whose values keep their own types (a LIST or a MAP
 * with no declared item type) keyed a number by its Java text, 2 under "2" and 2.0 under "2.0", where the LSM_TREE index and the
 * scan read them as one value (issues #8993, #11578). {@code CONTAINS 2} through the hash index missed the records holding 2.0,
 * and a UNIQUE_HASH index accepted both.
 */
class HashIndexCanonicalNumberKeyIssue14794Test extends TestHelper {

  @Test
  void byItemFindsEveryNumericKind() {
    createType();
    insertTwoKinds();
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) NOTUNIQUE_HASH");

    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE 2 IN l", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINSANY [2]", 1, 2);
  }

  @Test
  void byItemWrittenAfterTheIndexExists() {
    createType();
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) NOTUNIQUE_HASH");
    insertTwoKinds();

    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 1, 2);

    // a delete finds the entry it wrote under the canonical key
    database.transaction(() -> database.command("sql", "DELETE FROM T WHERE id = 2"));
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 1);
    assertThat(database.getSchema().getType("T").getAllIndexes(false).iterator().next().countEntries()).isEqualTo(1L);
  }

  @Test
  void compositeByItem() {
    createType();
    insertTwoKinds();
    database.command("sql", "CREATE INDEX ON T (a, l BY ITEM) NOTUNIQUE_HASH");

    assertIndexedIds("SELECT id FROM T WHERE a = 2 AND l CONTAINS 2", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE a = 2 AND l CONTAINS 2.0", 1, 2);
  }

  @Test
  void byValueAndNestedList() {
    createType();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET id = 1, m = {'a': 2}, l = [[1]]");
      database.command("sql", "INSERT INTO T SET id = 2, m = {'a': 2.0}, l = [[1.0]]");
    });
    database.command("sql", "CREATE INDEX ON T (m BY VALUE) NOTUNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) NOTUNIQUE_HASH");

    assertIndexedIds("SELECT id FROM T WHERE m CONTAINSVALUE 2", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE m CONTAINSVALUE 2.0", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS [1]", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS [1.0]", 1, 2);
  }

  @Test
  void uniqueHashRefusesTheOtherNumericKind() {
    createType();
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) UNIQUE_HASH");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 1, l = [2]"));

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 2, l = [2.0]")))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 3, l = [2.00]")))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  private void createType() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.a INTEGER");
    database.command("sql", "CREATE PROPERTY T.l LIST");
    database.command("sql", "CREATE PROPERTY T.m MAP");
  }

  private void insertTwoKinds() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET id = 1, a = 2, l = [2]");
      database.command("sql", "INSERT INTO T SET id = 2, a = 2, l = [2.0]");
    });
  }

  private void assertIndexedIds(final String query, final Integer... expected) {
    try (final ResultSet rs = database.query("sql", query)) {
      final List<Integer> ids = new ArrayList<>();
      rs.forEachRemaining(r -> ids.add(r.<Number>getProperty("id").intValue()));
      assertThat(ids).as(query).containsExactlyInAnyOrder(expected);
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(query).contains("FETCH FROM INDEX");
    }
  }
}
