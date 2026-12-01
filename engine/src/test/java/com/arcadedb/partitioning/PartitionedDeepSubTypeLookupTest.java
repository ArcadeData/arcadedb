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
package com.arcadedb.partitioning;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The index of a partitioned type reaches the records of its sub types by re-deriving the bucket in each sub type. It stopped at the
 * direct children, so a record of a GRANDCHILD was invisible to a lookup of its key: the index answered nothing, a SELECT through it
 * answered nothing, and the UNIQUE index of the root accepted a second record with the same key.
 */
class PartitionedDeepSubTypeLookupTest extends TestHelper {
  private static final String[] KEYS = { "a", "b", "c", "d", "e", "f" };

  private void createHierarchy() {
    database.command("sql", "CREATE VERTEX TYPE Root BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Root.k STRING");
    database.command("sql", "CREATE INDEX ON Root (k) UNIQUE");
    database.command("sql", "ALTER TYPE Root BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Root BUCKETS 3");
    database.command("sql", "CREATE VERTEX TYPE Grandchild EXTENDS Child BUCKETS 4");
    database.transaction(() -> {
      for (final String key : KEYS)
        database.newVertex("Grandchild").set("k", key).save();
    });
  }

  @Test
  void theIndexOfTheRootFindsTheRecordsOfAGrandchild() {
    createHierarchy();
    final TypeIndex index = database.getSchema().getType("Root").getPolymorphicIndexByProperties("k");
    database.transaction(() -> {
      for (final String key : KEYS) {
        assertThat(index.get(new Object[] { key }).hasNext()).as("index lookup of %s", key).isTrue();
        try (final ResultSet rs = database.query("sql", "SELECT FROM Grandchild WHERE k = :k", Map.of("k", key))) {
          assertThat(rs.stream().count()).as("SELECT FROM Grandchild WHERE k = %s", key).isEqualTo(1);
        }
      }
    });
  }

  @Test
  void theUniqueIndexOfTheRootRefusesADuplicateOfAGrandchildKey() {
    createHierarchy();
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("Grandchild").set("k", "a").save()))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("Root").set("k", "b").save()))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(database.countType("Root", true)).isEqualTo(KEYS.length);
  }
}
