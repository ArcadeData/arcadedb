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
import com.arcadedb.index.Index;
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

  /**
   * Each type below the partitioned root re-derives its own placement, at any depth: a middle type that cannot prune falls back to
   * its own buckets, and a grandchild that is partitioned itself, with a bucket count of its own, is reached through ITS strategy and
   * not through the one of the root.
   */
  @Test
  void aPartitionedGrandchildIsReachedThroughItsOwnStrategy() {
    database.command("sql", "CREATE VERTEX TYPE Root BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Root.k STRING");
    database.command("sql", "CREATE INDEX ON Root (k) UNIQUE");
    database.command("sql", "ALTER TYPE Root BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Root BUCKETS 2");
    database.command("sql", "ALTER TYPE Child BUCKETSELECTIONSTRATEGY `round-robin`");
    database.command("sql", "CREATE VERTEX TYPE Grandchild EXTENDS Child BUCKETS 5");
    database.command("sql", "ALTER TYPE Grandchild BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    assertThat(database.getSchema().getType("Child").getBucketSelectionStrategy().getName()).isEqualTo("round-robin");
    assertThat(database.getSchema().getType("Grandchild").getBucketSelectionStrategy().getName()).startsWith("partitioned");

    database.transaction(() -> {
      for (final String key : KEYS)
        database.newVertex("Grandchild").set("k", key).save();
    });

    final TypeIndex index = database.getSchema().getType("Root").getPolymorphicIndexByProperties("k");
    for (final String key : KEYS) {
      assertThat(index.get(new Object[] { key }).hasNext()).as("index lookup of %s", key).isTrue();
      try (final ResultSet rs = database.query("sql", "SELECT FROM Grandchild WHERE k = :k", Map.of("k", key))) {
        assertThat(rs.stream().count()).as("SELECT FROM Grandchild WHERE k = %s", key).isEqualTo(1);
      }
    }
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("Grandchild").set("k", "c").save()))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(database.countType("Root", true)).isEqualTo(KEYS.length);
  }

  /** The walk does not stop at the grandchild: the records of every type below the root are reached. */
  @Test
  void theIndexOfTheRootFindsTheRecordsOfEveryTypeBelowIt() {
    database.command("sql", "CREATE VERTEX TYPE Root BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Root.k STRING");
    database.command("sql", "CREATE INDEX ON Root (k) UNIQUE");
    database.command("sql", "ALTER TYPE Root BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Root BUCKETS 3");
    database.command("sql", "CREATE VERTEX TYPE Grandchild EXTENDS Child BUCKETS 4");
    database.command("sql", "CREATE VERTEX TYPE GreatGrandchild EXTENDS Grandchild BUCKETS 2");
    database.transaction(() -> {
      for (int i = 0; i < KEYS.length; i++)
        database.newVertex(i % 2 == 0 ? "GreatGrandchild" : "Grandchild").set("k", KEYS[i]).save();
    });

    final TypeIndex index = database.getSchema().getType("Root").getPolymorphicIndexByProperties("k");
    for (final String key : KEYS)
      assertThat(index.get(new Object[] { key }).hasNext()).as("index lookup of %s", key).isTrue();
    for (final String key : KEYS)
      assertThatThrownBy(() -> database.transaction(() -> database.newVertex("GreatGrandchild").set("k", key).save()))
          .as("duplicate of %s", key)
          .isInstanceOf(DuplicatedKeyException.class);
    assertThat(database.countType("Root", true)).isEqualTo(KEYS.length);
  }

  /**
   * A type with two super types is below the root through two paths. The indexes of a key list it once: a second visit would put its
   * sub-index in the answer twice, and every consumer that adds up the indexes of a key (the unique check, the planner's estimate by
   * bucket index) would count it twice.
   */
  @Test
  void aTypeBelowTheRootThroughTwoPathsIsListedOnce() {
    database.command("sql", "CREATE VERTEX TYPE Root BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Root.k STRING");
    database.command("sql", "CREATE INDEX ON Root (k) UNIQUE");
    database.command("sql", "ALTER TYPE Root BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.command("sql", "CREATE VERTEX TYPE Left EXTENDS Root BUCKETS 2");
    database.command("sql", "CREATE VERTEX TYPE Right EXTENDS Root BUCKETS 2");
    database.command("sql", "CREATE VERTEX TYPE Both EXTENDS Left, Right BUCKETS 4");
    database.transaction(() -> {
      for (final String key : KEYS)
        database.newVertex("Both").set("k", key).save();
    });

    final TypeIndex index = database.getSchema().getType("Root").getPolymorphicIndexByProperties("k");
    for (final String key : KEYS) {
      assertThat(index.getIndexesByKeys(new Object[] { key })).as("indexes of %s", key).extracting(Index::getName).doesNotHaveDuplicates();
      assertThat(index.get(new Object[] { key }).hasNext()).as("index lookup of %s", key).isTrue();
    }
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("Both").set("k", "a").save()))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(database.countType("Root", true)).isEqualTo(KEYS.length);
  }
}
