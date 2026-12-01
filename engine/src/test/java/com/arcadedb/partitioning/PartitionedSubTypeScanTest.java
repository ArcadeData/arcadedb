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
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A query on a partitioned type reads its sub types too. The planner pruned the scan to the bucket the partition key hashes to in
 * the parent's own bucket list, so the records of a sub type (kept in the sub type's own buckets) were never read:
 * {@code SELECT FROM Parent WHERE key = 'a'} answered nothing for a record that exists, and so did the UPDATE and DELETE that
 * select by the same predicate.
 */
class PartitionedSubTypeScanTest extends TestHelper {
  private static final String[] KEYS = { "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" };

  private void createHierarchy() {
    database.command("sql", "CREATE VERTEX TYPE Parent BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Parent.k STRING");
    database.command("sql", "CREATE INDEX ON Parent (k) UNIQUE");
    database.command("sql", "ALTER TYPE Parent BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    database.command("sql", "CREATE VERTEX TYPE SameBuckets EXTENDS Parent BUCKETS 3");
    database.command("sql", "CREATE VERTEX TYPE FewerBuckets EXTENDS Parent BUCKETS 2");
    database.transaction(() -> {
      for (int i = 0; i < KEYS.length; i++) {
        final String type = switch (i % 3) {
          case 0 -> "Parent";
          case 1 -> "SameBuckets";
          default -> "FewerBuckets";
        };
        database.newVertex(type).set("k", KEYS[i]).save();
      }
    });
  }

  @Test
  void aKeyOfASubTypeRecordIsFoundThroughTheParent() {
    createHierarchy();
    for (final String key : KEYS) {
      try (final ResultSet literal = database.query("sql", "SELECT FROM Parent WHERE k = '" + key + "'")) {
        assertThat(literal.stream().count()).as("literal key %s", key).isEqualTo(1);
      }
      try (final ResultSet param = database.query("sql", "SELECT FROM Parent WHERE k = :k", Map.of("k", key))) {
        assertThat(param.stream().count()).as("parameter key %s", key).isEqualTo(1);
      }
    }
  }

  @Test
  void anUpdateAndADeleteThroughTheParentReachTheSubTypeRecords() {
    createHierarchy();
    database.transaction(() -> {
      for (final String key : KEYS) {
        try (final ResultSet rs = database.command("sql", "UPDATE Parent SET touched = true WHERE k = '" + key + "'")) {
          assertThat(rs.next().<Long>getProperty("count")).as("updated %s", key).isEqualTo(1L);
        }
      }
    });
    final List<String> deleted = new ArrayList<>();
    database.transaction(() -> {
      for (final String key : KEYS) {
        try (final ResultSet rs = database.command("sql", "DELETE FROM Parent WHERE k = '" + key + "'")) {
          deleted.add(key + "=" + rs.next().<Long>getProperty("count"));
        }
      }
    });
    assertThat(deleted).containsExactlyElementsOf(java.util.Arrays.stream(KEYS).map(k -> k + "=1").toList());
    assertThat(database.countType("Parent", true)).isZero();
  }
}
