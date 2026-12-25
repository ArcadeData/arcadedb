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
import com.arcadedb.engine.Bucket;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A query on a partitioned type reads its sub types too. The planner pruned the scan to the bucket the partition key hashes to in
 * the parent's own bucket list, so the records of a sub type (kept in the sub type's own buckets) were never read:
 * {@code SELECT FROM Parent WHERE key = 'a'} answered nothing for a record that exists, and so did the UPDATE and DELETE that
 * select by the same predicate.
 */
class PartitionedSubTypeScanTest extends TestHelper {
  private static final String[] KEYS = { "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" };

  private void createParent() {
    database.command("sql", "CREATE VERTEX TYPE Parent BUCKETS 3");
    database.command("sql", "CREATE PROPERTY Parent.k STRING");
    database.command("sql", "CREATE INDEX ON Parent (k) UNIQUE");
    database.command("sql", "ALTER TYPE Parent BUCKETSELECTIONSTRATEGY `partitioned('k')`");
  }

  private void createHierarchy() {
    createParent();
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

  private void insertAll(final String type) {
    database.transaction(() -> {
      for (final String key : KEYS)
        database.newVertex(type).set("k", key).save();
    });
  }

  private void assertEveryKeyFoundOnceThroughParent() {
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
  void aKeyOfASubTypeRecordIsFoundThroughTheParent() {
    createHierarchy();
    assertEveryKeyFoundOnceThroughParent();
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
    final List<String> expected = new ArrayList<>();
    database.transaction(() -> {
      for (final String key : KEYS) {
        try (final ResultSet rs = database.command("sql", "DELETE FROM Parent WHERE k = '" + key + "'")) {
          deleted.add(key + "=" + rs.next().<Long>getProperty("count"));
          expected.add(key + "=1");
        }
      }
    });
    assertThat(deleted).containsExactlyElementsOf(expected);
    assertThat(database.countType("Parent", true)).isZero();
  }

  @Test
  void aMatchOnTheParentFindsTheSubTypeRecords() {
    createHierarchy();
    for (final String key : KEYS) {
      try (final ResultSet rs = database.query("sql", "MATCH {type: Parent, as: p, where: (k = :k)} RETURN p", Map.of("k", key))) {
        assertThat(rs.stream().count()).as("MATCH key %s", key).isEqualTo(1);
      }
    }
  }

  /**
   * A sub type partitioned on the same key with its own bucket count is pruned to the bucket ITS strategy derives, not to the
   * parent's bucket index.
   */
  @Test
  void aPartitionedSubTypeIsPrunedWithItsOwnBucketCount() {
    createParent();
    database.command("sql", "CREATE VERTEX TYPE Sub EXTENDS Parent BUCKETS 2");
    database.command("sql", "ALTER TYPE Sub BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    insertAll("Sub");
    assertEveryKeyFoundOnceThroughParent();
  }

  /**
   * A sub type whose own partition mapping is stale (a bucket added while populated) holds records outside the bucket their key
   * hashes to now: the parent's query reads all of its buckets, as a query on the sub type itself does.
   */
  @Test
  void aSubTypeWithAStaleMappingIsReadInFull() {
    createParent();
    database.command("sql", "CREATE VERTEX TYPE Sub EXTENDS Parent BUCKETS 3");
    database.command("sql", "ALTER TYPE Sub BUCKETSELECTIONSTRATEGY `partitioned('k')`");
    insertAll("Sub");

    database.command("sql", "CREATE BUCKET Sub_extra");
    database.command("sql", "ALTER TYPE Sub BUCKET +Sub_extra");
    assertThat(((LocalDocumentType) database.getSchema().getType("Sub")).isNeedsRepartition()).isTrue();

    assertEveryKeyFoundOnceThroughParent();
    database.transaction(() -> {
      for (final String key : KEYS) {
        try (final ResultSet rs = database.command("sql", "UPDATE Parent SET touched = true WHERE k = '" + key + "'")) {
          assertThat(rs.next().<Long>getProperty("count")).as("updated %s", key).isEqualTo(1L);
        }
      }
    });
  }

  /**
   * A sub type with no bucket holds no record. Asking it for the bucket of a key refused, which failed every insert into the
   * parent (its UNIQUE index asks each sub type) and the parent's pruned query at plan time.
   */
  @Test
  void aSubTypeWithoutBucketsDoesNotFailTheParent() {
    createParent();
    database.command("sql", "CREATE VERTEX TYPE NoBuckets EXTENDS Parent BUCKETS 1");
    final String onlyBucket = database.getSchema().getType("NoBuckets").getBuckets(false).getFirst().getName();
    database.command("sql", "ALTER TYPE NoBuckets BUCKET -" + onlyBucket);
    assertThat(database.getSchema().getType("NoBuckets").getBuckets(false)).isEmpty();
    insertAll("Parent");
    assertEveryKeyFoundOnceThroughParent();
  }

  /**
   * A sub type that does not partition (round-robin) cannot be pruned: all of its buckets are read.
   */
  @Test
  void aSubTypeThatDoesNotPartitionIsReadInFull() {
    createParent();
    database.command("sql", "CREATE VERTEX TYPE Sub EXTENDS Parent BUCKETS 3");
    database.command("sql", "ALTER TYPE Sub BUCKETSELECTIONSTRATEGY `round-robin`");
    insertAll("Sub");
    assertEveryKeyFoundOnceThroughParent();

    final Set<Integer> filtered = prunedBucketIds("EXPLAIN SELECT FROM Parent WHERE k = 'a'");
    for (final Bucket bucket : database.getSchema().getType("Sub").getBuckets(false))
      assertThat(filtered).contains(bucket.getFileId());
  }

  /**
   * The pruned bucket set covers a grandchild too. Asserted on the plan: the records of a grandchild are also invisible to the
   * parent's UNIQUE index today (#14175), so a row count would test that other defect.
   */
  @Test
  void thePrunedBucketsCoverAGrandchild() {
    createParent();
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Parent BUCKETS 2");
    database.command("sql", "CREATE VERTEX TYPE GrandChild EXTENDS Child BUCKETS 3");

    final Set<Integer> filtered = prunedBucketIds("EXPLAIN SELECT FROM Parent WHERE k = 'a'");
    assertThat(filtered).contains(derivedBucketId("Parent", "a"), derivedBucketId("Child", "a"), derivedBucketId("GrandChild", "a"));
  }

  private int derivedBucketId(final String typeName, final String key) {
    final DocumentType type = database.getSchema().getType(typeName);
    final int index = type.getBucketIndexByKeys(List.of("k"), new Object[] { key }, false);
    if (index < 0)
      // the type does not prune: any of its buckets stands for it, the plan must hold them all
      return type.getBuckets(false).getFirst().getFileId();
    return type.getBuckets(false).get(index).getFileId();
  }

  private Set<Integer> prunedBucketIds(final String explain) {
    final String plan;
    try (final ResultSet rs = database.query("sql", explain)) {
      plan = rs.next().getProperty("executionPlanAsString");
    }
    final Matcher matcher = Pattern.compile("filtering buckets \\[([0-9,]*)]").matcher(plan);
    assertThat(matcher.find()).as("plan %s", plan).isTrue();
    final Set<Integer> filtered = new HashSet<>();
    for (final String id : matcher.group(1).split(","))
      filtered.add(Integer.parseInt(id));
    return filtered;
  }
}
