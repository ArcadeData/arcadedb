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
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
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

  @Test
  void indexThisBuildCreatedKeepsTheCanonicalKeysAcrossARestart() {
    createType();
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) NOTUNIQUE_HASH");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 1, l = [2]"));

    reopenDatabase();
    for (final HashIndex index : bucketIndexes())
      assertThat(index.hasCanonicalKeys()).isTrue();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 2, l = [2.0]"));

    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 2);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 1, 2);
  }

  /** Built over existing rows through the Java API: the build, the schema save and the reload all keep the canonical keys. */
  @Test
  void indexBuiltOverExistingRowsKeepsTheCanonicalKeysAcrossARestart() {
    createType();
    insertTwoKinds();
    database.getSchema().getType("T").createTypeIndex(Schema.INDEX_TYPE.HASH, false, "l by item");
    for (final HashIndex index : bucketIndexes())
      assertThat(index.hasCanonicalKeys()).isTrue();
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 2);

    reopenDatabase();
    for (final HashIndex index : bucketIndexes())
      assertThat(index.hasCanonicalKeys()).isTrue();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 3, a = 2, l = [2.00]"));
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 2, 3);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 1, 2, 3);
  }

  /**
   * An index an older build wrote holds 2.0 under "2.0". Until a REBUILD INDEX it keeps converting its keys as that build did, so a
   * lookup and a removal still find what it holds; the rebuild writes every entry under its canonical key, and says so in the schema.
   */
  @Test
  void indexAnOlderBuildWroteKeepsItsKeysUntilRebuilt() throws IOException {
    createType();
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) NOTUNIQUE_HASH");
    database.close();
    forgetCanonicalKeys();
    database = factory.open();

    for (final HashIndex index : bucketIndexes())
      assertThat(index.hasCanonicalKeys()).isFalse();
    insertTwoKinds();
    // stored as the older build stored it
    assertThat(storedHolders("2.0")).isEqualTo(1);

    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 2);
    // the removal finds the entry under the spelling it was written with: no orphan is left behind
    database.transaction(() -> database.command("sql", "DELETE FROM T WHERE id = 2"));
    assertThat(typeIndex().countEntries()).isEqualTo(1L);
    assertThat(storedHolders("2.0")).isZero();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 3, l = [2.0]"));

    database.command("sql", "REBUILD INDEX `" + typeIndex().getName() + "`");
    for (final HashIndex index : bucketIndexes())
      assertThat(index.hasCanonicalKeys()).isTrue();
    assertThat(storedHolders("2.0")).isZero();
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 3);
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2.0", 1, 3);

    // the rebuild persisted the marker
    reopenDatabase();
    for (final HashIndex index : bucketIndexes())
      assertThat(index.hasCanonicalKeys()).isTrue();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 4, l = [2.00]"));
    assertIndexedIds("SELECT id FROM T WHERE l CONTAINS 2", 1, 3, 4);
    assertThat(storedHolders("2.0")).isZero();
  }

  @Test
  void uniqueIndexAnOlderBuildWroteStillRefusesTheKeyItHolds() throws IOException {
    createType();
    database.command("sql", "CREATE INDEX ON T (l BY ITEM) UNIQUE_HASH");
    database.close();
    forgetCanonicalKeys();
    database = factory.open();

    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 1, l = [2.0]"));
    assertThat(storedHolders("2.0")).isEqualTo(1);
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 2, l = [2.0]")))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  private TypeIndex typeIndex() {
    return (TypeIndex) database.getSchema().getType("T").getAllIndexes(false).iterator().next();
  }

  private List<HashIndex> bucketIndexes() {
    final List<HashIndex> indexes = new ArrayList<>();
    for (final IndexInternal index : typeIndex().getIndexesOnBuckets())
      indexes.add((HashIndex) index);
    assertThat(indexes).isNotEmpty();
    return indexes;
  }

  /** The records the bucket indexes hold under {@code key} exactly as stored, with no conversion. */
  private int storedHolders(final String key) throws IOException {
    int holders = 0;
    for (final HashIndex index : bucketIndexes())
      holders += index.bucket.get(new Object[] { key }, -1).size();
    return holders;
  }

  /**
   * Rewrites the schema file of the CLOSED database as a build before #14794 left it: no HASH index entry carries the marker of an index
   * whose keys are all canonical.
   */
  private void forgetCanonicalKeys() throws IOException {
    final File schemaFile = new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    final JSONObject root = new JSONObject(Files.readString(schemaFile.toPath()));
    final JSONObject indexes = root.getJSONObject("types").getJSONObject("T").getJSONObject("indexes");
    int removed = 0;
    for (final String indexName : indexes.keySet()) {
      final JSONObject entry = indexes.getJSONObject(indexName);
      if ("HASH".equals(entry.getString("type", null)) && entry.remove(LSMTreeIndex.CANONICAL_KEYS) != null)
        ++removed;
    }
    // the scan reached the entries the marker is written into
    assertThat(removed).as("HASH schema entries carrying '%s'", LSMTreeIndex.CANONICAL_KEYS).isPositive();
    Files.writeString(schemaFile.toPath(), root.toString());
    final File prev = new File(getDatabasePath(), LocalSchema.SCHEMA_PREV_FILE_NAME);
    if (prev.exists())
      Files.writeString(prev.toPath(), root.toString());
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
