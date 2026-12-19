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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.engine.Bucket;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14643: a JSONL import recreated each type with the exported NUMBER of buckets, named {@code <type>_<n>}, so a type on the
 * buckets {@code Orders2024} and {@code Orders2025} came back on {@code Orders_0} and {@code Orders_1}, and a query or an insert that
 * named one of its buckets failed. The buckets must come back with their exported names.
 */
class Issue14643JsonlBucketNamesTest {
  private static final String SOURCE_PATH = "target/databases/issue14643-source";
  private static final String TARGET_PATH = "target/databases/issue14643-target";
  private static final String FILE        = "issue14643.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
  }

  @Test
  void theBucketsOfATypeComeBackWithTheirNames() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE BUCKET Orders2024");
      source.command("sql", "CREATE BUCKET Orders2025");
      source.command("sql", "CREATE DOCUMENT TYPE Orders BUCKET Orders2024,Orders2025");
      source.command("sql", "CREATE BUCKET People");
      source.command("sql", "CREATE VERTEX TYPE Person BUCKET People");
      source.transaction(() -> {
        source.command("sql", "INSERT INTO bucket:Orders2025 SET id = 1");
        source.command("sql", "INSERT INTO Person SET id = 2");
      });
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      assertThat(target.getSchema().getType("Orders").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactly("Orders2024", "Orders2025");
      assertThat(target.getSchema().getType("Person").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactly("People");
      assertThat(count(target, "SELECT count(*) AS c FROM Orders")).isEqualTo(1L);
      assertThat(count(target, "SELECT count(*) AS c FROM Person")).isEqualTo(1L);

      // a statement that names a bucket of the type works on the imported database
      target.transaction(() -> target.command("sql", "INSERT INTO bucket:Orders2025 SET id = 3"));
      assertThat(count(target, "SELECT count(*) AS c FROM bucket:Orders2025 WHERE id = 3")).isEqualTo(1L);
    }
  }

  /** More buckets than one creation takes: the ones past it are attached after the type exists, under their names too. */
  @Test
  void moreNamedBucketsThanACreationTakesComeBackWithTheirNames() {
    final int buckets = 35;
    final List<String> names = new ArrayList<>(buckets);
    for (int i = 0; i < buckets; ++i)
      names.add("Shard" + (char) ('A' + i / 26) + (char) ('A' + i % 26));

    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      for (final String name : names)
        source.command("sql", "CREATE BUCKET " + name);
      source.command("sql", "CREATE DOCUMENT TYPE Sharded BUCKET " + String.join(",", names));
      source.transaction(() -> source.command("sql", "INSERT INTO bucket:" + names.getLast() + " SET id = 1"));
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      assertThat(target.getSchema().getType("Sharded").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactlyElementsOf(names);
      assertThat(count(target, "SELECT count(*) AS c FROM Sharded")).isEqualTo(1L);
    }
  }

  /** A type left on the names a creation gives keeps them, and a type with a name of its own beside them does too. */
  @Test
  void defaultNamedBucketsKeepTheirNames() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Plain BUCKETS 3");
      source.command("sql", "CREATE DOCUMENT TYPE Mixed BUCKETS 2");
      source.command("sql", "CREATE BUCKET MixedArchive");
      source.command("sql", "ALTER TYPE Mixed BUCKET +MixedArchive");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      assertThat(target.getSchema().getType("Plain").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactly("Plain_0", "Plain_1", "Plain_2");
      assertThat(target.getSchema().getType("Mixed").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactly("Mixed_0", "Mixed_1", "MixedArchive");
    }
  }

  /** A type the target refuses (one of its buckets belongs to a type of the target) leaves none of its buckets behind. */
  @Test
  void aRefusedTypeLeavesNoBucketBehind() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE BUCKET Orders2024");
      source.command("sql", "CREATE BUCKET Orders2025");
      source.command("sql", "CREATE DOCUMENT TYPE Orders BUCKET Orders2024,Orders2025");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "CREATE BUCKET Orders2025");
      target.command("sql", "CREATE DOCUMENT TYPE Taken BUCKET Orders2025");

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath()))
          .hasStackTraceContaining("Orders2025");

      assertThat(target.getSchema().existsType("Orders")).isFalse();
      assertThat(target.getSchema().existsBucket("Orders2024")).isFalse();
      assertThat(target.getSchema().getType("Taken").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactly("Orders2025");
    }
  }

  private static long count(final Database database, final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
