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

import static org.assertj.core.api.Assertions.assertThat;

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
      source.command("sql", "INSERT INTO bucket:Orders2025 SET id = 1");
      source.command("sql", "CREATE BUCKET People");
      source.command("sql", "CREATE VERTEX TYPE Person BUCKET People");
      source.command("sql", "INSERT INTO Person SET id = 2");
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
      target.command("sql", "INSERT INTO bucket:Orders2025 SET id = 3");
      assertThat(count(target, "SELECT count(*) AS c FROM bucket:Orders2025 WHERE id = 3")).isEqualTo(1L);
    }
  }

  private static long count(final Database database, final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
