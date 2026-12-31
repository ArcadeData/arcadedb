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
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.time.ZoneId;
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
  private static final String JSONL_PATH  = "target/databases/issue14643-schema-line.jsonl";
  private static final String FILE        = "issue14643.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
    new File(JSONL_PATH).delete();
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

  /** More buckets than a creation makes by itself: every one of them comes back under its name. */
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

  /** Default names past the buckets a creation makes by itself: the ones after them are added, in order, and hold their records. */
  @Test
  void moreDefaultNamedBucketsThanACreationTakesComeBackWithTheirNames() {
    final int buckets = 35;
    final List<String> names = new ArrayList<>(buckets);
    for (int i = 0; i < buckets; ++i)
      names.add("Plain_" + i);

    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Plain BUCKETS 32");
      for (final String name : names.subList(32, buckets)) {
        source.command("sql", "CREATE BUCKET " + name);
        source.command("sql", "ALTER TYPE Plain BUCKET +" + name);
      }
      source.transaction(() -> source.command("sql", "INSERT INTO bucket:" + names.getLast() + " SET id = 1"));
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      assertThat(target.getSchema().getType("Plain").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactlyElementsOf(names);
      assertThat(count(target, "SELECT count(*) AS c FROM Plain")).isEqualTo(1L);

      // a bucket added after the creation takes records as the others do
      target.transaction(() -> target.command("sql", "INSERT INTO bucket:" + names.getLast() + " SET id = 2"));
      assertThat(count(target, "SELECT count(*) AS c FROM bucket:" + names.getLast() + " WHERE id = 2")).isEqualTo(1L);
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

  /** An edge type on named buckets keeps them too, and its edges are found in them. */
  @Test
  void theBucketsOfAnEdgeTypeComeBackWithTheirNames() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE VERTEX TYPE Person");
      source.command("sql", "CREATE BUCKET KnowsOld");
      source.command("sql", "CREATE BUCKET KnowsNew");
      source.command("sql", "CREATE EDGE TYPE Knows BUCKET KnowsOld,KnowsNew");
      source.transaction(() -> {
        source.command("sql", "CREATE VERTEX Person SET id = 1");
        source.command("sql", "CREATE VERTEX Person SET id = 2");
        source.command("sql",
            "CREATE EDGE Knows FROM (SELECT FROM Person WHERE id = 1) TO (SELECT FROM Person WHERE id = 2) SET since = 2024");
      });
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      assertThat(target.getSchema().getType("Knows").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactly("KnowsOld", "KnowsNew");
      assertThat(count(target, "SELECT count(@rid) AS c FROM Knows WHERE since = 2024")).isEqualTo(1L);
      assertThat(count(target, "SELECT count(@rid) AS c FROM bucket:KnowsOld")
          + count(target, "SELECT count(@rid) AS c FROM bucket:KnowsNew")).isEqualTo(1L);
    }
  }

  /**
   * A bucket past the ones a creation makes by itself that belongs to a type of the target: the type used to be created on the
   * buckets before it and left there, so the import could not be run again.
   */
  @Test
  void aRefusedBucketPastTheFirstOnesLeavesNoTypeBehind() {
    final int buckets = 35;
    final List<String> names = new ArrayList<>(buckets);
    for (int i = 0; i < buckets; ++i)
      names.add("Shard" + (char) ('A' + i / 26) + (char) ('A' + i % 26));

    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      for (final String name : names)
        source.command("sql", "CREATE BUCKET " + name);
      source.command("sql", "CREATE DOCUMENT TYPE Sharded BUCKET " + String.join(",", names));
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    final String file = new File("exports/" + FILE).getAbsolutePath();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "CREATE BUCKET " + names.getLast());
      target.command("sql", "CREATE DOCUMENT TYPE Taken BUCKET " + names.getLast());

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file)).hasStackTraceContaining(names.getLast());

      assertThat(target.getSchema().existsType("Sharded")).isFalse();
      assertThat(target.getSchema().getBuckets().stream().map(Bucket::getName).toList()).containsExactly(names.getLast());

      // once the bucket is free, the same import runs
      target.command("sql", "DROP TYPE Taken");
      target.command("sql", "IMPORT DATABASE file://" + file);
      assertThat(target.getSchema().getType("Sharded").getBuckets(false).stream().map(Bucket::getName).toList())
          .containsExactlyElementsOf(names);
    }
  }

  /**
   * The bucket is asked for before the schema line changes anything (issue #14644): the types listed beside the refused one are
   * not made and the database keeps its settings, whichever comes first in the file.
   */
  @Test
  void aRefusedBucketLeavesNoOtherTypeOfTheExportBehind() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.getSchema().setZoneId(ZoneId.of("Asia/Tokyo"));
      source.command("sql", "CREATE DOCUMENT TYPE Alpha");
      source.command("sql", "CREATE BUCKET Orders2024");
      source.command("sql", "CREATE DOCUMENT TYPE Orders BUCKET Orders2024");
      source.command("sql", "CREATE VERTEX TYPE Zeta");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getSchema().setZoneId(ZoneId.of("America/Los_Angeles"));
      target.command("sql", "CREATE BUCKET Orders2024");
      target.command("sql", "CREATE DOCUMENT TYPE Taken BUCKET Orders2024");

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath()))
          .hasStackTraceContaining("Orders2024").hasStackTraceContaining("Taken");

      assertThat(target.getSchema().getTypes().stream().map(DocumentType::getName).toList()).containsExactly("Taken");
      assertThat(target.getSchema().getBuckets().stream().map(Bucket::getName).toList()).containsExactly("Orders2024");
      assertThat(target.getSchema().getZoneId()).isEqualTo(ZoneId.of("America/Los_Angeles"));
    }
  }

  /** A bucket name no bucket can have is refused before the types listed ahead of it are made. */
  @Test
  void aBucketNameThatIsNotOneLeavesNoTypeBehind() throws Exception {
    final File file = schemaLine("\"A\":{\"type\":\"d\",\"buckets\":[\"A_0\"],\"parents\":[],\"properties\":{},\"indexes\":{},\"custom\":{}},"
        + "\"Z\":{\"type\":\"v\",\"buckets\":[\"Fine\",\"not*fine\"],\"parents\":[],\"properties\":{},\"indexes\":{},\"custom\":{}}");
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath())).hasStackTraceContaining(
          "not*fine");
      assertThat(target.getSchema().getTypes()).isEmpty();
      assertThat(target.getSchema().getBuckets()).isEmpty();
    }
  }

  /**
   * A refusal the check ahead of the schema line does not see, here a bucket a hand-written file lists twice, is the builder's:
   * the vertex type is not registered, and the buckets made for it are dropped with their edge lists.
   */
  @Test
  void aRefusedVertexTypeLeavesNoBucketBehind() throws Exception {
    final File file = schemaLine(
        "\"V\":{\"type\":\"v\",\"buckets\":[\"Here\",\"There\",\"Here\"],\"parents\":[],\"properties\":{},\"indexes\":{},\"custom\":{}}");
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath())).hasStackTraceContaining(
          "listed more than once");
      assertThat(target.getSchema().getTypes()).isEmpty();
      assertThat(target.getSchema().getBuckets()).isEmpty();
    }
  }

  /** The schema line of an export, written by hand for the shapes an export does not write. */
  private static File schemaLine(final String types) throws Exception {
    final File file = new File(JSONL_PATH);
    file.getParentFile().mkdirs();
    Files.writeString(file.toPath(), "{\"t\":\"schema\",\"c\":{\"settings\":{\"zoneId\":\"UTC\",\"dateFormat\":\"yyyy-MM-dd\","
        + "\"dateTimeFormat\":\"yyyy-MM-dd HH:mm:ss\"},\"types\":{" + types + "}}}\n");
    return file;
  }

  private static long count(final Database database, final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
