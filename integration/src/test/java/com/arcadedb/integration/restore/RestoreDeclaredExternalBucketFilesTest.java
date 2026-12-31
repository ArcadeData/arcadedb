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
package com.arcadedb.integration.restore;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The bucket holding the EXTERNAL property values of a primary bucket is declared under the {@code externalBuckets} of its type.
 * An archive that declared one and lacked its page file restored with success, and the values could not be read (issue #15249). It
 * is refused now.
 */
class RestoreDeclaredExternalBucketFilesTest {
  private static final String BASE          = "target/databases/restore-external-buckets";
  private static final String DATABASE_PATH = BASE + "/source";
  private static final String RESTORED_PATH = BASE + "/restored";
  private static final String TIER_PATH     = BASE + "/tier";
  private static final String ARCHIVE       = BASE + "/backup.zip";
  private static final String CUT           = BASE + "/backup-cut.zip";
  private static final int    RECORDS       = 60;

  @BeforeEach
  void setUp() {
    clean();
    assertThat(new File(TIER_PATH).mkdirs()).isTrue();
  }

  @AfterEach
  void clean() {
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
    FileUtils.deleteRecursively(new File(BASE));
    TestHelper.checkActiveDatabases();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void anArchiveWithoutTheFileOfADeclaredExternalBucketIsRefused(final int threads) throws IOException {
    createSource();
    backupSource();
    copyArchiveWithout(name -> name.startsWith("Doc_1_ext."), false);

    assertRefused(CUT, threads, "Doc_1_ext").hasMessageNotContaining("Doc_0_ext").hasMessageNotContaining("lose their records");
    assertNothingIsLeftBehind();
    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theCompleteArchiveRestoresAndTheValuesReadBack(final int threads) {
    createSource();
    backupSource();

    restore(ARCHIVE, threads);

    assertTheValuesReadBack(RESTORED_PATH);
  }

  /** The schema the open falls back to when the primary does not parse is the one whose buckets must be there. */
  @Test
  void theExternalBucketsOfThePreviousSchemaAreCheckedWhenThePrimaryDoesNotParse() throws IOException {
    createSource();
    backupSource();
    copyArchiveWithout(name -> name.startsWith("Doc_1_ext."), true);

    assertRefused(CUT, 0, "Doc_1_ext");
    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();
  }

  /** The two losses are not the same, records and values: both are reported, each for its own buckets. */
  @Test
  void aMissingPrimaryBucketAndAMissingExternalOneAreBothReported() throws IOException {
    createSource();
    backupSource();
    copyArchiveWithout(name -> name.startsWith("Doc_0.") || name.startsWith("Doc_1_ext."), false);

    assertRefused(CUT, 0, "[Doc_1_ext]").hasMessageContaining("no page file for the bucket(s) [Doc_0]")
        .hasMessageContaining("lose their records");
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void aRefusedOverwriteLeavesTheExistingDatabaseIntact(final int threads) throws IOException {
    createSource();
    backupSource();
    copyArchiveWithout(name -> name.contains("_ext."), false);
    try (final Database existing = new DatabaseFactory(RESTORED_PATH).create()) {
      existing.getSchema().createDocumentType("Existing");
      existing.transaction(() -> existing.newDocument("Existing").set("id", 1).save());
    }

    assertThatThrownBy(() -> new Restore(new String[] { "-f", CUT, "-d", RESTORED_PATH, "-o", "-restoreThreads",
        String.valueOf(threads) }).restoreDatabase()).rootCause().isInstanceOf(RestoreException.class)
        .hasMessageContaining("Doc_0_ext").hasMessageContaining("Doc_1_ext");

    assertNothingIsLeftBehind();
    try (final Database existing = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(existing.getSchema().existsType("Doc")).isFalse();
      assertThat(existing.countType("Existing", true)).isEqualTo(1);
    }
  }

  /**
   * The backup archives a tiered bucket flat, by its file name, so the restored file lands in the database directory. The open
   * finds it there with the setting on or off.
   */
  @ParameterizedTest
  @CsvSource({ "0,true", "0,false", "3,true", "3,false" })
  void theBackupOfATieredSourceReadsBackWithAndWithoutThePath(final int threads, final boolean pathSetAtRestore) {
    createTieredSource();
    backupSource();
    if (!pathSetAtRestore)
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();

    restore(ARCHIVE, threads);

    assertThat(new File(RESTORED_PATH).list((dir, name) -> name.contains("_ext."))).as("restored next to the primary buckets")
        .hasSize(2);
    assertTheValuesReadBack(RESTORED_PATH);
  }

  /**
   * The primary records are in the archive, the values never were: refused, and the message names the setting to put back. The
   * property is no longer EXTERNAL here, and its values were not moved back by a REBUILD TYPE: while it is, the open without the
   * path creates an empty bucket under the missing name, and the archive has the file its schema declares.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theBackupOfATieredSourceOpenedWithoutThePathIsRefused(final int threads) throws IOException {
    createTieredSource();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      database.getSchema().getType("Doc").getProperty("blob").setExternal(false);
    }
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
    backupSource();
    try (final ZipFile archive = new ZipFile(ARCHIVE)) {
      assertThat(Collections.list(archive.entries())).as("the fixture archives no external bucket").extracting(ZipEntry::getName)
          .noneMatch(name -> name.contains("_ext."));
    }

    assertRefused(ARCHIVE, threads, "Doc_0_ext").hasMessageContaining("Doc_1_ext");
    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();

    // WHAT THE MESSAGE TELLS THE OPERATOR TO DO
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(new File(TIER_PATH).getAbsolutePath());
    assertThat(new File(ARCHIVE).delete()).isTrue();
    backupSource();
    restore(ARCHIVE, threads);
    assertTheValuesReadBack(RESTORED_PATH);
  }

  private static void createSource() {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      final DocumentType type = database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(2).create();
      type.createProperty("id", Type.INTEGER);
      type.createProperty("blob", Type.STRING).setExternal(true);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Doc").set("id", i).set("blob", valueOf(i)).save();
      });
    }
  }

  private static void createTieredSource() {
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(new File(TIER_PATH).getAbsolutePath());
    createSource();
    assertThat(new File(TIER_PATH, "source").list()).as("the fixture tiers the external buckets").hasSize(2);
    assertThat(new File(DATABASE_PATH).list((dir, name) -> name.contains("_ext."))).isEmpty();
  }

  /** Backs the source up from a fresh open, so the buckets archived are the ones that open found. */
  private static void backupSource() {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      new Backup(database, new File(ARCHIVE).getAbsolutePath()).setVerboseLevel(0).backupDatabase();
    }
  }

  private static String valueOf(final int id) {
    return "value-" + id + "-" + "x".repeat(200);
  }

  private static void assertTheValuesReadBack(final String path) {
    try (final Database restored = new DatabaseFactory(path).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
      final List<String> expected = new ArrayList<>();
      for (int i = 0; i < RECORDS; i++)
        expected.add(valueOf(i));
      final List<String> values = new ArrayList<>();
      try (final ResultSet rows = restored.query("sql", "SELECT blob FROM Doc ORDER BY id")) {
        while (rows.hasNext())
          values.add(rows.next().getProperty("blob"));
      }
      assertThat(values).isEqualTo(expected);
    }
  }

  private static AbstractThrowableAssert<?, ?> assertRefused(final String archive, final int threads,
      final String bucket) {
    return assertThatThrownBy(() -> restore(archive, threads)).as("restoreThreads=%d", threads).rootCause()
        .isInstanceOf(RestoreException.class).hasMessageContaining("no page file for the external bucket(s)")
        .hasMessageContaining(bucket).hasMessageContaining("EXTERNAL propert").hasMessageContaining("not the records themselves")
        .hasMessageContaining(GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.getKey());
  }

  private static void assertNothingIsLeftBehind() {
    assertThat(new File(BASE).list((dir, name) -> name.contains(".restore-") || name.contains(".replaced-"))).isEmpty();
  }

  private static void restore(final String archive, final int threads) {
    new Restore(archive, RESTORED_PATH).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();
  }

  /**
   * Copies the archive into {@link #CUT} without the entries {@code left} accepts. With {@code corruptPrimarySchema} the real
   * schema is written as {@code schema.prev.json}, and {@code schema.json} as text that does not parse.
   */
  private static void copyArchiveWithout(final Predicate<String> left, final boolean corruptPrimarySchema) throws IOException {
    try (final ZipFile in = new ZipFile(ARCHIVE); final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(CUT))) {
      int leftOut = 0;
      for (final ZipEntry entry : Collections.list(in.entries())) {
        final String name = entry.getName();
        if (left.test(name)) {
          leftOut++;
          continue;
        }
        if (corruptPrimarySchema && LocalSchema.SCHEMA_PREV_FILE_NAME.equals(name))
          continue;
        final boolean corrupt = corruptPrimarySchema && LocalSchema.SCHEMA_FILE_NAME.equals(name);
        out.putNextEntry(new ZipEntry(corrupt ? LocalSchema.SCHEMA_PREV_FILE_NAME : name));
        in.getInputStream(entry).transferTo(out);
        out.closeEntry();
        if (corrupt) {
          out.putNextEntry(new ZipEntry(name));
          out.write("{\"schemaVersion\":".getBytes(StandardCharsets.UTF_8));
          out.closeEntry();
        }
      }
      assertThat(leftOut).as("the fixture left an entry out").isPositive();
    }
  }
}
