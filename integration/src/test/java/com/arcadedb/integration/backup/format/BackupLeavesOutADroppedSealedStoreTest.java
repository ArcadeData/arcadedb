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
package com.arcadedb.integration.backup.format;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.integration.restore.Restore;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14339: the backup lists the TimeSeries sealed stores by their presence in the directory. The sealed file of a dropped type
 * that could not be deleted yet is still there, but the schema the backup archives no longer names it: archived, it would be an
 * orphan in the restored database, opened by the next TIMESERIES type created under that name as its samples.
 */
class BackupLeavesOutADroppedSealedStoreTest {
  private static final String DATABASE_PATH = "target/databases/backup-dropped-sealed-14339";
  private static final String RESTORED_PATH = "target/databases/backup-dropped-sealed-14339-restored";
  private static final String BACKUP_FILE   = "target/backup-dropped-sealed-14339.zip";
  private static final String TS_DDL        = "CREATE TIMESERIES TYPE %s TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1";
  private static final String DROPPED       = "Doomed_shard_0.ts.sealed";

  @BeforeEach
  @AfterEach
  void clean() {
    FailPoints.disarmAll();
    FullBackupFormat.beforeSchemaCapturedForTesting = null;
    FullBackupFormat.afterSchemaCapturedForTesting = null;
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(RESTORED_PATH));
    new File(BACKUP_FILE).delete();
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void theSealedFileOfADroppedTypeIsNotArchived(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      createWithSamples(database, "Kept");
      createWithSamples(database, "Doomed");
      dropLeavingItsSealedFile(database, "Doomed");
      assertThat(Path.of(DATABASE_PATH, DROPPED)).as("the leftover the backup must leave out").exists();

      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
    }

    final List<String> archived = entriesOf(BACKUP_FILE);
    assertThat(archived).as("the scan still reaches the sealed store of a live type").contains("Kept_shard_0.ts.sealed");
    assertThat(archived).doesNotContain(DROPPED);

    // What the leftover would have done to the restored database: a type created under the name opens it
    new Restore(BACKUP_FILE, RESTORED_PATH).setVerboseLevel(0).restoreDatabase();
    try (final DatabaseFactory factory = new DatabaseFactory(RESTORED_PATH); final Database restored = factory.open()) {
      restored.command("sql", TS_DDL.formatted("Doomed")).close();
      assertThat(count(restored, "Doomed")).isZero();
      assertThat(count(restored, "Kept")).isEqualTo(100);
    }
    TestHelper.checkActiveDatabases();
  }

  /** A READ_ONLY open deletes nothing, and a backup of it leaves the leftover out like the one of a writable open. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aBackupOfAReadOnlyOpenLeavesItOutToo(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      createWithSamples(database, "Kept");
      createWithSamples(database, "Doomed");
      dropLeavingItsSealedFile(database, "Doomed");
    }
    final Path leftover = Path.of(DATABASE_PATH, DROPPED);
    assertThat(leftover).as("the leftover the backup must leave out").exists();

    try (final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH);
        final Database database = factory.open(ComponentFile.MODE.READ_ONLY)) {
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
    }

    assertThat(leftover).as("the READ_ONLY open deleted nothing").exists();
    final List<String> archived = entriesOf(BACKUP_FILE);
    assertThat(archived).as("the scan still reaches the sealed store of a live type").contains("Kept_shard_0.ts.sealed");
    assertThat(archived).doesNotContain(DROPPED);
    TestHelper.checkActiveDatabases();
  }

  /**
   * The archive takes schema.json first. A drop still queued then is published by a save before the sealed stores are listed: the
   * archived schema names the type, so its sealed file must be archived too. The drops to leave out are the ones published before.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aDropPublishedAfterTheSchemaWasArchivedKeepsItsSealedFile(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      createWithSamples(database, "Kept");
      createWithSamples(database, "Doomed");
      FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.THROW);
      try {
        database.getSchema().dropType("Doomed");
      } catch (final FailPoints.FailPointException expected) {
        // The drop stands in memory, queued, and schema.json still names the type
      } finally {
        FailPoints.disarmAll();
      }
      assertThat(Files.readString(Path.of(DATABASE_PATH, "schema.json"))).contains("\"Doomed\"");
      final AtomicBoolean saved = new AtomicBoolean();
      FullBackupFormat.afterSchemaCapturedForTesting = () -> {
        try {
          database.getSchema().getEmbedded().saveConfigurationOrThrow();
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
        saved.set(true);
      };

      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();

      assertThat(saved).as("the save ran between the schema and the listing").isTrue();
      assertThat(Files.readString(Path.of(DATABASE_PATH, "schema.json"))).doesNotContain("\"Doomed\"");
    }

    try (final ZipFile zip = new ZipFile(BACKUP_FILE)) {
      assertThat(new String(zip.getInputStream(zip.getEntry("schema.json")).readAllBytes())).contains("\"Doomed\"");
    }
    assertThat(entriesOf(BACKUP_FILE)).contains("Kept_shard_0.ts.sealed", DROPPED);
    new Restore(BACKUP_FILE, RESTORED_PATH).setVerboseLevel(0).restoreDatabase();
    try (final DatabaseFactory factory = new DatabaseFactory(RESTORED_PATH); final Database restored = factory.open()) {
      assertThat(count(restored, "Doomed")).isEqualTo(100);
    }
    TestHelper.checkActiveDatabases();
  }

  /**
   * The other side: the drop is published right before schema.json is taken. The archived schema no longer names the type, so its
   * sealed file is left out as if the drop had been published long before.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aDropPublishedRightBeforeTheSchemaIsTakenLeavesOutItsSealedFile(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      createWithSamples(database, "Kept");
      createWithSamples(database, "Doomed");
      queueTheDrop(database, "Doomed");
      final AtomicBoolean saved = new AtomicBoolean();
      FullBackupFormat.beforeSchemaCapturedForTesting = () -> {
        save(database);
        saved.set(true);
      };

      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();

      assertThat(saved).as("the save ran right before the schema was taken").isTrue();
      assertThat(Path.of(DATABASE_PATH, DROPPED)).as("the leftover the backup must leave out").exists();
    }

    try (final ZipFile zip = new ZipFile(BACKUP_FILE)) {
      assertThat(new String(zip.getInputStream(zip.getEntry("schema.json")).readAllBytes())).doesNotContain("\"Doomed\"");
    }
    final List<String> archived = entriesOf(BACKUP_FILE);
    assertThat(archived).as("the scan still reaches the sealed store of a live type").contains("Kept_shard_0.ts.sealed");
    assertThat(archived).doesNotContain(DROPPED);
    TestHelper.checkActiveDatabases();
  }

  /**
   * Two saves straddle the moment schema.json is taken, long after the drop was published: each gives the schema a new checksum, so the
   * published drops taken before the capture and those taken after it name a checksum each, neither of them the archived one's. The
   * evidence of every schema saved since the publication is kept, so the archived one is found and the leftover is left out; archived,
   * it would keep the restored database from creating the type again.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void twoSavesAroundTheSchemaCaptureStillLeaveOutTheSealedFile(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      createWithSamples(database, "Kept");
      createWithSamples(database, "Doomed");
      dropLeavingItsSealedFile(database, "Doomed");
      assertThat(Path.of(DATABASE_PATH, DROPPED)).as("the leftover the backup must leave out").exists();
      final AtomicInteger saves = new AtomicInteger();
      FullBackupFormat.beforeSchemaCapturedForTesting = () -> {
        save(database);
        saves.incrementAndGet();
      };
      FullBackupFormat.afterSchemaCapturedForTesting = () -> {
        save(database);
        saves.incrementAndGet();
      };

      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();

      assertThat(saves).as("a save on each side of the capture").hasValue(2);
    }

    final List<String> archived = entriesOf(BACKUP_FILE);
    assertThat(archived).as("the scan still reaches the sealed store of a live type").contains("Kept_shard_0.ts.sealed");
    assertThat(archived).doesNotContain(DROPPED);

    new Restore(BACKUP_FILE, RESTORED_PATH).setVerboseLevel(0).restoreDatabase();
    try (final DatabaseFactory factory = new DatabaseFactory(RESTORED_PATH); final Database restored = factory.open()) {
      restored.command("sql", TS_DDL.formatted("Doomed")).close();
      assertThat(count(restored, "Doomed")).isZero();
      assertThat(count(restored, "Kept")).isEqualTo(100);
    }
    TestHelper.checkActiveDatabases();
  }

  /** The drop stands in memory, queued, and schema.json still names the type. */
  private static void queueTheDrop(final Database database, final String typeName) throws IOException {
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.THROW);
    try {
      database.getSchema().dropType(typeName);
    } catch (final FailPoints.FailPointException expected) {
      // what leaves the drop queued
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(Files.readString(Path.of(DATABASE_PATH, "schema.json"))).contains("\"" + typeName + "\"");
  }

  private static void save(final Database database) {
    try {
      database.getSchema().getEmbedded().saveConfigurationOrThrow();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void createWithSamples(final Database database, final String typeName) throws Exception {
    database.command("sql", TS_DDL.formatted(typeName)).close();
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.command("sql", "INSERT INTO " + typeName + " SET ts = ?, host = ?, value = ?", 1_000L * (i + 1), "h" + i % 4,
            (double) i).close();
    });
    ((LocalTimeSeriesType) database.getSchema().getType(typeName)).getEngine().compactAll();
  }

  /** The deletion that follows the publication of the drop fails, and what made it fail is over right after. */
  private static void dropLeavingItsSealedFile(final Database database, final String typeName) {
    final Path sealed = Path.of(DATABASE_PATH, typeName + "_shard_0.ts.sealed");
    final Path aside = sealed.resolveSibling("aside");
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
      FailPoints.disarm(point);
      try {
        Files.move(sealed, aside);
        Files.createDirectory(sealed);
        Files.createFile(sealed.resolve("child"));
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
    database.getSchema().dropType(typeName);
    try {
      Files.delete(sealed.resolve("child"));
      Files.delete(sealed);
      Files.move(aside, sealed);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static List<String> entriesOf(final String archive) throws IOException {
    final List<String> names = new ArrayList<>();
    try (final ZipFile zip = new ZipFile(archive)) {
      for (final ZipEntry entry : Collections.list(zip.entries()))
        names.add(entry.getName());
    }
    return names;
  }

  private static long count(final Database database, final String typeName) {
    return database.query("sql", "SELECT count() AS c FROM " + typeName).next().<Number>getProperty("c").longValue();
  }
}
