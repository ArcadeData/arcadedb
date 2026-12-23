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
package com.arcadedb.integration.backup;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.restore.Restore;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The manifest of dropped files (issue #14339) speaks of the files of one directory: an archive must hold neither it nor the files it
 * lists, on both backup paths.
 */
class BackupSkipsDroppedFilesManifestTest {
  private static final String DATABASE_PATH = "target/databases/backup-skips-dropped-files";
  private static final String RESTORED_PATH = "target/databases/backup-skips-dropped-files-restored";
  private static final String CRASHED_PATH  = "target/databases/backup-skips-dropped-files-crashed";
  private static final String BACKUP_FILE   = "target/backup-skips-dropped-files.zip";

  @BeforeEach
  @AfterEach
  void clean() {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(RESTORED_PATH));
    FileUtils.deleteRecursively(new File(CRASHED_PATH));
    new File(BACKUP_FILE).delete();
  }

  @ParameterizedTest(name = "pageSnapshot={0}")
  @ValueSource(booleans = { true, false })
  void theManifestAndTheFilesItListsAreNotArchived(final boolean pageSnapshot) throws Exception {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      final DatabaseInternal db = (DatabaseInternal) database;
      database.getSchema().createDocumentType("Dropped");
      database.getSchema().createDocumentType("Kept");
      database.transaction(() -> {
        database.newDocument("Dropped").set("id", 1).save();
        database.newDocument("Kept").set("id", 1).save();
      });

      // An open window keeps the files of the dropped type, so the manifest stays
      try (final PageSnapshot window = db.getPageManager().openSnapshot(db)) {
        database.getSchema().dropType("Dropped");
        assertThat(new File(DATABASE_PATH, DroppedFilesManifest.FILE_NAME)).exists();
        assertThat(new File(DATABASE_PATH).list()).anyMatch(name -> name.startsWith("Dropped"));

        GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(pageSnapshot);
        new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
      }
    }

    try (final ZipFile zip = new ZipFile(BACKUP_FILE)) {
      final List<String> entries = zip.stream().map(ZipEntry::getName).toList();
      assertThat(entries).anyMatch(name -> name.startsWith("Kept")).noneMatch(name -> name.startsWith("Dropped"))
          .doesNotContain(DroppedFilesManifest.FILE_NAME);
    }

    new Restore(BACKUP_FILE, RESTORED_PATH).setVerboseLevel(0).restoreDatabase();
    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.countType("Kept", false)).isEqualTo(1);
      assertThat(restored.getSchema().existsType("Dropped")).isFalse();
    }
    TestHelper.checkActiveDatabases();
  }

  /** A READ_ONLY open does not delete the files of a published drop a crash left, and has them open as any other (issue #15871). */
  @ParameterizedTest(name = "pageSnapshot={0}")
  @ValueSource(booleans = { true, false })
  void theFilesOfADropACrashInterruptedAreNotArchivedByAReadOnlyOpen(final boolean pageSnapshot) throws Exception {
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      final DatabaseInternal db = (DatabaseInternal) database;
      database.getSchema().createDocumentType("Dropped");
      database.getSchema().createDocumentType("Kept");
      database.transaction(() -> {
        database.newDocument("Dropped").set("id", 1).save();
        database.newDocument("Kept").set("id", 1).save();
      });
      assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
      try (final PageSnapshot window = db.getPageManager().openSnapshot(db)) {
        database.getSchema().dropType("Dropped");
        copyDirectory(Path.of(DATABASE_PATH), Path.of(CRASHED_PATH));
      }
    }
    // Without the lock a crash leaves, which refuses a READ_ONLY open by itself
    Files.deleteIfExists(Path.of(CRASHED_PATH, NodeLocalFiles.DATABASE_LOCK_FILE_NAME));

    try (final Database database = new DatabaseFactory(CRASHED_PATH).open(ComponentFile.MODE.READ_ONLY)) {
      assertThat(((DatabaseInternal) database).getFileManager().getFiles()).as("the leftover is registered")
          .anyMatch(file -> file != null && file.getFileName().startsWith("Dropped"));
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(pageSnapshot);
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
    }

    try (final ZipFile zip = new ZipFile(BACKUP_FILE)) {
      assertThat(zip.stream().map(ZipEntry::getName).toList()).anyMatch(name -> name.startsWith("Kept"))
          .noneMatch(name -> name.startsWith("Dropped"));
    }
    TestHelper.checkActiveDatabases();
  }

  private static void copyDirectory(final Path from, final Path to) throws IOException {
    Files.createDirectories(to);
    try (final Stream<Path> files = Files.list(from)) {
      for (final Path file : files.filter(Files::isRegularFile).toList())
        Files.copy(file, to.resolve(file.getFileName()));
    }
  }
}
