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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.backup.BackupCoordinator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Issue #16279: the external buckets a node keeps in {@code arcadedb.externalPropertyBucketPath} follow the swap of a snapshot install,
 * its rollback and its recovery after a crash.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SnapshotExternalBucketsTest {
  @TempDir
  private Path root;
  private Path databases;
  private Path db;
  private Path staged;
  private Path backup;
  private Path external;

  @BeforeEach
  void createTheOldCopyAndTheSnapshot() throws IOException {
    databases = root.resolve("databases");
    db = databases.resolve("database");
    staged = db.resolve(SnapshotInstaller.SNAPSHOT_NEW_DIR);
    backup = db.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR);
    external = root.resolve("tier").resolve("database");

    // A SNAPSHOT IS FLAT: EVERY BUCKET IN ITS DIRECTORY, WITH THE IDS THE OLD COPY HAS
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue("");
    createDatabase(root.resolve("snapshot"), "new");
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.resolve("tier").toString());
    createDatabase(db, "old");
    assertThat(names(external)).hasSize(1);

    Files.move(root.resolve("snapshot"), staged);
    SnapshotInstaller.writeInstalledFilesManifest(staged, SnapshotInstaller.expectedInstalledFiles(staged));
    Files.writeString(staged.resolve(SnapshotInstaller.SNAPSHOT_COMPLETE_FILE), "");
    Files.writeString(db.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE), "");
  }

  @AfterEach
  void reset() {
    SnapshotInstaller.swapProgressForTesting = null;
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
  }

  @ParameterizedTest
  @ValueSource(strings = { "BACKING_UP", "EXTERNAL_LISTED", "EXTERNAL_ASIDE:", "BACKING_UP:", "INSTALLING", "INSTALLING:", "INSTALLED" })
  void aSwapInterruptedAnywhereIsCompleted(final String crashPoint) throws IOException {
    crashAt(crashPoint, () -> SnapshotInstaller.atomicSwap(db, staged, backup));

    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);

    assertValue("new");
    assertNothingIsLeft();
    assertThat(names(external)).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = { "VALIDATION_FAILED", "ROLLING_BACK", "RESTORING", "EXTERNAL_BACK:", "RESTORING:" })
  void aRollbackInterruptedAnywhereIsCompleted(final String crashPoint) throws IOException {
    final List<String> before = names(external);
    SnapshotInstaller.atomicSwap(db, staged, backup);
    assertThat(names(external)).as("nothing is in the way of the installed copy").isEmpty();

    crashAt(crashPoint, () -> SnapshotInstaller.rollbackAfterFailedValidation(db, backup));
    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);

    assertThat(names(external)).isEqualTo(before);
    assertValue("old");
    assertNothingIsLeft();
  }

  @Test
  void aSwapThatFailsPutsTheExternalFilesBack() throws IOException {
    final List<String> before = names(external);
    SnapshotInstaller.swapProgressForTesting = point -> {
      if (point.equals("EXTERNAL_LISTED"))
        blockTheFirstMove();
    };
    assertThatThrownBy(() -> SnapshotInstaller.atomicSwap(db, staged, backup)).isInstanceOf(IOException.class);
    SnapshotInstaller.swapProgressForTesting = null;

    assertThat(names(external)).isEqualTo(before);
    assertValue("old");
  }

  @Test
  void aCleanupInterruptedAfterASuccessfulInstallIsFinishedAtTheNextStart() throws IOException {
    SnapshotInstaller.atomicSwap(db, staged, backup);
    Files.delete(db.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE));

    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);

    assertThat(external.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR)).doesNotExist();
    assertThat(db.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)).doesNotExist();
    assertValue("new");
  }

  /** The list of an install that starts meanwhile must not be deleted: its rollback needs it. */
  @Test
  void theCleanupAtTheNextStartLeavesADatabaseInUseAlone() throws IOException {
    SnapshotInstaller.atomicSwap(db, staged, backup);
    Files.delete(db.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE));
    final ArcadeDBServer server = new ArcadeDBServer(new ContextConfiguration());

    assertThat(server.getBackupCoordinator().begin("database", BackupCoordinator.Operation.RESTORE)).isNull();
    SnapshotInstaller.recoverPendingSnapshotSwaps(databases, server);
    assertThat(db.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)).exists();
    server.getBackupCoordinator().end("database", BackupCoordinator.Operation.RESTORE);

    SnapshotInstaller.markInstallInFlightForTesting(db);
    try {
      SnapshotInstaller.recoverPendingSnapshotSwaps(databases, server);
      assertThat(db.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)).exists();
    } finally {
      SnapshotInstaller.clearInstallInFlightForTesting(db);
    }

    SnapshotInstaller.recoverPendingSnapshotSwaps(databases, server);
    assertThat(db.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)).doesNotExist();
  }

  /** An install that gave up waiting for the maintenance slot goes on without it, so the slot alone does not keep the two apart. */
  @Test
  void anInstallThatStartsDuringTheCleanupKeepsItsList() throws Exception {
    // Without the marker of an unfinished install only the list is left to clean up
    Files.delete(db.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE));
    final List<String> before = names(external);
    Files.writeString(db.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE),
        new JSONArray().put(external.resolve("old.bucket").toString()).toString());

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread install = new Thread(() -> {
      SnapshotInstaller.markInstallInFlightForTesting(db);
      try {
        SnapshotExternalFiles.discard(db);
        SnapshotExternalFiles.setAside(db, true);
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    final AtomicBoolean started = new AtomicBoolean();
    SnapshotInstaller.swapProgressForTesting = point -> {
      if (point.equals("EXTERNAL_DISCARDING") && started.compareAndSet(false, true)) {
        install.start();
        await().atMost(Duration.ofSeconds(30))
            .until(() -> install.getState() == Thread.State.BLOCKED || install.getState() == Thread.State.TERMINATED);
      }
    };
    try {
      SnapshotInstaller.recoverPendingSnapshotSwaps(databases, new ArcadeDBServer(new ContextConfiguration()));
      install.join(30_000);
    } finally {
      SnapshotInstaller.clearInstallInFlightForTesting(db);
    }

    assertThat(started).isTrue();
    assertThat(install.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
    assertThat(names(external)).isEmpty();
    SnapshotExternalFiles.putBack(db);
    assertThat(names(external)).isEqualTo(before);
  }

  @Test
  void aStaleCopyIsNeverLeftWithoutItsExternalFiles() throws IOException {
    crashAt("STALE_COPY_ASIDE", () -> deleteStaleCopy());
    assertThat(db).doesNotExist();
    assertThat(names(external)).isEmpty();

    try (final DeferredDatabaseDeleter deleter = new DeferredDatabaseDeleter()) {
      deleter.sweepOrphanedStagingDirectories(databases);
      await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
        assertThat(databases).isEmptyDirectory();
        assertThat(root.resolve("tier")).isEmptyDirectory();
      });
    }
  }

  /** What an earlier install set aside is known from the list in the directory only, so it goes before the directory does. */
  @Test
  void theSweepDeletesWhatAnEarlierInstallSetAside() throws IOException {
    SnapshotInstaller.atomicSwap(db, staged, backup);
    assertThat(external.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR)).isNotEmptyDirectory();

    crashAt("EXTERNAL_DISCARDING", () -> deleteStaleCopy());
    assertThat(db).doesNotExist();
    try (final DeferredDatabaseDeleter deleter = new DeferredDatabaseDeleter()) {
      deleter.sweepOrphanedStagingDirectories(databases);
      await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(databases).isEmptyDirectory());
    }
    assertThat(external.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR)).doesNotExist();
  }

  /** A database created again under the name sets its files aside in the same place, so the deletion in the background is too late. */
  @Test
  void whatAnEarlierInstallSetAsideIsGoneBeforeTheNameIsFree() throws IOException {
    SnapshotInstaller.atomicSwap(db, staged, backup);

    try (final DeferredDatabaseDeleter deleter = new DeferredDatabaseDeleter()) {
      final Path dropped = deleter.stageForDeletion(db);
      assertThat(dropped).isNotNull();
      assertThat(external.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR)).doesNotExist();
      assertThat(dropped.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)).doesNotExist();
    }
  }

  /** A dropped directory that kept its list after an I/O error names the same places as the install of a newer database of that name. */
  @Test
  void theSweepLeavesWhatANewerInstallSetAside() throws IOException {
    final List<String> before = names(external);
    SnapshotInstaller.atomicSwap(db, staged, backup);
    final Path orphan = Files.createDirectory(databases.resolve(DeferredDatabaseDeleter.STAGING_PREFIX + "database-1-1"));
    Files.copy(db.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE), orphan.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE));

    try (final DeferredDatabaseDeleter deleter = new DeferredDatabaseDeleter()) {
      deleter.sweepOrphanedStagingDirectories(databases);
      SnapshotExternalFiles.putBack(db);
      assertThat(names(external)).isEqualTo(before);
      assertThat(orphan.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)).exists();

      deleter.sweepOrphanedStagingDirectories(databases);
      await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(orphan).doesNotExist());
    }
    assertThat(names(external)).isEqualTo(before);
  }

  /** The list is not written yet, so nothing but the volume can say which files are to be set aside. */
  @Test
  void aSwapInterruptedBeforeTheListWaitsForTheVolume() throws IOException {
    crashAt("BACKING_UP", () -> SnapshotInstaller.atomicSwap(db, staged, backup));
    final Path unmounted = Files.move(external, root.resolve("unmounted"));

    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);
    assertThat(db.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE)).exists();
    assertThat(db.resolve(ExternalBucketFiles.RECORD_FILE_NAME)).exists();

    Files.move(unmounted, external);
    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);
    assertNothingIsLeft();
    assertValue("old");
  }

  @Test
  void aStaleCopyIsDeletedWithItsExternalFiles() throws IOException {
    deleteStaleCopy();

    assertThat(databases).isEmptyDirectory();
    assertThat(root.resolve("tier")).isEmptyDirectory();
  }

  @Test
  void aStaleCopyIsKeptWhenTheVolumeWentDuringTheDownload() throws IOException {
    final List<String> before = names(db);
    Files.move(external, root.resolve("unmounted"));

    assertThatThrownBy(this::deleteStaleCopy).isInstanceOf(IOException.class).hasMessageContaining(external.toString());
    assertThat(names(db)).isEqualTo(before);
  }

  @Test
  void aStaleCopyThatCannotBeRenamedIsKeptWhole() throws IOException {
    final List<String> before = names(db);
    final List<String> externalBefore = names(external);

    try (final DeferredDatabaseDeleter unrenamable = new DeferredDatabaseDeleter() {
      @Override
      Path rename(final Path databaseDirectory) {
        return null;
      }
    }) {
      assertThatThrownBy(() -> SnapshotInstaller.deleteStaleCopy(db, staged, unrenamable)).isInstanceOf(IOException.class)
          .hasMessageContaining("cannot be renamed");
    }
    assertThat(names(db)).isEqualTo(before);
    assertThat(names(external)).isEqualTo(externalBefore);
  }

  private void deleteStaleCopy() throws IOException {
    try (final DeferredDatabaseDeleter deleter = new DeferredDatabaseDeleter()) {
      SnapshotInstaller.deleteStaleCopy(db, staged, deleter);
    }
  }

  /** Whether its mount point is there or not. A bucket whose directory can be read is lost, and does not stop the install that heals it. */
  @Test
  void aDatabaseIsNotReplacedWhileTheVolumeOfItsExternalFilesIsNotThere() throws IOException {
    ExternalBucketFiles.checkReachable(db.toFile());

    final Path unmounted = Files.move(root.resolve("tier"), root.resolve("unmounted"));
    assertThatThrownBy(() -> ExternalBucketFiles.checkReachable(db.toFile())).isInstanceOf(IOException.class)
        .hasMessageContaining(external.toString());
    Files.createDirectory(root.resolve("tier"));
    assertThatThrownBy(() -> ExternalBucketFiles.checkReachable(db.toFile())).isInstanceOf(IOException.class)
        .hasMessageContaining(external.toString());

    Files.createDirectory(external);
    ExternalBucketFiles.checkReachable(db.toFile());
    assertThat(unmounted).exists();
  }

  /** Completing the rollback without them would leave the database with no external values, and nothing that says where they are. */
  @Test
  void aRollbackWaitsForTheVolumeOfTheExternalFiles() throws IOException {
    final List<String> before = names(external);
    SnapshotInstaller.atomicSwap(db, staged, backup);
    final Path unmounted = Files.move(root.resolve("tier"), root.resolve("unmounted"));

    SnapshotInstaller.rollbackAfterFailedValidation(db, backup);
    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);
    assertThat(db.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE)).exists();
    assertThat(backup).exists();

    Files.move(unmounted, root.resolve("tier"));
    SnapshotInstaller.recoverPendingSnapshotSwaps(databases);
    assertThat(names(external)).isEqualTo(before);
    assertValue("old");
    assertNothingIsLeft();
  }

  /** Without a record nothing says whose the files are: they stay, and so does the database. */
  @Test
  void filesThatAreNotKnownToBeOfTheDatabaseAreNotSetAside() throws IOException {
    final List<String> before = names(external);
    Files.delete(db.resolve(ExternalBucketFiles.RECORD_FILE_NAME));

    assertThatThrownBy(() -> ExternalBucketFiles.checkNoneInTheWay(staged.toFile(), db.toFile(), ExternalBucketFiles.list(db.toFile())))
        .isInstanceOf(IOException.class).hasMessageContaining(before.getFirst());
    SnapshotInstaller.atomicSwap(db, staged, backup);
    assertThat(names(external)).isEqualTo(before);
  }

  private void crashAt(final String crashPoint, final Action action) {
    final AtomicBoolean crashed = new AtomicBoolean();
    SnapshotInstaller.swapProgressForTesting = point -> {
      if ((crashPoint.endsWith(":") ? point.startsWith(crashPoint) : point.equals(crashPoint)) && crashed.compareAndSet(false, true))
        throw new SimulatedCrash();
    };
    try {
      assertThatThrownBy(action::run).isInstanceOf(SimulatedCrash.class);
    } finally {
      SnapshotInstaller.swapProgressForTesting = null;
    }
  }

  /** A file where the directory of the files set aside goes. */
  private void blockTheFirstMove() {
    try {
      Files.writeString(external.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR), "");
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  private void assertNothingIsLeft() {
    for (final String name : List.of(SnapshotInstaller.SNAPSHOT_PENDING_FILE, SnapshotInstaller.SNAPSHOT_SWAP_STATE_FILE,
        SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE, SnapshotInstaller.SNAPSHOT_EXTERNAL_TMP_FILE, SnapshotInstaller.SNAPSHOT_BACKUP_DIR,
        SnapshotInstaller.SNAPSHOT_NEW_DIR))
      assertThat(db.resolve(name)).doesNotExist();
    assertThat(external.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR)).doesNotExist();
  }

  private static void createDatabase(final Path path, final String value) {
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString()); final Database database = factory.create()) {
      final DocumentType type = database.getSchema().buildDocumentType().withName("Item").withTotalBuckets(1).create();
      type.createProperty("value", Type.STRING).setExternal(true);
      database.transaction(() -> database.newDocument("Item").set("value", value).save());
    }
  }

  private void assertValue(final String value) {
    try (final DatabaseFactory factory = new DatabaseFactory(db.toString()); final Database database = factory.open()) {
      assertThat(database.countType("Item", false)).isEqualTo(1);
      assertThat(database.iterateType("Item", false).next().asDocument().getString("value")).isEqualTo(value);
    }
  }

  private static List<String> names(final Path directory) throws IOException {
    if (!Files.isDirectory(directory))
      return List.of();
    try (final Stream<Path> files = Files.list(directory)) {
      return files.filter(Files::isRegularFile).map(file -> file.getFileName().toString()).sorted().toList();
    }
  }

  @FunctionalInterface
  private interface Action {
    void run() throws IOException;
  }

  // AN ERROR SKIPS THE ROLLBACK OF AN IOException, AS THE DEATH OF THE PROCESS DOES
  private static final class SimulatedCrash extends Error {
  }
}
