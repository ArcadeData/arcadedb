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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.integration.backup.BackupException;
import com.arcadedb.integration.backup.BackupSettings;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Issue #11060: the full backup deleted its partial archive in two catch arms, {@code PageSnapshotException} and
 * {@code Exception}, so an {@code Error} - an {@code OutOfMemoryError} on a large archive is the realistic one - left the
 * claimed, partially written file on disk, and a delete the filesystem refused was silent. Found on the way, and worse: on
 * the frozen-files path the backup runs inside {@code PageManager.suspendFlushAndExecute}, whose
 * {@code executeIgnoringExceptions} swallows an {@code Error} too, and the callback recorded only an {@code Exception} as the
 * failure, so the backup went on to write the central directory of a truncated archive and reported success.
 * <p>
 * The failure is injected through the sealed-store seam of #8738, which both paths run through, mid-archive.
 * <p>
 * Issue #11736: a process that dies during a backup runs none of the cleanup tested here, so what a crash leaves is what is
 * on disk while the archive is written. The archive is written under a partial name and takes its own only once complete.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue11060BackupFailureLeavesNoArchiveTest {
  private static final String DATABASE_PATH = "target/databases/issue11060-backup-failure";
  private static final String BACKUP_DIR    = "target/issue11060-backups";
  private static final String BACKUP_FILE   = BACKUP_DIR + "/backup-11060.zip";
  private static final String TYPE          = "Reading11060";
  private static final String PARTIAL_FILE  = BACKUP_FILE + FullBackupFormat.PARTIAL_SUFFIX;
  private static final int    SAMPLES       = 2_000;
  private static final long   BASE_TS       = 1_700_000_000_000L;

  @BeforeEach
  @AfterEach
  void clean() {
    FullBackupFormat.beforeSealedStoreReadForTesting = null;
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
    new File(BACKUP_DIR).setWritable(true);
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(BACKUP_DIR));
  }

  /** The reported shape: an {@code Error} mid-archive leaves no archive behind, on both paths, and reaches the caller as such. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void anErrorMidArchiveFailsTheBackupAndLeavesNoArchive(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      final AtomicBoolean thrown = new AtomicBoolean();
      FullBackupFormat.beforeSealedStoreReadForTesting = file -> {
        thrown.set(true);
        throw new OutOfMemoryError("simulated by issue #11060");
      };

      assertThatThrownBy(() -> new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase())
          .as("the frozen-files path must not swallow the Error and report a truncated archive as a backup")
          .isInstanceOf(OutOfMemoryError.class)
          .hasMessageContaining("simulated by issue #11060");

      assertThat(thrown.get()).as("the fixture must have reached the sealed store, or this proves nothing").isTrue();
      assertThat(new File(BACKUP_FILE)).as("a failed backup must not leave a partial archive behind").doesNotExist();
      assertThat(new File(PARTIAL_FILE)).as("nor the file it was written under").doesNotExist();

      // THE DATABASE IS STILL BACKED UP CLEANLY AFTERWARDS: THE FAILED ATTEMPT RELEASED THE FLUSH SUSPENSION AND THE PATH
      FullBackupFormat.beforeSealedStoreReadForTesting = null;
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
      assertThat(new File(BACKUP_FILE)).exists();
    }
    TestHelper.checkActiveDatabases();
  }

  /**
   * A partial archive the filesystem refuses to delete is reported, on the failure the caller sees, instead of being left
   * behind silently. The directory is made read-only from inside the backup, after the archive was opened, so the write
   * goes on and only the delete is refused.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aRefusedDeleteOfThePartialArchiveIsReported(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);
    final File backupDir = new File(BACKUP_DIR);

    try (final Database database = createDatabase()) {
      FullBackupFormat.beforeSealedStoreReadForTesting = file -> {
        backupDir.setWritable(false);
        throw new IllegalStateException("failure injected by issue #11060");
      };

      try {
        final Throwable failure = catchFailure(() -> new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase());
        // A SUPERUSER, OR A FILESYSTEM WITHOUT POSIX PERMISSIONS, DELETES FROM A READ-ONLY DIRECTORY ANYWAY
        assumeTrue(new File(PARTIAL_FILE).exists(), "the filesystem did not refuse the delete");

        assertThat(failure).isInstanceOf(BackupException.class).hasStackTraceContaining("failure injected by issue #11060");
        assertThat(Arrays.stream(allSuppressed(failure)).map(Throwable::getMessage))
            .as("the archive left behind must be reported on the failure")
            .anyMatch(m -> m != null && m.contains("could not be deleted") && m.contains("backup-11060.zip"));
      } finally {
        backupDir.setWritable(true);
      }
    }
    TestHelper.checkActiveDatabases();
  }

  /**
   * PR #11124 review: with {@code -o} the path holds the previous backup, which this one truncates only when it opens its
   * output. A failure before that - here the first log line of the backup - has not touched it, so it must survive; deleting
   * it would turn a failed backup into the loss of the last good one.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aFailureBeforeTheOutputIsOpenedKeepsThePreviousBackupWithOverwrite(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
      final byte[] previous = Files.readAllBytes(new File(BACKUP_FILE).toPath());

      final ConsoleLogger failingLogger = new ConsoleLogger(0, message -> {
        if (message.startsWith("Executing full backup"))
          throw new IllegalStateException("log failure injected by issue #11060");
      });
      assertThatThrownBy(() -> overwritingBackup(database, failingLogger).backupDatabase())
          .hasMessageContaining("log failure injected by issue #11060");

      assertThat(new File(BACKUP_FILE)).as("the previous backup must survive a failure that never opened the output").exists();
      assertThat(Files.readAllBytes(new File(BACKUP_FILE).toPath())).isEqualTo(previous);
    }
    TestHelper.checkActiveDatabases();
  }

  /**
   * Issue #11736: once the output is opened too, the previous backup is left as it was. The new archive is written under the
   * partial name and replaces the previous one only once complete, so a failure deletes the partial file and nothing else.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aFailureAfterTheOutputIsOpenedKeepsThePreviousBackupWithOverwrite(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
      final byte[] previous = Files.readAllBytes(new File(BACKUP_FILE).toPath());
      FullBackupFormat.beforeSealedStoreReadForTesting = file -> {
        throw new IllegalStateException("failure injected by issue #11060");
      };

      assertThatThrownBy(() -> overwritingBackup(database, new ConsoleLogger(0, message -> {
      })).backupDatabase()).hasMessageContaining("failure injected by issue #11060");
      assertThat(Files.readAllBytes(new File(BACKUP_FILE).toPath())).as("the previous backup must survive the failure").isEqualTo(previous);
      assertThat(new File(PARTIAL_FILE)).as("the partial archive must not be left behind").doesNotExist();
    }
    TestHelper.checkActiveDatabases();
  }

  /**
   * Issue #11736: what a crash in the middle of the archive leaves on disk is what the directory holds at that moment. Nothing
   * there may carry the archive's name, which "list backups" and the retention policy take for a complete backup.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void whileTheArchiveIsWrittenNothingCarriesItsName(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      final List<String> midArchive = new ArrayList<>();
      FullBackupFormat.beforeSealedStoreReadForTesting = file -> midArchive.addAll(Arrays.asList(new File(BACKUP_DIR).list()));

      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();

      assertThat(midArchive).as("the fixture must have reached the sealed store, or this proves nothing").isNotEmpty();
      assertThat(midArchive).doesNotContain(new File(BACKUP_FILE).getName());
      final String archiveName = new File(BACKUP_FILE).getName();
      assertThat(new File(BACKUP_DIR).list()).as("the archive and its digest file (issue #15629), and nothing else")
          .containsExactlyInAnyOrder(archiveName, archiveName + FullBackupFormat.DIGEST_SUFFIX);
      try (final ZipFile archive = new ZipFile(BACKUP_FILE)) {
        assertThat(archive.getEntry("schema.json")).as("the published archive is the complete one").isNotNull();
      }
    }
    TestHelper.checkActiveDatabases();
  }

  /** Issue #11736, with {@code -o}: until the new archive is complete, the name keeps holding the previous one, whole. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void whileTheArchiveIsWrittenWithOverwriteTheNameHoldsThePreviousBackup(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase();
      final byte[] previous = Files.readAllBytes(new File(BACKUP_FILE).toPath());
      final List<byte[]> midArchive = new ArrayList<>();
      FullBackupFormat.beforeSealedStoreReadForTesting = file -> {
        try {
          midArchive.add(Files.readAllBytes(new File(BACKUP_FILE).toPath()));
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      };

      overwritingBackup(database, new ConsoleLogger(0, message -> {
      })).backupDatabase();

      assertThat(midArchive).as("the fixture must have reached the sealed store, or this proves nothing").isNotEmpty();
      assertThat(midArchive).allSatisfy(bytes -> assertThat(bytes).isEqualTo(previous));
      assertThat(new File(PARTIAL_FILE)).doesNotExist();
    }
    TestHelper.checkActiveDatabases();
  }

  /** Issue #11736: without {@code -o}, a partial file left by a cut backup refuses the backup and is left untouched. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aLeftoverPartialFileRefusesTheBackupWithoutOverwrite(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      final byte[] leftover = "left by a backup that was cut".getBytes();
      Files.write(new File(PARTIAL_FILE).toPath(), leftover);

      assertThatThrownBy(() -> new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase())
          .isInstanceOf(BackupException.class)
          .hasStackTraceContaining("being written by another backup")
          .hasStackTraceContaining("delete it to retry");

      assertThat(new File(PARTIAL_FILE)).as("the partial file is not ours to delete").exists();
      assertThat(Files.readAllBytes(new File(PARTIAL_FILE).toPath())).isEqualTo(leftover);
      assertThat(new File(BACKUP_FILE)).as("no archive at the final name").doesNotExist();
    }
    TestHelper.checkActiveDatabases();
  }

  /** Issue #11736: another backup takes the final name after the claim, without {@code -o}: this one fails and leaves it alone. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aNamePublishedByAnotherBackupAfterTheClaimIsRefused(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      final byte[] other = "published by another backup".getBytes();
      FullBackupFormat.beforeSealedStoreReadForTesting = file -> {
        try {
          Files.write(new File(BACKUP_FILE).toPath(), other);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      };

      assertThatThrownBy(() -> new Backup(database, BACKUP_FILE).setVerboseLevel(0).backupDatabase())
          .isInstanceOf(BackupException.class)
          .hasStackTraceContaining("already exist");

      assertThat(Files.readAllBytes(new File(BACKUP_FILE).toPath())).as("the other archive is left as it was").isEqualTo(other);
      assertThat(new File(PARTIAL_FILE)).as("the partial archive must not be left behind").doesNotExist();
    }
    TestHelper.checkActiveDatabases();
  }

  /** Issue #11736: with {@code -o}, a partial file left by a cut backup is overwritten and the backup completes. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aLeftoverPartialFileIsReplacedWithOverwrite(final boolean snapshot) throws Exception {
    GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(snapshot);

    try (final Database database = createDatabase()) {
      Files.write(new File(PARTIAL_FILE).toPath(), "left by a backup that was cut".getBytes());

      overwritingBackup(database, new ConsoleLogger(0, message -> {
      })).backupDatabase();

      try (final ZipFile archive = new ZipFile(BACKUP_FILE)) {
        assertThat(archive.getEntry("schema.json")).as("the published archive is the complete one").isNotNull();
      }
      assertThat(new File(PARTIAL_FILE)).doesNotExist();
    }
    TestHelper.checkActiveDatabases();
  }

  private static FullBackupFormat overwritingBackup(final Database database, final ConsoleLogger logger) {
    final BackupSettings settings = new BackupSettings();
    settings.format = "full";
    settings.file = BACKUP_FILE;
    settings.overwriteFile = true;
    settings.verboseLevel = 0;
    return new FullBackupFormat((DatabaseInternal) database, settings, logger);
  }

  private static Throwable catchFailure(final Runnable runnable) {
    try {
      runnable.run();
    } catch (final Throwable t) {
      return t;
    }
    throw new AssertionError("the backup was expected to fail");
  }

  /** The suppressed exceptions of the failure and of its causes: the wrapper the caller sees may carry them one level down. */
  private static Throwable[] allSuppressed(final Throwable failure) {
    Throwable[] all = new Throwable[0];
    for (Throwable t = failure; t != null; t = t.getCause()) {
      final Throwable[] suppressed = t.getSuppressed();
      final Throwable[] merged = Arrays.copyOf(all, all.length + suppressed.length);
      System.arraycopy(suppressed, 0, merged, all.length, suppressed.length);
      all = merged;
    }
    return all;
  }

  private Database createDatabase() throws Exception {
    Files.createDirectories(new File(BACKUP_DIR).toPath());
    final Database database = new DatabaseFactory(DATABASE_PATH).create();
    try {
      database.command("sql", "CREATE TIMESERIES TYPE " + TYPE
          + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1");
      final long[] timestamps = new long[SAMPLES];
      final Object[] hosts = new Object[SAMPLES];
      final Object[] values = new Object[SAMPLES];
      for (int i = 0; i < SAMPLES; i++) {
        timestamps[i] = BASE_TS + i * 1_000L;
        hosts[i] = "host_" + (i % 4);
        values[i] = (double) i;
      }
      final TimeSeriesEngine engine = ((LocalTimeSeriesType) database.getSchema().getType(TYPE)).getEngine();
      engine.appendBatch(timestamps, new Object[][] { hosts, values });
      engine.compactAll();
      return database;
    } catch (final Throwable t) {
      database.close();
      throw t;
    }
  }
}
