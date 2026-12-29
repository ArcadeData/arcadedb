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
package com.arcadedb.server.backup;

import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FilenameFilter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class BackupRetentionManagerTest {
  private static final DateTimeFormatter BACKUP_FORMAT        = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
  /** What every release before #6753 wrote is the one above; this is what the server writes now. */
  private static final DateTimeFormatter BACKUP_FORMAT_MILLIS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmssSSS");
  private static final String            DATABASE_NAME = "testdb";

  @TempDir
  Path tempDir;

  private BackupRetentionManager retentionManager;
  private File                   dbBackupDir;

  @BeforeEach
  void setUp() {
    retentionManager = new BackupRetentionManager(tempDir.toString());
    dbBackupDir = new File(tempDir.toFile(), DATABASE_NAME);
    dbBackupDir.mkdirs();
  }

  @AfterEach
  void tearDown() {
    FileUtils.deleteRecursively(tempDir.toFile());
  }

  @Test
  void maxFilesRetention() throws Exception {
    // Create 10 backup files
    final List<File> files = createBackupFiles(10, LocalDateTime.now().minusDays(10));

    // Configure retention for max 5 files
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    retention.setMaxFiles(5);
    config.setRetention(retention);

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Apply retention
    final int deleted = retentionManager.applyRetention(DATABASE_NAME);

    // Should delete 5 oldest files
    assertThat(deleted).isEqualTo(5);
    assertThat(retentionManager.getBackupCount(DATABASE_NAME)).isEqualTo(5);

    // Verify the 5 newest files are kept
    for (int i = 5; i < 10; i++)
      assertThat(files.get(i).exists()).isTrue();

    // Verify the 5 oldest files are deleted
    for (int i = 0; i < 5; i++)
      assertThat(files.get(i).exists()).isFalse();
  }

  /**
   * Issue #11736: a backup cut by a crash leaves its archive under the partial name. The policy never counts it, and the next
   * prune deletes it once it has gone unwritten long enough to belong to no running backup.
   */
  @Test
  void partialArchivesAreNeverCountedAndStaleOnesAreDeleted() throws Exception {
    final List<File> files = createBackupFiles(3, LocalDateTime.now().minusDays(1));
    final File stale = writeBackupFile(DATABASE_NAME + "-backup-" + LocalDateTime.now().minusDays(2).format(BACKUP_FORMAT) + ".zip"
        + BackupRetentionManager.PARTIAL_SUFFIX);
    assertThat(stale.setLastModified(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000)).isTrue();
    final File running = writeBackupFile(DATABASE_NAME + "-backup-" + LocalDateTime.now().format(BACKUP_FORMAT) + ".zip"
        + BackupRetentionManager.PARTIAL_SUFFIX);

    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    retention.setMaxFiles(2);
    config.setRetention(retention);

    assertThat(retentionManager.applyRetention(DATABASE_NAME, config)).isEqualTo(1);

    assertThat(files.get(0)).doesNotExist();
    assertThat(files.get(1)).exists();
    assertThat(files.get(2)).exists();
    assertThat(stale).as("left by a backup that was cut").doesNotExist();
    assertThat(running).as("a backup may still be writing it").exists();
    assertThat(retentionManager.getBackupCount(DATABASE_NAME)).isEqualTo(2);
  }

  /** Issue #11736: stale partial archives are pruned even when the database has no retention policy. */
  @Test
  void stalePartialArchivesAreDeletedWithoutRetentionPolicy() throws Exception {
    final List<File> files = createBackupFiles(3, LocalDateTime.now().minusDays(1));
    final File stale = writeBackupFile(DATABASE_NAME + "-backup-" + LocalDateTime.now().minusDays(2).format(BACKUP_FORMAT) + ".zip"
        + BackupRetentionManager.PARTIAL_SUFFIX);
    assertThat(stale.setLastModified(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000)).isTrue();
    final File running = writeBackupFile(DATABASE_NAME + "-backup-" + LocalDateTime.now().format(BACKUP_FORMAT) + ".zip"
        + BackupRetentionManager.PARTIAL_SUFFIX);

    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);

    assertThat(retentionManager.applyRetention(DATABASE_NAME, config)).isZero();

    assertThat(stale).as("left by a backup that was cut").doesNotExist();
    assertThat(running).as("a backup may still be writing it").exists();
    for (final File file : files)
      assertThat(file).exists();
  }

  /**
   * Issue #12530: the sweep of stale partial archives needs no retention manager, no registered database and no policy, because
   * the on-demand backups that leave a partial behind run on servers with auto-backup off, where none of those exists.
   */
  @Test
  void stalePartialArchivesAreSweptWithoutARetentionManager() throws Exception {
    final List<File> files = createBackupFiles(2, LocalDateTime.now().minusDays(1));
    final File stale = writeBackupFile(DATABASE_NAME + "-backup-" + LocalDateTime.now().minusDays(2).format(BACKUP_FORMAT) + ".zip"
        + BackupRetentionManager.PARTIAL_SUFFIX);
    assertThat(stale.setLastModified(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000)).isTrue();
    final File running = writeBackupFile(DATABASE_NAME + "-backup-" + LocalDateTime.now().format(BACKUP_FORMAT) + ".zip"
        + BackupRetentionManager.PARTIAL_SUFFIX);
    // What a cut BACKUP DATABASE 'notes' leaves: a name of the caller's own with no extension at all (issue #15237)
    final File extensionless = writeBackupFile("notes" + BackupRetentionManager.PARTIAL_SUFFIX);
    assertThat(extensionless.setLastModified(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000))
        .isTrue();

    assertThat(BackupRetentionManager.deleteStalePartialArchives(dbBackupDir)).isEqualTo(2);

    assertThat(stale).as("left by a backup that was cut").doesNotExist();
    assertThat(running).as("a backup may still be writing it").exists();
    assertThat(extensionless).as("left by a backup of a name with no extension that was cut").doesNotExist();
    for (final File file : files)
      assertThat(file).as("a complete archive is never the sweep's business").exists();

    assertThat(BackupRetentionManager.deleteStalePartialArchives(dbBackupDir)).as("nothing left to sweep").isZero();
  }

  /**
   * Issue #13533: an on-demand backup may be given a name of its own ({@code BACKUP DATABASE 'mybackup.zip'}), and the partial
   * archive it leaves when it is killed carries that name, not the default {@code <db>-backup-<timestamp>} one. No command can
   * address it either, so the sweep must take it by what it is, a {@code .partial} in the database's backup directory, and
   * not by the spelling of the default name.
   * <p>
   * Issue #15237: nothing requires that name to end in {@code .zip} ({@code BACKUP DATABASE 'nightly.bak'} and {@code BACKUP
   * DATABASE 'nightly'} both succeed and write the archive under that very name), and the backup names its partial
   * {@code <backupFile>.partial}, so the partial of every one of those is a stale partial too.
   */
  @Test
  void stalePartialArchivesOfCustomNamedBackupsAreSwept() throws Exception {
    final List<File> files = createBackupFiles(2, LocalDateTime.now().minusDays(1));
    final long staleTime = System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000;

    final List<File> stale = new ArrayList<>();
    // The names a caller can give: .zip (issue #13533), another extension, a dotted name and no extension at all (issue #15237)
    for (final String name : new String[] { "mybackup.zip", "sql-backup.zip", "test-backup.zip", "nightly.bak", "nightly",
        "release.2026.12" }) {
      final File partial = writeBackupFile(name + BackupRetentionManager.PARTIAL_SUFFIX);
      assertThat(partial.setLastModified(staleTime)).isTrue();
      stale.add(partial);
    }
    final File running = writeBackupFile("running.zip" + BackupRetentionManager.PARTIAL_SUFFIX);
    final File runningWithoutExtension = writeBackupFile("running" + BackupRetentionManager.PARTIAL_SUFFIX);
    // A complete archive with a name of its own is not the sweep's to delete, however old (issue #12405 is about those)
    final List<File> customComplete = new ArrayList<>();
    for (final String name : new String[] { "mybackup.zip", "nightly.bak", "nightly" }) {
      final File complete = writeBackupFile(name);
      assertThat(complete.setLastModified(staleTime)).isTrue();
      customComplete.add(complete);
    }
    // A directory is never a partial archive, whatever it is called
    final File directory = new File(dbBackupDir, "folder.zip" + BackupRetentionManager.PARTIAL_SUFFIX);
    assertThat(directory.mkdir()).isTrue();
    assertThat(directory.setLastModified(staleTime)).isTrue();
    final File directoryWithoutExtension = new File(dbBackupDir, "folder" + BackupRetentionManager.PARTIAL_SUFFIX);
    assertThat(directoryWithoutExtension.mkdir()).isTrue();
    assertThat(directoryWithoutExtension.setLastModified(staleTime)).isTrue();

    assertThat(BackupRetentionManager.deleteStalePartialArchives(dbBackupDir)).isEqualTo(stale.size());

    for (final File partial : stale)
      assertThat(partial).as("left by a custom-named backup that was cut").doesNotExist();
    assertThat(running).as("a custom-named backup may still be writing it").exists();
    assertThat(runningWithoutExtension).as("a backup of a name with no extension may still be writing it").exists();
    for (final File complete : customComplete)
      assertThat(complete).as("a complete archive is never the sweep's business").exists();
    assertThat(directory).as("not a file").exists();
    assertThat(directoryWithoutExtension).as("not a file").exists();
    for (final File file : files)
      assertThat(file).as("a complete archive is never the sweep's business").exists();
  }

  /**
   * Issue #15387: 26.12.1 accepted a caller name that ends in the partial suffix ({@code BACKUP DATABASE 'weekly.partial'}), so a
   * complete archive can sit in the directory under such a name. The suffix cannot tell it apart, its content does: a backup cut
   * before its end never wrote the central directory of the zip. The complete archive is kept however old it is, and the
   * archive cut in the middle of the write is still swept.
   */
  @Test
  void aStaleCompleteArchiveWhoseNameEndsInThePartialSuffixIsKept() throws Exception {
    final long staleTime = System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000;

    final File complete = new File(dbBackupDir, "weekly" + BackupRetentionManager.PARTIAL_SUFFIX);
    final byte[] archive = writeZip(complete);
    assertThat(complete.setLastModified(staleTime)).isTrue();

    // the same archive cut before its central directory, as a kill -9 during the write leaves it
    final File cut = new File(dbBackupDir, "nightly.zip" + BackupRetentionManager.PARTIAL_SUFFIX);
    Files.write(cut.toPath(), Arrays.copyOf(archive, archive.length - 30));
    assertThat(cut.setLastModified(staleTime)).isTrue();

    assertThat(BackupRetentionManager.isCompleteZipArchive(complete)).isTrue();
    assertThat(BackupRetentionManager.isCompleteZipArchive(cut)).isFalse();

    assertThat(BackupRetentionManager.deleteStalePartialArchives(dbBackupDir)).isEqualTo(1);

    assertThat(complete).as("a complete archive the caller named that way").exists();
    assertThat(Files.readAllBytes(complete.toPath())).isEqualTo(archive);
    assertThat(cut).as("left by a backup that was cut").doesNotExist();

    // and the retention route to the sweep keeps it too
    assertThat(retentionManager.applyRetention(DATABASE_NAME, new DatabaseBackupConfig(DATABASE_NAME))).isZero();
    assertThat(complete).exists();
  }

  /** A zip archive with one entry, written to {@code file}: the bytes written. */
  private static byte[] writeZip(final File file) throws IOException {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (final ZipOutputStream zip = new ZipOutputStream(bytes)) {
      zip.putNextEntry(new ZipEntry("schema.json"));
      zip.write("{\"types\":{}}".getBytes(StandardCharsets.UTF_8));
      zip.closeEntry();
    }
    final byte[] archive = bytes.toByteArray();
    Files.write(file.toPath(), archive);
    return archive;
  }

  /** Issue #15629: only a digest that retention could have left is swept. An operator's own checksum file has the same content. */
  @Test
  void onlyStaleDigestsOfGeneratedArchivesThatAreGoneAreSwept() throws Exception {
    final String digest = "0123456789abcdef".repeat(4);
    final File orphan = digestFile("testdb-backup-20200101-000000000.zip", digest + "  testdb-backup-20200101-000000000.zip\n", true);
    final File orphanOfAnOldName = digestFile("testdb-backup-20200101-000000.zip", digest, true);
    final File fresh = digestFile("testdb-backup-20200102-000000000.zip", digest, false);
    final File ofAnArchiveThatExists = digestFile("testdb-backup-20200103-000000000.zip", digest, true);
    Files.writeString(dbBackupDir.toPath().resolve("testdb-backup-20200103-000000000.zip"), "x");
    final File ofTheOperator = digestFile("weekly.zip", digest + "  weekly.zip\n", true);
    final File bareOfTheOperator = digestFile("weekly2.zip", digest, true);
    final File notATimestamp = digestFile("testdb-backup-before-upgrade.zip", digest, true);
    final File notAnArchive = digestFile("testdb-backup-20200101-000000000.tar", digest, true);

    BackupRetentionManager.deleteStaleOrphanDigests(dbBackupDir);

    assertThat(orphan).doesNotExist();
    assertThat(orphanOfAnOldName).as("the name older versions generated").doesNotExist();
    assertThat(fresh).as("a running backup may be about to publish its archive").exists();
    assertThat(List.of(ofAnArchiveThatExists, ofTheOperator, bareOfTheOperator, notATimestamp, notAnArchive))
        .allSatisfy(file -> assertThat(file).exists());
  }

  /** Issue #15629: older versions accepted a backup named like a digest file. Neither the sweep nor a deletion may take one for it. */
  @Test
  void anArchiveOfAnOlderVersionNamedLikeADigestFileIsKept() throws Exception {
    final String archiveName = "testdb-backup-20200101-000000000.zip";
    final File older = digestFile(archiveName, "", true);
    final byte[] content = writeZip(older);
    assertThat(older.setLastModified(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000)).isTrue();

    BackupRetentionManager.deleteStaleOrphanDigests(dbBackupDir);
    assertThat(older).as("the sweep").exists();

    BackupRetentionManager.deleteDigestOf(dbBackupDir.toPath().resolve(archiveName));
    assertThat(Files.readAllBytes(older.toPath())).as("the deletion of the archive beside it").isEqualTo(content);
  }

  private File digestFile(final String archiveName, final String content, final boolean stale) throws IOException {
    final File file = new File(dbBackupDir, archiveName + BackupRetentionManager.DIGEST_SUFFIX);
    Files.writeString(file.toPath(), content);
    if (stale)
      assertThat(file.setLastModified(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000)).isTrue();
    return file;
  }

  /** The two sweeps have nothing to do with each other, so the failure of one is not the end of the other. */
  @Test
  void aFailedSweepOfPartialArchivesDoesNotSkipTheOneOfDigests() throws Exception {
    final File orphan = digestFile("testdb-backup-20200101-000000000.zip", "0123456789abcdef".repeat(4), true);
    final AtomicInteger failures = new AtomicInteger();
    final File directory = new File(dbBackupDir.getPath()) {
      @Override
      public File[] listFiles(final FilenameFilter filter) {
        if (filter.accept(this, "x" + BackupRetentionManager.PARTIAL_SUFFIX)) {
          failures.incrementAndGet();
          throw new IllegalStateException("injected by issue #15629");
        }
        return super.listFiles(filter);
      }
    };

    BackupRetentionManager.sweepLeftovers(directory, DATABASE_NAME);

    assertThat(failures).as("the fixture must have run, or this proves nothing").hasValue(1);
    assertThat(orphan).doesNotExist();
  }

  /** Issue #12530: a database nobody ever backed up has no directory yet, which the sweep must take as nothing to do. */
  @Test
  void sweepOfAMissingDirectoryDoesNothing() {
    assertThat(BackupRetentionManager.deleteStalePartialArchives(new File(tempDir.toFile(), "never-backed-up"))).isZero();
  }

  @Test
  void tieredRetentionHourly() throws Exception {
    // Create backups for the last 48 hours (one per hour)
    final LocalDateTime now = LocalDateTime.now().withMinute(0).withSecond(0).withNano(0);
    final List<File> files = new ArrayList<>();

    for (int i = 47; i >= 0; i--) {
      final LocalDateTime timestamp = now.minusHours(i);
      files.add(createBackupFile(timestamp));
    }

    // Configure tiered retention: keep 24 hourly
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    final DatabaseBackupConfig.TieredConfig tiered = new DatabaseBackupConfig.TieredConfig();
    tiered.setHourly(24);
    tiered.setDaily(0);
    tiered.setWeekly(0);
    tiered.setMonthly(0);
    tiered.setYearly(0);
    retention.setTiered(tiered);
    config.setRetention(retention);

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Apply retention
    final int deleted = retentionManager.applyRetention(DATABASE_NAME);

    // Should keep 24 most recent hourly backups
    assertThat(deleted).isEqualTo(24);
    assertThat(retentionManager.getBackupCount(DATABASE_NAME)).isEqualTo(24);
  }

  @Test
  void tieredRetentionDaily() throws Exception {
    // Create backups for the last 14 days (one per day)
    final LocalDateTime now = LocalDateTime.now().withHour(2).withMinute(0).withSecond(0).withNano(0);
    final List<File> files = new ArrayList<>();

    for (int i = 13; i >= 0; i--) {
      final LocalDateTime timestamp = now.minusDays(i);
      files.add(createBackupFile(timestamp));
    }

    // Configure tiered retention: keep 7 daily
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    final DatabaseBackupConfig.TieredConfig tiered = new DatabaseBackupConfig.TieredConfig();
    tiered.setHourly(0);
    tiered.setDaily(7);
    tiered.setWeekly(0);
    tiered.setMonthly(0);
    tiered.setYearly(0);
    retention.setTiered(tiered);
    config.setRetention(retention);

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Apply retention
    final int deleted = retentionManager.applyRetention(DATABASE_NAME);

    // Should keep 7 most recent daily backups
    assertThat(deleted).isEqualTo(7);
    assertThat(retentionManager.getBackupCount(DATABASE_NAME)).isEqualTo(7);
  }

  @Test
  void tieredRetentionCombined() throws Exception {
    // Create multiple backups:
    // - Last 48 hours: one per hour
    // - Previous days: one per day for 7 more days
    final LocalDateTime now = LocalDateTime.now().withMinute(0).withSecond(0).withNano(0);
    final List<File> files = new ArrayList<>();

    // Last 48 hours
    for (int i = 47; i >= 0; i--)
      files.add(createBackupFile(now.minusHours(i)));

    // Previous 7 days (at 3 AM)
    for (int i = 3; i <= 9; i++)
      files.add(createBackupFile(now.minusDays(i).withHour(3)));

    // Configure combined tiered retention
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    final DatabaseBackupConfig.TieredConfig tiered = new DatabaseBackupConfig.TieredConfig();
    tiered.setHourly(12); // Last 12 hours
    tiered.setDaily(7);   // Last 7 days
    tiered.setWeekly(0);
    tiered.setMonthly(0);
    tiered.setYearly(0);
    retention.setTiered(tiered);
    config.setRetention(retention);

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Apply retention
    retentionManager.applyRetention(DATABASE_NAME);

    // Should keep at most 12 hourly + 7 daily (with some overlap)
    final int remaining = retentionManager.getBackupCount(DATABASE_NAME);
    assertThat(remaining).isLessThanOrEqualTo(19); // Max if no overlap
    assertThat(remaining).isGreaterThan(0);
  }

  @Test
  void noRetentionConfigured() {
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    // No retention configured

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Should not delete anything
    final int deleted = retentionManager.applyRetention(DATABASE_NAME);
    assertThat(deleted).isEqualTo(0);
  }

  @Test
  void emptyBackupDirectory() {
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    retention.setMaxFiles(5);
    config.setRetention(retention);

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Should handle empty directory gracefully
    final int deleted = retentionManager.applyRetention(DATABASE_NAME);
    assertThat(deleted).isEqualTo(0);
  }

  @Test
  void nonExistentDatabase() {
    // Should handle non-registered database
    final int deleted = retentionManager.applyRetention("non-existent-db");
    assertThat(deleted).isEqualTo(0);
  }

  @Test
  void getBackupSize() throws Exception {
    // Create some backup files
    createBackupFiles(3, LocalDateTime.now());

    final long totalSize = retentionManager.getBackupSizeBytes(DATABASE_NAME);
    assertThat(totalSize).isGreaterThan(0);
  }

  @Test
  void ignoreNonBackupFiles() throws Exception {
    // Create backup files
    createBackupFiles(5, LocalDateTime.now());

    // Create non-backup files
    new File(dbBackupDir, "readme.txt").createNewFile();
    new File(dbBackupDir, "config.json").createNewFile();

    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    retention.setMaxFiles(3);
    config.setRetention(retention);

    retentionManager.registerDatabase(DATABASE_NAME, config);

    // Apply retention - should only count/delete backup files
    final int deleted = retentionManager.applyRetention(DATABASE_NAME);
    assertThat(deleted).isEqualTo(2);

    // Non-backup files should still exist
    assertThat(new File(dbBackupDir, "readme.txt").exists()).isTrue();
    assertThat(new File(dbBackupDir, "config.json").exists()).isTrue();
  }

  /**
   * Creates backup files with timestamps starting from the given date.
   */
  /**
   * The directory an upgraded server inherits: archives named by every release before #6753, at second precision,
   * next to the millisecond-precision ones it writes from now on. Retention decides what is still under management
   * by parsing these names, so a parser that read only one of the two conventions would quietly stop rotating the
   * other half - and nobody finds out until the disk is full.
   */
  @Test
  void retentionRotatesAcrossBothNamingConventions() throws Exception {
    final LocalDateTime oldest = LocalDateTime.now().minusDays(10);
    final List<File> files = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      final LocalDateTime timestamp = oldest.plusHours(i);
      // ALTERNATING, SO NEITHER CONVENTION IS ENTIRELY IN THE KEPT HALF OR ENTIRELY IN THE DELETED ONE
      files.add(i % 2 == 0 ?
          createBackupFile(timestamp) :
          writeBackupFile(DATABASE_NAME + "-backup-" + timestamp.format(BACKUP_FORMAT_MILLIS) + ".zip"));
    }

    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    retention.setMaxFiles(5);
    config.setRetention(retention);
    retentionManager.registerDatabase(DATABASE_NAME, config);

    assertThat(retentionManager.getBackupCount(DATABASE_NAME)).isEqualTo(10);

    // A NAME RETENTION CANNOT PARSE IS NOT MERELY UNSORTED, IT IS INVISIBLE: WERE THE FIVE MILLISECOND ONES
    // UNREADABLE, THE FIVE THAT REMAIN WOULD ALREADY BE WITHIN maxFiles AND THIS WOULD DELETE NOTHING
    assertThat(retentionManager.applyRetention(DATABASE_NAME)).isEqualTo(5);

    // AND THE SURVIVORS ARE THE FIVE MOST RECENT BY TIMESTAMP, ACROSS BOTH CONVENTIONS
    for (int i = 0; i < 5; i++)
      assertThat(files.get(i)).doesNotExist();
    for (int i = 5; i < 10; i++)
      assertThat(files.get(i)).exists();
  }

  /**
   * Issue #8298: the weekly bucket was keyed by the calendar year plus the ISO week number, so 2024-12-30 (ISO week 1
   * of 2025) collided with 2024-01-01 (ISO week 1 of 2024) and the tier kept the year-old archive in its place.
   */
  @Test
  void weeklyBucketsAreIsoWeeksAcrossTheYearBoundary() {
    assertThat(BackupRetentionManager.bucketStart(LocalDateTime.of(2024, 12, 30, 2, 0), ChronoUnit.WEEKS))
        .isNotEqualTo(BackupRetentionManager.bucketStart(LocalDateTime.of(2024, 1, 1, 2, 0), ChronoUnit.WEEKS))
        .isEqualTo(BackupRetentionManager.bucketStart(LocalDateTime.of(2025, 1, 1, 2, 0), ChronoUnit.WEEKS))
        .isEqualTo(LocalDateTime.of(2024, 12, 30, 0, 0));
    assertThat(BackupRetentionManager.bucketStart(LocalDateTime.of(2023, 1, 1, 2, 0), ChronoUnit.WEEKS))
        .isNotEqualTo(BackupRetentionManager.bucketStart(LocalDateTime.of(2023, 12, 26, 2, 0), ChronoUnit.WEEKS))
        .isEqualTo(LocalDateTime.of(2022, 12, 26, 0, 0));
  }

  @Test
  void weeklyTierKeepsTheRecentArchiveOfACollidingWeek() throws Exception {
    final File jan2024 = createBackupFile(LocalDateTime.of(2024, 1, 1, 2, 0));
    final File dec2024 = createBackupFile(LocalDateTime.of(2024, 12, 30, 2, 0));
    final File feb2025 = createBackupFile(LocalDateTime.of(2025, 2, 10, 2, 0));

    registerTiered(0, 0, 2, 0, 0);
    assertThat(retentionManager.applyRetention(DATABASE_NAME)).isEqualTo(1);

    assertThat(jan2024).doesNotExist();
    assertThat(dec2024).exists();
    assertThat(feb2025).exists();
  }

  @Test
  void weeklyTierKeepsTheMostRecentWeeksAcrossTheYearEnd() throws Exception {
    final File w2024_01 = createBackupFile(LocalDateTime.of(2024, 1, 1, 2, 0));
    final File w2024_52 = createBackupFile(LocalDateTime.of(2024, 12, 27, 2, 0));
    final File w2025_01 = createBackupFile(LocalDateTime.of(2024, 12, 30, 2, 0));
    final File w2025_02 = createBackupFile(LocalDateTime.of(2025, 1, 6, 2, 0));
    final File w2025_03 = createBackupFile(LocalDateTime.of(2025, 1, 13, 2, 0));
    final File w2025_04 = createBackupFile(LocalDateTime.of(2025, 1, 20, 2, 0));

    registerTiered(0, 0, 4, 0, 0);
    assertThat(retentionManager.applyRetention(DATABASE_NAME)).isEqualTo(2);

    assertThat(w2024_01).doesNotExist();
    assertThat(w2024_52).doesNotExist();
    assertThat(w2025_01).exists();
    assertThat(w2025_02).exists();
    assertThat(w2025_03).exists();
    assertThat(w2025_04).exists();
  }

  @Test
  void monthlyAndYearlyBucketsStartOnTheirFirstDay() {
    final LocalDateTime t = LocalDateTime.of(2024, 12, 30, 14, 35, 12);
    assertThat(BackupRetentionManager.bucketStart(t, ChronoUnit.MONTHS)).isEqualTo(LocalDateTime.of(2024, 12, 1, 0, 0));
    assertThat(BackupRetentionManager.bucketStart(t, ChronoUnit.YEARS)).isEqualTo(LocalDateTime.of(2024, 1, 1, 0, 0));
    assertThat(BackupRetentionManager.bucketStart(t, ChronoUnit.DAYS)).isEqualTo(LocalDateTime.of(2024, 12, 30, 0, 0));
    assertThat(BackupRetentionManager.bucketStart(t, ChronoUnit.HOURS)).isEqualTo(LocalDateTime.of(2024, 12, 30, 14, 0));
  }

  /**
   * Issue #9336: an archive is named from the local wall clock, so the hour a DST fall-back repeats gives two archives one
   * real hour apart the same local hour. They must stay two hourly buckets, not collapse into one that keeps only the older.
   */
  @Test
  void hourlyTierKeepsBothArchivesOfTheHourDstFallBackRepeats() throws Exception {
    final TimeZone previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Europe/Lisbon"));
    try {
      final ZoneId lisbon = ZoneId.of("Europe/Lisbon");
      final Instant first = Instant.parse("2026-10-24T21:00:00Z");
      final List<File> files = new ArrayList<>();
      for (int i = 0; i < 8; i++) {
        final Instant real = first.plus(i, ChronoUnit.HOURS);
        final File file = writeBackupFile(
            DATABASE_NAME + "-backup-" + LocalDateTime.ofInstant(real, lisbon).plusNanos(i * 1_000_000L).format(BACKUP_FORMAT_MILLIS) + ".zip");
        assertThat(file.setLastModified(real.toEpochMilli())).isTrue();
        files.add(file);
      }

      registerTiered(24, 0, 0, 0, 0);
      assertThat(retentionManager.applyRetention(DATABASE_NAME)).isZero();

      for (final File file : files)
        assertThat(file).exists();
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  /** The fall-back of Australia/Lord_Howe repeats only 30 minutes, so the truncated hour must keep the offset of the archive. */
  @Test
  void hourlyTierKeepsBothArchivesOfAHalfHourDstFallBack() throws Exception {
    final TimeZone previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Australia/Lord_Howe"));
    try {
      final ZoneId zone = ZoneId.of("Australia/Lord_Howe");
      final Instant[] instants = { Instant.parse("2026-04-04T14:40:00Z"), Instant.parse("2026-04-04T15:10:00Z"),
          Instant.parse("2026-04-04T17:00:00Z") };
      final List<File> files = new ArrayList<>();
      for (int i = 0; i < instants.length; i++) {
        final File file = writeBackupFile(DATABASE_NAME + "-backup-"
            + LocalDateTime.ofInstant(instants[i], zone).plusNanos(i * 1_000_000L).format(BACKUP_FORMAT_MILLIS) + ".zip");
        assertThat(file.setLastModified(instants[i].toEpochMilli())).isTrue();
        files.add(file);
      }

      registerTiered(24, 0, 0, 0, 0);
      assertThat(retentionManager.applyRetention(DATABASE_NAME)).isZero();

      for (final File file : files)
        assertThat(file).exists();
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  @Test
  void resolveInstantUsesTheModificationTimeInTheRepeatedHour() {
    final ZoneId lisbon = ZoneId.of("Europe/Lisbon");
    final LocalDateTime repeated = LocalDateTime.of(2026, 10, 25, 1, 0);

    assertThat(BackupRetentionManager.resolveInstant(repeated, Instant.parse("2026-10-25T00:00:05Z").toEpochMilli(), lisbon))
        .isEqualTo(Instant.parse("2026-10-25T00:00:00Z"));
    assertThat(BackupRetentionManager.resolveInstant(repeated, Instant.parse("2026-10-25T01:00:05Z").toEpochMilli(), lisbon))
        .isEqualTo(Instant.parse("2026-10-25T01:00:00Z"));
  }

  private void registerTiered(final int hourly, final int daily, final int weekly, final int monthly, final int yearly) {
    final DatabaseBackupConfig config = new DatabaseBackupConfig(DATABASE_NAME);
    final DatabaseBackupConfig.RetentionConfig retention = new DatabaseBackupConfig.RetentionConfig();
    final DatabaseBackupConfig.TieredConfig tiered = new DatabaseBackupConfig.TieredConfig();
    tiered.setHourly(hourly);
    tiered.setDaily(daily);
    tiered.setWeekly(weekly);
    tiered.setMonthly(monthly);
    tiered.setYearly(yearly);
    retention.setTiered(tiered);
    config.setRetention(retention);
    retentionManager.registerDatabase(DATABASE_NAME, config);
  }

  private List<File> createBackupFiles(final int count, final LocalDateTime startDate) throws IOException {
    final List<File> files = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final LocalDateTime timestamp = startDate.plusHours(i);
      files.add(createBackupFile(timestamp));
    }
    return files;
  }

  /**
   * Creates a single backup file with the given timestamp.
   */
  private File createBackupFile(final LocalDateTime timestamp) throws IOException {
    return writeBackupFile(DATABASE_NAME + "-backup-" + timestamp.format(BACKUP_FORMAT) + ".zip");
  }

  private File writeBackupFile(final String filename) throws IOException {
    final File file = new File(dbBackupDir, filename);
    Files.write(file.toPath(), "test backup content".getBytes());
    return file;
  }
}
