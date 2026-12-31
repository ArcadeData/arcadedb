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

import com.arcadedb.log.LogManager;

import java.io.File;
import java.io.FilenameFilter;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.zip.ZipFile;

/**
 * Manages backup retention with support for both simple max-files and tiered retention policies.
 * <p>
 * Tiered retention keeps backups at different intervals:
 * - Hourly: Keep N most recent hourly backups
 * - Daily: Keep N most recent daily backups (oldest backup per day)
 * - Weekly: Keep N most recent weekly backups (oldest backup per week)
 * - Monthly: Keep N most recent monthly backups (oldest backup per month)
 * - Yearly: Keep N most recent yearly backups (oldest backup per year)
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class BackupRetentionManager {
  private static final FilenameFilter    BACKUP_FILE_FILTER      =
      (dir, name) -> name.endsWith(".zip") && name.contains("-backup-");

  /**
   * The suffix a backup adds to the name of its archive until the archive is complete (issue #11736). The integration module
   * writes it ({@code FullBackupFormat.PARTIAL_SUFFIX}); this module does not depend on that one, hence the copy.
   */
  static final String PARTIAL_SUFFIX = ".partial";

  /**
   * The suffix a backup adds to the name of its archive to name the file with the SHA-256 of the archive (issue #15629). The
   * integration module writes it ({@code FullBackupFormat.DIGEST_SUFFIX}); this module does not depend on that one, hence the copy.
   */
  public static final String DIGEST_SUFFIX = ".sha256";

  /** The length of a SHA-256 in hex, which is what a digest file starts with. */
  public static final int DIGEST_LENGTH = 64;

  /** How long a partial archive must have gone unwritten before it is taken for what a backup cut by a crash left. */
  static final long STALE_PARTIAL_MILLIS = TimeUnit.HOURS.toMillis(1);

  /**
   * Any partial archive, whatever the name in front of the suffix. A complete archive is taken for a backup only under the
   * default {@code <db>-backup-<timestamp>.zip} name, because the retention policy reads its age from that name; a partial one
   * has no such reader. An on-demand backup may carry a name of the caller's own ({@code BACKUP DATABASE 'mybackup.zip'}), and
   * the partial it leaves when it is killed is as unreachable as any other, so asking for the default name here left it on disk
   * for good (issue #13533). Nor is the {@code .zip} extension required of that name ({@code BACKUP DATABASE 'nightly.bak'} and
   * {@code BACKUP DATABASE 'nightly'} are accepted as they are), and the backup names its partial {@code <backupFile>.partial}
   * whatever the backup file is called, so the suffix is the only thing that tells a partial archive apart (issue #15237).
   */
  private static final FilenameFilter PARTIAL_FILE_FILTER = (dir, name) -> name.endsWith(PARTIAL_SUFFIX);

  private static final FilenameFilter DIGEST_FILE_FILTER = (dir, name) -> name.endsWith(DIGEST_SUFFIX);

  private final String                            backupDirectory;
  private final Map<String, DatabaseBackupConfig> databaseConfigs;

  public BackupRetentionManager(final String backupDirectory) {
    this.backupDirectory = backupDirectory;
    // Mutated from the server thread (schedule/cancel) and read from the backup threads (applyRetention).
    this.databaseConfigs = new ConcurrentHashMap<>();
  }

  /**
   * Registers a database configuration for retention management.
   */
  public void registerDatabase(final String databaseName, final DatabaseBackupConfig config) {
    databaseConfigs.put(databaseName, config);
  }

  /**
   * Forgets the retention configuration of a database that no longer exists on this server, so the map does not grow
   * with names that will never be backed up again (issue #6752). The archives already on disk are left untouched:
   * a backup taken before the drop is exactly what an operator restores from.
   */
  public void unregisterDatabase(final String databaseName) {
    databaseConfigs.remove(databaseName);
  }

  /**
   * Returns the names of the databases whose retention configuration is currently registered.
   */
  public Set<String> getRegisteredDatabases() {
    return Set.copyOf(databaseConfigs.keySet());
  }

  /**
   * Applies the retention policy for a specific database.
   *
   * @param databaseName The database name
   * @return Number of backup files deleted
   */
  public int applyRetention(final String databaseName) {
    final DatabaseBackupConfig config = databaseConfigs.get(databaseName);
    if (config == null) {
      LogManager.instance().log(this, Level.WARNING,
          "No retention config registered for database '%s'", databaseName);
      return 0;
    }

    return applyRetention(databaseName, config);
  }

  /**
   * Applies {@code config}'s retention policy to a database's backup directory WITHOUT requiring that database to be
   * registered here.
   * <p>
   * Registration follows the auto-backup SCHEDULE, and an on-demand {@code trigger backup} does not need one: it can
   * name any database on the server, including one absent from the auto-backup configuration entirely. Such a
   * database's archives were never pruned - the scheduler prunes what it knows about, and it does not know about
   * that database - so triggering backups for it grew the directory forever, which is the disk-growth problem #7392
   * set out to fix surviving in a narrower form (issue #7472).
   * <p>
   * The caller supplies the EFFECTIVE config ({@code BackupConfigLoader.getEffectiveConfig}), which falls back to
   * the server-level defaults, so an unconfigured database is pruned by the same policy a configured one with no
   * overrides would be - rather than by no policy at all.
   *
   * @param databaseName the database whose backup sub-directory is pruned
   * @param config       the effective backup configuration for it
   *
   * @return number of backup files deleted
   */
  public int applyRetention(final String databaseName, final DatabaseBackupConfig config) {
    final File dbBackupDir = Paths.get(backupDirectory, databaseName).toFile();
    if (dbBackupDir.isDirectory())
      sweepLeftovers(dbBackupDir, databaseName);

    final DatabaseBackupConfig.RetentionConfig retention = config.getRetention();
    if (retention == null) {
      LogManager.instance().log(this, Level.FINE,
          "No retention policy configured for database '%s'", databaseName);
      return 0;
    }

    if (!dbBackupDir.isDirectory())
      return 0;

    // Get all backup files sorted by timestamp (oldest first)
    final List<BackupFileInfo> backupFiles = getBackupFiles(dbBackupDir);
    if (backupFiles.isEmpty())
      return 0;

    final Set<File> filesToKeep;
    if (retention.hasTieredRetention())
      filesToKeep = applyTieredRetention(backupFiles, retention.getTiered());
    else
      filesToKeep = applyMaxFilesRetention(backupFiles, retention.getMaxFiles());

    // Always keep the most recent backup so a just-completed backup is never deleted. Retention
    // runs immediately after each backup; with tiered buckets keeping the oldest member, the newest
    // restore point would otherwise be discarded seconds after creation.
    filesToKeep.add(backupFiles.get(backupFiles.size() - 1).file);

    // Delete files not in the keep set
    int deletedCount = 0;
    int failedCount = 0;
    for (final BackupFileInfo info : backupFiles) {
      if (!filesToKeep.contains(info.file)) {
        try {
          Files.delete(info.file.toPath());
          deleteDigestOf(info.file.toPath());
          deletedCount++;
          LogManager.instance().log(this, Level.INFO,
              "Deleted old backup: %s", info.file.getName());
        } catch (final IOException e) {
          failedCount++;
          LogManager.instance().log(this, Level.WARNING,
              "Failed to delete old backup '%s': %s", info.file.getName(), e.getMessage());
        }
      }
    }

    if (failedCount > 0) {
      LogManager.instance().log(this, Level.WARNING,
          "Retention for database '%s' completed with %d deletion failures", databaseName, failedCount);
    }

    LogManager.instance().log(this, Level.INFO,
        "Retention applied for database '%s': kept %d, deleted %d backups",
        databaseName, filesToKeep.size(), deletedCount);

    return deletedCount;
  }

  /**
   * Deletes the partial archives that backups cut by a crash left behind (issue #11736). Nothing else removes them: no reader
   * of the directory takes them for backups, so neither does the policy above. A backup that is still running keeps writing
   * its partial archive, so one left unwritten for {@link #STALE_PARTIAL_MILLIS} belongs to no running backup. The age, not a
   * lock, is what spares the archive another server is writing into a shared directory.
   * <p>
   * Static, and independent of any retention policy or registration, on purpose (issue #12530): the on-demand backups ({@code
   * trigger backup}, SQL {@code BACKUP DATABASE}) write partial archives whether or not auto-backup is enabled, and with it off
   * (the default) no retention runs, so this is the only thing that can remove what a crashed one left. The caller must hold the
   * database's BACKUP slot, which is what keeps it from running next to a backup of that database on this server.
   * <p>
   * Every file named {@code *.partial} in the directory is a candidate, not only one under the default archive name (issue
   * #13533) and not only one whose name ends {@code .zip} (issue #15237): the directory is the one this server keeps the backups
   * of that database in, and a backup given a name of its own writes its partial there too, named after whatever that name is.
   * <p>
   * A candidate that reads as a complete zip archive is kept (issue #15387). The suffix alone cannot tell a partial archive apart
   * from a complete one the caller NAMED that way: 26.12.1 accepted {@code BACKUP DATABASE 'weekly.partial'}, so such archives can
   * be on disk, and deleting one loses a backup no retention policy asked to remove. A backup cut by a crash never wrote the
   * central directory, which the zip format puts at the end of the archive, so it does not read as one. The only crash that leaves
   * a complete archive under the suffix is one between its last byte and its rename, and that archive is a complete backup too:
   * keeping it loses nothing. Either way it is logged, for the operator to rename. An encrypted archive cannot be read either
   * way and is still taken for a partial one: no caller name ends in the suffix since #15387, so only an archive written before
   * can be one of those.
   *
   * @param dbBackupDir the backup directory of ONE database; a missing one is nothing to sweep
   *
   * @return the number of partial archives deleted
   */
  public static int deleteStalePartialArchives(final File dbBackupDir) {
    final File[] partials = dbBackupDir.listFiles(PARTIAL_FILE_FILTER);
    if (partials == null)
      return 0;

    int deleted = 0;
    final long staleBefore = System.currentTimeMillis() - STALE_PARTIAL_MILLIS;
    for (final File partial : partials) {
      if (partial.lastModified() >= staleBefore || !partial.isFile())
        continue;
      if (isCompleteZipArchive(partial)) {
        LogManager.instance().log(BackupRetentionManager.class, Level.WARNING,
            "Kept '%s': its name ends in '%s', which marks the archive of a backup that did not complete, but it is a complete "
                + "archive. Rename it so that it no longer ends in '%s'", partial.getName(), PARTIAL_SUFFIX, PARTIAL_SUFFIX);
        continue;
      }
      try {
        if (Files.deleteIfExists(partial.toPath())) {
          ++deleted;
          LogManager.instance().log(BackupRetentionManager.class, Level.INFO, "Deleted '%s', left by a backup that did not complete",
              partial.getName());
        }
      } catch (final IOException e) {
        LogManager.instance().log(BackupRetentionManager.class, Level.WARNING,
            "Failed to delete '%s', left by a backup that did not complete: %s", partial.getName(), e.getMessage());
      }
    }
    return deleted;
  }

  /**
   * The path of the digest file of {@code archive}, whether or not it exists (issue #15629).
   */
  public static Path digestFileOf(final Path archive) {
    return archive.resolveSibling(archive.getFileName() + DIGEST_SUFFIX);
  }

  /**
   * Removes the digest file of an archive that was just deleted (issue #15629). The archive is gone, which is what the caller asked
   * for, so a refusal is logged and not thrown: {@link #deleteStaleOrphanDigests} tries again after a later backup. A file that is not a
   * digest is kept, see {@link #isOtherContent}.
   */
  public static void deleteDigestOf(final Path archive) {
    final Path digestFile = digestFileOf(archive);
    try {
      if (isOtherContent(digestFile)) {
        LogManager.instance().log(BackupRetentionManager.class, Level.WARNING,
            "Kept '%s': it is not a digest, it could be a backup of an older version. Rename it so that it no longer ends in '%s'", digestFile,
            DIGEST_SUFFIX);
        return;
      }
      Files.deleteIfExists(digestFile);
    } catch (final IOException e) {
      LogManager.instance().log(BackupRetentionManager.class, Level.WARNING, "Failed to delete '%s', the digest of a deleted backup: %s",
          digestFile, e.getMessage());
    }
  }

  /**
   * Whether the file at {@code digestFile} is not a digest. Older versions accepted a backup with a name that ends in
   * {@link #DIGEST_SUFFIX}, so the file can be an archive, which must not be deleted. A digest cut by a crash is still hex as far as it
   * goes, while an archive starts with "PK" or, encrypted, with random bytes. The integration module has the same rule
   * ({@code FullBackupFormat.isOtherContent}); this module does not depend on that one, hence the copy.
   */
  private static boolean isOtherContent(final Path digestFile) throws IOException {
    if (!Files.isRegularFile(digestFile))
      return false;
    try (final InputStream in = Files.newInputStream(digestFile)) {
      for (final byte b : in.readNBytes(DIGEST_LENGTH))
        if (!HexFormat.isHexDigit(b))
          return true;
      return false;
    } catch (final NoSuchFileException e) {
      return false;
    }
  }

  /**
   * Deletes the digest files whose archive is gone: deleted by hand, or with a digest that could not be removed (issue #15629). Left
   * there, one would be taken for the digest of an archive copied in later under the same name. A backup writes the digest right
   * before its archive gets its name, so a recent one may belong to a running backup and is kept, as
   * {@link #deleteStalePartialArchives} keeps a recent partial archive.
   * <p>
   * Only the digest of an archive with a generated name is swept, the name retention reads the age of an archive from. The format is
   * the one of {@code sha256sum}, so beside an archive the caller named the file may be the operator's own, and is kept.
   *
   * @param dbBackupDir the backup directory of ONE database; a missing one is nothing to sweep
   */
  public static void deleteStaleOrphanDigests(final File dbBackupDir) {
    final File[] digestFiles = dbBackupDir.listFiles(DIGEST_FILE_FILTER);
    if (digestFiles == null)
      return;

    final long staleBefore = System.currentTimeMillis() - STALE_PARTIAL_MILLIS;
    for (final File digestFile : digestFiles) {
      final String name = digestFile.getName();
      final String archiveName = name.substring(0, name.length() - DIGEST_SUFFIX.length());
      final Path archive = new File(dbBackupDir, archiveName).toPath();
      // notExists, NOT !exists: AN ARCHIVE THAT CANNOT BE REACHED RIGHT NOW IS NOT GONE
      if (digestFile.lastModified() < staleBefore && BackupCoordinator.parseArchiveTimestamp(archiveName) != null
          && digestFile.isFile() && Files.notExists(archive))
        deleteDigestOf(archive);
    }
  }

  /**
   * Runs {@link #deleteStalePartialArchives} and {@link #deleteStaleOrphanDigests}. Neither may fail the backup they run after, nor
   * keep the other from running, so a failure is logged.
   */
  public static void sweepLeftovers(final File dbBackupDir, final String databaseName) {
    try {
      deleteStalePartialArchives(dbBackupDir);
    } catch (final RuntimeException e) {
      LogManager.instance().log(BackupRetentionManager.class, Level.WARNING,
          "Cannot sweep the partial archives left by a backup that did not complete for database '%s': %s", databaseName,
          e.getMessage());
    }
    try {
      deleteStaleOrphanDigests(dbBackupDir);
    } catch (final RuntimeException e) {
      LogManager.instance().log(BackupRetentionManager.class, Level.WARNING,
          "Cannot sweep the digest files whose backup archive is gone for database '%s': %s", databaseName, e.getMessage());
    }
  }

  /**
   * Whether {@code file} is a zip archive whose central directory is readable. A writer cut before the end never wrote it, so a
   * partial archive left by a crash is never one (issue #15387). Opening the archive reads its end only, not its entries.
   */
  static boolean isCompleteZipArchive(final File file) {
    try (final ZipFile ignored = new ZipFile(file)) {
      return true;
    } catch (final IOException e) {
      return false;
    }
  }

  // Maximum number of backup files to process to prevent unbounded memory usage
  private static final int MAX_BACKUP_FILES_TO_PROCESS = 10000;

  /**
   * Gets all backup files for a database directory, sorted by timestamp.
   * Limited to MAX_BACKUP_FILES_TO_PROCESS to prevent unbounded memory usage.
   */
  private List<BackupFileInfo> getBackupFiles(final File dbBackupDir) {
    final ZoneId zone = ZoneId.systemDefault();
    final File[] files = dbBackupDir.listFiles(BACKUP_FILE_FILTER);
    if (files == null || files.length == 0)
      return Collections.emptyList();

    if (files.length > MAX_BACKUP_FILES_TO_PROCESS) {
      LogManager.instance().log(this, Level.WARNING,
          "Database backup directory contains %d files, processing only the most recent %d",
          files.length, MAX_BACKUP_FILES_TO_PROCESS);
    }

    final List<BackupFileInfo> backupFiles = new ArrayList<>();
    for (final File file : files) {
      final LocalDateTime timestamp = parseBackupTimestamp(file.getName());
      if (timestamp != null)
        backupFiles.add(new BackupFileInfo(file, timestamp, resolveInstant(timestamp, file.lastModified(), zone)));
    }

    // Sort by the real instant (oldest first), NOT by the local name: the name repeats an hour when DST falls back
    backupFiles.sort(Comparator.comparing(info -> info.instant));

    // Limit to most recent files if too many
    if (backupFiles.size() > MAX_BACKUP_FILES_TO_PROCESS) {
      final int startIndex = backupFiles.size() - MAX_BACKUP_FILES_TO_PROCESS;
      return new ArrayList<>(backupFiles.subList(startIndex, backupFiles.size()));
    }

    return backupFiles;
  }

  /**
   * Parses the timestamp from a backup filename.
   */
  private LocalDateTime parseBackupTimestamp(final String filename) {
    // The convention lives on BackupCoordinator, which is also what writes these names: a parser that drifted from
    // the writer would drop every archive it could not read out of the retention set, which is to say never rotate
    // them out again (issue #6753).
    final LocalDateTime timestamp = BackupCoordinator.parseArchiveTimestamp(filename);
    if (timestamp == null)
      LogManager.instance().log(this, Level.WARNING,
          "Could not parse timestamp from backup filename: %s", filename);
    return timestamp;
  }

  /**
   * Applies simple max-files retention: keep the N most recent backups.
   */
  private Set<File> applyMaxFilesRetention(final List<BackupFileInfo> backupFiles, final int maxFiles) {
    final Set<File> filesToKeep = new HashSet<>();

    // Keep the most recent N files
    final int startIndex = Math.max(0, backupFiles.size() - maxFiles);
    for (int i = startIndex; i < backupFiles.size(); i++)
      filesToKeep.add(backupFiles.get(i).file);

    return filesToKeep;
  }

  /**
   * Applies tiered retention policy.
   * <p>
   * For each tier, we group backups by the appropriate time bucket and keep
   * the specified number of backups, preferring the oldest backup in each bucket.
   */
  private Set<File> applyTieredRetention(final List<BackupFileInfo> backupFiles,
                                         final DatabaseBackupConfig.TieredConfig tiered) {
    final Set<File> filesToKeep = new HashSet<>();

    // Apply each tier
    filesToKeep.addAll(selectTierBackups(backupFiles, ChronoUnit.HOURS, tiered.getHourly()));
    filesToKeep.addAll(selectTierBackups(backupFiles, ChronoUnit.DAYS, tiered.getDaily()));
    filesToKeep.addAll(selectTierBackups(backupFiles, ChronoUnit.WEEKS, tiered.getWeekly()));
    filesToKeep.addAll(selectTierBackups(backupFiles, ChronoUnit.MONTHS, tiered.getMonthly()));
    filesToKeep.addAll(selectTierBackups(backupFiles, ChronoUnit.YEARS, tiered.getYearly()));

    return filesToKeep;
  }

  /**
   * Selects the backups of one tier: the oldest backup of each of the N most recent buckets of {@code unit}.
   */
  private Set<File> selectTierBackups(final List<BackupFileInfo> backupFiles, final ChronoUnit unit, final int count) {
    final Set<File> selected = new HashSet<>();
    if (count <= 0)
      return selected;

    // Group backups by the start of their bucket. backupFiles is sorted oldest first, so each bucket's first entry is
    // its oldest backup.
    final ZoneId zone = ZoneId.systemDefault();
    final Map<Instant, List<BackupFileInfo>> buckets = new HashMap<>();
    for (final BackupFileInfo info : backupFiles)
      buckets.computeIfAbsent(bucketInstant(info, unit, zone), k -> new ArrayList<>()).add(info);

    // Keep the oldest backup from the most recent N buckets
    final List<Instant> sortedBuckets = new ArrayList<>(buckets.keySet());
    sortedBuckets.sort(Comparator.reverseOrder());

    for (int i = 0; i < Math.min(count, sortedBuckets.size()); i++) {
      final List<BackupFileInfo> bucketFiles = buckets.get(sortedBuckets.get(i));
      if (!bucketFiles.isEmpty())
        selected.add(bucketFiles.get(0).file); // Oldest in bucket
    }

    return selected;
  }

  /**
   * The real instant a local archive timestamp stands for. The name carries no offset, so during the hour a DST fall-back
   * repeats, two archives one real hour apart carry the same local time: the file's modification time (set when the
   * archive was written) picks the offset that was in force then. Outside that overlap the local time is unambiguous and
   * the preference is ignored. An archive whose modification time was reset (restored or copied) may resolve to the wrong
   * offset, but only inside that one overlap hour.
   */
  static Instant resolveInstant(final LocalDateTime timestamp, final long lastModifiedMillis, final ZoneId zone) {
    final ZoneOffset preferred = zone.getRules().getOffset(Instant.ofEpochMilli(lastModifiedMillis));
    return ZonedDateTime.ofLocal(timestamp, zone, preferred).toInstant();
  }

  /**
   * The key of the bucket of {@code unit} an archive falls in. The hourly tier keys by the real hour (the instant the
   * local hour starts at), so the repeated hour of a DST fall-back is two buckets, not one. The coarser tiers are at date
   * granularity, where the local calendar is unambiguous, and use {@link #bucketStart}.
   */
  private static Instant bucketInstant(final BackupFileInfo info, final ChronoUnit unit, final ZoneId zone) {
    if (unit == ChronoUnit.HOURS) {
      // Truncate the LOCAL time but keep the offset that was in force: a zone whose fall-back repeats only 30 minutes
      // (Australia/Lord_Howe) would otherwise resolve both occurrences of a truncated hour to the earlier offset
      final ZoneOffset offset = zone.getRules().getOffset(info.instant);
      return LocalDateTime.ofInstant(info.instant, offset).truncatedTo(ChronoUnit.HOURS).toInstant(offset);
    }
    return bucketStart(info.timestamp, unit).atZone(zone).toInstant();
  }

  /**
   * The first instant of the bucket {@code dateTime} falls in. Keying every tier by this instant makes the key one
   * value per bucket and makes its natural order the chronological one, which the "most recent N buckets" ranking
   * relies on. A week is an ISO week, starting on Monday: keying it by calendar year plus ISO week number mixed two
   * calendars, so the last days of December (ISO week 1 of the NEXT year) collided with the first week of January
   * of the SAME year, and the tier kept a year-old archive in place of a recent one (issue #8298).
   */
  static LocalDateTime bucketStart(final LocalDateTime dateTime, final ChronoUnit unit) {
    return switch (unit) {
      case HOURS -> dateTime.truncatedTo(ChronoUnit.HOURS);
      case DAYS -> dateTime.truncatedTo(ChronoUnit.DAYS);
      case WEEKS -> dateTime.truncatedTo(ChronoUnit.DAYS).with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
      case MONTHS -> dateTime.truncatedTo(ChronoUnit.DAYS).withDayOfMonth(1);
      case YEARS -> dateTime.truncatedTo(ChronoUnit.DAYS).withDayOfYear(1);
      default -> throw new IllegalArgumentException("Unsupported retention tier unit: " + unit);
    };
  }

  /**
   * Gets the total size of all backup files for a database.
   */
  public long getBackupSizeBytes(final String databaseName) {
    final File dbBackupDir = Paths.get(backupDirectory, databaseName).toFile();
    if (!dbBackupDir.exists() || !dbBackupDir.isDirectory())
      return 0;

    final File[] files = dbBackupDir.listFiles(BACKUP_FILE_FILTER);
    if (files == null)
      return 0;

    long totalSize = 0;
    for (final File file : files)
      totalSize += file.length();
    return totalSize;
  }

  /**
   * Gets the count of backup files for a database.
   */
  public int getBackupCount(final String databaseName) {
    final File dbBackupDir = Paths.get(backupDirectory, databaseName).toFile();
    if (!dbBackupDir.exists() || !dbBackupDir.isDirectory())
      return 0;

    final File[] files = dbBackupDir.listFiles(BACKUP_FILE_FILTER);
    return files != null ? files.length : 0;
  }

  /**
   * Internal class to hold backup file info with parsed timestamp.
   */
  private static class BackupFileInfo {
    final File          file;
    final LocalDateTime timestamp;
    final Instant       instant;

    BackupFileInfo(final File file, final LocalDateTime timestamp, final Instant instant) {
      this.file = file;
      this.timestamp = timestamp;
      this.instant = instant;
    }
  }
}
