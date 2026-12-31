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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.timeseries.ListedSealedStore;
import com.arcadedb.engine.timeseries.TimeSeriesCompactionPause;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.exception.PageSnapshotException;
import com.arcadedb.index.columnar.ColumnarStore;
import com.arcadedb.index.vector.LSMVectorIndexGraphSideFiles;
import com.arcadedb.integration.backup.BackupException;
import com.arcadedb.integration.backup.BackupSettings;
import com.arcadedb.integration.backup.IoThrottler;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.integration.misc.ParallelDeflater;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.FileUtils;

import javax.crypto.Cipher;
import javax.crypto.CipherOutputStream;
import javax.crypto.SecretKey;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.KeySpec;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Level;

public class FullBackupFormat extends AbstractBackupFormat {
  /**
   * How long the backup waits to pause TimeSeries compaction before giving up. A tripwire, not a latency bound:
   * the compaction write lock is only ever held across one brief transaction, so a budget this size expiring
   * means something is wrong rather than merely slow. Expiring FAILS the backup - proceeding unpaused would risk
   * the one outcome worth failing over, an archive that restores with duplicated samples and reports success.
   */
  private static final long COMPACTION_PAUSE_TIMEOUT_MS = 60_000L;

  /**
   * Test seam, {@code null} in production: called with each listed sealed store just before the backup reads it, so a
   * test can replace the file between the t0 listing and the read (issue #8738).
   */
  static volatile Consumer<File> beforeSealedStoreReadForTesting;

  /**
   * Test seam, {@code null} in production: called once the window is open and before the first vector graph's side
   * files are opened, so a test can run a graph persist between the window's t0 and the copy (issue #9917).
   */
  static volatile Runnable beforeVectorGraphSideFilesOpenForTesting;

  /**
   * Test seams, {@code null} in production: called right before and right after {@code schema.json} is taken (the window opened, or
   * the file read on the frozen-files path), so a test can publish a drop on either side of it (issue #14339).
   */
  static volatile Runnable beforeSchemaCapturedForTesting;
  static volatile Runnable afterSchemaCapturedForTesting;

  /**
   * Whether this attempt has written a non-empty {@code schema.json} entry, set by the two methods that append
   * entries ({@link #compressEntry} and {@link #compressFile}) and checked once by {@link #writeArchive} before
   * the central directory is written. See {@link #checkArchiveCarriesTheSchema()} for why the archive is asked
   * rather than the filesystem, and {@link #writeArchive} for why it is reset per attempt.
   */
  private boolean schemaArchived;

  /**
   * The suffix of the name a backup writes its archive under until the archive is complete (issue #11736). A process that dies
   * during a backup (kill -9, an OOM kill, a container stop that times out) runs no cleanup, and an archive it left under the
   * final name was listed by {@code list backups} and selected by retention, whose tiered policy keeps the OLDEST archive of a
   * bucket: when the cut backup was the first of its hour, the partial archive became that hour's restore point and the
   * complete archives of the hour were deleted. No reader of a backup directory matches this suffix: they all look for
   * {@code *-backup-*.zip}.
   */
  public static final String PARTIAL_SUFFIX = ".partial";

  /**
   * The suffix a backup adds to the name of its archive to name the file that holds the SHA-256 of the archive, in the format of
   * {@code sha256sum}: 64 lowercase hex characters, two spaces, the name of the archive and a newline (issue #15629), so
   * {@code sha256sum -c} in the directory of the archive verifies it. An archive written by an older version has none.
   */
  public static final String DIGEST_SUFFIX = ".sha256";

  private interface BackupCallback {
    void backup(BackupArchiveWriter archive) throws Exception;
  }

  public FullBackupFormat(final DatabaseInternal database, final BackupSettings settings, final ConsoleLogger logger) {
    super(database, settings, logger);
  }

  @Override
  public void backupDatabase() throws Exception {
    settings.validateSettings();

    String fileName;
    if (settings.file.startsWith("file://"))
      fileName = settings.file.substring("file://".length());
    else
      fileName = settings.file;

    if (settings.directory != null)
      fileName = settings.directory + File.separator + fileName;

    final File backupFile = new File(fileName);
    final File partialFile = new File(backupFile.getPath() + PARTIAL_SUFFIX);

    if (backupFile.getParentFile() != null) {
      // createDirectories, not mkdirs: it is idempotent and does not report "already there" as a failure, so a
      // concurrent backup creating the same directory first is not mistaken for one that could not be created
      try {
        Files.createDirectories(backupFile.getParentFile().toPath());
      } catch (final IOException e) {
        throw new BackupException("The backup file '%s' cannot be created".formatted(backupFile), e);
      }
    }

    if (database.isTransactionActive() && database.getTransaction().hasChanges())
      throw new BackupException("Transaction in progress found");

    final int compressionLevel = resolveSetting(settings.compressionLevel, GlobalConfiguration.BACKUP_COMPRESSION_LEVEL);
    final int compressionThreads = resolveThreads();
    final int maxMBPerSecond = resolveSetting(settings.maxMBPerSecond, GlobalConfiguration.BACKUP_MAX_MB_PER_SECOND);

    // LAST THING BEFORE THE WRITE, SO THAT A BACKUP REJECTED BY ONE OF THE CHECKS ABOVE LEAVES NO EMPTY FILE BEHIND
    claimBackupFile(backupFile, partialFile);

    // ONE CLEANUP ARM FOR EVERY WAY OUT THAT IS NOT A COMPLETED ARCHIVE, Error INCLUDED (ISSUE #11060): THE TWO PER-BRANCH
    // DELETES THIS REPLACES CAUGHT Exception ONLY, SO AN OutOfMemoryError - THE REALISTIC FAILURE ON A LARGE ARCHIVE - LEFT
    // THE PARTIALLY WRITTEN FILE ON DISK. THE FILE DELETED IS THE PARTIAL ONE, NEVER THE ARCHIVE AT THE FINAL NAME: WITH -o
    // THAT IS THE PREVIOUS BACKUP, WHICH A FAILED ONE NOW LEAVES AS IT WAS
    try {
      final String digest = writeBackup(partialFile, backupFile, compressionLevel, compressionThreads, maxMBPerSecond);
      publishBackupFile(partialFile, backupFile, digest);
    } catch (final Throwable t) {
      deletePartialArchive(partialFile, t);
      throw t;
    }
  }

  /**
   * Gives the complete archive its final name (issue #11736). Its bytes are synced first, so the name never stands for an
   * archive a machine crash can still cut, and the directory after the rename, so the name itself survives one. Without
   * {@code -o} the move refuses a name that another backup took since the claim (issue #6753), and this backup fails; with
   * {@code -o} it replaces the previous archive in one rename.
   * <p>
   * A crash at any point may leave an archive with no digest, never one with the digest of another archive (issue #15629). Without
   * {@code -o} nothing holds the name yet, so the digest file is written first. With {@code -o} the name holds the previous archive
   * until the rename, so the previous digest is removed before it and the new one is written after it.
   * <p>
   * The digest is auxiliary: an archive whose digest cannot be written is published without one. Only a digest file that cannot be
   * removed before the archive takes the name fails the backup, because it could be the one of another archive. What is there but is
   * not a digest is not touched, see {@link #isOtherContent}, and the archive is published without one.
   * <p>
   * Two processes that overwrite the same archive with {@code -o} at the same time are not coordinated: the digest of the one can end
   * up beside the archive of the other. The verification of that archive then fails, it never passes for the wrong one.
   */
  private void publishBackupFile(final File partialFile, final File backupFile, final String digest) throws IOException {
    FileUtils.syncFile(partialFile);

    final Path directory = backupFile.toPath().toAbsolutePath().getParent();
    final File digestFile = new File(backupFile.getPath() + DIGEST_SUFFIX);
    final boolean withDigest = !isOtherContent(digestFile);
    if (!withDigest)
      LogManager.instance().log(this, Level.WARNING,
          "The file '%s' is not a digest, it could be a backup of an older version, and is kept: the backup file '%s' has no digest", digestFile,
          backupFile);

    if (settings.overwriteFile) {
      if (withDigest && removeDigestFile(digestFile))
        FileUtils.forceDirectory(directory);
      FileUtils.publishAtomically(partialFile.toPath(), backupFile.toPath().toAbsolutePath(), true);
      try {
        if (withDigest && writeDigestFile(digestFile, digest, backupFile))
          FileUtils.forceDirectory(directory);
      } catch (final BackupException e) {
        // THE ARCHIVE HAS ALREADY REPLACED THE PREVIOUS ONE, SO THE BACKUP DID NOT FAIL. THE PREVIOUS DIGEST IS GONE, SO WHAT IS LEFT
        // IS THIS ARCHIVE'S OWN, WHOLE OR CUT, AND NO READER TAKES A CUT ONE FOR A DIGEST
        LogManager.instance().log(this, Level.WARNING, e.getMessage(), e);
      }
    } else {
      // ASKED AGAIN BEFORE THE DIGEST FILE IS TOUCHED: AN ARCHIVE PUBLISHED SINCE THE CLAIM KEEPS ITS OWN
      if (backupFile.exists())
        throw new BackupException("The backup file '%s' already exist and '-o' setting is false".formatted(backupFile));
      if (withDigest) {
        removeDigestFile(digestFile);
        writeDigestFile(digestFile, digest, backupFile);
      }
      boolean published = false;
      try {
        Files.move(partialFile.toPath(), backupFile.toPath());
        published = true;
      } catch (final FileAlreadyExistsException e) {
        throw new BackupException("The backup file '%s' already exist and '-o' setting is false".formatted(backupFile));
      } finally {
        if (!published && withDigest)
          removeDigestOfAFailedMove(digestFile);
      }
      FileUtils.forceDirectory(directory);
    }
  }

  /** Logs a refusal instead of throwing it: it runs while the failure of the move is on its way to the caller. */
  private void removeDigestOfAFailedMove(final File digestFile) {
    try {
      removeDigestFile(digestFile);
    } catch (final BackupException e) {
      LogManager.instance().log(this, Level.WARNING, e.getMessage(), e);
    }
  }

  /**
   * Whether there is a file at {@code digestFile} that is not a digest. Before issue #15629 a backup could be given a name that ends in
   * {@link #DIGEST_SUFFIX}, so the file can be an archive, which must not be deleted. A digest cut by a crash is still hex as far as it
   * goes, while an archive starts with "PK" or, encrypted, with random bytes. A file that cannot be read is not known to be a digest.
   */
  private static boolean isOtherContent(final File digestFile) {
    if (!digestFile.isFile())
      return false;
    try (final InputStream in = Files.newInputStream(digestFile.toPath())) {
      for (final byte b : in.readNBytes(64))
        if (!HexFormat.isHexDigit(b))
          return true;
      return false;
    } catch (final NoSuchFileException e) {
      return false;
    } catch (final IOException e) {
      return true;
    }
  }

  /**
   * Writes the digest file, or leaves none and logs why.
   *
   * @return whether the digest file was written
   *
   * @throws BackupException when it could not be written, and what is at its path cannot be removed either
   */
  private boolean writeDigestFile(final File digestFile, final String digest, final File backupFile) {
    try {
      Files.writeString(digestFile.toPath(), digest + "  " + backupFile.getName() + "\n");
      FileUtils.syncFile(digestFile);
      return true;
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING, "The digest file '%s' cannot be written: the backup file '%s' has none", e,
          digestFile, backupFile);
      removeDigestFile(digestFile);
      return false;
    }
  }

  /** @return whether there was a digest file to remove */
  private static boolean removeDigestFile(final File digestFile) {
    try {
      return Files.deleteIfExists(digestFile.toPath());
    } catch (final IOException e) {
      throw new BackupException(
          "The digest file '%s' cannot be removed: delete it, or it could be taken for the digest of another backup".formatted(digestFile), e);
    }
  }

  private static MessageDigest newDigest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (final NoSuchAlgorithmException e) {
      // EVERY JAVA PLATFORM IS REQUIRED TO PROVIDE IT
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  /**
   * @param output     the file the archive is written to, which takes the name {@code backupFile} only once it is complete
   * @param backupFile the name the archive is published under, the one the log line tells the operator about
   *
   * @return the SHA-256 of the archive, in hex
   */
  private String writeBackup(final File output, final File backupFile, final int compressionLevel, final int compressionThreads,
      final int maxMBPerSecond) throws Exception {
    logger.logLine(0, "Executing full backup of database to '%s' (compression level %d, %s%s)...", backupFile,
        compressionLevel, compressionThreads > 0 ? compressionThreads + " threads" : "single threaded",
        maxMBPerSecond > 0 ? ", throttled at " + maxMBPerSecond + "MB/s" : "");

    final long beginTime = System.currentTimeMillis();
    final AtomicLong databaseOrigSize = new AtomicLong();
    String digest;

    // #6075: READ THE PAGE FILES THROUGH A POINT-IN-TIME SNAPSHOT INSTEAD OF FREEZING THEM. THE OLD PATH SUSPENDED
    // PAGE FLUSHING FOR THE WHOLE BACKUP, SO DIRTY PAGES PILED UP IN RAM UNTIL FLUSH_SUSPEND_MAX_DEFERRED_RAM AND
    // COMMITTING THREADS WERE THROTTLED - AND LSM/VECTOR INDEX COMPACTION WAS POSTPONED WITH THEM. IT IS KEPT AS A
    // FALLBACK, SELECTED BY CONFIGURATION OR AUTOMATICALLY WHEN THE SHADOW BREACHES ITS CAP
    boolean useSnapshot = database.getConfiguration().getValueAsBoolean(GlobalConfiguration.PAGE_SNAPSHOT_ENABLED);

    while (true) {
      // PageManager.suspendFlushAndExecute RUNS ITS CALLBACK THROUGH CodeUtils.executeIgnoringExceptions, WHICH LOGS AND
      // SWALLOWS. WITHOUT CARRYING THE FAILURE OUT BY HAND, A BACKUP THAT DIED HALFWAY WOULD STILL GET ITS CENTRAL
      // DIRECTORY WRITTEN AND BE REPORTED AS SUCCESSFUL - A TRUNCATED ARCHIVE THAT LOOKS VALID IS THE WORST POSSIBLE
      // FAILURE MODE FOR A BACKUP
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final boolean snapshotAttempt = useSnapshot;

      try (final TimeSeriesCompactionPause pause = pauseCompaction()) {
        digest = writeArchive(output, compressionLevel, compressionThreads, maxMBPerSecond, failure, archive -> {
          if (snapshotAttempt)
            // #6114: NO DATABASE READ LOCK OVER THE TRANSFER. The lock this path used to hold for its WHOLE duration
            // existed only to keep the two configuration files consistent with the page files, by excluding the DDL that
            // rewrites them - so a backup blocked CREATE TYPE / DROP TYPE / CREATE INDEX for as long as it ran. The window
            // now carries those files itself, captured at t0 together with the page list (see
            // PageSnapshot.getConfigurationFiles), so the lock has nothing left to protect while the archive is written.
            // The CAPTURE is the exception: opening the window and listing the TimeSeries sealed stores happen in one
            // read-locked frame, because the window cannot carry those stores and a DROP TYPE between the two would
            // archive a schema.json naming segments that are not in the archive (#7705, after #7671). See
            // backupFromSnapshot for why, and for how little time the lock is held
            databaseOrigSize.set(backupFromSnapshot(archive, pause));
          else
            // THE FALLBACK STILL TAKES IT. Here the page image is the LIVE on-disk one, held still by the flush
            // suspension rather than by a point in time, so the configuration files have to be pinned by a lock the
            // way they always were - there is no t0 to capture them at
            database.executeInReadLock(() -> {
              // FORCE FLUSHING BEFORE THE BACKUP AND AVOID FLUSHING OF DATA PAGES TO DISK
              database.getPageManager().suspendFlushAndExecute(database, () -> {
                try {
                  databaseOrigSize.set(backupFromFrozenFiles(archive));
                } catch (final Throwable e) {
                  // Throwable, NOT Exception: executeIgnoringExceptions SWALLOWS AN Error TOO, AND AN Error LEFT UNRECORDED
                  // HERE LET writeArchive TERMINATE THE TRUNCATED ARCHIVE AND REPORT IT AS A SUCCESSFUL BACKUP (ISSUE #11060)
                  failure.set(e);
                  throw e;
                }
              });
              return null;
            });
        });
        // NO SECOND CHECK OF failure HERE: writeArchive RETHROWS IT FROM INSIDE ITS OWN CALLBACK, WHICH IT HAS TO DO SO
        // THE STREAM-CLOSING THERE KNOWS THE BACKUP FAILED. A CHECK AT THIS POINT WOULD BE UNREACHABLE, AND UNREACHABLE
        // SAFETY NETS ONLY TEACH THE NEXT READER THAT THE THROW ABOVE MIGHT NOT HAPPEN
        break;
      } catch (final PageSnapshotException e) {
        if (!snapshotAttempt || e.getReason() == PageSnapshotException.Reason.CLOSING)
          // #7458: A WINDOW REFUSED BECAUSE THE DATABASE IS CLOSED, OR BECAUSE A CLOSE IS WAITING FOR THE WINDOWS
          // ALREADY OPEN, IS NOT THE TRANSIENT SHADOW PROBLEM THE RETRY BELOW EXISTS FOR - THE DATABASE IS GOING
          // AWAY, AND A FROZEN-FILES RETRY WOULD ONLY RACE ITS TEARDOWN. FAIL NOW, AND SAY WHY. THE PARTIAL ARCHIVE IS
          // DELETED BY backupDatabase, ON THE WAY OUT
          throw e;
        // ON THE WAY TO A RETRY THE PARTIAL ARCHIVE IS KEPT, NOT DELETED: DELETING IT WOULD HAND THE PATH BACK TO
        // ANYBODY ELSE RACING FOR IT (SEE claimBackupFile), AND THE RETRY OPENS THE SAME FILE WITH TRUNCATE, SO THE
        // PARTIAL CONTENT IS GONE THE MOMENT THE SECOND ATTEMPT STARTS WRITING. A RETRY THAT FAILS IN TURN LEAVES THIS
        // METHOD, AND backupDatabase DELETES THE FILE FOR EVERY THROWABLE THAT DOES, SO A PARTIAL ARCHIVE NEVER SURVIVES THE CALL
        //
        // THE WINDOW COULD NOT HOLD THE POINT IN TIME (THE SHADOW BREACHED ITS CAP, OR A PRE-IMAGE COULD NOT BE READ).
        // A STREAMED ARCHIVE CANNOT BE REPAIRED IN PLACE, SO THE WHOLE BACKUP RESTARTS ON THE PATH THAT ALWAYS
        // COMPLETES - AT THE COST OF THROTTLING WRITERS, WHICH IS STILL BETTER THAN NOT HAVING A BACKUP
        logger.logLine(0, "Point-in-time snapshot unusable (%s): retrying with page flushing suspended...", e.getMessage());
        useSnapshot = false;
      }
    }

    final long elapsedInSecs = (System.currentTimeMillis() - beginTime) / 1000;
    final long origSize = databaseOrigSize.get();
    final long databaseCompressedSize = output.length();

    logger.logLine(0, "Full backup completed in %d seconds %s -> %s (%,d%% compressed)", elapsedInSecs,
        FileUtils.getSizeAsString(origSize), FileUtils.getSizeAsString(databaseCompressedSize),
        origSize > 0 ? (origSize - databaseCompressedSize) * 100 / origSize : 0);
    return digest;
  }

  /**
   * Archives the two configuration files and the TimeSeries sealed stores, plus every PAGE file as it stood at the
   * snapshot's t0 (issue #6075).
   * <p>
   * The configuration files come FROM THE WINDOW since issue #6114, as bytes captured inside the t0 barrier, rather
   * than being read off the filesystem after it. That is what removes the database read lock from this path: the
   * lock's only remaining job was to exclude the DDL that rewrites those two files while they were read, and a
   * configuration pinned at t0 needs no exclusion - it is captured in the same file-set-locked region that lists
   * the pages (see {@code PageManager.captureConfigurationFiles}, and #7457 for the one ordering window that
   * region does not cover and the read lock did not either). Files
   * created after t0 are absent from the snapshot by construction, which is correct: they did not exist at the
   * point in time being archived. Files DROPPED after t0 are still readable, because their physical deletion is
   * deferred until the window closes.
   * <p>
   * <b>The TimeSeries sealed stores ARE listed under the read lock, together with the window (issue #7705).</b>
   * This javadoc used to say they never were and did not need to be, which was the same reasoning issue #7671
   * corrected on the HA snapshot ship. The window cannot carry them - {@code TimeSeriesSealedStore} opens
   * {@code <base>.ts.sealed} with raw {@code FileChannel} I/O and never registers it with the {@code FileManager},
   * so it is in neither {@code getFiles()} nor the deferred-deletion protection a dropped page file gets - and the
   * compaction pause excludes a compaction, not schema DDL. So a {@code DROP TYPE} of a TIMESERIES type landing
   * between t0 and a LIVE listing produced an archive whose {@code schema.json}, captured at t0, declares the type
   * while its sealed segments are absent: the #6356 / #6839 "type whose sealed store fails to load" state, in a
   * backup rather than on a follower.
   * <p>
   * The lock is held for the barrier plus one {@code File.listFiles}, and released before a byte of the archive is
   * written, so the availability issue #6114 bought is untouched: DDL still runs alongside the backup. The
   * caller's compaction pause is still held until the listed stores have been READ, which is a different
   * guarantee (#7280) - the pairing with {@code schema.json} is what the lock buys, and a compaction landing
   * whole inside the span is what the pause buys.
   */
  private long backupFromSnapshot(final BackupArchiveWriter archive, final TimeSeriesCompactionPause pause)
      throws Exception {
    long origSize = 0L;
    // ONE READ-LOCKED FRAME AROUND BOTH HALVES OF THE CAPTURE, AND NOTHING ELSE (issue #7705, after #7671). A
    // window that never reaches the try-with-resources below is never closed by it, so a listing that throws
    // closes it here and suppresses a close failure rather than replacing the exception that says what went wrong.
    final SnapshotImage image = database.executeInReadLock(() -> {
      // BEFORE THE WINDOW, NOT WITH IT (issue #9917): the side files of a vector graph can only vouch for the pages at
      // t0 if they are proved unchanged ACROSS t0, so the first observation has to precede it. Inside the frame so the
      // graphs listed are the ones the window is about to list, with no DROP INDEX in between. It adds two or three
      // file-attribute reads per vector graph to the time the lock is held, and opens nothing
      final Map<Integer, LSMVectorIndexGraphSideFiles> vectorGraphSideFiles = LSMVectorIndexGraphSideFiles.capture(database);
      // ON BOTH SIDES OF THE WINDOW (issue #14339): a save can publish a drop just before or just after it takes schema.json, and only
      // the checksum of the schema it took tells which side the publication is on, see LocalSchema.droppedFilesNotNamedBy
      final LocalSchema schema = database.getSchema().getEmbedded();
      final Map<Path, List<String>> dropsBefore = schema.getPublishedDrops();
      runHook(beforeSchemaCapturedForTesting);
      final PageSnapshot window = database.getPageManager().openSnapshot(database);
      try {
        runHook(afterSchemaCapturedForTesting);
        final Set<Path> leftOut = LocalSchema.droppedFilesNotNamedBy(schemaJsonOf(window), dropsBefore, schema.getPublishedDrops());
        return new SnapshotImage(window, listSealedStoresOrFail(leftOut), vectorGraphSideFiles, leftOut);
      } catch (final RuntimeException | Error e) {
        try {
          window.close();
        } catch (final RuntimeException | Error closeFailure) {
          e.addSuppressed(closeFailure);
        }
        throw e;
      }
    });

    try (final PageSnapshot snapshot = image.snapshot()) {
      for (final PageSnapshot.SnapshotConfigFile config : snapshot.getConfigurationFiles())
        origSize += compressEntry(archive, config.fileName(), config.lastModified(), config.newInputStream());
      origSize += compressSealedStores(archive, image.sealedFiles());
      // RELEASED HERE AND NOT AT THE END: THE SPAN THAT HAS TO EXCLUDE A COMPACTION ENDS WITH THE LAST SEALED
      // BYTE READ, BECAUSE THE PAGE IMAGE IS ALREADY FIXED AT THE WINDOW'S t0 NO MATTER WHEN ITS BYTES ARE
      // STREAMED. HOLDING IT FOR THE WHOLE BACKUP WOULD POSTPONE TIMESERIES COMPACTION FOR THE WHOLE BACKUP,
      // WHICH IS EXACTLY THE COST #6075 REMOVED FOR EVERY OTHER BACKGROUND JOB. addFile/addEntry READ THEIR
      // INPUT TO THE END BEFORE RETURNING - THE WORKER THREADS ONLY COMPRESS - SO NOTHING IS STILL READING A
      // SEALED FILE AT THIS POINT
      pause.close();

      final Runnable sideFilesHook = beforeVectorGraphSideFilesOpenForTesting;
      if (sideFilesHook != null)
        sideFilesHook.run();

      for (final PageSnapshot.SnapshotFile file : snapshot.getFiles())
        if (isArchivedPageFile(file.fileName()) && !isLeftOut(file.fileName(), image.leftOut())) {
          final InputStream input;
          if (!isArchivedEmpty(file.fileName()))
            input = snapshot.newInputStream(file.fileId());
          else {
            final long sideFilesSize = compressVectorGraphSideFiles(archive, image.vectorGraphSideFiles().get(file.fileId()));
            if (sideFilesSize >= 0) {
              // THE SIDE FILES VOUCH FOR THE PAGES AT t0, AND ARE ALREADY IN THE ARCHIVE: THE GRAPH GOES IN WITH ITS
              // PAGES, AND THE RESTORED DATABASE REUSES IT INSTEAD OF REBUILDING IT (issue #9917)
              origSize += sideFilesSize;
              input = snapshot.newInputStream(file.fileId());
            } else {
              // AN EMPTY ENTRY NEVER OPENS THE WINDOW'S STREAM, DELIBERATELY: ITS PAGES ARE NOT PART OF THE ARCHIVE, SO
              // THERE IS NOTHING OF THEM TO READ, AND THE checkValid() BELOW STILL COVERS EVERY PAGE THAT WAS READ
              input = InputStream.nullInputStream();
              logger.logLine(2, "- Vector graph '%s' archived empty: nothing vouches for its pages at the snapshot's point in "
                  + "time (a graph persist ran across it, or none has completed), so the restored database rebuilds it", file.fileName());
            }
          }
          origSize += compressEntry(archive, file.fileName(), file.lastModified(), input);
        }

      // ANY PAGE READ ABOVE COULD HAVE BEEN THE ONE THAT BREACHED THE SHADOW CAP, AND A STREAM THAT ALREADY FAILED
      // WOULD HAVE THROWN - BUT RE-CHECKING HERE ALSO CATCHES A WINDOW INVALIDATED AFTER ITS LAST BYTE WAS READ,
      // WHICH WOULD OTHERWISE PRODUCE AN ARCHIVE NOBODY EVER VERIFIED
      snapshot.checkValid();

      logger.logLine(2, "- Snapshot at txId=%d shadowed %d page(s), %s (%s spilled to disk)", snapshot.getLastTxId(),
          snapshot.getShadowedPages(), FileUtils.getSizeAsString(snapshot.getShadowSizeInBytes()),
          FileUtils.getSizeAsString(snapshot.getShadowSpilledBytes()));
    }
    return origSize;
  }

  /** The historical path: the data files are frozen by suspending page flushing and copied straight off the disk. */
  private long backupFromFrozenFiles(final BackupArchiveWriter archive) throws IOException {
    long origSize = 0L;
    origSize += compressFile(archive, ((LocalDatabase) database.getEmbedded()).getConfigurationFile());
    final LocalSchema schema = database.getSchema().getEmbedded();
    final File schemaFile = schema.getConfigurationFile();
    // Read once, and archived as read: the sealed stores left out are the ones THESE bytes do not name, as on the snapshot path (issue
    // #14339)
    final Map<Path, List<String>> dropsBefore = schema.getPublishedDrops();
    runHook(beforeSchemaCapturedForTesting);
    final byte[] schemaJson = schemaFile.exists() ? Files.readAllBytes(schemaFile.toPath()) : null;
    runHook(afterSchemaCapturedForTesting);
    final Set<Path> leftOut = LocalSchema.droppedFilesNotNamedBy(schemaJson, dropsBefore, schema.getPublishedDrops());
    if (schemaJson != null)
      origSize += compressEntry(archive, schemaFile.getName(), schemaFile.lastModified(), new ByteArrayInputStream(schemaJson));
    // schema.prev.json, the copy LocalSchema.readConfiguration() falls back to when schema.json is missing,
    // zero-length or unparseable, and the second arm of DatabaseFactory.exists(). Archived so a restored database
    // keeps the corruption fallback the database it was copied from had, instead of having none until its first
    // schema save recreates one (issue #7637). BOTH paths carry it, or the archive's file set would depend on
    // which one happened to run. Absent is legitimate and compressFile skips it: a database whose schema has never
    // been re-saved has no previous copy - which is also why it is deliberately NOT part of what
    // checkArchiveCarriesTheSchema() requires.
    origSize += compressFile(archive, new File(schemaFile.getParentFile(), LocalSchema.SCHEMA_PREV_FILE_NAME));
    // THE CALLER'S PAUSE IS NOT RELEASED EARLY ON THIS PATH, UNLIKE THE SNAPSHOT ONE: HERE THE PAGE IMAGE IS THE
    // ON-DISK ONE THE FLUSH SUSPENSION IS FREEZING, SO IT IS ONLY FIXED FOR AS LONG AS THE SUSPENSION LASTS AND
    // THE PAUSE HAS TO SPAN THE WHOLE CALLBACK - WHICH THIS PATH ALREADY THROTTLES WRITERS FOR ANYWAY
    // The fallback lists live, under the read lock the callback already holds - which is the same "one
    // observation" guarantee the window path gets from its own frame (issue #7705). There is no t0 here: the page
    // image is the on-disk one the flush suspension is freezing, so the listing is coherent with it for as long as
    // both are held, and both are.
    origSize += compressSealedStores(archive, listSealedStoresOrFail(leftOut));

    final Collection<ComponentFile> files = database.getFileManager().getFiles();

    for (final ComponentFile file : new ArrayList<>(files))
      if (file != null && isArchivedPageFile(file.getFileName()) && !isLeftOut(file.getFileName(), leftOut)) {
        // ALWAYS EMPTY HERE, NEVER WITH ITS SIDE FILES (issue #9917). The proof the snapshot path relies on needs a t0
        // to observe the side files across, and this path has none it can see: the on-disk image is the one frozen
        // when the OUTERMOST flush suspension of this database began, and a backup that joined a suspension another
        // reader already held skipped the drain and cannot tell when that was. A persist that committed after that
        // moment is certified by a manifest that is on disk while its pages are not, so a manifest found unchanged
        // across THIS backup proves nothing about them
        if (isArchivedEmpty(file.getFileName())) {
          // THE SAME SKIP compressFile APPLIES TO A FILE THAT IS NOT THERE, SO THE TWO KINDS OF ENTRY CANNOT DISAGREE
          // ABOUT WHICH REGISTERED FILES THE ARCHIVE NAMES
          final File osFile = file.getOSFile();
          if (osFile.exists())
            origSize += compressEntry(archive, osFile.getName(), osFile.lastModified(), InputStream.nullInputStream());
        } else
          origSize += compressFile(archive, file.getOSFile());
      }

    return origSize;
  }

  /**
   * Whether a page file belongs in the archive. An index-compaction temporary ({@code *.temp_<ext>}) does not (issue
   * #8848): while a compaction runs it is a fully registered component, so it is in both the page snapshot window and
   * {@code FileManager.getFiles()}, but it is half-built output the archived {@code schema.json} never references -
   * {@code removeTempSuffix()} runs before the schema switches over. Archived, a restore extracted it into the
   * database directory, where the open-time scan does not register it. Same predicate the HA snapshot ship (#8019)
   * and the checksum endpoints (#7955) use; it tests the extension, so a type named {@code temp_readings} is kept.
   * <p>
   * Nor anything under the columnar projection root (plan 3, Task 22): the projection is derived state a restored database
   * rebuilds at its first open. It is not a registered file today; the guard keeps a later change from archiving it.
   */
  public static boolean isArchivedPageFile(final String fileName) {
    return !PaginatedComponent.isTemporaryFileName(fileName) && !ColumnarStore.isProjectionEntry(fileName);
  }

  /**
   * Whether an archived page file goes in as an EMPTY entry rather than with its pages: an LSM vector index's
   * {@code .vecgraph} component (issue #9888, the backup counterpart of #9758). The graph is derived state each
   * database builds for itself from the vectors the index pages carry, and it is vouched for by plain side files - the
   * {@code .vecgraphfp} manifest, the {@code .vecordmap} ordinal map and the {@code .vecpq} product quantization - that
   * neither the page snapshot window nor {@code FileManager.getFiles()} lists. Archived with its pages, the graph was
   * restored with no manifest beside it, which the index reads as "persisted by a version older than #6106" and reuses
   * on the node count alone: an unverified reuse, of pages that may even have been captured in the middle of a chunked
   * graph persist - or wasted bytes, when the index is PRODUCT-quantized and the missing {@code .vecpq} forces a
   * rebuild anyway.
   * <p>
   * Archived EMPTY rather than skipped, which is the state of a freshly created index: the restored database keeps the
   * component registered under the same file id, and its first search builds a graph of its own - with a manifest.
   * <p>
   * <b>Unless the side files can come along (issue #9917).</b> On the snapshot path a graph whose side files are proved
   * unchanged across the window's t0 goes in WITH its pages, preceded by those side files, so the restored database
   * verifies and reuses it instead of rebuilding it - see {@link LSMVectorIndexGraphSideFiles} and
   * {@code compressVectorGraphSideFiles}. This predicate therefore names the files that are archived empty unless that
   * proof holds. The frozen-files path never attempts it and always archives them empty: see
   * {@code backupFromFrozenFiles}.
   * <p>
   * Matched by the final extension, so a bucket of a type merely named {@code vecgraph} is still archived in full.
   */
  public static boolean isArchivedEmpty(final String fileName) {
    return NodeLocalFiles.isVectorGraphComponentFileName(fileName);
  }

  /**
   * Archives the side files of one vector graph when they can vouch for the graph's pages at the window's t0 (issue
   * #9917): the {@code .vecgraphfp} manifest, the {@code .vecordmap} ordinal map and, for a PRODUCT-quantized index, the
   * {@code .vecpq} product quantization. See {@link LSMVectorIndexGraphSideFiles} for the protocol and why it proves
   * the pairing; in short, they were observed before t0 and are opened only while still the same files after it.
   * <p>
   * Every file is opened and verified BEFORE the first one is written, so the archive never carries part of a set: an
   * entry, once written, cannot be taken back out of a streamed archive.
   *
   * @param sideFiles what {@link LSMVectorIndexGraphSideFiles#capture} observed for this graph, or {@code null} when it
   *                  could not vouch for it then
   *
   * @return the uncompressed bytes archived, or {@code -1} when nothing was archived and the graph goes in empty
   */
  private long compressVectorGraphSideFiles(final BackupArchiveWriter archive, final LSMVectorIndexGraphSideFiles sideFiles)
      throws IOException {
    if (sideFiles == null)
      return -1L;

    try (final LSMVectorIndexGraphSideFiles.Opened opened = sideFiles.openIfUnchanged()) {
      if (opened == null)
        // A PERSIST STARTED SINCE THE CAPTURE, SO THE PAGES AT t0 MAY BE PART-WRITTEN OR NOT THE ONES THESE FILES
        // DESCRIBE (OR A SIDE FILE COULD NOT BE OPENED): THE #9888 FALLBACK, A GRAPH THE RESTORED DATABASE BUILDS FOR
        // ITSELF. A FAILURE WHILE WRITING THE ENTRIES BELOW IS DIFFERENT: THE ARCHIVE IS ALREADY PART-WRITTEN, SO IT
        // FAILS THE BACKUP LIKE ANY OTHER I/O ERROR
        return -1L;

      long origSize = 0L;
      for (final LSMVectorIndexGraphSideFiles.Entry entry : opened.entries())
        origSize += compressEntry(archive, entry.fileName(), entry.lastModifiedMillis(), entry.input());
      return origSize;
    }
  }

  /**
   * Archives the TimeSeries sealed stores, which neither backup path can reach through its own file
   * enumeration: {@code TimeSeriesSealedStore} opens {@code <base>.ts.sealed} with raw {@code FileChannel} I/O
   * and never registers it as a {@code ComponentFile}, so it is absent from {@code FileManager.getFiles()} and
   * from the page snapshot alike. Without this a restored backup returns the schema, the graph, the tag
   * dictionary and whatever samples had not been compacted yet, and reports success (issue #7280).
   * <p>
   * The restore side needs no counterpart: {@code FullRestoreFormat} extracts every archive entry by name into
   * the database directory, so a {@code .ts.sealed} entry lands where the reopened database looks for it.
   * <p>
   * {@code sealedFiles} is the set CAPTURED WITH the page image rather than one listed here, and a name in it that
   * cannot be read fails the backup - see the catch below for both, and {@link #backupFromSnapshot} for the frame
   * that captures them (issue #7705).
   * <p>
   * So does a name whose path, by the time it is read, names a DIFFERENT file than the one listed (issue #8738): a
   * TIMESERIES type dropped and recreated under the same name after t0 leaves the path naming the new store, which
   * reads cleanly and would be archived beside a t0 {@code schema.json} and page image it does not belong to. Each
   * store is checked against the identity it had when listed once the archive writer has read it to the end; see
   * {@link ListedSealedStore}.
   */
  private long compressSealedStores(final BackupArchiveWriter archive, final List<ListedSealedStore> sealedFiles)
      throws IOException {
    long origSize = 0L;
    for (final ListedSealedStore sealedFile : sealedFiles)
      try {
        final Consumer<File> hook = beforeSealedStoreReadForTesting;
        if (hook != null)
          hook.accept(sealedFile.file());
        // FAIL FAST on a store already replaced, before reading and compressing a whole file the archive cannot keep.
        // Not a substitute for the post-read check below: the writer opens the path itself, after this
        sealedFile.verifyUnchanged(-1L);
        // NO exists() PRE-CHECK: the open inside compressFile IS the check, so there is no window between asking
        // and reading in which the file can still go away silently.
        final long size = compressFile(archive, sealedFile.file(), false);
        // AFTER THE READ, NOT BEFORE IT: the writer opens the path itself, so only a check once it has read the bytes
        // can tell whether the path still named the listed file - a replacement before the open leaves it naming the
        // new one now, and one during the read changes the size or the times (#8738). BOTH writers read their input
        // to the end before addFile returns; the parallel one's workers only compress
        sealedFile.verifyUnchanged(size);
        origSize += size;
      } catch (final ListedSealedStore.ChangedException e) {
        throw new BackupException("TimeSeries sealed store '" + sealedFile.name()
            + "' changed after being listed for this backup, so the archive would pair it with a schema and page "
            + "image it does not belong to (" + e.getMessage() + ")", e);
      } catch (final FileNotFoundException e) {
        // THE LISTING AND THE READ ARE NOT ONE OPERATION, AND A STORE THAT WENT AWAY BETWEEN THEM NOW FAILS THE
        // BACKUP (issue #7705). Neither a compaction nor retention nor downsampling can replace the file here -
        // the pause is held, and runSealedMaintenanceReplicated takes the same shard write lock a compaction does
        // (verified on PR #7474). What is left is a store that went away ENTIRELY: a DROP TYPE that landed after
        // the listing, or a repair of a type whose engine never loaded, which takes no shard lock (#7475).
        //
        // This used to be skipped with a log line, on the argument that an operator can always move a file and
        // that it is not worth failing a backup over. That argument does not survive the listing moving inside the
        // read lock. Every name in `sealedFiles` belonged to a type the schema.json IN THIS VERY ARCHIVE declares,
        // captured in the same frame; skipping one therefore produces an archive that contradicts its own schema -
        // the #6356 / #6839 state, arriving by construction rather than by corruption - and reports success, so
        // the operator learns of it from a restore rather than from the tool. The ship reached the same conclusion
        // for the same reason in #7671.
        //
        // The cost is one failed backup in a rare race, which is visible and repeatable: a re-run opens its window
        // AFTER the drop, so the second attempt is coherent. The alternative cost is a backup nobody can trust.
        // The partial archive does not survive either - backupDatabase deletes it on the way out.
        //
        // ONLY FileNotFoundException, and that is not a gap: it is what BOTH archive writers raise for a name they
        // cannot open, because each reaches the file through `new FileInputStream` (ZipStreamArchiveWriter.addFile,
        // ParallelZipArchiveWriter.addFile) - a missing file, a directory wearing the name, and a file another
        // process holds open on Windows all arrive here. Any OTHER IOException is a real I/O failure, and it
        // already fails the backup by propagating out of this method - just without the sentence below saying
        // which store it was (code review on PR #7746).
        throw new BackupException("TimeSeries sealed store '" + sealedFile.name()
            + "' could not be read after being listed for this backup: the archive would declare its type without "
            + "its data (" + e.getMessage() + ")", e);
      }
    return origSize;
  }

  private static void runHook(final Runnable hook) {
    if (hook != null)
      hook.run();
  }

  /** The {@code schema.json} the window took, {@code null} when it took none. */
  private static byte[] schemaJsonOf(final PageSnapshot window) {
    for (final PageSnapshot.SnapshotConfigFile config : window.getConfigurationFiles())
      if (LocalSchema.SCHEMA_FILE_NAME.equals(config.fileName()))
        return config.content();
    return null;
  }

  /**
   * The sealed-store listing both backup paths use, which refuses to answer "this database has none" for a
   * directory it could NOT read (issue #7705, the same refusal #7671 gave the ship).
   * <p>
   * {@link TimeSeriesSealedStore#listSealedFiles(File)} maps an unreadable directory to an EMPTY array, which is
   * the right answer for a caller that only wants to iterate whatever is there and the wrong one here: a listing
   * that failed - a permission change, a transient I/O error - would let the backup archive a {@code schema.json}
   * declaring a TIMESERIES type with no sealed-store entry beside it, and report success. Refusing costs one
   * re-run; answering "none" costs a restore that cannot open the type.
   */
  private List<ListedSealedStore> listSealedStoresOrFail(final Set<Path> leftOut) {
    // #14339: not the sealed file of a dropped type that is still on disk and that the archived schema does not name
    final List<ListedSealedStore> sealedFiles = ListedSealedStore.listOrNull(new File(database.getDatabasePath()), leftOut);
    if (sealedFiles == null)
      throw new BackupException("Cannot list the directory of database '" + database.getName()
          + "' to archive its TimeSeries sealed stores: a backup taken on the assumption that there are none would "
          + "declare every TIMESERIES type without its data");
    return sealedFiles;
  }

  /**
   * The page window and the TimeSeries sealed-store listing as ONE observation (issue #7705).
   * <p>
   * They are one value because {@code schema.json} comes from the window's t0 barrier and a {@code .ts.sealed} set
   * listed at any later moment can disagree with it - see {@link #backupFromSnapshot} for what listing them
   * together buys and what it does not. {@code sealedFiles} is immutable and never {@code null}; it is empty for a
   * database with no TimeSeries type.
   * <p>
   * {@code vectorGraphSideFiles} is the third part of the same observation, taken just BEFORE the window rather than with
   * it (issue #9917): the vector graphs whose side files could vouch for their pages, keyed by the graph's file id.
   * <p>
   * {@code leftOut} are the files of dropped types that {@code schema.json} no longer names, see {@link #isLeftOut}.
   */
  private record SnapshotImage(PageSnapshot snapshot, List<ListedSealedStore> sealedFiles,
                               Map<Integer, LSMVectorIndexGraphSideFiles> vectorGraphSideFiles, Set<Path> leftOut) {
  }

  /**
   * Whether a page file is the one of a dropped type that the archived schema no longer names (issue #15871). A READ_ONLY open cannot
   * finish the deletion a crash interrupted, so it registers such a file as any other.
   */
  private boolean isLeftOut(final String fileName, final Set<Path> leftOut) {
    return !leftOut.isEmpty() && leftOut.contains(Path.of(database.getDatabasePath(), fileName).toAbsolutePath().normalize());
  }

  /**
   * Holds TimeSeries compaction back while the sealed stores are paired with the page image. See
   * {@link TimeSeriesCompactionPause} for why a whole compaction landing inside that span - and only a whole one
   * - would restore as duplicated samples.
   * <p>
   * Called OUTSIDE {@code executeInReadLock} and outside the flush suspension, and both matter.
   * <p>
   * Outside the read lock - which the fallback takes for its whole callback and which the window path takes for
   * the capture alone since #7705, so this argument constrains both again - because compaction's own order is
   * compaction-write-lock first and database read lock second (Phase 0/4a/4c take the write lock and then commit,
   * and {@code LocalDatabase.commit()} runs under the
   * database READ lock). Taking them the other way round here would close a cycle with any waiting DDL: the
   * database lock is a {@code ReentrantReadWriteLock}, so a queued writer stops new readers from barging, which
   * would leave the compaction unable to commit, this backup unable to take the compaction lock it is waiting
   * for, and the DDL unable to take the write lock this backup's read lock is holding. Acquiring the pause first
   * puts both this backup and compaction in the same order and there is no cycle to close.
   * <p>
   * Outside the flush suspension, because a compaction already in its Phase 4c holds the compaction write lock
   * while it commits, and a commit throttled by a suspension this thread has already taken would never release
   * it. Taken first, this waits for that compaction and only then closes the door.
   */
  private TimeSeriesCompactionPause pauseCompaction() {
    return TimeSeriesCompactionPause.acquire(database, COMPACTION_PAUSE_TIMEOUT_MS);
  }

  /**
   * Runs the check the caller of this backup handed over, which ends it by throwing. Asked between two archive entries here, and
   * by the {@link IoThrottler} for every chunk read inside one, so a backup stops at its next chunk whatever its rate cap or
   * archive writer is.
   */
  private void checkNotAborted() {
    if (settings.abortCheck != null)
      settings.abortCheck.run();
  }

  private long compressEntry(final BackupArchiveWriter archive, final String name, final long lastModified,
      final InputStream input) throws IOException {
    checkNotAborted();

    final String entryName = archiveEntryName(name);
    if (!entryName.equals(name))
      // A DIRECTORY-BEARING NAME HERE IS ALREADY A BUG UPSTREAM (issue #7586) - LOGGED RATHER THAN SILENTLY
      // ACCEPTED, SO THE ROOT CAUSE STAYS VISIBLE EVEN THOUGH THE ARCHIVE ITSELF IS STILL SAVED CORRECTLY
      logger.logLine(0, "- WARNING: archive entry name '%s' carried a directory prefix, stored as '%s' instead", name,
          entryName);

    logger.log(2, "- File '%s'...", entryName);
    final BackupArchiveWriter.EntryStats stats = archive.addEntry(entryName, lastModified, input);
    final long origSize = stats.uncompressedSize();
    final long compressedSize = stats.compressedSize();

    logger.logLine(2, " %s -> %s (%,d%% compressed)", FileUtils.getSizeAsString(origSize),
        FileUtils.getSizeAsString(compressedSize), origSize > 0 ? (origSize - compressedSize) * 100 / origSize : 0);
    recordArchivedEntry(entryName, origSize);
    return origSize;
  }

  /**
   * Every archive entry must sit at the archive root: {@code FullRestoreFormat} extracts each one under its own
   * name straight into the database directory, so any directory component would nest it where the reopened
   * database cannot find it (issue #7586). {@code compressFile}/{@code addFile} already guarantee this by deriving
   * the entry name from {@link File#getName()}; this is the same guarantee for a name handed in directly rather
   * than read off a {@link File}, so an upstream separator mismatch can never reach the archive uncaught - see
   * {@link FileUtils#lastIndexOfSeparator(String)} for why a lookup keyed on this JVM's own {@link File#separator}
   * would not be enough.
   */
  static String archiveEntryName(final String name) {
    return FileUtils.getFileNameFromPath(name);
  }

  private long compressFile(final BackupArchiveWriter archive, final File inputFile) throws IOException {
    return compressFile(archive, inputFile, true);
  }

  /**
   * The same, with the SKIP made a caller's decision rather than this method's (issue #7705).
   * <p>
   * {@code skippable} is what the page files and the configuration want: a file that is not there is simply left
   * out of the archive - {@code configuration.json} only exists once a setting has been persisted, and a component
   * file can be dropped while the enumeration runs. It is not what a TimeSeries sealed store wants, whose absence
   * the archive's own {@code schema.json} contradicts; {@link #compressSealedStores} passes {@code false} and says
   * why there.
   * <p>
   * With {@code skippable} false there is no {@code exists()} PRE-CHECK at all: the open inside
   * {@link BackupArchiveWriter#addFile} is the check, so there is no window between asking and reading in which
   * the file can go away silently, and a name that is present but unopenable fails here rather than being reported
   * as "not found".
   */
  private long compressFile(final BackupArchiveWriter archive, final File inputFile, final boolean skippable)
      throws IOException {
    checkNotAborted();

    logger.log(2, "- File '%s'...", inputFile.getName());
    if (!skippable || inputFile.exists()) {
      final BackupArchiveWriter.EntryStats stats = archive.addFile(inputFile);
      final long origSize = stats.uncompressedSize();
      final long compressedSize = stats.compressedSize();

      logger.logLine(2, " %s -> %s (%,d%% compressed)", FileUtils.getSizeAsString(origSize),
          FileUtils.getSizeAsString(compressedSize), origSize > 0 ? (origSize - compressedSize) * 100 / origSize : 0);
      recordArchivedEntry(inputFile.getName(), origSize);
      return origSize;
    }

    // STILL NOT AN ERROR HERE. A FILE THAT IS NOT THERE IS SKIPPED EXACTLY AS BEFORE - configuration.json ONLY
    // EXISTS ONCE A SETTING HAS BEEN PERSISTED, AND A COMPONENT FILE CAN BE DROPPED WHILE THE ENUMERATION RUNS.
    // WHAT CHANGED IN #7464 IS THAT THE SET OF ENTRIES IS CHECKED AFTERWARDS, ONCE, IN writeArchive
    logger.logLine(2, " not found");
    return 0;
  }

  /**
   * Notes an entry that made it into the archive, for {@link #checkArchiveCarriesTheSchema()} to read.
   * <p>
   * NON-EMPTY, NOT MERELY PRESENT. {@code LocalSchema.readConfiguration()} treats a zero-length
   * {@code schema.json} exactly as it treats a missing one - so a zero-byte entry restores to a database that
   * opens cleanly with an EMPTY schema and reports no error anywhere. That is the quieter half of the same
   * defect, and a presence check would let it through.
   * <p>
   * ONLY {@code schema.json} COUNTS, still, although the archive does now carry {@code schema.prev.json} too
   * (issue #7637). The previous copy is legitimately absent on a database whose schema has never been re-saved,
   * so requiring it would refuse backups of perfectly good databases; and a restore that had only the fallback
   * would open at the generation BEFORE the one the pages belong to. It is shipped so the restored database
   * keeps the corruption fallback its source had, not as a substitute for the primary.
   */
  private void recordArchivedEntry(final String entryName, final long origSize) {
    if (origSize > 0 && LocalSchema.SCHEMA_FILE_NAME.equals(entryName))
      schemaArchived = true;
  }

  /**
   * Refuses an archive that would not restore to a database, which is what issue #7464 reported: both paths
   * treated an absent {@code schema.json} as "nothing to archive" and completed, and the archive they produced
   * satisfied neither arm of {@code DatabaseFactory.exists()} - it looks for {@code schema.json} and then for
   * {@code schema.prev.json}, and at the time neither path archived the latter either (both do since #7637, but
   * it is optional, so it does not make this check redundant). The restored directory was therefore not
   * recognised as a database at all, from a backup that had printed "Full backup completed".
   * <p>
   * HERE AND NOT AT EACH READER, for the reason the issue gives. Failing inside
   * {@code PageManager.captureConfigurationFiles} does not work: a raw {@code IOException} there bypasses the
   * {@code PageSnapshotException} retry, and raising a {@code PageSnapshotException} instead just retries onto
   * {@code backupFromFrozenFiles}, which reads the same missing file and skips it just as quietly. Asking the
   * archive what it actually contains covers both paths with one check, and covers them at the only moment at
   * which the answer is final.
   */
  private void checkArchiveCarriesTheSchema() {
    if (!schemaArchived)
      throw new BackupException(
          ("Backup of database '%s' aborted: the archive would carry no '%s' (missing or empty in '%s'), and a "
              + "database restored without it is not recognised as a database at all").formatted(database.getName(),
              LocalSchema.SCHEMA_FILE_NAME, database.getDatabasePath()));
  }

  private int resolveSetting(final Integer explicitValue, final GlobalConfiguration fallback) {
    return explicitValue != null ? explicitValue : database.getConfiguration().getValueAsInteger(fallback);
  }

  int resolveThreads() {
    final int configured = resolveSetting(settings.compressionThreads, GlobalConfiguration.BACKUP_COMPRESSION_THREADS);
    if (configured >= 0)
      return ParallelDeflater.boundThreads(configured);
    return autoCompressionThreads(Runtime.getRuntime().availableProcessors());
  }

  /**
   * The automatic thread count, {@link ParallelDeflater#autoThreads}: half the available processors, capped at 8, never
   * below 1. A backup runs alongside the live workload it is already throttling through the flush suspension, so claiming
   * every core would buy the backup's own speed with the writers' CPU. The export sizes its pool the same way (#11539).
   * <p>
   * Package-private and taking the core count as an argument so the boundaries can be pinned by a test rather than
   * depending on whatever the machine running the suite happens to have.
   */
  static int autoCompressionThreads(final int availableProcessors) {
    return ParallelDeflater.autoThreads(availableProcessors);
  }

  /**
   * Removes the archive a failed backup leaves behind, and says so when it cannot (issue #11060): a refused delete used to be
   * silent, which left a partial archive on disk with nothing telling the operator not to restore from it. Recorded on the
   * failure in flight rather than thrown, so the root cause stays the exception the caller sees.
   */
  private void deletePartialArchive(final File backupFile, final Throwable failure) {
    try {
      Files.deleteIfExists(backupFile.toPath());
    } catch (final IOException | RuntimeException e) {
      final BackupException notDeleted = new BackupException(
          "The partial backup file '%s' left by the failed backup could not be deleted: remove it, it must not be restored from".formatted(
              backupFile), e);
      failure.addSuppressed(notDeleted);
      LogManager.instance().log(this, Level.SEVERE, notDeleted.getMessage(), e);
    }
  }

  /** @return the SHA-256 of the archive this attempt wrote, in hex */
  private String writeArchive(final File backupFile, final int compressionLevel, final int compressionThreads,
      final int maxMBPerSecond, final AtomicReference<Throwable> failure, final BackupCallback callback) throws Exception {
    // PER ATTEMPT, NOT PER BACKUP. A snapshot attempt that archived schema.json and then lost its window retries
    // on the frozen-files path (see the PageSnapshotException branch in backupDatabase), and that second attempt
    // writes a brand new archive from scratch - so what the abandoned one contained says nothing about it
    schemaArchived = false;

    return encryptFile(backupFile, out -> {
      final IoThrottler throttler = new IoThrottler(maxMBPerSecond, settings.abortCheck);
      final BackupArchiveWriter archive = compressionThreads > 0 ?
          new ParallelZipArchiveWriter(out, compressionLevel, compressionThreads, throttler) :
          new ZipStreamArchiveWriter(out, compressionLevel, throttler);

      // NOT try-WITH-RESOURCES: A BACKUP THAT FAILED INSIDE suspendFlushAndExecute REACHES HERE NORMALLY (THAT METHOD
      // SWALLOWS ITS CALLBACK'S EXCEPTION), SO 'RETURNED WITHOUT THROWING' IS NOT THE SAME AS 'SUCCEEDED'. ONLY A
      // BACKUP THAT ACTUALLY SUCCEEDED EARNS A CENTRAL DIRECTORY; ANY OTHER OUTCOME ABORTS, WHICH RELEASES THE
      // RESOURCES WITHOUT TERMINATING THE ARCHIVE AND CANNOT THROW OVER THE FAILURE ALREADY IN FLIGHT.
      //
      // THE CLOSE ALSO SITS DELIBERATELY OUTSIDE THE CALLBACK, SO THE CENTRAL DIRECTORY IS WRITTEN AFTER THE READ LOCK
      // AND THE FLUSH SUSPENSION HAVE BEEN RELEASED - THE OLD CODE CLOSED THE ZIP INSIDE THEM. IT IS BUILT ENTIRELY
      // FROM THE PER-ENTRY RECORDS COLLECTED WHILE THE FILES WERE READ AND TOUCHES NO DATABASE STATE, SO NOTHING
      // REQUIRES THE SUSPENSION, AND KEEPING IT INSIDE WOULD HOLD WRITERS THROTTLED FOR ONE MORE WRITE PER FILE
      boolean terminated = false;
      try {
        callback.backup(archive);
        // SURFACE IT HERE RATHER THAN ONLY AFTER writeArchive RETURNS, SO THE STREAM-CLOSING BELOW KNOWS THE BACKUP
        // FAILED AND CANNOT LET ITS OWN close() FAILURE TAKE THE ROOT CAUSE'S PLACE
        final Throwable failed = failure.get();
        if (failed instanceof Error error)
          throw error;
        if (failed != null)
          throw (Exception) failed;

        // AFTER THE FAILURE CHECK ABOVE, NOT BEFORE: A BACKUP THAT DIED HALFWAY IS ALSO MISSING ENTRIES, AND ITS
        // ROOT CAUSE IS THE ONE WORTH REPORTING. ONLY A RUN THAT OTHERWISE SUCCEEDED GETS TOLD ITS ARCHIVE WOULD
        // NOT RESTORE. THROWN HERE SO THE abort() BELOW RUNS: NO CENTRAL DIRECTORY IS WRITTEN, SO EVEN IF THE
        // CALLER'S delete() OF THE PARTIAL FILE FAILS, NOTHING WILL RESTORE FROM WHAT IS LEFT
        checkArchiveCarriesTheSchema();

        archive.close();
        terminated = true;
      } finally {
        if (!terminated)
          archive.abort();
      }
    });
  }

  /**
   * Takes ownership of the path the archive is written to before a single byte is written, by creating the file itself
   * rather than by asking whether it exists. The check-then-create it replaces was a TOCTOU: two backups of the same
   * database landing on the same name - the scheduler's periodic tick and an operator's "backup now", two nodes writing to a
   * shared directory - both saw a free path, both opened their own stream on it, and interleaved their output into one
   * unreadable archive that each of them reported as a success (issue #6753). Whoever loses the create now fails before it
   * can touch the winner's file, including its delete-on-failure cleanup.
   * <p>
   * The path claimed is the partial one the archive is written under (issue #11736). An archive already published under the
   * final name refuses the backup here, and one published there by another backup after this check refuses it at
   * {@link #publishBackupFile}, so the loser still never replaces the winner's archive.
   * <p>
   * With {@code -o} the caller has asked for the existing file to be replaced, so there is nothing to claim and the write
   * below truncates whatever is at the partial path, including one a cut backup left behind.
   */
  private void claimBackupFile(final File backupFile, final File partialFile) {
    if (settings.overwriteFile)
      return;

    // THE RESOLVED PATH, NOT settings.file: THE POINT OF THESE MESSAGES IS TO TELL AN OPERATOR WHICH FILE IS IN THE WAY,
    // AND THE NAME THE CALLER TYPED IS RELATIVE TO A DIRECTORY THEY DID NOT NECESSARILY CHOOSE
    if (backupFile.exists())
      throw new BackupException("The backup file '%s' already exist and '-o' setting is false".formatted(backupFile));

    try {
      Files.createFile(partialFile.toPath());
    } catch (final FileAlreadyExistsException e) {
      throw new BackupException(
          "The backup file '%s' is being written by another backup, or '%s' was left by a backup that was cut: delete it to retry".formatted(
              backupFile, partialFile));
    } catch (final IOException e) {
      throw new BackupException("The backup file '%s' cannot be created".formatted(backupFile), e);
    }
  }

  private interface StreamCallback {
    void write(OutputStream out) throws Exception;
  }

  /**
   * Opens {@code backupFile}, hands the callback the stream to write the archive to, and returns the SHA-256 of the bytes that
   * reached the file, in hex. The digest is taken below the cipher, so it covers the salt and the IV too, and while the file is
   * written: reading it again would leave the partial archive unwritten for as long as that takes, and the sweep of stale partial
   * archives of another server on a shared directory takes such a file for what a crash left (issue #15629). Every call truncates the
   * file and starts a new digest, so an attempt that was abandoned counts for nothing. The archive is only ever appended to.
   */
  private String encryptFile(final File backupFile, final StreamCallback callback) throws Exception {
    final MessageDigest digest = newDigest();
    try (final OutputStream fos = new DigestOutputStream(new FileOutputStream(backupFile), digest)) {
      final OutputStream archiveStream;
      if (settings.encryptionKey != null) {
        // Generate a random salt (e.g., 16 bytes)
        final byte[] salt = new byte[16];

        new SecureRandom().nextBytes(salt);
        // Store this salt at the beginning of the backup file, similar to the IV.

        fos.write(salt);

        final SecretKeyFactory factory = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
        // Iteration count should be high, e.g., 65536 or more
        final KeySpec spec = new PBEKeySpec(settings.encryptionKey.toCharArray(), salt, 65536, 256); // 256-bit key
        final SecretKey tmp = factory.generateSecret(spec);
        final byte[] derivedKeyBytes = tmp.getEncoded();
        final SecretKey secretKey = new SecretKeySpec(derivedKeyBytes, settings.encryptionAlgorithm);

        // Initialize cipher
        final Cipher cipher = Cipher.getInstance(settings.encryptionAlgorithm + "/CTR/NoPadding");
        final byte[] iv = new byte[16];
        new SecureRandom().nextBytes(iv);
        final IvParameterSpec ivSpec = new IvParameterSpec(iv);
        cipher.init(Cipher.ENCRYPT_MODE, secretKey, ivSpec);

        // Write IV at the beginning of the file
        fos.write(iv);

        // Wrap the output stream with CipherOutputStream
        archiveStream = new CipherOutputStream(fos, cipher);
      } else
        archiveStream = fos;

      try {
        callback.write(archiveStream);
        // ON THE ENCRYPTED PATH THIS FINALISES THE CIPHER; ON THE PLAIN ONE IT IS THE SAME STREAM THE try-WITH-RESOURCES
        // ALREADY OWNS, AND CLOSING A FileOutputStream TWICE IS A NO-OP. ON THE SUCCESS PATH A FAILURE TO CLOSE IS THE
        // BACKUP'S FAILURE - THE LAST BYTES MAY NOT HAVE REACHED THE DISK - SO IT PROPAGATES
        archiveStream.close();
      } catch (final Exception e) {
        try {
          archiveStream.close();
        } catch (final Exception closeError) {
          // THE BACKUP HAD ALREADY FAILED. THE CLOSE FAILURE IS A CONSEQUENCE, NOT THE CAUSE, SO IT IS RECORDED
          // ALONGSIDE INSTEAD OF REPLACING THE ONE THAT EXPLAINS WHAT WENT WRONG
          e.addSuppressed(closeError);
        }
        throw e;
      }
    }
    return HexFormat.of().formatHex(digest.digest());
  }
}
