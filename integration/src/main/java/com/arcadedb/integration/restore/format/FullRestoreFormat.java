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
package com.arcadedb.integration.restore.format;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseConfigurationFile;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.integration.restore.RestoreException;
import com.arcadedb.integration.restore.RestoreSettings;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.IPAddressBlocklist;
import com.arcadedb.utility.SafeHttpFetcher;
import com.arcadedb.utility.UrlRedaction;

import java.io.*;

import javax.crypto.Cipher;
import javax.crypto.CipherInputStream;
import javax.crypto.SecretKey;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;

import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.spec.KeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.logging.Level;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class FullRestoreFormat extends AbstractRestoreFormat {
  // SHARED WITH PostServerCommandHandler.isBlockedHost AND ImportSecurityValidator.isBlockedAddress: SEE
  // IPAddressBlocklist FOR WHY THIS MUST NOT BE A PER-CALLER COPY (GHSA-67m7-7w7g-mpmh).
  private static final IPAddressBlocklist RESERVED_ADDRESSES = IPAddressBlocklist.defaultReservedRanges();

  private final byte[] BUFFER = new byte[ParallelZipExtractor.BUFFER_SIZE];

  /** The salt and the IV an encrypted archive opens with are 16 bytes each, written by {@code FullBackupFormat.encryptFile}. */
  private static final int ENCRYPTION_HEADER_FIELD_SIZE = 16;

  /**
   * The file of a bucket, {@code <bucket>.<fileId>.<pageSize>.v<version>.bucket}, with the bucket name as group 1. The version
   * segment is optional as it is for {@code PaginatedComponentFile}: the files written before 21.10.2 have none. DOTALL because
   * a bucket name is not restricted to what {@code .} matches by default: a line separator in it must not make its file invisible.
   */
  private static final Pattern BUCKET_FILE_NAME = Pattern.compile("(.+)\\.\\d+\\.\\d+(?:\\.v\\d+)?\\." + LocalBucket.BUCKET_EXT,
      Pattern.DOTALL);

  /** The members of the schema that record who created them, and the property they record it in. */
  private static final String[] SECTIONS_WITH_CREATOR = { "triggers", "materializedViews", "continuousAggregates" };
  private static final String   CREATOR               = "creator";

  private interface RestoreCallback {
    ParallelZipExtractor.ExtractStats restore(ZipInputStream zipFile, ZipArchiveTail.TailCapturingInputStream archiveStream)
        throws Exception;
  }

  /**
   * Where the archive is, and how it can be read. Exactly one of the two is set: a local {@code File}, or an already
   * opened remote stream. The local stream is opened lazily, because the parallel path never wants one.
   */
  private record RestoreInputSource(File localFile, InputStream remoteStream, long fileSize) {
    InputStream openStream() throws IOException {
      return remoteStream != null ? remoteStream : new FileInputStream(localFile);
    }

    /**
     * The archive as something that can be opened for random access, or {@code null} when it cannot be - which is
     * the precondition of the parallel path. A directory or a named pipe passes {@code exists()} but is not a plain
     * file, so it keeps the sequential path and fails there the way it always did, rather than failing differently
     * inside {@code ZipFile}.
     */
    File randomAccessArchive() {
      return remoteStream == null && localFile.isFile() ? localFile : null;
    }

    /**
     * Releases the remote stream, which is opened before the target directory is checked: a restore refused there, or one
     * that failed before reading the archive to its end, used to leave the connection open.
     */
    void close() {
      if (remoteStream != null)
        try {
          remoteStream.close();
        } catch (final IOException e) {
          // NOTHING LEFT TO READ FROM IT: THE RESTORE HAS ALREADY ENDED, ONE WAY OR THE OTHER
        }
    }
  }

  public FullRestoreFormat(final DatabaseInternal database, final RestoreSettings settings, final ConsoleLogger logger) {
    super(database, settings, logger);
  }

  @Override
  public void restoreDatabase() throws Exception {
    settings.validate();

    final RestoreInputSource inputSource = openInputFile();
    try {
      restoreFrom(inputSource);
    } finally {
      inputSource.close();
    }
  }

  /**
   * Extracts into a STAGING directory, a hidden sibling of the target, and moves it into place only once the archive was
   * extracted and checked (issue #11058). Before, the archive was extracted straight into the target, so a restore that failed
   * part way left a half-written directory there that nothing removed: every later restore into that path, the retry of the
   * same command with a good archive included, was refused with "already exist", and with {@code -o} the database being
   * replaced had already been deleted before a byte was read. Now a failed restore leaves the target exactly as it found it -
   * absent, or the database {@code -o} would have replaced - and the retry is the same command.
   * <p>
   * The server's restore ({@code ServerControlPlane.performRestore}) already followed this policy around the call (issue
   * #5027); it lives here now, in the code that makes the mess, so the CLI and embedded callers get it too. The staging
   * directory is a sibling so the final move is a rename on one filesystem, and dot-prefixed so a server scanning the parent
   * never takes it for a database ({@code ArcadeDBServer.RESERVED_DATABASE_PREFIX}). The price is disk: with {@code -o} the
   * replaced database and the restored copy coexist until the swap, as they already did on the server.
   */
  private void restoreFrom(final RestoreInputSource inputSource) throws Exception {
    // BEFORE ANYTHING IS EXTRACTED OR REPLACED: AN ARCHIVE THE BACKUP DID NOT FINISH IS REFUSED UP FRONT WHEN IT CAN BE ASKED.
    // THE SEQUENTIAL WALK CHECKS THE SAME ON THE BYTES IT STREAMS, WHICH IS ALL AN http(s) ARCHIVE CAN BE ASKED (ISSUE #11041)
    final File archiveOnDisk = inputSource.randomAccessArchive();
    if (archiveOnDisk != null)
      checkArchiveOnDiskIsTerminated(archiveOnDisk);

    final File databaseDirectory = new File(settings.databaseDirectory).getAbsoluteFile();
    // AN EARLY ANSWER ONLY, SO A RESTORE THAT CANNOT LAND IS NOT EXTRACTED FIRST: THE MOVE IN moveIntoPlace IS THE CHECK
    // THAT COUNTS, BECAUSE A DIRECTORY CAN APPEAR BETWEEN THIS LINE AND THAT ONE
    if (databaseDirectory.exists() && !settings.overwriteDestination)
      throw new RestoreException(
          "The database directory '%s' already exist and '-o' setting is false".formatted(settings.databaseDirectory));

    if (settings.overwriteDestination && databaseDirectory.exists())
      checkOverwriteReplacesADatabase(databaseDirectory);

    final File parentDirectory = databaseDirectory.getParentFile();
    if (parentDirectory == null)
      // A FILESYSTEM ROOT HAS NO SIBLING TO STAGE IN, AND IS NOT A DATABASE DIRECTORY ANYWAY
      throw new RestoreException("Error on restoring database: '%s' is not a valid database directory".formatted(settings.databaseDirectory));
    // THE STAGED COPY IS OPENED UNDER THIS NAME (checkRestoredDirectoryOpens), AND A DATABASE NAME CANNOT HOLD "..": A TARGET THAT
    // IS ITSELF DOT-PREFIXED, AS THE SERVER'S RESERVED TEMPORARY DIRECTORY IS, OR THAT ENDS WITH A DOT, WOULD MAKE ONE
    final File stagingDirectory = new File(parentDirectory,
        ("." + databaseDirectory.getName() + ".restore-" + System.nanoTime()).replaceAll("\\.{2,}", "."));
    try {
      Files.createDirectories(parentDirectory.toPath());
      Files.createDirectory(stagingDirectory.toPath());
    } catch (final IOException e) {
      throw new RestoreException(
          "Error on restoring database: the database directory '%s' cannot be created".formatted(settings.databaseDirectory), e);
    }

    try {
      final long beginTime = System.currentTimeMillis();
      final ParallelZipExtractor.ExtractStats stats = extractAndCheck(inputSource, stagingDirectory);
      final long elapsedInSecs = (System.currentTimeMillis() - beginTime) / 1000;
      removeFunctionCreators(stagingDirectory);
      ExternalBucketFiles.forget(stagingDirectory);

      // THE FILES WERE SYNCED ONE BY ONE AS THEY WERE EXTRACTED; THEIR NAMES LIVE IN THE DIRECTORY, AND THE DIRECTORY ITSELF
      // IS RENAMED INTO ITS PARENT, SO BOTH ARE FORCED TOO OR A POWER LOSS CAN STILL LOSE THE RESTORE (ISSUE #8626)
      FileUtils.forceDirectory(stagingDirectory.toPath());
      moveIntoPlace(stagingDirectory, databaseDirectory);
      FileUtils.forceDirectory(parentDirectory.toPath());

      logger.logLine(0, "Full restore completed in %d seconds %s -> %s (%,d%% compression)", elapsedInSecs,
          FileUtils.getSizeAsString(inputSource.fileSize()), FileUtils.getSizeAsString(stats.uncompressedSize()),
          stats.uncompressedSize() > 0 ? (stats.uncompressedSize() - inputSource.fileSize()) * 100 / stats.uncompressedSize() : 0);
    } catch (final Throwable t) {
      // Throwable: AN OutOfMemoryError HALFWAY THROUGH A LARGE ARCHIVE LEAVES THE SAME HALF-WRITTEN DIRECTORY AS AN EXCEPTION
      FileUtils.deleteRecursively(stagingDirectory);
      throw t;
    }
  }

  /**
   * Refuses a {@code -o} restore onto something that is not a database (issue #14279). {@code -o} replaces the destination, and
   * {@code moveIntoPlace()} deletes what it replaced: whatever was at a wrong {@code -d} - a directory of unrelated files, or a
   * regular file - was renamed aside and deleted after a successful restore. An empty directory is still replaced, as there
   * is nothing in it to lose.
   * <p>
   * A database is recognised by the files {@code DatabaseFactory.exists()} looks for, {@code schema.prev.json} included (it is
   * what the schema loads from when the primary is missing), or by its {@code configuration.json}. Like the check before it,
   * this is an early answer against an operator's mistake, not a lock: it runs before anything is staged, so a refused restore
   * leaves nothing behind.
   */
  private void checkOverwriteReplacesADatabase(final File databaseDirectory) {
    if (!databaseDirectory.isDirectory())
      throw new RestoreException(
          "The path '%s' is not a directory: it will not be replaced by the restore, even with '-o'".formatted(
              settings.databaseDirectory));

    // isFile(), NOT exists(): A SUBDIRECTORY THAT HAPPENS TO CARRY ONE OF THESE NAMES DOES NOT MAKE ITS PARENT A DATABASE
    if (new File(databaseDirectory, LocalSchema.SCHEMA_FILE_NAME).isFile()
        || new File(databaseDirectory, LocalSchema.SCHEMA_PREV_FILE_NAME).isFile()
        || new File(databaseDirectory, LocalDatabase.CONFIGURATION_FILE_NAME).isFile())
      return;

    // ONLY WHETHER THERE IS A FIRST ENTRY MATTERS: NO NEED TO LIST A DIRECTORY THAT MAY HOLD MILLIONS OF FILES
    final boolean empty;
    try (final DirectoryStream<Path> entries = Files.newDirectoryStream(databaseDirectory.toPath())) {
      empty = !entries.iterator().hasNext();
    } catch (final IOException | DirectoryIteratorException e) {
      // A DIRECTORY THAT CANNOT BE READ CANNOT BE SHOWN TO BE EMPTY
      throw new RestoreException(
          "The directory '%s' cannot be read: it will not be replaced by the restore, even with '-o'".formatted(
              settings.databaseDirectory), e);
    }

    if (!empty)
      throw new RestoreException(
          "The directory '%s' is not empty and does not hold a database: it will not be replaced by the restore, even with '-o'".formatted(
              settings.databaseDirectory));
  }

  /**
   * Takes the creators of the functions out of the restored schema, and out of the previous copy of it the open can fall back to: the
   * names in an archive are of users of the server the backup was made on. Restored, the functions are as the ones defined before
   * creators were recorded.
   */
  private void removeFunctionCreators(final File databaseDirectory) throws IOException {
    final Set<String> libraries = new TreeSet<>();
    for (final String fileName : new String[] { LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME }) {
      final File file = new File(databaseDirectory, fileName);
      if (!isUsable(file))
        continue;
      final JSONObject schema;
      try {
        // AS THE OPEN PARSES IT: ONE IT CANNOT PARSE IS NOT LOADED BY IT EITHER
        schema = LocalSchema.parseSchemaJSON(FileUtils.readFileAsString(file));
      } catch (final RuntimeException e) {
        continue;
      }
      final Set<String> changed = LocalSchema.removeFunctionCreators(schema);
      if (!changed.isEmpty()) {
        FileUtils.atomicWriteSharedFile(file, schema.toString());
        libraries.addAll(changed);
      }
    }

    if (!libraries.isEmpty())
      LogManager.instance().log(this, Level.WARNING,
          "Restore of '%s': the creators recorded in the archive are not kept for the functions of %s. Replacing or deleting one needs the "
              + "permission to update the security", null, settings.inputFileURL, libraries);
  }

  /**
   * Moves the staged restore to the target. Without {@code -o} it is one rename that fails if the target appeared while the
   * archive was extracted, rather than replacing it: this restore was accepted because there was nothing there. With {@code -o}
   * the database being replaced is renamed aside first and deleted only after the restored copy took its name, and put back
   * if that rename fails, so there is no moment at which neither exists on disk. The external buckets it keeps on another path
   * ({@link ExternalBucketFiles}) go the same way: the restored copy has them all in its directory, and would not open with the old
   * ones beside it (issue #16271).
   */
  private void moveIntoPlace(final File stagingDirectory, final File databaseDirectory) throws IOException {
    if (settings.overwriteDestination && databaseDirectory.exists()) {
      final File replaced = new File(databaseDirectory.getParentFile(),
          "." + databaseDirectory.getName() + ".replaced-" + System.nanoTime());
      final List<File> externalFiles = ExternalBucketFiles.list(databaseDirectory);
      ExternalBucketFiles.checkNoneInTheWay(stagingDirectory, databaseDirectory, externalFiles);
      final List<File> replacedExternalFiles = ExternalBucketFiles.rename(externalFiles, replaced.getName());
      try {
        Files.move(databaseDirectory.toPath(), replaced.toPath());
        try {
          Files.move(stagingDirectory.toPath(), databaseDirectory.toPath());
        } catch (final IOException | RuntimeException e) {
          try {
            Files.move(replaced.toPath(), databaseDirectory.toPath());
          } catch (final IOException | RuntimeException putBack) {
            e.addSuppressed(putBack);
          }
          throw e;
        }
      } catch (final IOException | RuntimeException e) {
        try {
          ExternalBucketFiles.rename(replacedExternalFiles, databaseDirectory.getName());
        } catch (final IOException | RuntimeException putBack) {
          e.addSuppressed(putBack);
        }
        throw e;
      }
      ExternalBucketFiles.delete(replacedExternalFiles);
      FileUtils.deleteRecursively(replaced);
      if (replaced.exists())
        // THE RESTORE SUCCEEDED: WHAT IS LEFT IS ONLY DISK, HIDDEN FROM A SERVER SCAN, BUT NOTHING ELSE WILL EVER REMOVE IT
        LogManager.instance().log(this, Level.WARNING,
            "Restore of '%s' completed, but the replaced database could not be removed from '%s': delete it by hand",
            settings.databaseDirectory, replaced);
      return;
    }

    ExternalBucketFiles.checkNoneInTheWay(stagingDirectory, databaseDirectory, Collections.emptyList());

    // NO REPLACE_EXISTING AND NO ATOMIC_MOVE: WITHOUT THE FIRST THE MOVE REFUSES AN EXISTING TARGET, AND ATOMIC_MOVE WOULD LET
    // rename(2) SILENTLY REPLACE AN EMPTY ONE ON POSIX (SEE ServerControlPlane.swapRestoredDatabase, ISSUE #7441)
    try {
      Files.move(stagingDirectory.toPath(), databaseDirectory.toPath());
    } catch (final FileAlreadyExistsException e) {
      throw new RestoreException(
          "The database directory '%s' was created while the restore was running: the restored copy was discarded rather than replace it".formatted(
              settings.databaseDirectory), e);
    }
  }

  /**
   * Extracts the archive into {@code directory} and checks the result is a database.
   */
  private ParallelZipExtractor.ExtractStats extractAndCheck(final RestoreInputSource inputSource, final File directory)
      throws Exception {
    // THE PARALLEL PATH NEEDS RANDOM ACCESS TO THE ARCHIVE. NEITHER OF THE OTHER TWO INPUT SOURCES CAN GIVE IT: AN
    // http(s) ARCHIVE IS A ONE-SHOT STREAM, AND AN ENCRYPTED ONE IS A SINGLE CIPHER STREAM THAT ONLY DECRYPTS FRONT TO
    // BACK. BOTH FALL BACK TO THE SEQUENTIAL WALK RATHER THAN BEING REFUSED - A RESTORE MUST NEVER FAIL BECAUSE OF A
    // PERFORMANCE SETTING
    final int threads = resolveThreads();
    final File randomAccessArchive = settings.encryptionKey == null ? inputSource.randomAccessArchive() : null;
    final boolean parallel = threads > 0 && randomAccessArchive != null;

    logger.logLine(0, "Executing full restore of database from file '%s' to '%s' (%s)...",
        UrlRedaction.redact(settings.inputFileURL),
        settings.databaseDirectory, parallel ? threads + " threads" : "single threaded");

    final ParallelZipExtractor.ExtractStats stats = parallel ?
        new ParallelZipExtractor(threads, logger, progressCallback).extract(randomAccessArchive, directory) :
        restoreSequentially(inputSource, directory);

    if (stats.files() == 0)
      throw new RestoreException("Unable to perform restore");

    checkRestoredDirectoryIsADatabase(directory);
    removeCreators(directory);
    checkRestoredDirectoryOpens(directory);
    return stats;
  }

  /**
   * Refuses a restore whose extracted copy does not open as a database (issue #14829). The checks above read the schema file and
   * the names of the bucket files, which an archive can pass and still not open: one without its dictionary file, with a page
   * file cut short or of a version this build does not read. Moved into place, such a copy was a directory under a database's name
   * that every open refuses: the CLI reported success, the server failed at its first open, after the swap, and its next start
   * aborted on the directory. With {@code -o} the database it replaced was gone by then.
   * <p>
   * Opened where it was extracted, before anything is moved or replaced, so the caller's cleanup of the staging directory is all a
   * refusal needs. {@code READ_ONLY}, because that open writes nothing to the directory and takes no lock on it: the copy that
   * lands is the one that was extracted, but for the creators {@link #removeCreators} takes out of its schema, and the open that
   * follows the restore is still its first writable one.
   * <p>
   * The reason travels in the message and as a suppressed exception rather than as the cause: a {@code RestoreException} with no
   * cause is how the server recognises an archive that is not a usable backup, the caller's bad input rather than its own fault.
   */
  private void checkRestoredDirectoryOpens(final File databaseDirectory) {
    final Database opened;
    try {
      opened = new DatabaseFactory(databaseDirectory.getPath()).open(ComponentFile.MODE.READ_ONLY);
    } catch (final RuntimeException e) {
      // THE WHOLE CHAIN: THE OPEN WRAPS ITS FAILURE, AND THE OUTER MESSAGE ALONE ("Error on creating new database instance") NAMES
      // NOTHING AN OPERATOR CAN ACT ON
      final StringBuilder reason = new StringBuilder();
      for (Throwable t = e; t != null && reason.length() < 2_000; t = t.getCause()) {
        if (!reason.isEmpty())
          reason.append(" -> ");
        reason.append(t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName());
      }
      final RestoreException refusal = new RestoreException(
          "Restore of '%s' aborted: the content of the archive cannot be opened as a database (%s)".formatted(
              UrlRedaction.redact(settings.inputFileURL),
              reason));
      refusal.addSuppressed(e);
      throw refusal;
    }
    opened.close();
  }

  /**
   * Refuses a restore that produced a directory ArcadeDB does not recognise as a database (issue #7464).
   * <p>
   * Every build up to the one that carries #7464's backup-side fix could write an archive with no
   * {@code schema.json} in it: both backup paths treated the file as optional and completed anyway. Extracted,
   * such an archive leaves a directory full of page files that {@code DatabaseFactory.exists()} answers "no" to,
   * so the next thing the operator sees is "database not found" with nothing connecting it to the restore that
   * reported success minutes earlier. This build cannot stop those archives existing - it can stop them
   * restoring quietly.
   * <p>
   * THE SAME TWO ARMS AS {@code DatabaseFactory.exists()}, deliberately. {@code schema.prev.json} is what
   * {@code LocalSchema.readConfiguration()} loads from when the primary is missing or empty, so an archive
   * carrying only the fallback really does restore to a working database and must not be refused. The size test
   * is there for the same reason {@code readConfiguration()} applies one: a zero-length {@code schema.json}
   * passes a presence check and then loads as an EMPTY schema, which is the failure that reports nothing at all.
   * <p>
   * Checked on the extracted directory rather than on the entry names, so the sequential walk and the parallel
   * extractor of #6086 are both covered by one check at the point they both return through.
   * <p>
   * The thrown message deliberately carries no issue number: it is read by an operator holding an archive that
   * will not restore, years after #7464 stops meaning anything to anyone. The reference lives here instead.
   */
  private void checkRestoredDirectoryIsADatabase(final File databaseDirectory) {
    final File schemaFile = new File(databaseDirectory, LocalSchema.SCHEMA_FILE_NAME);
    final File previousSchemaFile = new File(databaseDirectory, LocalSchema.SCHEMA_PREV_FILE_NAME);
    final boolean primaryUsable = isUsable(schemaFile);
    final boolean previousUsable = isUsable(previousSchemaFile);
    if (primaryUsable || previousUsable) {
      // THE SAME CHOICE AS LocalSchema.readConfiguration(): THE PRIMARY, AND THE PREVIOUS COPY WHEN THE PRIMARY IS MISSING, EMPTY
      // OR DOES NOT PARSE. THE BUCKETS THAT MUST BE THERE ARE THE ONES OF THE SCHEMA THE OPEN WILL LOAD
      JSONObject schema = primaryUsable ? readSchema(schemaFile) : null;
      if (schema == null && previousUsable)
        schema = readSchema(previousSchemaFile);
      if (schema != null)
        checkEveryDeclaredBucketHasItsFile(databaseDirectory, schema);
      return;
    }

    throw new RestoreException(
        ("Restore of '%s' aborted: the archive carries no usable '%s' (nor the '%s' ArcadeDB falls back to), so "
            + "the restored directory would not be recognised as a database. It was produced by a backup that "
            + "skipped the file and reported success").formatted(UrlRedaction.redact(settings.inputFileURL),
            LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME));
  }

  /**
   * Takes the creators of the triggers, of the materialized views, of the continuous aggregates and of the default values out of the
   * restored schema, and out of the previous copy of it the open can fall back to. A creator is recorded by name, and the name in an
   * archive is of a user of the server the backup was made on. Restored, they are as the ones created before creators were recorded,
   * and creating them again records the new one.
   */
  private void removeCreators(final File databaseDirectory) throws IOException {
    final Set<String> names = new TreeSet<>();
    final Set<String> defaults = new TreeSet<>();
    for (final String fileName : new String[] { LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME }) {
      final File file = new File(databaseDirectory, fileName);
      final JSONObject schema = isUsable(file) ? readSchema(file) : null;
      if (schema == null)
        // THE OPEN DOES NOT LOAD IT EITHER
        continue;

      final Set<String> changedDefaults = LocalSchema.removeDefaultCreators(schema);
      defaults.addAll(changedDefaults);
      boolean changed = !changedDefaults.isEmpty();
      for (final String section : SECTIONS_WITH_CREATOR) {
        if (!(schema.get(section, null) instanceof JSONObject definitions))
          continue;
        for (final String name : definitions.keySet())
          if (definitions.get(name, null) instanceof JSONObject definition && definition.has(CREATOR)) {
            definition.remove(CREATOR);
            names.add(name);
            changed = true;
          }
      }
      if (changed)
        FileUtils.atomicWriteSharedFile(file, schema.toString());
    }

    if (!names.isEmpty())
      LogManager.instance().log(this, Level.WARNING,
          "Restore of '%s': the creators recorded in the archive are not kept for %s. Their triggers run as the user who fires them, and "
              + "the scheduled refreshes of their views may only read records and write their own rows, until they are created again",
          null, settings.inputFileURL, names);
    if (!defaults.isEmpty())
      LogManager.instance().log(this, Level.WARNING,
          "Restore of '%s': the creators recorded in the archive are not kept for the default values of %s. They are evaluated as the user "
              + "who creates the record, until they are set again", null, settings.inputFileURL, defaults);
  }

  /**
   * The schema document in {@code file}, or null when it cannot be read or parsed. A schema the open will refuse or repair itself
   * is not the restore's to judge, so the failure is only logged.
   */
  private JSONObject readSchema(final File file) {
    try {
      // AS THE OPEN PARSES IT
      return LocalSchema.parseSchemaJSON(FileUtils.readFileAsString(file));
    } catch (final IOException | RuntimeException e) {
      LogManager.instance()
          .log(this, Level.FINE, "Restore: the schema file '%s' does not parse, its buckets are not checked: %s", null, file, e.toString());
      return null;
    }
  }

  /**
   * Refuses a restore whose archive lacks the page file of a bucket the schema declares. A database opened on such a directory does
   * not fail: it logs "Cannot find bucket ... removing it from type configuration", drops the bucket from the type, and the next
   * schema save makes the loss permanent, after a restore that reported success. The backup archives every registered page file, so
   * a bucket without its file means the archive was cut down, assembled by hand or damaged.
   * <p>
   * A type declares the buckets of its records under {@code buckets}, and the ones holding the values of its EXTERNAL properties
   * apart, under {@code externalBuckets} (issue #15249). Both are checked and each is reported for what it costs: without an
   * external bucket the records are there and those values are not. The backup archives an external bucket flat, by its file name,
   * also when it is kept in the directory of {@code arcadedb.externalPropertyBucketPath}, so the staged directory is the only
   * place to look in.
   * <p>
   * Only the presence of the file is checked. While a property is EXTERNAL, an open of the source without that setting creates an
   * empty bucket under the name of the one it does not find, and a backup taken then carries the empty file: it is not refused here.
   */
  private void checkEveryDeclaredBucketHasItsFile(final File databaseDirectory, final JSONObject schema) {
    final List<String> missing = new ArrayList<>();
    final List<String> missingExternal = new ArrayList<>();
    try {
      final JSONObject types = schema.getJSONObject("types", null);
      if (types == null)
        return;

      // THE BUCKETS THE STAGED DIRECTORY HOLDS, PARSED ONCE: A SCHEMA CAN DECLARE THOUSANDS OF THEM
      final Set<String> present = new HashSet<>();
      final String[] names = databaseDirectory.list();
      if (names != null) {
        final Matcher matcher = BUCKET_FILE_NAME.matcher("");
        for (final String name : names)
          if (matcher.reset(name).matches())
            present.add(matcher.group(1));
      }

      for (final String typeName : types.keySet()) {
        final JSONObject type = types.getJSONObject(typeName);
        // PRIMARY BUCKET NAME -> EXTERNAL BUCKET NAME
        final JSONObject externalBuckets = type.getJSONObject("externalBuckets", null);
        if (externalBuckets != null)
          for (final String primary : externalBuckets.keySet()) {
            final String bucket = externalBuckets.getString(primary);
            if (!present.contains(bucket))
              missingExternal.add(bucket);
          }

        final JSONArray buckets = type.getJSONArray("buckets", null);
        if (buckets == null)
          continue;
        for (int i = 0; i < buckets.length(); i++) {
          final String bucket = buckets.getString(i);
          if (!present.contains(bucket))
            missing.add(bucket);
        }
      }
    } catch (final RuntimeException e) {
      // A SCHEMA OF ANOTHER SHAPE THAN THE ONE THE OPEN READS: THE OPEN REFUSES IT, AND SAYS WHY BETTER THAN THIS CHECK COULD. THE
      // BUCKETS ALREADY FOUND MISSING ARE STILL REPORTED BELOW
      LogManager.instance()
          .log(this, Level.FINE, "Restore: the schema does not read as one, the rest of its buckets is not checked: %s", null,
              e.toString());
    }

    if (missing.isEmpty() && missingExternal.isEmpty())
      return;

    final StringBuilder reason = new StringBuilder();
    if (!missing.isEmpty())
      reason.append("the archive carries no page file for the bucket(s) ").append(missing)
          .append(" that its schema declares, so the restored database would lose their records");
    if (!missingExternal.isEmpty())
      reason.append(reason.isEmpty() ? "" : "; ").append("the archive carries no page file for the external bucket(s) ")
          .append(missingExternal)
          .append(" that its schema declares, so the restored database would lose the values of the EXTERNAL properties kept there, ")
          .append("not the records themselves. An external bucket in the directory of '")
          .append(GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.getKey())
          .append("' is in the backup only when the source database was opened with that setting");
    throw new RestoreException("Restore of '%s' aborted: %s".formatted(UrlRedaction.redact(settings.inputFileURL), reason));
  }

  private static boolean isUsable(final File file) {
    return file.exists() && file.length() > 0;
  }

  /**
   * Refuses an archive on disk that does not end with the central directory a finished backup writes last, or whose end
   * records do not describe it ({@link ZipArchiveTail}, issue #11041). Reads only the tail of the file: for an encrypted
   * archive, whose cipher is CTR, the tail is decrypted from the counter of its first block without reading the front.
   */
  private void checkArchiveOnDiskIsTerminated(final File archive) throws Exception {
    try (final RandomAccessFile file = new RandomAccessFile(archive, "r")) {
      final long fileLength = file.length();
      if (settings.encryptionKey == null) {
        final int length = (int) Math.min(fileLength, ZipArchiveTail.CAPACITY);
        final byte[] tail = new byte[length];
        file.seek(fileLength - length);
        file.readFully(tail);
        ZipArchiveTail.declaredEntries(tail, length, fileLength, settings.inputFileURL, false);
        return;
      }

      if (fileLength < 2L * ENCRYPTION_HEADER_FIELD_SIZE)
        // THE WALK REFUSES IT, NAMING THE HEADER FIELD IT ENDS IN
        return;

      final byte[] salt = new byte[ENCRYPTION_HEADER_FIELD_SIZE];
      final byte[] iv = new byte[ENCRYPTION_HEADER_FIELD_SIZE];
      file.readFully(salt);
      file.readFully(iv);

      final long archiveLength = fileLength - 2L * ENCRYPTION_HEADER_FIELD_SIZE;
      final int length = (int) Math.min(archiveLength, ZipArchiveTail.CAPACITY);
      final Cipher cipher = Cipher.getInstance(settings.encryptionAlgorithm + "/CTR/NoPadding");
      final int blockSize = cipher.getBlockSize();
      final long firstBlock = (archiveLength - length) / blockSize;
      final int intoFirstBlock = (int) ((archiveLength - length) % blockSize);
      cipher.init(Cipher.DECRYPT_MODE, deriveKey(salt), new IvParameterSpec(counterOfBlock(iv, firstBlock)));

      final byte[] encrypted = new byte[intoFirstBlock + length];
      file.seek(2L * ENCRYPTION_HEADER_FIELD_SIZE + firstBlock * blockSize);
      file.readFully(encrypted);
      final byte[] tail = Arrays.copyOfRange(cipher.doFinal(encrypted), intoFirstBlock, intoFirstBlock + length);
      ZipArchiveTail.declaredEntries(tail, length, archiveLength, settings.inputFileURL, true);
    }
  }

  /**
   * The CTR counter block {@code block} of a stream that starts at {@code iv}: the IV plus the block index, as one big-endian
   * number the width of the IV, which is how the JDK's CTR mode advances it.
   */
  static byte[] counterOfBlock(final byte[] iv, final long block) {
    final byte[] counter = iv.clone();
    long add = block;
    int carry = 0;
    for (int i = counter.length - 1; i >= 0 && (add != 0 || carry != 0); --i) {
      final int sum = (counter[i] & 0xFF) + (int) (add & 0xFF) + carry;
      counter[i] = (byte) sum;
      carry = sum >>> 8;
      add >>>= 8;
    }
    return counter;
  }

  /**
   * The one-thread stream walk, which is both the pre-#6086 path and the only one available for an http(s) or an
   * encrypted archive.
   * <p>
   * The walk reads the local headers only, so an archive cut at an entry boundary is a walk that stops early. What follows the
   * last entry is therefore read too, and has to be the central directory a finished backup writes last, declaring the
   * entries the walk extracted (issue #11041): the same verdict the parallel path gets from {@code ZipFile}, on the bytes this
   * walk streamed, which is all an http(s) archive offers.
   */
  private ParallelZipExtractor.ExtractStats restoreSequentially(final RestoreInputSource inputSource,
      final File databaseDirectory) throws Exception {
    // THE BufferedInputStream IS NOT A DETAIL, AND IT IS THE ONLY SPEEDUP THE http AND ENCRYPTED ARCHIVES CAN HAVE.
    // ZipInputStream FILLS ITS INFLATER 512 BYTES AT A TIME (THE SIZE ITS CONSTRUCTOR HARDCODES, WITH NO OVERLOAD TO
    // CHANGE IT), SO WITHOUT A BUFFER UNDERNEATH IT THAT IS ONE read() AGAINST THE FILE - OR AGAINST THE SOCKET, OR
    // THROUGH THE CIPHER - PER 512 COMPRESSED BYTES. MEASURED ON A 1.25 GB DATABASE: 5.16 s WITHOUT IT, 3.96 s WITH
    // IT, FOR A CHANGE THAT COSTS ONE 256 KB BUFFER. THE COPY BUFFER ABOVE IT IS WORTH ALMOST NOTHING BY COMPARISON
    // (3.96 s AT 8 KB AGAINST 3.92 s AT 256 KB), WHICH IS WHY THE ISSUE'S "THE 8 KB BUFFER IS SUSPICIOUSLY SMALL"
    // HYPOTHESIS WAS THE WRONG ONE: THE RESTORE IS INFLATE-BOUND, NOT WRITE-BOUND
    return decryptFile(new BufferedInputStream(inputSource.openStream(), ParallelZipExtractor.BUFFER_SIZE), (zipFile, archiveStream) -> {
      int restoredFiles = 0;
      long databaseOrigSize = 0L;

      ZipEntry compressedFile = zipFile.getNextEntry();
      while (compressedFile != null) {
        databaseOrigSize += uncompressFile(zipFile, compressedFile, databaseDirectory);
        compressedFile = zipFile.getNextEntry();
        ++restoredFiles;
        // -1 FOR THE DENOMINATOR BECAUSE THERE IS NO HONEST ONE HERE: THIS WALK LEARNS AN ENTRY ONLY WHEN IT
        // REACHES IT, SO THE COUNT OF ENTRIES STILL TO COME IS NOT KNOWN UNTIL THERE ARE NONE. OperationProgress
        // RENDERS -1 AS "PERCENTAGE UNKNOWN", WHICH IS THE TRUE ANSWER RATHER THAN A GUESSED ONE (ISSUE #7385)
        reportRestoreProgress(restoredFiles, -1L);
      }

      // BEFORE THE CLOSE, WHICH CLOSES THE STREAM UNDERNEATH
      archiveStream.drain();
      ZipArchiveTail.checkEntriesRead(ZipArchiveTail.declaredEntries(archiveStream.tail(), archiveStream.tailLength(),
          archiveStream.length(), settings.inputFileURL, settings.encryptionKey != null), restoredFiles, settings.inputFileURL);

      zipFile.close();

      return new ParallelZipExtractor.ExtractStats(restoredFiles, databaseOrigSize);
    });
  }

  /**
   * -1 sizes the pool automatically, 0 selects the sequential walk, N a pool of N. The setting is read from the JVM
   * configuration rather than from a database one because a restore has no database to read it from: the database it
   * is producing does not exist yet.
   */
  private int resolveThreads() {
    final int configured = settings.restoreThreads != null ?
        settings.restoreThreads :
        GlobalConfiguration.RESTORE_THREADS.getValueAsInteger();
    if (configured >= 0)
      return configured;
    return autoRestoreThreads(Runtime.getRuntime().availableProcessors());
  }

  /**
   * The automatic thread count: the available processors, capped at 8, never below 1. Unlike a backup - which runs
   * next to the live workload it is already throttling, and therefore takes only half the cores - a restore does not
   * compete with the database it is restoring, because that database is not open yet. The cap is there because the
   * unit of parallelism is one archive entry: past a handful of threads the limit is the entry count and the disk,
   * not the core count.
   * <p>
   * Package-private and taking the core count as an argument so the boundaries can be pinned by a test rather than
   * depending on whatever the machine running the suite happens to have.
   */
  static int autoRestoreThreads(final int availableProcessors) {
    return Math.max(1, Math.min(availableProcessors, 8));
  }

  private long uncompressFile(final ZipInputStream inputFile, final ZipEntry compressedFile, final File databaseDirectory)
      throws IOException {
    final String fileName = compressedFile.getName();

    FileUtils.checkValidName(fileName);

    logger.log(2, "- File '%s'...", fileName);

    final File uncompressedFile = new File(databaseDirectory, fileName);

    if (!uncompressedFile.toPath().normalize().startsWith(databaseDirectory.toPath().normalize())) {
      throw new IOException("Bad zip entry");
    }

    // configuration.json MAY HOLD A SECRET: NOBODY ELSE CAN OPEN IT UNTIL ITS CONTENT IS KNOWN TO HOLD NONE (ISSUE #15541)
    final boolean configurationFile = DatabaseConfigurationFile.isConfigurationFile(fileName);
    if (configurationFile)
      DatabaseConfigurationFile.createForExtraction(uncompressedFile);

    try (final FileOutputStream fileOut = new FileOutputStream(uncompressedFile)) {
      int len;
      while ((len = inputFile.read(BUFFER)) > 0) {
        fileOut.write(BUFFER, 0, len);
      }
      // DURABLE BEFORE THE RESTORE REPORTS SUCCESS: SEE ParallelZipExtractor, WHICH DOES THE SAME PER ENTRY (ISSUE #8626)
      FileUtils.sync(fileOut.getFD());
    }
    if (configurationFile)
      DatabaseConfigurationFile.shareExtractedFile(uncompressedFile);

    final long origSize = uncompressedFile.length();
    final long compressedSize = compressedFile.getCompressedSize();

    if (compressedSize > -1) {
      logger.logLine(2, " %s -> %s (%,d%% compression)",
          FileUtils.getSizeAsString(compressedSize), FileUtils.getSizeAsString(origSize),
          origSize > 0 ? (origSize - compressedSize) * 100 / origSize : 0);
    } else
      logger.logLine(2, " uncompressed to %s", FileUtils.getSizeAsString(origSize));

    return origSize;
  }

  private RestoreInputSource openInputFile() throws IOException {
    if (settings.inputFileURL.startsWith("http://") || settings.inputFileURL.startsWith("https://")) {
      // ROUTE THROUGH THE SAME PER-HOP-REVALIDATING FETCHER `IMPORT DATABASE` USES (ImportSecurityValidator), RATHER
      // THAN LETTING HttpURLConnection FOLLOW REDIRECTS ITSELF: A REDIRECT (OR A DNS-REBOUND RE-RESOLUTION) THAT
      // LANDS ON A BLOCKED ADDRESS WOULD OTHERWISE BYPASS THE ONE-SHOT HOST CHECK
      // PostServerCommandHandler.validateClientRestoreImportUrl ALREADY DID BEFORE HANDING OFF THE URL (ISSUE #6381).
      //
      // settings.allowLocalUrls IS SET EXPLICITLY BY A CALLER THAT ALREADY RESOLVED THIS AGAINST ITS OWN
      // CONFIGURATION (THE SERVER COMMAND HANDLER, AGAINST ITS PER-INSTANCE ContextConfiguration) SO THE FETCH AGREES
      // WITH WHATEVER PRE-CHECK ALREADY ACCEPTED THE COMMAND. A CLI/EMBEDDED CALLER WITH NO SUCH CONTEXT LEAVES IT
      // null AND FALLS BACK TO THE STATIC GLOBAL DEFAULT.
      final boolean allowLocalUrls = settings.allowLocalUrls != null ?
          settings.allowLocalUrls : GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS.getValueAsBoolean();
      // THE CALLER'S OVERLAY FIRST, THE TARGET DATABASE'S ONLY AS A FALLBACK. BOTH TIMEOUTS ARE SCOPE.SERVER AND A
      // ContextConfiguration NEVER WRITES THROUGH TO THE ENUM, SO READING THE ENUM MEANS IGNORING WHAT THE OPERATOR
      // CONFIGURED. THE DATABASE ALONE IS NOT ENOUGH: A FRESH RESTORE HAS NO TARGET DATABASE YET AT FETCH TIME, SO
      // THAT BRANCH WAS null EVERY TIME ON THE ONE PATH THAT MATTERS - THE SERVER'S OWN RESTORE (PR #7755 REVIEW)
      final ContextConfiguration configuration = settings.configuration != null ?
          settings.configuration :
          database != null ? database.getConfiguration() : null;

      final HttpURLConnection connection = SafeHttpFetcher.open(settings.inputFileURL,
          allowLocalUrls ? null : RESERVED_ADDRESSES::isBlocked, "RESTORE DATABASE", configuration);

      // body() and not getInputStream(): the read timeout the fetch applies is reported as a timeout naming the
      // setting that relaxes it, rather than as a bare "Read timed out" inside a restore failure (issue #7500).
      return new RestoreInputSource(null, SafeHttpFetcher.body(connection, "RESTORE DATABASE"), 0);
    }

    String path = settings.inputFileURL;
    if (path.startsWith("file://")) {
      path = path.substring("file://".length());
    } else if (path.startsWith("classpath://"))
      path = getClass().getClassLoader().getResource(path.substring("classpath://".length())).getFile();

    final File file = new File(path);
    if (!file.exists())
      throw new RestoreException("The backup file '%s' does not exist (local path=%s)".formatted(//
          UrlRedaction.redact(settings.inputFileURL), new File(".").getAbsolutePath()));

    return new RestoreInputSource(file, null, file.length());
  }

  private ParallelZipExtractor.ExtractStats decryptFile(final InputStream fis,
      final FullRestoreFormat.RestoreCallback callback) throws Exception {
    final ZipArchiveTail.TailCapturingInputStream archiveStream;
    if (settings.encryptionKey != null) {
      // Read salt from the beginning of the file (16 bytes). readNBytes() and not read(): a single read() may return
      // fewer bytes than asked, which a socket does routinely between two segments of an http(s) archive (issue #10773)
      final byte[] salt = readHeaderField(fis, "salt");

      final SecretKey secretKey = deriveKey(salt);
      // Read IV from the beginning of the file
      final byte[] iv = readHeaderField(fis, "IV");
      final IvParameterSpec ivSpec = new IvParameterSpec(iv);

      // Initialize cipher for decryption
      final Cipher cipher = Cipher.getInstance(settings.encryptionAlgorithm + "/CTR/NoPadding");
      cipher.init(Cipher.DECRYPT_MODE, secretKey, ivSpec);

      // Wrap the input stream with CipherInputStream. The tail is kept of the DECRYPTED stream, the ZIP archive itself
      archiveStream = new ZipArchiveTail.TailCapturingInputStream(new CipherInputStream(fis, cipher));
    } else
      archiveStream = new ZipArchiveTail.TailCapturingInputStream(fis);

    final ZipInputStream zipFile = new ZipInputStream(archiveStream, StandardCharsets.UTF_8);
    try {
      return callback.restore(zipFile, archiveStream);
    } finally {
      zipFile.close();
    }
  }

  /** The key an encrypted archive was written with, derived from the password and the archive's salt with PBKDF2. */
  private SecretKey deriveKey(final byte[] salt) throws Exception {
    final SecretKeyFactory factory = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
    final KeySpec spec = new PBEKeySpec(settings.encryptionKey.toCharArray(), salt, 65536, 256);
    return new SecretKeySpec(factory.generateSecret(spec).getEncoded(), settings.encryptionAlgorithm);
  }

  /**
   * Reads one of the two 16-byte fields an encrypted archive opens with. Only the end of the stream makes it shorter: an
   * archive cut before its header is complete is refused, a stream that merely delivers it in pieces is not.
   */
  private static byte[] readHeaderField(final InputStream in, final String field) throws IOException {
    final byte[] value = in.readNBytes(ENCRYPTION_HEADER_FIELD_SIZE);
    if (value.length != ENCRYPTION_HEADER_FIELD_SIZE)
      throw new IOException("Unable to read " + field + " from encrypted file: the archive ends after " + value.length + " of its "
          + ENCRYPTION_HEADER_FIELD_SIZE + " bytes");
    return value;
  }
}
