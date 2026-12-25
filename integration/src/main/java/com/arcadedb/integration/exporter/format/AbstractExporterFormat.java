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
package com.arcadedb.integration.exporter.format;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.integration.exporter.ExportException;
import com.arcadedb.integration.exporter.ExporterContext;
import com.arcadedb.integration.exporter.ExporterSettings;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.integration.misc.ParallelDeflater;
import com.arcadedb.integration.misc.ParallelGzipOutputStream;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.DateUtils;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFileAttributeView;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.UUID;
import java.util.logging.Level;

public abstract class AbstractExporterFormat {
  /** The sidecar {@link #claimExportFile(File)} writes its claim to, and therefore a name no export may target. */
  protected static final String            LOCK_SUFFIX = ".exporting";
  protected final        ExporterSettings  settings;
  protected final        ExporterContext   context;
  protected final        DatabaseInternal  database;
  protected final        ConsoleLogger     logger;
  protected static final DateTimeFormatter dateFormat = DateUtils.getFormatter("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

  protected AbstractExporterFormat(final DatabaseInternal database, final ExporterSettings settings, final ExporterContext context, final ConsoleLogger logger) {
    this.database = database;
    this.settings = settings;
    this.context = context;
    this.logger = logger;
  }

  public abstract void exportDatabase() throws Exception;

  public abstract String getName();

  /**
   * Whether this format honours {@code includeTypes}, {@code excludeTypes} and {@code includeRecords}. The exporter refuses
   * them for a format that does not, which used to write the whole database and answer OK (issue #11523).
   */
  public boolean supportsRecordFilters() {
    return false;
  }

  /**
   * Opens {@code exportFile} for writing through gzip at the {@code compressionLevel} and {@code compressionThreads} the
   * settings name (issue #11539). It used to be a {@code GZIPOutputStream} at the default level in every format, deflating on
   * the thread that formats the records, which was about 90% of the time of an export; with a pool the records are formatted
   * while earlier chunks are compressed, and the file is still one standard gzip member, at the same ratio for the same level.
   */
  protected final OutputStream openCompressedOutput(final File exportFile) throws IOException {
    final int threads = resolveCompressionThreads();
    logger.logLine(1, "Compressing the export at level %d, %s", settings.compressionLevel,
        threads > 0 ? threads + " thread(s)" : "single threaded");

    final FileOutputStream fileOut = new FileOutputStream(exportFile);
    try {
      return ParallelGzipOutputStream.open(fileOut, settings.compressionLevel, threads);
    } catch (final IOException | RuntimeException e) {
      fileOut.close();
      throw e;
    }
  }

  /**
   * Creates the temporary file an export writes to, in the same directory as {@code exportFile} (issue #15976).
   * <p>
   * The export is written there first and renamed onto {@code exportFile} only once it is complete
   * ({@link #commitExportFile(File, File)}): a database export is long, and writing straight to the target meant
   * a failure half way through (a user without {@code readRecord} on a type, say) left the half-written archive
   * in {@code exports/} under the requested name - blocking the next export to that name, and, with
   * {@code overwriteFile} set, having already truncated the previous good export. The temporary lives beside the
   * target so the commit is a rename on one filesystem, never a copy. Its name is a short fixed prefix plus a
   * random UUID, never derived from the target's name: a target basename of 230 characters fits a 255-byte
   * filename limit alongside its lock, but the same name as a prefix would push the staged file over it. The
   * file is made with {@link Files#createFile} rather than {@link Files#createTempFile} because the latter
   * creates it owner-only ({@code 0600}) on POSIX, while {@code createFile} creates it with the very
   * umask-derived permissions the old {@code FileOutputStream}-into-the-target path gave a new export; the
   * rename then publishes those permissions instead of silently tightening them (issue #15976 review).
   * <p>
   * Delete it with {@link #deleteTempExportFile(File)} when the export does not commit: a leftover temporary is
   * not a valid archive under any name, and leaving one behind on every failure would fill the exports directory
   * with anonymous partial files. A JVM that dies mid-export (killed, or power lost) cannot run that delete, so
   * its {@code .arcadedb-export-*.tmp} stays behind: it is deliberately not swept by the next export, because the
   * fixed prefix is shared by every target in the directory and a sweep could remove the staged file of an
   * export still in flight - an operator removes stale temporaries by hand, and one is never a valid archive.
   */
  protected final File createTempExportFile(final File exportFile) throws IOException {
    final File parent = exportFile.getParentFile();
    final Path directory = parent != null ? parent.toPath() : Path.of(".");
    while (true) {
      try {
        return Files.createFile(directory.resolve(".arcadedb-export-" + UUID.randomUUID() + ".tmp")).toFile();
      } catch (final FileAlreadyExistsException e) {
        // A UUID COLLISED WITH A STALE TEMPORARY FROM A CRASHED EXPORT: PICK ANOTHER NAME AND TRY AGAIN.
      }
    }
  }

  /**
   * Publishes a completed temporary export ({@link #createTempExportFile(File)}) at its target, atomically where
   * the filesystem allows it (issue #15976). With {@code overwriteFile} the rename replaces a previous export,
   * after copying that export's POSIX permissions onto the temporary, so an overwrite keeps the permissions the
   * file already had - truncating it in place, as the pre-#15976 code did, never changed them, while a fresh
   * temporary carries the umask-derived ones of {@link #createTempExportFile(File)}. The rename replaces a
   * symbolic-link target itself rather than writing through it, as truncating it in place did before issue
   * #15976: an overwritten export that was a symlink to a file elsewhere is now a regular file at the requested
   * name, and the file it pointed at is untouched.
   * <p>
   * Without {@code overwriteFile} the commit must refuse when a file is at the target, and a rename cannot promise
   * that: {@code ATOMIC_MOVE} without {@code REPLACE_EXISTING} is documented as implementation-specific, and on
   * OpenJDK it performs a plain rename that replaces an existing target anyway (verified on OpenJDK 17 and 21), so
   * neither the rename nor a recheck of the target's non-existence immediately before it - a writer ignoring the
   * claim could still create the target in between - is the refusal {@link #refuseExistingTarget(File)} makes under
   * the claim. Instead the temporary is hard-linked onto the target with {@link Files#createLink(Path, Path)},
   * which fails atomically with {@link FileAlreadyExistsException} when the target is there, and the temporary
   * name is then deleted (both names are one file until that delete). A filesystem without hard-link support
   * throws {@link UnsupportedOperationException}, surfaced as an {@link ExportException} rather than risking a
   * silent replacement: the export fails closed, and the caller deletes the temporary as on any other refusal.
   * Call only after the writer over the temporary has been closed (gzip flushed): publishing a still-open file is
   * what the pre-#15976 code effectively did.
   */
  protected final void commitExportFile(final File tempFile, final File exportFile) throws IOException {
    final Path target = exportFile.toPath();
    final Path temp = tempFile.toPath();

    if (settings.overwriteFile) {
      preserveExistingTargetPermissions(tempFile, target);
      try {
        Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (final AtomicMoveNotSupportedException e) {
        // SAME DIRECTORY, SO A PLAIN MOVE IS THE SAME RENAME: only the atomicity guarantee is given up, and only on
        // a filesystem that does not offer it even for one directory.
        Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
      }
      return;
    }

    try {
      Files.createLink(target, temp);
    } catch (final UnsupportedOperationException e) {
      throw new ExportException(
          "The export file '%s' cannot be published without overwriting: this filesystem does not support the hard links that promise needs"
              .formatted(exportFile), e);
    }
    // THE TARGET NOW NAMES THE COMPLETED FILE: REMOVE THE TEMPORARY NAME. A FAILED DELETE LEAVES A SECOND NAME FOR
    // THE PUBLISHED ARCHIVE BEHIND, WHICH THE WARNING NAMES FOR AN OPERATOR TO REMOVE; IT MUST NOT REPORT THE
    // EXPORT AS FAILED WHEN THE EXPORT IS ALREADY AT THE TARGET UNDER ITS REQUESTED NAME.
    try {
      Files.delete(temp);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not delete the staged export temp file '%s' after publishing it at '%s': both names now point at the complete export and the temp name should be removed",
          null, tempFile, exportFile);
    }
  }

  /**
   * Copies an existing target's POSIX permissions onto the temporary an overwrite is about to publish over it
   * (issue #15976 review). Truncating the target in place kept its permissions; renaming a fresh temporary over
   * it would silently replace a deliberately restricted export (say {@code 0640} for a backup job) with the
   * umask-derived ones. A target that is not a regular file, and a filesystem without a POSIX permission view,
   * keep the temporary's own permissions.
   */
  private void preserveExistingTargetPermissions(final File tempFile, final Path target) throws IOException {
    if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS))
      return;
    final PosixFileAttributeView view = Files.getFileAttributeView(target, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
    if (view != null)
      Files.setPosixFilePermissions(tempFile.toPath(), view.readAttributes().permissions());
  }

  /**
   * Deletes the temporary file of an export that did not commit (issue #15976), and logs - never throws - when it
   * cannot, for the same reason {@link #releaseExportFile(File)} logs a failed lock delete: the caller is already
   * on a failure path (or in a {@code finally}), and a leftover temporary a human must remove is worth a log line
   * naming it, not a second exception masking the first. A {@code null} file (the temporary was never created, its
   * creation having failed before the caller's {@code try}) is a no-op.
   */
  protected final void deleteTempExportFile(final File tempFile) {
    if (tempFile == null)
      return;
    try {
      Files.deleteIfExists(tempFile.toPath());
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not delete the incomplete export temp file '%s': it is a partial archive and should be removed", null, tempFile);
    }
  }

  /** {@code compressionThreads}, with -1 resolved to {@link ParallelDeflater#autoThreads} of this machine. */
  protected final int resolveCompressionThreads() {
    return settings.compressionThreads >= 0 ?
        settings.compressionThreads :
        ParallelDeflater.autoThreads(Runtime.getRuntime().availableProcessors());
  }

  /**
   * Claims {@code exportFile} for the duration of this export, so a second export racing to the same resolved
   * target - the same explicit URL twice, or two default names resolving within one millisecond - fails outright
   * instead of interleaving its output with this writer's (issue #7644).
   * <p>
   * {@code MaintenanceCoordinator.Operation.EXPORT} admits any number of exports of one database together (issue
   * #7450), on the premise that two exports name two different files. Nothing enforced that premise: {@code
   * file.exists() && !overwriteFile} is a check-then-create a second export starting in the same instant can both
   * pass, and with {@code overwriteFile} set the check does not even apply, so two writers simply interleaved into
   * one archive.
   * <p>
   * A sidecar lock rather than an atomic create of {@code exportFile} itself ({@code FullBackupFormat}'s
   * {@code claimBackupFile} does exactly that for backups): the target legitimately pre-exists here whenever
   * {@code overwriteFile} is set, so claiming the PATH - not the absence of a file at it - is what is needed, and
   * that is what a lock file gives independently of {@code overwriteFile}.
   * <p>
   * The no-overwrite refusal is re-applied HERE, under the claim, and not only at the top of each format's
   * {@code exportDatabase}: checked before the claim only, export A could find the target missing, export B could
   * claim it, write a complete archive and release, and export A would then truncate B's finished archive despite
   * {@code overwriteFile} being false. Only a check that runs while this export holds the claim means anything
   * against a concurrent one (review of PR #7649).
   *
   * @return the lock file; release it with {@link #releaseExportFile(File)} from a {@code finally}
   */
  protected final File claimExportFile(final File exportFile) {
    // A TARGET NAMED LIKE A LOCK IS REFUSED RATHER THAN CLAIMED: claimExportFile("x") creates "x.exporting", so an
    // export whose own target IS "x.exporting" would open for writing the very file another export is holding its
    // claim in - and that other export deletes it on the way out, taking this one's finished archive with it. The
    // suffix is a reserved name, and saying so is both cheaper and safer than a lock namespace that merely makes
    // the collision less likely (review of PR #7649).
    //
    // CASE-INSENSITIVELY, because the filesystem underneath may be: on macOS and Windows "x.EXPORTING" and
    // "x.exporting" are the same file, so a case-sensitive refusal would pass a target that still aliases a lock.
    if (exportFile.getName().toLowerCase(Locale.ROOT).endsWith(LOCK_SUFFIX))
      throw new ExportException(
          "The export file '%s' cannot end with '%s': the suffix is reserved for the exporter's own lock files".formatted(
              exportFile, LOCK_SUFFIX));

    // FROM THE RESOLVED PATH, HERE, RATHER THAN FROM settings.file AT THE TOP OF EACH FORMAT: with a 'file://'
    // target those two differ, and creating the parent of the unresolved one leaves the real directory missing, so
    // the sidecar below could not be created and the export failed on a directory it had just "created" (review of
    // PR #7649).
    ensureParentDirectory(exportFile);

    final File lock = new File(exportFile.getPath() + LOCK_SUFFIX);
    try {
      Files.createFile(lock.toPath());
    } catch (final FileAlreadyExistsException e) {
      throw new ExportException("Another export to '%s' is already in progress".formatted(exportFile));
    } catch (final IOException e) {
      throw new ExportException("Export target '%s' cannot be claimed".formatted(exportFile), e);
    }

    // AFTER the claim, and releasing it on refusal: this is the check that is race-free, and a caller that never
    // got the claim back must not be left owing a release it cannot make.
    try {
      refuseExistingTarget(exportFile);
    } catch (final RuntimeException e) {
      releaseExportFile(lock);
      throw e;
    }
    return lock;
  }

  /**
   * Releases the claim {@link #claimExportFile(File)} took. Always call it from a {@code finally}: a leaked lock
   * file blocks every later export to that target until an operator removes it by hand - which is exactly why a
   * failed delete is logged rather than left silent: the log line is what points an operator at the file to
   * remove, instead of leaving them to discover the block only on the next export attempt.
   */
  protected final void releaseExportFile(final File lock) {
    if (!lock.delete())
      LogManager.instance().log(this, Level.WARNING,
          "Could not delete the export lock file '%s': later exports to the same target will be refused until it is removed",
          null, lock);
  }

  /**
   * Refuses {@code exportFile} when it already exists and the caller did not ask for an overwrite.
   * <p>
   * Called TWICE on purpose, and the second call is the one that counts. The first is a cheap fast-fail before any
   * lock file is created, for the ordinary case of an operator naming an archive that is already there. The second
   * runs INSIDE the claim {@link #claimExportFile} takes, and only that one is race-free: checked before the claim
   * only, export A could find the target missing, export B could then claim it, write a complete archive and
   * release, and export A would go on to truncate B's finished archive despite {@code overwriteFile} being false
   * (review of PR #7649). The check is meaningful against a concurrent export only while this export holds the
   * target's claim.
   */
  protected final void refuseExistingTarget(final File exportFile) {
    if (exportFile.exists() && !settings.overwriteFile)
      // The file that is actually in the way, not settings.file: for a 'file://' target the two differ, and the
      // resolved path is the one an operator has to go and look at. Both spellings of the switch are named: a SQL
      // statement sets 'overwrite', the command line '-o' (issue #11523).
      throw new ExportException(
          "The export file '%s' already exists and 'overwrite' is false (set 'overwrite' to true, or pass -o on the command line, to replace it)".formatted(
              exportFile));
  }

  /**
   * Creates {@code file}'s parent directory if it does not exist yet, tolerating a concurrent creation by another
   * export racing to the same parent - the same class of hazard {@link #claimExportFile} closes for the target
   * file itself, one level up (issue #7644 follow-up).
   * <p>
   * {@code File.mkdirs()} is a check-then-create that is not atomic across threads or processes: the first
   * {@code EXPORT DATABASE} of a database whose {@code exports/} directory does not exist yet is exactly the
   * case {@code Operation.EXPORT} admits several of at once (issue #7450), so several callers can see the
   * directory absent, race to create it, and one of them gets {@code mkdirs() == false} even though the
   * directory exists by the time it checks - not because anything is actually wrong. {@link Files#createDirectories}
   * does not have that failure mode: it treats an already-existing directory as success rather than as a race
   * it lost.
   */
  protected final void ensureParentDirectory(final File file) {
    final File parent = file.getParentFile();
    if (parent == null)
      return;
    try {
      Files.createDirectories(parent.toPath());
    } catch (final IOException e) {
      throw new ExportException("The export file '%s' cannot be created".formatted(file), e);
    }
  }
}
