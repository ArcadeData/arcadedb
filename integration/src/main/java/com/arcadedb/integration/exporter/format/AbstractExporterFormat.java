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
import java.nio.file.attribute.GroupPrincipal;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.UserPrincipal;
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
   * Creates the staged temp file beside {@code exportFile} (issue #15976): the export writes there first and is
   * published onto the target by {@link #commitExportFile(File, File)} only once complete, so a mid-export
   * failure leaves no half-written archive at the requested name and never truncates a previous export. Same
   * directory, so publishing is a rename, not a copy.
   * <p>
   * The name is a short fixed prefix plus a UUID, never the target's (a 230-character basename fits a 255-byte
   * limit with its lock, but not also as this prefix). {@link Files#createFile} - not {@code createTempFile},
   * owner-only on POSIX - gives it the umask permissions a directly written export had; when overwriting, an
   * existing target's owner, group and permissions are applied at creation too, so the dump is not readable
   * wider while it is written. Delete it with
   * {@link #deleteTempExportFile(File)} if the export does not commit; a killed JVM cannot, and its temp is
   * left for an operator (sweeping the shared prefix could delete an in-flight export's staged file).
   */
  protected final File createTempExportFile(final File exportFile) throws IOException {
    final File parent = exportFile.getParentFile();
    final Path directory = parent != null ? parent.toPath() : Path.of(".");
    while (true) {
      try {
        final File temp = Files.createFile(directory.resolve(".arcadedb-export-" + UUID.randomUUID() + ".tmp")).toFile();
        if (settings.overwriteFile) {
          try {
            // BEFORE ANY WRITING: THE TEMP HOLDS A DATABASE DUMP WHILE IT FILLS, SO IT MUST NOT BE READABLE
            // WIDER THAN THE EXPORT IT WILL REPLACE (THE COMMIT COPIES THE PERMISSIONS AGAIN)
            preserveExistingTargetPermissions(temp, exportFile.toPath());
          } catch (final IOException e) {
            deleteTempExportFile(temp);
            throw e;
          }
        }
        return temp;
      } catch (final FileAlreadyExistsException e) {
        // A UUID COLLISED WITH A STALE TEMPORARY FROM A CRASHED EXPORT: PICK ANOTHER NAME AND TRY AGAIN.
      }
    }
  }

  /**
   * Publishes a completed staged temp at {@code exportFile} (issue #15976); call only after its writer was
   * closed. With {@code overwriteFile} this replaces any previous export (a symlink target itself, not written
   * through), after copying its owner, group and POSIX permissions onto the temp. Without it, hard-links the
   * temp onto the target: {@code createLink} fails atomically if the target exists, unlike {@code ATOMIC_MOVE}
   * {@code REPLACE_EXISTING}, which on OpenJDK still replaces it. A filesystem without hard links makes
   * {@code createLink} throw {@link UnsupportedOperationException} or another {@link IOException}; then this
   * falls back to rechecking the target ({@link #refuseExistingTarget(File)}) and renaming without
   * {@code REPLACE_EXISTING} - the claim serializes this server's own exports, so only a writer ignoring it
   * could race the rename.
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
      linkTempToTarget(target, temp);
    } catch (final FileAlreadyExistsException e) {
      throw e;
    } catch (final UnsupportedOperationException | IOException e) {
      // NO HARD LINKS ON THIS FILESYSTEM (NETWORK MOUNT, SOME CONTAINER VOLUMES, FAT/EXFAT): FALL BACK TO A RENAME
      publishByRenameWithoutReplacing(tempFile, exportFile);
      return;
    }
    // THE TARGET PUBLISHED: DROP THE TEMP NAME. IF THAT FAILS, WARN - THE EXPORT IS ALREADY AT THE TARGET.
    try {
      Files.delete(temp);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not delete the staged export temp file '%s' after publishing it at '%s': both names now point at the complete export and the temp name should be removed",
          null, tempFile, exportFile);
    }
  }

  /**
   * Hard-links the staged temp onto {@code target} for a no-overwrite commit: fails atomically if {@code target}
   * exists. Extracted so tests can simulate a filesystem without hard links.
   */
  protected void linkTempToTarget(final Path target, final Path temp) throws IOException {
    Files.createLink(target, temp);
  }

  /**
   * Publishes by rename, without {@code REPLACE_EXISTING}, when hard links are unavailable. The target is
   * rechecked immediately before the rename - by existence here and by {@link #refuseExistingTarget(File)} -
   * and an existing target is still refused with {@link FileAlreadyExistsException}.
   */
  private void publishByRenameWithoutReplacing(final File tempFile, final File exportFile) throws IOException {
    final Path target = exportFile.toPath();
    if (Files.exists(target, LinkOption.NOFOLLOW_LINKS))
      throw new FileAlreadyExistsException(target.toString());
    refuseExistingTarget(exportFile);
    try {
      Files.move(tempFile.toPath(), target, StandardCopyOption.ATOMIC_MOVE);
    } catch (final AtomicMoveNotSupportedException e) {
      if (Files.exists(target, LinkOption.NOFOLLOW_LINKS))
        throw new FileAlreadyExistsException(target.toString());
      Files.move(tempFile.toPath(), target);
    }
  }

  /**
   * Copies an existing target's owner, group and POSIX permissions onto the temp an overwrite publishes over
   * it, so the overwrite keeps all three, as truncating in place did - a fresh temp would otherwise belong to
   * the creator's user and group. Mode bits only for ACLs: extended ACLs have no standard NIO view on Linux
   * ({@code AclFileAttributeView} is unavailable there), so named ACL entries are not carried over. If the
   * owner, group or permissions cannot be applied this throws and nothing is published, rather than widening
   * access to the dump. Non-regular targets and targets without a POSIX view keep the temp's own attributes.
   */
  private void preserveExistingTargetPermissions(final File tempFile, final Path target) throws IOException {
    if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS))
      return;
    final PosixFileAttributeView targetView = Files.getFileAttributeView(target, PosixFileAttributeView.class,
        LinkOption.NOFOLLOW_LINKS);
    if (targetView == null)
      return;
    final PosixFileAttributes targetAttrs = targetView.readAttributes();
    final PosixFileAttributeView tempView = Files.getFileAttributeView(tempFile.toPath(), PosixFileAttributeView.class);
    if (tempView == null)
      throw new IOException("Cannot preserve the owner, group and permissions of '%s' on its staged temp".formatted(target));
    applyPreservedOwnerAndGroup(tempView, targetAttrs.owner(), targetAttrs.group());
    tempView.setPermissions(targetAttrs.permissions());
  }

  /**
   * Applies the preserved owner and group to a staged temp, only where they differ from its current ones.
   * Extracted so tests can simulate the failure (issue #15976 review).
   */
  protected void applyPreservedOwnerAndGroup(final PosixFileAttributeView tempView, final UserPrincipal owner,
      final GroupPrincipal group) throws IOException {
    final PosixFileAttributes tempAttrs = tempView.readAttributes();
    if (!owner.equals(tempAttrs.owner()))
      tempView.setOwner(owner);
    if (!group.equals(tempAttrs.group()))
      tempView.setGroup(group);
  }

  /**
   * Deletes the temp of an export that did not commit (issue #15976). Logs and never throws - the caller is on
   * a failure path, and a log line naming the leftover beats a second exception masking the first. {@code null}
   * (creation never succeeded) is a no-op.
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

  /**
   * {@code compressionThreads}, with -1 resolved to {@link ParallelDeflater#autoThreads} of this machine and a configured
   * count reduced by {@link ParallelDeflater#boundThreads}.
   */
  protected final int resolveCompressionThreads() {
    return settings.compressionThreads >= 0 ?
        ParallelDeflater.boundThreads(settings.compressionThreads) :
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
