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
package com.arcadedb.engine;

import com.arcadedb.exception.SchemaException;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;

public class FileManager {
  private final        ComponentFile.MODE                        mode;
  private final        List<ComponentFile>                       files             = new ArrayList<>();
  private final        ConcurrentHashMap<String, ComponentFile>  fileNameMap       = new ConcurrentHashMap<>();
  private final        ConcurrentHashMap<Integer, ComponentFile> fileIdMap         = new ConcurrentHashMap<>();
  private final        AtomicLong                                maxFilesOpened    = new AtomicLong();
  // Data files forced by syncFiles() (issue #8626): what a clean close or a WAL rotation actually paid in fsyncs.
  private final        AtomicLong                                syncedFiles       = new AtomicLong();
  // Serializes syncFiles() (issue #8626). Deliberately NOT this object's monitor: dropFile() holds that one across I/O,
  // and a WAL rotation fsyncing hundreds of files must not stall file creation and drops behind it. A ReentrantLock and
  // not a monitor because it is held across fsyncs: a virtual thread blocked on a monitor pins its carrier thread.
  private final        ReentrantLock                             syncLock          = new ReentrantLock();
  // Bumps on every file registration / drop. Lets callers (e.g. PaginatedSparseVectorEngine's
  // refreshSegmentsFromFileManager) skip the O(total files) walk on the hot query path when the
  // FileManager is unchanged since their last observation - they cache the value here, compare on
  // entry, and only re-walk when it has advanced.
  private final        AtomicLong                                modificationCount = new AtomicLong();
  // Volatile because startRecordingChanges()/stopRecordingChanges() are the handshake HA uses to decide
  // whether a schema change still needs replicating; a stale read there loses the change silently (#5728).
  private volatile     List<FileChange>                          recordedChanges   = null;
  private volatile     Thread                                    recordingThread   = null;
  /**
   * The creates of the active session that no caller has consumed yet, in registration order (issue #6142).
   * <p>
   * Same events as the {@code create} entries of {@link #recordedChanges}, carried as a CONSUMABLE queue rather than
   * as a cumulative log. A replicator that ships a session's payload in instalments has to answer "what was created
   * since my last instalment?" on every one of them, and deriving that from the cumulative list is O(instalments x
   * file changes) - fine for a session that creates one or two files however much WAL it produces, quadratic for a
   * DDL that creates many. An index into the list is NOT the alternative: {@link #dropFile} removes the cancelled
   * create from the MIDDLE of it, so a saved position does not stay meaningful.
   * <p>
   * Kept in step with {@code recordedChanges} at every site that touches a create - registration, the
   * drop-cancels-create rule, and the post-rename name refresh - so the two never tell different stories about the
   * same file id. {@code null} exactly when no session is open.
   */
  private volatile     Map<Integer, String>                      unshippedCreates  = null;
  /**
   * The component renames the active session has to publish, file id to the new component name (issue #9762). A
   * create or a drop is recorded by the file layer itself; a rename is not, because a bucket or index file is moved by
   * the type rename, which records it - see {@link #recordRename}. {@code null} exactly when no session is open.
   */
  private volatile     Map<Integer, String>                      recordedRenames   = null;
  /**
   * The file ids the active session created and then dropped again (issue #10569): their create was cancelled, so no other
   * node is ever told about them, and pages a commit of the session wrote into them describe nothing anybody else holds.
   * Allocated on the first cancellation only, since an ordinary session drops nothing it created. {@code null} when no
   * session is open or nothing was cancelled in it.
   * <p>
   * Written by the session's own thread only ({@link #dropFile} inside it, and the start and stop of the session), and read
   * by that thread before it stops the session. Volatile like the fields it sits beside, so a reader on another thread sees
   * either a session's set or none, never a set from a session that has already stopped.
   */
  private volatile     Set<Integer>                              cancelledCreates  = null;
  private final static PaginatedComponentFile                    RESERVED_SLOT     = new PaginatedComponentFile();
  /**
   * Decides whether the physical deletion of a dropped file has to be DEFERRED because a point-in-time snapshot
   * window still needs to read it (issue #6075, challenge C2). Installed by {@code LocalDatabase} and delegating to
   * {@code PageManager}; {@code null} on a file manager not attached to a database (tests, tooling), where nothing
   * can be snapshotting anyway.
   */
  private volatile DroppedFileHandler droppedFileHandler = null;
  /**
   * Runs in {@link #syncFile(int)} between reading the directory generation a file owes and forcing its directory (issue
   * #11932), so a test can put a rename of the file and its force into that window. {@code null} outside tests.
   */
  // @VisibleForTesting
  volatile Runnable beforeDirectoryForceForTesting = null;
  /** The threads whose drops are queued instead of deleted at once, see {@link #beginDeferringDrops()} (issue #14339). */
  private final        Set<Thread>                               deferringThreads  = ConcurrentHashMap.newKeySet();
  /**
   * The files that left this manager and are still on disk, by absolute path and in drop order (issue #14339). Guarded by this
   * object's monitor.
   */
  private final        Map<Path, PendingDrop>                    pendingDrops      = new LinkedHashMap<>();

  /** A queued deletion: of a component file, or of a side file this manager never held when {@code file} is null. */
  private static final class PendingDrop {
    private final ComponentFile file;
    /** True once a snapshot window took the deletion over: the window deletes the file, and must not be asked twice. */
    private       boolean       handedOver;

    private PendingDrop(final ComponentFile file) {
      this.file = file;
    }
  }

  @FunctionalInterface
  public interface DroppedFileHandler {
    /** @return true when the caller must NOT delete the file: an open snapshot window took the deletion over. */
    boolean deferDrop(ComponentFile file);
  }

  public static class FileChange {
    public final boolean create;
    public final int     fileId;
    public final String  fileName;

    public FileChange(final boolean create, final int fileId, final String fileName) {
      this.create = create;
      this.fileId = fileId;
      this.fileName = fileName;
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o)
        return true;
      if (!(o instanceof FileChange))
        return false;
      final FileChange that = (FileChange) o;
      return fileId == that.fileId;
    }

    @Override
    public int hashCode() {
      return Objects.hash(fileId);
    }
  }

  public static class FileManagerStats {
    public long maxOpenFiles;
    public long totalOpenFiles;
    public long syncedFiles;
  }

  public FileManager(final String path, final ComponentFile.MODE mode, final Set<String> supportedFileExt) {
    this(path, mode, supportedFileExt, null);
  }

  /**
   * @param path          primary database directory; created if missing.
   * @param extraScanPath optional secondary directory to scan for additional component files (e.g. paired
   *                      external-property buckets that have been tiered to a different disk via
   *                      {@code arcadedb.externalPropertyBucketPath}). May be null/empty.
   */
  public FileManager(final String path, final ComponentFile.MODE mode, final Set<String> supportedFileExt,
      final String extraScanPath) {
    this.mode = mode;

    final File dbDirectory = new File(path);
    if (!dbDirectory.exists()) {
      boolean created = dbDirectory.mkdirs();
      if (!created) {
        LogManager.instance().log(this, Level.SEVERE, "Cannot create the directory '%s'", null, dbDirectory);
        throw new IllegalArgumentException(String.format("Cannot create the directory '%s'", dbDirectory));
      }
    } else {
      if (!dbDirectory.canRead()) {
        LogManager.instance().log(this, Level.SEVERE, "The directory '%s' doesn't have the proper permissions", null, dbDirectory);
        throw new IllegalArgumentException(String.format("The directory '%s' doesn't have the proper permissions", dbDirectory));
      }

      scanDirectoryForComponentFiles(dbDirectory, supportedFileExt);
    }

    if (extraScanPath != null && !extraScanPath.isEmpty()) {
      final File extraDir = new File(extraScanPath);
      // COMPARED AS THE SAME DIRECTORY, NOT AS THE SAME PATH: ONE CAN BE RELATIVE AND THE OTHER NOT
      if (extraDir.exists() && extraDir.canRead() && !isSameDirectory(extraDir, dbDirectory))
        scanDirectoryForComponentFiles(extraDir, supportedFileExt);
    }
  }

  private static boolean isSameDirectory(final File one, final File other) {
    try {
      return Files.isSameFile(one.toPath(), other.toPath());
    } catch (final IOException e) {
      return one.getAbsoluteFile().equals(other.getAbsoluteFile());
    }
  }

  private void scanDirectoryForComponentFiles(final File dir, final Set<String> supportedFileExt) {
    final File[] entries = dir.listFiles();
    if (entries == null)
      return;
    for (final File f : entries) {
      // Compute the extension from the file name (not the full path) so a database directory containing dots
      // (e.g. /home/u/my.db/bucket1) doesn't accidentally find the dot in the directory name.
      final String fileName = f.getName();
      final int lastDot = fileName.lastIndexOf(".");
      if (lastDot < 0)
        continue;
      final String fileExt = fileName.substring(lastDot + 1);
      if (!supportedFileExt.contains(fileExt))
        continue;
      try {
        final ComponentFile file = new PaginatedComponentFile(f.getAbsolutePath(), mode);
        registerFile(file);
      } catch (final FileNotFoundException e) {
        LogManager.instance().log(this, Level.WARNING, "Cannot load file '%s'", null, f);
      }
    }
  }

  /**
   * Start recording changes in file system. Changes can be returned (before the end of the lock in database) with {@link #getRecordedChanges()}.
   * <p>
   * There is a single session per database and it is not re-entrant, so the check and the claim must be
   * atomic: two callers both told they started would each install their own list, and the loser's recorded
   * file creations would never be shipped to the followers (#5728).
   *
   * @return true if the recorded started and false if it was already started.
   */
  public synchronized boolean startRecordingChanges() {
    if (recordedChanges != null) {
      // Level-guarded because a contended HA caller polls this method until the session frees up.
      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance().log(this, Level.FINE,
            "startRecordingChanges denied: a session is already active with %d entries",
            null, recordedChanges.size());
      return false;
    }

    recordedChanges = new ArrayList<>();
    unshippedCreates = new LinkedHashMap<>();
    recordedRenames = new LinkedHashMap<>();
    cancelledCreates = null;
    recordingThread = Thread.currentThread();
    LogManager.instance().log(this, Level.FINE,
        "startRecordingChanges: new session begun on thread '%s'", null, Thread.currentThread().getName());
    return true;
  }

  /**
   * Tells apart the two reasons {@link #startRecordingChanges()} can refuse. A caller nested inside its own
   * session may proceed, because the frame that opened the session still owns the recorded changes and will
   * act on them; a caller facing a session opened by a different thread has no such guarantee and must wait
   * for its own. Conflating the two let an HA leader apply a schema change locally and replicate nothing
   * (#5728).
   *
   * @return true when the active session was opened by the calling thread
   */
  public synchronized boolean isRecordingChangesOnCurrentThread() {
    return recordedChanges != null && recordingThread == Thread.currentThread();
  }

  public List<FileChange> getRecordedChanges() {
    return recordedChanges;
  }

  /**
   * The file ids the active session created and dropped again, whose create is therefore no longer among
   * {@link #getRecordedChanges()} (issue #10569). A replicator uses them to leave out of the session's entry the WAL that
   * wrote only into such files.
   *
   * @return the cancelled creates, or {@code null} when no session is open or none was cancelled
   */
  public Set<Integer> getCancelledCreates() {
    final Set<Integer> cancelled = cancelledCreates;
    return cancelled != null ? Collections.unmodifiableSet(cancelled) : null;
  }

  /**
   * Hands over the creates recorded since the previous call and starts a fresh batch (issue #6142).
   * <p>
   * The incremental counterpart of {@link #getRecordedChanges()} for a caller that ships the session's payload in
   * instalments: each call answers "created since your last one", so a whole session costs one pass over its file
   * creations rather than one pass per instalment. See {@link #unshippedCreates} for why re-deriving it from the
   * cumulative list, or indexing into that list, is not equivalent.
   * <p>
   * CONSUMING, so exactly one consumer per session may call it - today that is the HA schema-instalment producer -
   * and the returned map is the caller's to keep. What it hands over is what the followers must be told to create
   * BEFORE the pages of this instalment land in them; the cumulative list stays untouched and still describes the
   * whole session, which is what the session's final entry is built from.
   *
   * @return the creates, in registration order; empty when no session is open or nothing was created since the
   *     previous call
   */
  public synchronized Map<Integer, String> drainRecordedCreates() {
    final Map<Integer, String> drained = unshippedCreates;
    if (drained == null || drained.isEmpty())
      // A fresh empty map is not installed on the null branch: no session is open, so there is nothing to collect
      // into and startRecordingChanges will install one when there is.
      return Collections.emptyMap();

    unshippedCreates = new LinkedHashMap<>();
    return drained;
  }

  public synchronized void stopRecordingChanges() {
    if (recordedChanges != null && LogManager.instance().isLoggable(this, Level.FINE)) {
      final StringBuilder dump = new StringBuilder();
      for (final FileChange c : recordedChanges) {
        if (!dump.isEmpty())
          dump.append(", ");
        dump.append(c.create ? "+" : "-").append(c.fileId).append(":'").append(c.fileName).append("'");
      }
      LogManager.instance().log(this, Level.FINE,
          "stopRecordingChanges on thread '%s': %d entries [%s]",
          null, Thread.currentThread().getName(), recordedChanges.size(), dump.toString());
    }
    recordedChanges = null;
    unshippedCreates = null;
    recordedRenames = null;
    cancelledCreates = null;
    recordingThread = null;
  }

  /**
   * Records, in the active session, that the file {@code fileId} now belongs to the component {@code newComponentName}
   * (issue #9762). A type rename moves its bucket and index files one by one inside the session that publishes it (issue
   * #15037), and the renames reach the session through here rather than from the file layer. Under HA the session ships them in
   * its {@code SCHEMA_ENTRY}, so a follower moves the same files before it loads a schema that names them by their new names.
   * <p>
   * A no-op when no session is open: an embedded database has nothing to ship, and its schema is saved by the same frame.
   * A second rename of the same file in one session replaces the first, the last name being the one the schema names.
   */
  public synchronized void recordRename(final int fileId, final String newComponentName) {
    final Map<Integer, String> renames = recordedRenames;
    if (renames == null)
      return;
    // A file this session created and no instalment announced yet (#6142): no other node holds it, so it is announced under the
    // name it has now. Shipped as a rename beside the create, a follower was asked to move a file it did not have (issue #14585)
    if (unshippedCreates != null && unshippedCreates.containsKey(fileId))
      refreshRecordedFileName(fileIdMap.get(fileId));
    else
      renames.put(fileId, newComponentName);
  }

  /**
   * The renames recorded in the active session by {@link #recordRename}, file id to new component name, in recording
   * order. A copy; empty when no session is open or nothing was renamed.
   */
  public synchronized Map<Integer, String> getRecordedRenames() {
    final Map<Integer, String> renames = recordedRenames;
    return renames == null || renames.isEmpty() ? Collections.emptyMap() : new LinkedHashMap<>(renames);
  }

  /**
   * Forces to disk every data file written, created or renamed since its last successful fsync (issue #8626), and the
   * directory of every created or renamed one. A file that nothing touched since then is skipped: it has nothing left
   * to persist, and the WAL about to be deleted protects nothing in it.
   * <p>
   * The calls are SERIALIZED: a sync claims a file's pending state before it forces it, so a concurrent caller (a clean
   * close racing the WAL rotation timer) would otherwise find the file clean and return {@code true} while the first
   * fsync is still in flight and may still fail. A failed sync gives the state back, so the next caller forces the file
   * itself. A file whose channel is already closed (dropped, or closing with the database) is skipped and keeps its
   * state: nothing can be forced through it any more.
   * <p>
   * The directory fsync is best effort, as in {@link FileUtils#forceDirectory} (a no-op on Windows), and never fails the
   * sync: the file content is already on disk.
   *
   * @return {@code true} when every file that needed it was fsynced; {@code false} when any fsync failed (#4934). After a
   *     failed fsync the OS may have DROPPED the dirty pages (fsyncgate semantics), so the callers that were
   *     about to delete the WAL protecting that data must preserve it instead: the clean-close path keeps
   *     the WAL and the lock file so the next open recovers, and the runtime WAL-rotation path skips the
   *     drop and retries on the next pass.
   */
  public boolean syncFiles() {
    syncLock.lock();
    try {
      return syncFilesSerialized();
    } finally {
      syncLock.unlock();
    }
  }

  /**
   * Forces ONE file to disk when it was written, created or renamed since its last successful fsync, and its directory
   * when the file was created or renamed (issue #11805). For a writer that owes the durability of its own file only: the
   * other files keep what they owe for the next {@link #syncFiles()}.
   * <p>
   * NOT serialized with {@link #syncFiles()} (issue #11932): a pass forces every file the database wrote, several
   * hundred after a schema change, and a writer of one file waiting for all of it took seconds. The race that
   * serialization prevents is per file, and {@link PaginatedComponentFile#forceIfModified()} serializes the claim and the
   * fsync of each file: this call waits only when a pass is forcing this very file, and sees its outcome. The pass forces
   * the directories after every file, so a file it already forced may still owe its directory entry: forced here then.
   *
   * @return {@code true} when the file is durable (or is not a paginated file of this database any more); {@code false}
   *     when its fsync failed
   */
  public boolean syncFile(final int fileId) {
    if (!(fileIdMap.get(fileId) instanceof PaginatedComponentFile pcf))
      return true;

    try {
      final int synced = pcf.forceIfModified();
      if (synced != PaginatedComponentFile.SYNC_CLEAN)
        syncedFiles.incrementAndGet();
      // Whether this call forced the metadata or a pass did and has not reached the directories yet: read before the
      // directory force, so a rename forced meanwhile stays owed. Acknowledged only when the directory force succeeded:
      // a failed one stays owed for the next caller, and the sync itself still does not fail on it
      final long owed = pcf.directorySyncOwed();
      if (owed != 0L) {
        final Runnable beforeDirectoryForce = beforeDirectoryForceForTesting;
        if (beforeDirectoryForce != null)
          beforeDirectoryForce.run();
        final File parent = pcf.getOSFile().getAbsoluteFile().getParentFile();
        // A platform without directory fsync, or fsync off, owes nothing to retry
        if (parent != null && (FileUtils.forceDirectory(parent.toPath()) || FileUtils.directoryForceSkipped()))
          pcf.directorySynced(owed);
      }
      return true;
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on syncing file '%s' to disk", e, pcf.getFileName());
      return false;
    }
  }

  private boolean syncFilesSerialized() {
    boolean allSynced = true;
    Set<Path> directoriesToSync = null;
    List<PaginatedComponentFile> owingTheirDirectory = null;
    long[] owedGenerations = null;
    Path[] owedDirectories = null;
    for (final ComponentFile f : fileNameMap.values()) {
      if (f instanceof PaginatedComponentFile pcf) {
        try {
          // #8626: ONLY THE FILES WRITTEN, CREATED OR RENAMED SINCE THEIR LAST SUCCESSFUL FSYNC. THOSE ARE EXACTLY THE
          // ONES THE WAL ABOUT TO BE DELETED STILL PROTECTS: A FILE SYNCED BY A PREVIOUS PASS AND NOT WRITTEN SINCE HAS
          // NOTHING LEFT TO PERSIST, AND FORCING IT ANYWAY STILL COSTS A DEVICE CACHE FLUSH PER FILE
          final int synced = pcf.forceIfModified();
          if (synced != PaginatedComponentFile.SYNC_CLEAN)
            syncedFiles.incrementAndGet();
          // A CREATED OR RENAMED FILE IS REACHABLE AFTER A POWER LOSS ONLY IF ITS DIRECTORY ENTRY IS DURABLE TOO, WHICH AN
          // FSYNC OF THE FILE ITSELF DOES NOT PROMISE. ONE FSYNC PER DIRECTORY, HOWEVER MANY FILES. #11932: ALSO A FILE A
          // syncFile() FORCED AND WHOSE DIRECTORY IT HAS NOT FORCED YET: THIS PASS CANNOT REPORT IT DURABLE WITHOUT IT
          final long owed = pcf.directorySyncOwed();
          if (owed != 0L) {
            final File parent = pcf.getOSFile().getAbsoluteFile().getParentFile();
            if (parent != null) {
              if (directoriesToSync == null) {
                directoriesToSync = new HashSet<>();
                owingTheirDirectory = new ArrayList<>();
                owedGenerations = new long[16];
                owedDirectories = new Path[16];
              } else if (owingTheirDirectory.size() == owedGenerations.length) {
                owedGenerations = Arrays.copyOf(owedGenerations, owedGenerations.length * 2);
                owedDirectories = Arrays.copyOf(owedDirectories, owedDirectories.length * 2);
              }
              final Path directory = parent.toPath();
              directoriesToSync.add(directory);
              owedGenerations[owingTheirDirectory.size()] = owed;
              owedDirectories[owingTheirDirectory.size()] = directory;
              owingTheirDirectory.add(pcf);
            }
          }
        } catch (final IOException e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on syncing file '%s' to disk", e, f.getFileName());
          allSynced = false;
        }
      }
    }

    if (directoriesToSync != null) {
      Set<Path> notForced = null;
      for (final Path dir : directoriesToSync)
        if (!FileUtils.forceDirectory(dir) && !FileUtils.directoryForceSkipped()) {
          if (notForced == null)
            notForced = new HashSet<>();
          notForced.add(dir);
        }
      // #11932: EACH FILE ACKNOWLEDGES THE GENERATION READ BEFORE THE DIRECTORY FORCE, NOT WHATEVER IT OWES BY NOW, AND
      // ONLY WHEN ITS DIRECTORY WAS FORCED: A FAILED ONE STAYS OWED FOR THE NEXT PASS (STILL BEST EFFORT: NEVER A FAILURE)
      for (int i = 0; i < owingTheirDirectory.size(); i++)
        if (notForced == null || !notForced.contains(owedDirectories[i]))
          owingTheirDirectory.get(i).directorySynced(owedGenerations[i]);
    }

    return allSynced;
  }

  /**
   * Makes the next {@link #syncFiles()} force every data file, metadata included, whatever this session writes. Called
   * before recovery replays the WAL of an unclean shutdown: which of the crashed process's writes reached the disk is
   * unknown, so no file can be trusted to be settled (issue #8626).
   */
  public void markAllFilesUnsynced() {
    for (final ComponentFile f : fileNameMap.values())
      if (f instanceof PaginatedComponentFile pcf)
        pcf.markUnsynced();
  }

  public synchronized void close() {
    for (final ComponentFile f : fileNameMap.values())
      f.close();

    // QUEUED FILES STAY ON DISK. ONE A SNAPSHOT WINDOW TOOK OVER IS STILL READ BY IT, AND THE WINDOW CLOSES IT
    for (final PendingDrop drop : pendingDrops.values())
      if (drop.file != null && !drop.handedOver)
        drop.file.close();

    files.clear();
    fileNameMap.clear();
    fileIdMap.clear();
    pendingDrops.clear();
  }

  /** Installs the snapshot-aware deletion policy for dropped files (issue #6075). */
  public void setDroppedFileHandler(final DroppedFileHandler handler) {
    this.droppedFileHandler = handler;
  }

  @FunctionalInterface
  public interface FileSetOperation<T> {
    T execute() throws IOException;
  }

  /**
   * Runs {@code operation} holding the monitor {@link #dropFile} and {@link #getOrCreateFile} take, so the registered
   * file set cannot change underneath it.
   * <p>
   * The snapshot t0 barrier (issue #6075) uses this to close a TOCTOU window that would otherwise defeat the whole
   * deferred-deletion mechanism: it lists the files it is about to snapshot and only THEN publishes the window, and
   * {@code PageManager.deferFileDrop} keeps a dropped file alive only for windows that are already published. A
   * {@code dropFile} landing in that gap - which index compaction can do at any moment, since it takes no database
   * lock - would delete a file the snapshot had just claimed. Holding this monitor across list-and-publish makes the
   * two mutually exclusive. Lock ORDER matters and is the same on both paths: this monitor first, then
   * {@code PageManager}'s snapshot registry lock.
   */
  public synchronized <T> T executeWithFileSetLocked(final FileSetOperation<T> operation) throws IOException {
    return operation.execute();
  }

  /**
   * Drops the file at {@code fileId} and reports whether there was one to drop.
   * <p>
   * The check and the drop happen inside the SAME {@code synchronized} block deliberately (issue #6189 review): a
   * caller that wants to know whether IT was the one that actually removed the file - rather than racing another
   * dropper and finding it already gone - needs that answer atomically with the removal, not from a separate
   * {@code existsFile} check beforehand, which a concurrent dropper could invalidate in the gap between the two
   * calls.
   * <p>
   * On a thread that defers its drops ({@link #beginDeferringDrops()}) everything happens as usual but the deletion: the file
   * is forced to disk, since no later {@link #syncFiles()} reaches it, and queued for {@link #deletePendingDrops()}. A file
   * that cannot be forced is not dropped: it would be left incomplete if the drop is never published.
   * <p>
   * So the file can still be on disk when this returns, and also when an open snapshot window took it over. {@link #isPendingDrop(Path)}
   * tells the first case.
   *
   * @return {@code true} if a file was there and this call removed it; {@code false} if the id already did not
   * resolve to anything, in which case this call did nothing
   */
  public boolean dropFile(final int fileId) throws IOException {
    final boolean deferred = isDeferringDrops();
    // Outside the monitor, which an fsync must not hold
    if (deferred && !syncFile(fileId))
      throw new IOException("Cannot drop file with id " + fileId + ": it could not be forced to disk");

    final ComponentFile file;
    synchronized (this) {
      // Drop the file on disk FIRST, then update the maps. If drop() throws, every map is left untouched
      // so the file id stays fully resolvable and the caller can retry; clearing fileIdMap up front would
      // strand the entry in fileNameMap/files (a partial, unretryable state) on failure (issue #4711).
      // This intentionally holds the monitor across the drop() I/O so the map mutations stay atomic with
      // the delete; dropFile is a rare DDL operation, so briefly blocking concurrent registerFile is fine.
      file = fileIdMap.get(fileId);
      if (file != null) {
        // #6075 (challenge C2): while a snapshot window is open the file is kept alive and its deletion deferred to
        // the close of the last window that needs it, so LSM and vector index compaction can keep dropping files
        // during a backup instead of being postponed for its whole duration. The file leaves this manager either
        // way - the LIVE database must see it as gone immediately.
        final DroppedFileHandler handler = droppedFileHandler;
        // Raised here as well as inside drop() so the deferred branch - where the physical delete is postponed but
        // the file has still left this manager - reads as dropped to a writer racing it (issue #7363). Before the
        // drop, so no window exists in which the file is being removed and does not say so.
        file.markDropped();
        if (deferred)
          pendingDrops.put(toQueuePath(Path.of(file.getFilePath())), new PendingDrop(file));
        else if (handler == null || !handler.deferDrop(file))
          file.drop();

        fileIdMap.remove(fileId);
        files.set(fileId, null);
        unregisterName(file);
        modificationCount.incrementAndGet();

        final FileChange entry = new FileChange(false, fileId, file.getFileName());
        if (recordedChanges != null) {
          // Mirrors the cancellation below on the consumable queue (issue #6142). Unconditional because the two
          // outcomes need the same thing: a create still queued is cancelled, and one already drained - or one from
          // before the session - is simply not there. What an instalment ALREADY announced is not this map's
          // business; the shipper keeps its own record of that so the session's final entry can retire it.
          if (unshippedCreates != null)
            unshippedCreates.remove(fileId);

          final int recorded = recordedChanges.indexOf(entry);
          if (recorded > -1 && !recordedChanges.get(recorded).create) {
            // ALREADY ANNOUNCED BY recordDeferredDrop (issue #11240): the session's entry carries this drop already
            LogManager.instance().log(this, Level.FINE,
                "dropFile fileId=%d was announced ahead of the drop (componentName='%s', fileName='%s')",
                null, fileId, file.getComponentName(), file.getFileName());
          } else if (recorded > -1) {
            recordedChanges.remove(recorded);
            if (cancelledCreates == null)
              cancelledCreates = new HashSet<>();
            cancelledCreates.add(fileId);
            LogManager.instance().log(this, Level.FINE,
                "dropFile fileId=%d cancels prior CREATE entry (componentName='%s', fileName='%s')",
                null, fileId, file.getComponentName(), file.getFileName());
            // JUST ADDED: REMOVE THE ENTRY
          } else {
            recordedChanges.add(entry);
            LogManager.instance().log(this, Level.FINE,
                "recorded DROP fileId=%d fileName='%s' componentName='%s'",
                null, fileId, file.getFileName(), file.getComponentName());
          }
        }
      }
    }
    return file != null;
  }

  /**
   * Frees the component name of a dropped file. Two files can carry one name, so the name is freed by identity, and a file that
   * still carries it takes it over: {@link #syncFiles()} reaches a file through its name only (issue #14339).
   */
  private void unregisterName(final ComponentFile file) {
    unregisterName(file, file.getComponentName());
  }

  private void unregisterName(final ComponentFile file, final String name) {
    if (fileNameMap.get(name) != file)
      return;

    for (int i = files.size() - 1; i > -1; --i) {
      final ComponentFile other = files.get(i);
      if (other != null && other != file && name.equals(other.getComponentName())) {
        fileNameMap.replace(name, file, other);
        return;
      }
    }
    fileNameMap.remove(name, file);
  }

  /**
   * From here to {@link #endDeferringDrops()}, the files the CALLING THREAD drops leave this manager at once but stay on disk,
   * queued until {@link #deletePendingDrops()} (issue #14339): a schema change deletes them only after the schema that no
   * longer names them is on disk. The drops of other threads, a compaction for one, still delete at once.
   * <p>
   * Not counted: the first {@link #endDeferringDrops()} ends it, so only the outermost frame calls the pair.
   */
  public void beginDeferringDrops() {
    deferringThreads.add(Thread.currentThread());
  }

  /** Ends what {@link #beginDeferringDrops()} started. The files already queued stay queued. */
  public void endDeferringDrops() {
    deferringThreads.remove(Thread.currentThread());
  }

  private boolean isDeferringDrops() {
    return deferringThreads.contains(Thread.currentThread());
  }

  /**
   * Deletes a file that belongs to a component but was never registered here, or queues it when the calling thread defers its
   * drops: {@link #isPendingDrop(Path)} tells whether it is. A file that does not exist is neither an error nor queued.
   *
   * @throws IOException when the file cannot be deleted now. A queued one that cannot be deleted later is only logged and kept queued
   */
  public void deleteSideFile(final Path path) throws IOException {
    if (!isDeferringDrops())
      Files.deleteIfExists(path);
    else if (!Files.notExists(path, LinkOption.NOFOLLOW_LINKS))
      synchronized (this) {
        // Absent only: a component file queued under this path must keep its entry, which knows its id and closes it
        pendingDrops.putIfAbsent(toQueuePath(path), new PendingDrop(null));
      }
  }

  public synchronized boolean hasPendingDrops() {
    return !pendingDrops.isEmpty();
  }

  /** The queued files in drop order, as absolute and normalized paths. A copy. */
  public synchronized List<Path> getPendingDrops() {
    return new ArrayList<>(pendingDrops.keySet());
  }

  /** The ids of the queued component files. A copy; a side file has no id and is not in it. */
  public synchronized Set<Integer> getPendingDropFileIds() {
    final Set<Integer> fileIds = new HashSet<>();
    for (final PendingDrop drop : pendingDrops.values())
      if (drop.file != null)
        fileIds.add(drop.file.getFileId());
    return fileIds;
  }

  /** Whether a queued component file carries {@code componentName}. */
  public synchronized boolean isPendingDrop(final String componentName) {
    for (final PendingDrop drop : pendingDrops.values())
      if (drop.file != null && drop.file.getComponentName().equals(componentName))
        return true;
    return false;
  }

  /** Whether the file at {@code path}, component or side file, is queued. */
  public synchronized boolean isPendingDrop(final Path path) {
    return pendingDrops.containsKey(toQueuePath(path));
  }

  /** Takes a side file out of the queue without deleting it: another file is about to take its path. */
  public synchronized void forgetSideFile(final Path path) {
    final Path queuePath = toQueuePath(path);
    final PendingDrop drop = pendingDrops.get(queuePath);
    if (drop != null && drop.file == null)
      pendingDrops.remove(queuePath);
  }

  /**
   * Deletes the queued files. One that cannot be deleted stays queued for the next call, and so does one an open snapshot window
   * took over, until the window has deleted it: {@link #isPendingDrop(Path)} tells which ones are left.
   *
   * @return true when nothing is queued any more, whatever other threads queued meanwhile included
   */
  public boolean deletePendingDrops() {
    // One file per hold of the monitor, as dropFile() does, so a long queue does not block the other users of this manager
    for (final Path path : getPendingDrops()) {
      synchronized (this) {
        final PendingDrop drop = pendingDrops.get(path);
        if (drop == null || !deletePendingDrop(path, drop))
          continue;
        pendingDrops.remove(path);
      }
      FailPoints.hit(FailPoints.SCHEMA_AFTER_FILE_DELETED);
    }
    return !hasPendingDrops();
  }

  /** @return true when the file is gone */
  private boolean deletePendingDrop(final Path path, final PendingDrop drop) {
    try {
      if (drop.file == null) {
        Files.deleteIfExists(path);
        return true;
      }

      if (!drop.handedOver) {
        final DroppedFileHandler handler = droppedFileHandler;
        if (handler == null || !handler.deferDrop(drop.file)) {
          drop.file.drop();
          return true;
        }
        drop.handedOver = true;
      }
      return Files.notExists(path, LinkOption.NOFOLLOW_LINKS);
    } catch (final NoSuchFileException e) {
      return true;
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot delete the dropped file '%s': the deletion will be retried", e, path);
      return false;
    }
  }

  private static Path toQueuePath(final Path path) {
    return path.toAbsolutePath().normalize();
  }

  /**
   * <b>Must stay lock-free, and must stay callable after {@link #close} (#5636.)</b> {@code Profiler.toJSON()} reads
   * this while holding its own monitor, which a closing database can be waiting on, so a lock taken here would sit on
   * the other side of that wait. Note this is deliberately NOT {@code synchronized}, unlike {@link #getFiles()} just
   * below.
   * <p>
   * The close-tolerance half is not theoretical: {@code LocalDatabase.kill()} closes this file manager well before it
   * reaches {@code Profiler.unregisterDatabase}, so a scrape landing in that window reads a CLOSED manager on a
   * still-registered database. Returning zeros there is fine - these feed gauges, so the reading dips for one scrape -
   * but throwing would take the whole snapshot down, and {@code toJSON()} has no try/catch by design.
   */
  public FileManagerStats getStats() {
    final FileManagerStats stats = new FileManagerStats();
    stats.maxOpenFiles = maxFilesOpened.get();
    stats.totalOpenFiles = fileIdMap.size();
    stats.syncedFiles = syncedFiles.get();
    return stats;
  }

  /**
   * A snapshot of the file table, indexed by file id. A slot that holds no file is {@code null}: the one of a dropped file, and
   * the one {@link #newFileId()} reserved for a component that has not opened its file yet or never did (it failed to open it,
   * issue #11593). The placeholder of a reserved slot is never handed out, so every entry is a file with a name or {@code null}.
   */
  public synchronized List<ComponentFile> getFiles() {
    final int size = files.size();
    final ComponentFile[] snapshot = new ComponentFile[size];
    for (int i = 0; i < size; i++) {
      final ComponentFile file = files.get(i);
      snapshot[i] = file == RESERVED_SLOT ? null : file;
    }
    return Collections.unmodifiableList(Arrays.asList(snapshot));
  }

  /**
   * Monotonically increasing counter that bumps on every file registration and drop. Callers can
   * cache the value, compare on later entries, and skip the {@link #getFiles()} walk when it is
   * unchanged since the last observation. This is a content-version proxy, not a wall-clock value
   * - rollback is not possible, but a wraparound after 2^63 mutations is not a concern in practice.
   */
  public long getModificationCount() {
    return modificationCount.get();
  }

  public boolean existsFile(final int fileId) {
    return fileIdMap.containsKey(fileId);
  }

  public ComponentFile getFile(final int fileId) {
    final ComponentFile f = fileIdMap.get(fileId);
    if (f == null)
      throw new IllegalArgumentException("File with id " + fileId + " was not found");

    return f;
  }

  /**
   * Same lookup as {@link #getFile(int)} but answering {@code null} instead of throwing, for a caller that has to
   * tolerate a file disappearing under it - the async flush thread, which resolves a file id long after the
   * transaction that queued the page and can legitimately find it dropped by an index compaction meanwhile
   * (issue #7363).
   *
   * @return the file registered under {@code fileId}, or {@code null} when nothing is
   */
  public ComponentFile getFileIfExists(final int fileId) {
    return fileIdMap.get(fileId);
  }

  /**
   * Looks up an already-registered file by the component name it is registered under, creating nothing.
   * This is the read-only half of {@link #getOrCreateFile(String, String, ComponentFile.MODE)}, and the
   * difference matters to a caller that has to decide which <em>file id</em> to build a component on:
   * {@code getOrCreateFile} is keyed by component name, so a component that allocated a fresh id and only
   * then asked for its file would be handed this one instead, and would go on addressing pages of an id
   * that is not the file it holds.
   *
   * @return the registered file, or {@code null} when no file is registered under that component name
   */
  public ComponentFile getFileByComponentName(final String componentName) {
    return fileNameMap.get(componentName);
  }

  /**
   * Returns the file registered under {@code fileName}, opening and registering one at {@code filePath} when there
   * is none. This is the by-<em>name</em> half of the pair; {@link #getOrCreateFile(int, String)} is the by-id one.
   * <p>
   * <b>The mode is a request the caller is entitled to, not a hint (issue #6340.)</b> On a hit this used to hand
   * the registered file back whatever mode it carried, which is the third member of the family the by-name id
   * check (#6283) and the by-id name check (#6314) closed: the caller asks for one thing and is handed another.
   * The direction that matters is the quiet one - a caller asking for {@code READ_ONLY} and being given a
   * {@code READ_WRITE} file gets a WEAKER guarantee than it asked for, with nothing anywhere saying so, and
   * mode is the one file property whose whole purpose is to be a guarantee.
   * <p>
   * Reopening the file to satisfy the request is deliberately not what happens instead. The mode selects the
   * {@code RandomAccessFile} open string ({@code PaginatedComponentFile.open}) and a registered file is shared by
   * every component addressing it, so "upgrading" one would change the channel under readers that had asked for
   * the narrower one - trading a loud refusal for a silent widening, which is the very shape being removed here.
   * <p>
   * <b>Nothing reaches this today, and that is a statement rather than an assumption.</b> This overload has
   * exactly one caller, {@code PaginatedComponent}'s constructor, and a hit on it survives the file-id guard
   * there only when the component was deliberately built on the registered file's own id - which today means
   * {@code TimeSeriesTagDictionary}'s build-on-an-existing-file constructor, and that one now takes the mode
   * from the file too ({@link ComponentFile#getMode()}). Every other component reaches this on the miss path,
   * where the file is opened with the mode asked for and agrees by construction. The guard is what keeps the
   * next caller from having to re-derive that.
   *
   * @throws IllegalStateException when a file is already registered under {@code fileName} in a different mode
   */
  public ComponentFile getOrCreateFile(final String fileName, final String filePath, final ComponentFile.MODE mode)
      throws IOException {
    ComponentFile file = fileNameMap.get(fileName);
    if (file != null)
      return checkModeMatches(file, mode);

    synchronized (this) {
      file = fileNameMap.get(fileName);
      if (file != null)
        return checkModeMatches(file, mode);

      file = new PaginatedComponentFile(filePath, mode);
      registerFile(file);
      recordCreate(file);

      return file;
    }
  }

  /**
   * The by-<em>id</em> mirror of {@link #getOrCreateFile(String, String, ComponentFile.MODE)}, and it has the same
   * hazard: it is keyed by the id alone, so an id that is already registered hands that file back whatever
   * {@code filePath} the caller asked for, and the caller then goes on using a file that is not the one it named.
   * The by-name half of that pair was closed at the component layer by issue #6283; this one is closed here
   * (issue #6314), so the guarantee "the file you get back is the file you asked for" belongs to
   * {@code FileManager} for both keys rather than to whichever caller remembered to check.
   * <p>
   * A caller that has to tell "already applied" apart from "diverged" still needs its own branch on the two, and
   * the HA follower's {@code ArcadeStateMachine.createNewFiles} has one: a matching name is an idempotent replay
   * it skips, a differing one is a file-id space that has diverged from the leader's, which it turns into the
   * quarantine-and-resync path (issue #6063). This check therefore fires for nobody today; it is what makes the
   * next caller not have to re-derive that reasoning. It throws the same {@link SchemaException} that caller does,
   * so a caller that does reach it is classified exactly as it would have classified itself.
   *
   * @throws SchemaException when {@code fileId} is already registered under a different file name
   */
  public ComponentFile getOrCreateFile(final int fileId, final String filePath) throws IOException {
    ComponentFile file = fileIdMap.get(fileId);
    if (file != null)
      return checkFileNameMatches(file, filePath);

    synchronized (this) {
      file = fileIdMap.get(fileId);
      if (file == null) {
        // Before the file is opened, which creates it on disk
        checkIdIsNotPendingDrop(fileId, filePath);
        file = new PaginatedComponentFile(filePath, mode);
        registerFile(file);
        recordCreate(file);
      } else
        checkFileNameMatches(file, filePath);

      return file;
    }
  }

  /**
   * Asserts that an already-registered file is the one the caller named. The comparison is on the file name and
   * not on the whole path: the id, page size, version and extension a component addresses its file through all
   * live in that name, while the directory prefix is the database path both sides already share.
   */
  private static ComponentFile checkFileNameMatches(final ComponentFile file, final String filePath) {
    final String requestedName = new File(filePath).getName();
    if (!file.getFileName().equals(requestedName))
      throw new SchemaException(
          "File id " + file.getFileId() + " is already registered as '" + file.getFileName() + "' but was requested as '"
              + requestedName + "' ('" + filePath + "')");
    return file;
  }

  /**
   * Asserts that an already-registered file is open in the mode the caller asked for (issue #6340). Thrown as an
   * {@link IllegalStateException} and not as the {@link SchemaException} its by-id sibling above raises, because the
   * two say different things: a file name that does not match is a file-id space that has diverged from the
   * leader's, which the HA follower turns into a quarantine-and-resync, while a mode that does not match is a caller
   * asking for a guarantee the shared file cannot give it - a programming error on the same footing as the file-id
   * and page-size guards in {@code PaginatedComponent}, which is this overload's only caller and which throws
   * exactly this.
   */
  private static ComponentFile checkModeMatches(final ComponentFile file, final ComponentFile.MODE mode) {
    if (file.getMode() != mode)
      throw new IllegalStateException(
          "File '" + file.getFileName() + "' is already open in mode " + file.getMode() + " but was requested in mode "
              + mode + " ('" + file.getFilePath() + "')");
    return file;
  }

  /**
   * Records a file creation in the active session, in both of the forms a consumer can ask for it: the cumulative
   * {@link #recordedChanges} log and the consumable {@link #unshippedCreates} queue (issue #6142). Called from the
   * two {@code getOrCreateFile} overloads while they hold this monitor, so the two views cannot disagree.
   * <p>
   * EVERY CREATE MUST COME THROUGH HERE. A new creation path that appends to {@code recordedChanges} directly would
   * leave the queue short by exactly that file, and the symptom is not local: the instalment that should have
   * announced it never does, the followers never create it, and the pages that land in it afterwards are applied
   * against a file only the leader has. Adding an entry to the cumulative log is therefore not a substitute for
   * calling this method, and there is deliberately no other writer of either structure ({@link #dropFile} records
   * the matching removal, and nothing outside this class mutates them).
   */
  private void recordCreate(final ComponentFile file) {
    if (recordedChanges == null)
      return;

    recordedChanges.add(new FileChange(true, file.getFileId(), file.getFileName()));
    if (unshippedCreates != null)
      unshippedCreates.put(file.getFileId(), file.getFileName());

    LogManager.instance().log(this, Level.FINE,
        "recorded CREATE fileId=%d fileName='%s' componentName='%s'",
        null, file.getFileId(), file.getFileName(), file.getComponentName());
  }

  /**
   * Announces in the active recording session the drop of {@code fileId}, which happens only later (issue #11240): an HA
   * compaction keeps the file it replaces until the entry publishing the replacement is accepted, so a leader that loses
   * the entry still has it, while the entry must tell the other nodes to drop it. The later {@link #dropFile} finds the
   * announcement and records nothing more. A no-op outside a session, or for a file this manager does not hold.
   */
  public synchronized void recordDeferredDrop(final int fileId) {
    if (recordedChanges == null)
      return;
    final ComponentFile file = fileIdMap.get(fileId);
    if (file == null)
      return;
    final FileChange entry = new FileChange(false, fileId, file.getFileName());
    if (!recordedChanges.contains(entry))
      recordedChanges.add(entry);
  }

  /**
   * The id {@link #newFileId()} hands out next when it is past the slot after the highest file this manager holds, i.e.
   * when the highest ids belong to files dropped in this session, otherwise -1 (issue #11240). The schema persists it, so a
   * reopen, which rebuilds the slots from the files on disk, does not hand a dropped id out again: a node that still holds
   * a file under that id would refuse the new file under it.
   */
  public synchronized int getNextFileIdPastDroppedFiles() {
    for (int i = files.size() - 1; i > -1; --i)
      if (files.get(i) != null)
        return i == files.size() - 1 ? -1 : files.size();
    return files.isEmpty() ? -1 : files.size();
  }

  /** The id {@link #newFileId()} would hand out now, without reserving it. */
  public synchronized int getNextFileId() {
    return files.size();
  }

  /**
   * Reserves every id below {@code nextFileId} as used, so {@link #newFileId()} never hands one out again, whether or not a
   * file holds it now (issue #11240). Read back from the schema at open, see {@link #getNextFileIdPastDroppedFiles()}.
   */
  public synchronized void reserveFileIdsBelow(final int nextFileId) {
    while (files.size() < nextFileId)
      files.add(null);
  }

  /**
   * Reserves the next file id. The slot holds a placeholder until the component opens its file, and stays reserved, with no
   * file behind it, when the component that asked for it fails to open its file - the loser of two transactions creating the
   * same super-node stripe bucket at once (issue #11593). {@link #getFiles()} lists such a slot as empty.
   */
  public synchronized int newFileId() {
//    // LOOK FOR AN HOLE
//    for (int i = 0; i < files.size(); ++i) {
//      if (files.get(i) == null) {
//        files.set(i, RESERVED_SLOT);
//        return i;
//      }
//    }
//
    files.add(RESERVED_SLOT);
    return files.size() - 1;
  }

  /**
   * Registers a file under the component name it carries now, after it was moved on disk with no component built on it: the open
   * that moves the files of an interrupted type rename back (issue #15775). By identity, as two files can carry one name, the
   * leftover of a dropped type among them: {@link #renameFile(String, String)} would give the new name to whichever of the two
   * held the former one. A file that still carries the former name takes it over.
   */
  public synchronized void renamedFile(final ComponentFile file, final String formerComponentName) {
    unregisterName(file, formerComponentName);
    fileNameMap.put(file.getComponentName(), file);
  }

  public void renameFile(final String oldName, final String newName) {
    final ComponentFile file = fileNameMap.remove(oldName);
    if (file == null) {
      // Lookup miss: callers may pass a full file path (e.g. PaginatedComponent.removeTempSuffix)
      // even though fileNameMap is keyed by component name. The fileNameMap stays consistent in
      // that case (component name unchanged) but recordedChanges entries that snapshotted the
      // pre-rename file name are NOT updated.
      LogManager.instance().log(this, Level.FINE,
          "renameFile: lookup miss oldName='%s' newName='%s' (recordedChanges%s)",
          null, oldName, newName, recordedChanges != null ? " ACTIVE" : " inactive");
      return;
    }

    fileNameMap.put(newName, file);
    LogManager.instance().log(this, Level.FINE,
        "renameFile: oldName='%s' newName='%s' fileId=%d (recordedChanges%s, file.fileName='%s')",
        null, oldName, newName, file.getFileId(),
        recordedChanges != null ? " ACTIVE" : " inactive", file.getFileName());
  }

  /**
   * Updates the {@link FileChange} entry for {@code file} in the active recording session so it
   * carries the file's current OS file name. {@link com.arcadedb.engine.PaginatedComponent#removeTempSuffix}
   * renames the underlying file from the {@code temp_*} extension to the final extension AFTER
   * {@link #getOrCreateFile(int, String)} has snapshotted the pre-rename name into
   * {@code recordedChanges}. Without re-syncing, the SCHEMA_ENTRY shipped by the Raft compaction
   * path carries the temp-suffixed file name in {@code addFiles} while the schema JSON captured
   * post-rename references the stripped name; the follower then creates the file under the wrong
   * name and emits "Cannot find indexes ..." warnings on schema reload (issue #4083).
   * <p>
   * SYNCHRONIZED like every other mutation of the session's two structures. It used to rely on "only the recording
   * thread ever reaches here", which is true of its single caller ({@code PaginatedComponent.removeTempSuffix}) but
   * is not something the next caller has to notice - and {@code unshippedCreates} (issue #6142) is a plain
   * {@link LinkedHashMap}, so getting that wrong would corrupt a map rather than merely read one stale. Taking the
   * monitor here cannot deadlock: this method touches maps only, the paths that hold this monitor across I/O
   * ({@link #dropFile}) take file locks UNDER it, and the caller holds none of its own - {@code rename} released
   * the component's channel lock before returning.
   */
  public synchronized void refreshRecordedFileName(final ComponentFile file) {
    if (recordedChanges == null || file == null)
      return;
    final int fileId = file.getFileId();
    final String currentFullName = file.getFileName();
    if (currentFullName == null)
      return;

    // The consumable queue carries the same names and is read at flush time, so it needs the rename too or an
    // instalment would announce the pre-rename name for a file the schema JSON names post-rename - the divergence
    // this method exists to prevent (issue #4083), just on the incremental path (issue #6142).
    final Map<Integer, String> queued = unshippedCreates;
    if (queued != null)
      queued.replace(fileId, currentFullName);

    for (int i = 0; i < recordedChanges.size(); i++) {
      final FileChange c = recordedChanges.get(i);
      if (c.fileId == fileId && !currentFullName.equals(c.fileName)) {
        LogManager.instance().log(this, Level.FINE,
            "refreshRecordedFileName: fileId=%d updating '%s' -> '%s'",
            null, fileId, c.fileName, currentFullName);
        recordedChanges.set(i, new FileChange(c.create, c.fileId, currentFullName));
      }
    }
  }

  /**
   * Refuses the id of a queued file. {@link #newFileId()} never hands an id out twice, but a caller can name one, and the queued
   * deletion could take the new file with it. Called while holding this monitor.
   */
  private void checkIdIsNotPendingDrop(final int fileId, final String filePath) {
    for (final PendingDrop drop : pendingDrops.values())
      if (drop.file != null && drop.file.getFileId() == fileId)
        throw new IllegalArgumentException(
            "Cannot register file '" + filePath + "' at position " + fileId + " because the dropped file '" + drop.file
                + "' still waits for its deletion");
  }

  private void registerFile(final ComponentFile file) {
    final int pos = file.getFileId();
    try {
      checkIdIsNotPendingDrop(pos, file.getFilePath());
    } catch (final IllegalArgumentException e) {
      file.close();
      throw e;
    }
    while (files.size() < pos + 1)
      files.add(null);
    final ComponentFile prev = files.get(pos);
    if (prev != null && prev != RESERVED_SLOT)
      throw new IllegalArgumentException(
          "Cannot register file '" + file + "' at position " + pos + " because already occupied by file '" + prev + "'");

    files.set(pos, file);
    fileNameMap.put(file.getComponentName(), file);
    fileIdMap.put(pos, file);
    maxFilesOpened.incrementAndGet();
    modificationCount.incrementAndGet();
  }

}
