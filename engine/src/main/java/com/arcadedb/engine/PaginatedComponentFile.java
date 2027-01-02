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

import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FileUtils;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.spi.AbstractInterruptibleChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Level;
import java.util.zip.CRC32;

public class PaginatedComponentFile extends ComponentFile {

  private                 RandomAccessFile file;
  private                 FileChannel      channel;
  private                 int              pageSize;
  private static volatile boolean          warningPrinted = false;

  /**
   * Guards the {@link #channel}/{@link #file} fields against concurrent I/O while they are swapped.
   * I/O methods (read/write/force/...) acquire the shared READ lock, so independent pages still run
   * concurrently; {@link #close()} and {@link #rename(String)} acquire the exclusive WRITE lock so a
   * channel can never be closed or replaced from under an in-flight operation.
   */
  private final ReentrantReadWriteLock channelLock = new ReentrantReadWriteLock();
  // #8139: SAME THROTTLE AS WALFile - THE RESTORED INTERRUPT FLAG CLOSES THE REOPENED CHANNEL AGAIN ON THE NEXT READ
  private final ChannelReopenLog       reopenLog   = new ChannelReopenLog();

  /**
   * How many whole pages this file holds, maintained in memory instead of asked of the filesystem (#6132, item 1).
   * <p>
   * It is EXACT rather than an estimate, and the argument is short: a paginated component file is extended by
   * exactly one operation, {@link #write(MutablePage)}, which always writes one whole page at
   * {@code pageNumber * pageSize}, preceded by whole pages of zeros when that page lies past the end of the file
   * ({@link #extendLock}, #14427); nothing truncates it, and nothing else writes to the channel. Seeded from the
   * real length at {@link #open}, advanced past every successful write, and re-seeded whenever the channel is
   * reopened or renamed, it therefore says exactly what {@code channel.size() / pageSize} says. The monotonic
   * {@code max} is not an approximation either: the value it maxes against is the file's own length, which only
   * grows.
   * <p>
   * Why it is worth having: {@link PageManager}'s t0 snapshot barrier reads it once per page file while holding the
   * JVM-wide page-manager lock, behind which every committer of every database in the process queues. On a database
   * with many buckets, indexes and compacted sub-indexes that was dozens to hundreds of {@code fstat} calls plus a
   * {@code channelLock} acquisition each, none of them bounded by the barrier's deadline on a stalled filesystem -
   * the last unbounded filesystem I/O left under those locks. The second reader is {@link PageManager}'s
   * new-page test on every read-cache miss, which is as hot as the engine gets.
   */
  private volatile int totalPages;

  /**
   * Reopen-and-retry rounds of a channel operation whose channel was closed under it (an interrupt landing again during
   * the retry). Shared by every read, write, force and size call of this class (#8944, #9306).
   */
  private static final int REOPEN_ATTEMPTS = 5;

  /**
   * Updates {@link #totalPages} atomically WITHOUT an {@code AtomicInteger}: {@link #open} runs from the superclass
   * constructor, before this class's field initializers, so an object field would still be null when it has to be
   * seeded. A {@code volatile int} declared without an initializer keeps the value {@code open()} writes, and the
   * updater - a static, created once at class initialization - gives the same compare-and-set the counter was for.
   */
  private static final AtomicIntegerFieldUpdater<PaginatedComponentFile> TOTAL_PAGES_UPDATER =
      AtomicIntegerFieldUpdater.newUpdater(PaginatedComponentFile.class, "totalPages");

  /** Nothing happened to the file since its last successful fsync: forcing it would persist nothing (issue #8626). */
  static final int SYNC_CLEAN    = 0;
  /** A page was written since the last successful fsync: the data has to be forced, the metadata does not. */
  static final int SYNC_DATA     = 1;
  /**
   * The file was created, renamed or its state is unknown (recovery) since the last successful fsync: forced with its
   * metadata, and its directory entry with it.
   */
  static final int SYNC_METADATA = 2;

  /**
   * What this file owes the disk, one of {@link #SYNC_CLEAN}, {@link #SYNC_DATA} or {@link #SYNC_METADATA} (issue
   * #8626). {@link FileManager#syncFiles()} runs before every WAL deletion, the clean close included, and used to force
   * every file of the database whether or not anything had been written to it: each of those calls still costs a
   * device cache flush, about half a millisecond per file on an NVMe drive, so a read-only open + close of a database
   * with a hundred indexed types spent 100 ms persisting nothing.
   * <p>
   * The protocol is ordered so that a concurrent write can never be lost between the two sides:
   * <ul>
   *   <li>a writer raises the state AFTER its bytes reached the channel, so a sync that observes the raised state
   *   forces those bytes;</li>
   *   <li>a sync CLAIMS the state (swaps it to clean) BEFORE it forces, so a write landing after the claim raises it
   *   again and the next sync forces it; a write that landed before the claim is covered by this force;</li>
   *   <li>a failed force gives the claimed state back, so the next pass retries it instead of skipping pages that
   *   never reached the disk (#4934).</li>
   * </ul>
   * Every caller that deletes a WAL waits for the page writes the WAL protects to complete first (the pending-pages
   * counter, or the flush-queue drain on close), and the state is raised inside {@link #write} before it returns, so
   * those writes are always visible to the sync that follows.
   * <p>
   * Like {@link #totalPages} it is declared without an initializer: {@link #open} runs from the superclass constructor
   * and may already have raised it, and an initializer would reset it once this class's constructor body runs.
   */
  private volatile int syncState;

  private static final AtomicIntegerFieldUpdater<PaginatedComponentFile> SYNC_STATE_UPDATER =
      AtomicIntegerFieldUpdater.newUpdater(PaginatedComponentFile.class, "syncState");

  /**
   * Held across the claim of {@link #syncState} and the fsync that follows it (issue #11932). A sync claims the pending
   * state before it forces, so a concurrent caller would otherwise find the file clean and report it durable while the
   * first fsync is still in flight and may still fail; with this lock it waits for that outcome instead, and after a
   * failed fsync finds the state given back and forces the file itself. Per file, so a caller that owes the durability
   * of ONE file ({@link FileManager#syncFile(int)}) waits only for a sync of that file, never for a
   * {@link FileManager#syncFiles()} pass over every other file the database wrote. A ReentrantLock and not a monitor
   * because it is held across an fsync: a virtual thread blocked on a monitor pins its carrier thread.
   */
  private final ReentrantLock forceLock = new ReentrantLock();

  /**
   * Held by every {@link #write(MutablePage)} of a page at or past the end of the file, across the zeros it writes in
   * front of the page and the page itself (issue #14427). Page numbers are handed out in one order and written in
   * another (a transaction that rolled back never writes the page it reserved, the flush writes pages out of order), so a
   * page can land past the end of the file. Written alone, it would leave the pages between the end and itself as a
   * never-written, sparse region, which some storage (a network file system seen in production) reads back wrong, the
   * real pages next to it included. So the gap is written with zeros first, which is exactly what a never-written page
   * reads as everywhere else: nothing reads differently, the file just has no hole.
   * <p>
   * Why this cannot overwrite a page: a write below {@link #totalPages} never takes this lock, and a page at or past it
   * is written only under it, with {@link #totalPages} raised past the page before the lock is released. So the gap,
   * which starts at {@link #totalPages} read under the lock, holds no page anybody wrote. Taken BEFORE the channel read
   * lock: {@link #reopenAndRetry} trades that read lock for the write lock, which a thread holding the read lock while
   * waiting here would block forever. A ReentrantLock and not a monitor, like {@link #forceLock}: it is held across I/O.
   */
  private final ReentrantLock extendLock = new ReentrantLock();

  /**
   * The zeros a gap is written with, {@link #ZEROS_CHUNK} bytes at a time; read-only, shared through duplicates. On the
   * heap, not direct: in a GraalVM native image a direct buffer is native memory that nothing frees when the isolate is
   * torn down, so a static one leaked in every process embedding the engine as a native library (issue #15325).
   */
  private static final int        ZEROS_CHUNK = 64 * 1024;
  private static final ByteBuffer ZEROS       = ByteBuffer.allocate(ZEROS_CHUNK).asReadOnlyBuffer();

  /**
   * Metadata forces of this file against the directory forces that covered them, as generations (issue #11932).
   * {@link FileManager#syncFiles()} forces the directories once, after every file, so a file a pass has forced with its
   * metadata may still owe its directory entry when another caller finds the file clean: whoever forces the directory
   * reads the generation first ({@link #directorySyncOwed()}) and acknowledges exactly that one
   * ({@link #directorySynced(long)}), so a later metadata force - a rename meanwhile - stays owed. Bumped under
   * {@link #forceLock}, so a caller that acquired it after the force sees the bump.
   */
  private volatile long metadataForces;
  private volatile long directoryForces;

  private static final AtomicLongFieldUpdater<PaginatedComponentFile> DIRECTORY_FORCES_UPDATER =
      AtomicLongFieldUpdater.newUpdater(PaginatedComponentFile.class, "directoryForces");

  /** One channel operation {@link #reopenAndRetry} can repeat from its start. */
  @FunctionalInterface
  private interface ChannelOperation {
    void run() throws IOException;
  }

  /**
   * Stands in for the channel's interruptor: an interrupt landing on a thread doing I/O is absorbed and the channel stays
   * open for every other thread. That is the expected outcome of every cancellation (a closed parallel scan interrupts its
   * producers, #10747), so it is logged at FINE: nothing failed.
   */
  public static class InterruptibleInvocationHandler implements InvocationHandler {
    @Override
    public Object invoke(final Object proxy, final Method method, final Object[] args) throws Throwable {
      // THE PROXY ALSO DISPATCHES THE Object METHODS: hashCode() ANSWERING null WOULD THROW A NullPointerException
      if (method.getDeclaringClass() == Object.class)
        return switch (method.getName()) {
          case "equals" -> proxy == args[0];
          case "hashCode" -> System.identityHashCode(proxy);
          default -> "InterruptibleInvocationHandler";
        };
      LogManager.instance().log(this, Level.FINE, "Interrupt absorbed: the channel stays open");
      return null;
    }
  }

  public PaginatedComponentFile() {
  }

  protected PaginatedComponentFile(final String filePath, final MODE mode) throws FileNotFoundException {
    super(filePath, mode);
  }

  /** #8139: the first reopen of a burst is SEVERE, the rest FINE - see {@link ChannelReopenLog}. */
  private void logReopen(final String operation) {
    final long folded = reopenLog.record();
    if (folded < 0)
      LogManager.instance().log(this, Level.FINE, "File '%s' was closed on %s. Reopen it and retry...", null, fileName, operation);
    else
      LogManager.instance().log(this, Level.SEVERE,
          "File '%s' was closed on %s. Reopen it and retry... (%d more reopens of this file logged at FINE since the last report)",
          null, fileName, operation, folded);
  }

  /**
   * Reopens the channel after a {@link ClosedChannelException} while the caller holds the READ lock.
   * The read lock cannot be upgraded in place, so it is released, the exclusive WRITE lock is taken to
   * reopen the channel (double-checked so concurrent callers reopen it only once, avoiding leaked file
   * descriptors), then the read lock is reacquired before returning. The caller resumes its I/O under
   * the read lock exactly as before.
   */
  private void reopenChannelUnderWriteLock() throws FileNotFoundException {
    channelLock.readLock().unlock();
    channelLock.writeLock().lock();
    try {
      try {
        // #4930: only recover a channel closed by ACCIDENT (thread interrupt). If the file was closed on
        // purpose (close()/drop set open=false) or its OS file no longer exists (dropped by DDL while a
        // page was in flight in the flush thread), reopening would RE-CREATE the deleted file - open() uses
        // RandomAccessFile("rw") - leaving a one-page ghost file that FileManager re-registers on the next
        // open: schema/file-id confusion. Surface the closed-channel condition to the caller instead.
        if (!open)
          throw new FileNotFoundException(
              "File '" + fileName + "' was closed on purpose, refusing to reopen it after a ClosedChannelException");
        if (!new File(filePath).exists())
          throw new FileNotFoundException(
              "File '" + fileName + "' no longer exists on disk (dropped?), refusing to re-create it after a ClosedChannelException");

        if (channel == null || !channel.isOpen())
          open(filePath, mode);
      } finally {
        // DOWNGRADE: reacquire the read lock before releasing the write lock so no rename/close
        // slips in, and so the caller's finally block always has the read lock to release - even
        // when open() fails.
        // noopengrep: lock-not-released-in-finally - a lock downgrade: the caller entered holding this read lock and its finally releases it
        channelLock.readLock().lock();
      }
    } finally {
      channelLock.writeLock().unlock();
    }
  }

  /**
   * The single recovery policy for a channel found closed under a channel operation (#9306). Another thread's interrupt
   * closes the channel for every thread using it (ClosedByInterruptException), and this thread's OWN interrupt can land
   * during the retry itself, closing the freshly reopened channel again. So the channel is reopened and
   * {@code channelOperation} repeated from its start, a bounded number of times, instead of surfacing a transient closed
   * channel that the caller would take for a failing disk (#8944). Only a reopen that is REFUSED - the file was closed
   * on purpose, or no longer exists - is a real failure, reported as the {@link FileNotFoundException}
   * {@link #reopenChannelUnderWriteLock()} throws.
   * <p>
   * Called only from the {@code catch (ClosedChannelException)} of the fast path, so the lambda the caller passes is
   * allocated on the recovery path alone. Must be called with the channel read lock held.
   */
  private void reopenAndRetry(final String operation, final ChannelOperation channelOperation) throws IOException {
    assert channelLock.getReadHoldCount() > 0 : "reopenAndRetry must be called with the channel read lock held";
    // ClosedByInterruptException leaves the interrupted flag set; clear it so the reopened channel
    // is not immediately closed again, then restore it so callers are notified.
    boolean wasInterrupted = false;
    try {
      for (int attempt = 1; ; attempt++) {
        logReopen(operation);
        wasInterrupted |= Thread.interrupted();
        try {
          // RELEASES THE CALLER'S READ LOCK, REOPENS UNDER THE WRITE LOCK, AND REACQUIRES THE READ LOCK BEFORE RETURNING
          reopenChannelUnderWriteLock();
          channelOperation.run();
          return;
        } catch (final ClosedChannelException e) {
          if (attempt >= REOPEN_ATTEMPTS)
            throw e;
        }
      }
    } finally {
      if (wasInterrupted)
        Thread.currentThread().interrupt();
    }
  }

  /**
   * Reads from {@code pos} until {@code buf} has no bytes remaining.
   *
   * @return false on EOF, so each caller reports it with its own message
   */
  private boolean readFully(final ByteBuffer buf, long pos) throws IOException {
    while (buf.hasRemaining()) {
      final int r = channel.read(buf, pos);
      if (r < 0)
        return false;
      pos += r;
    }
    return true;
  }

  private void writeFully(final ByteBuffer buf, long pos) throws IOException {
    while (buf.hasRemaining())
      pos += channel.write(buf, pos);
  }

  /**
   * Writes zeros from the end of the last whole page of the file up to {@code pageNumber}, so a page written past the end
   * leaves no never-written region in front of it (issue #14427). A torn tail shorter than a page is overwritten too, as
   * the page appended there would have done. Called with {@link #extendLock} and the channel read lock held.
   */
  private void writeZerosUpTo(final int pageNumber) throws IOException {
    long pos = pageSize * (long) totalPages;
    final long end = pageSize * (long) pageNumber;
    while (pos < end) {
      final ByteBuffer zeros = ZEROS.duplicate();
      zeros.limit((int) Math.min(ZEROS_CHUNK, end - pos));
      writeFully(zeros, pos);
      pos += zeros.limit();
    }
  }

  /** {@code channel.size()} with the same reopen as every other channel operation. Read lock held. */
  private long channelSize() throws IOException {
    if (channel == null)
      throw new IllegalArgumentException("Cannot read the size of file '" + getFileName() + "' because it is closed");

    try {
      return channel.size();
    } catch (final ClosedChannelException e) {
      final long[] size = new long[1];
      reopenAndRetry("size", () -> size[0] = channel.size());
      return size[0];
    }
  }

  /**
   * Forces the file to disk unconditionally, with its metadata when {@code metaData} is true or when the file still
   * owes a metadata sync (see {@link #syncState}). The parent directory is NOT forced: a created or renamed file's
   * directory entry is made durable by {@link FileManager#syncFiles()}, which forces the directories as well.
   * <p>
   * It claims the pending state like {@link #forceIfModified()}, but outside the lock {@code syncFiles()} serializes its
   * callers with and outside {@link #forceLock} (issue #11932) that serializes the callers of one file, so it must not
   * run concurrently with a {@code syncFiles()} or a {@link FileManager#syncFile(int)} whose result is relied on, or the
   * sync may find the file clean while this force is still in flight. Package-private for that reason: only tests call
   * it, and a production caller must go through {@link FileManager#syncFiles()} or {@link FileManager#syncFile(int)}.
   */
  void force(final boolean metaData) throws IOException {
    force(SYNC_STATE_UPDATER.getAndSet(this, SYNC_CLEAN), metaData);
  }

  /**
   * Forces the file to disk only when it was written, created or renamed since its last successful fsync (issue
   * #8626). Page writes alone need only the data forced ({@code fdatasync}): the file length they may have extended is
   * part of the metadata required to read the data back, which a data-only sync persists too, while the timestamps it
   * skips are not needed by anything. A created or renamed file is forced with its metadata, and then owes the force of
   * its directory entry ({@link #directorySyncOwed()}) until its caller has done it.
   * <p>
   * Callers of the same file are serialized across the claim and the fsync ({@link #forceLock}): a call that arrives
   * while another one's fsync is in flight returns only after it, and forces the file again when it failed.
   *
   * @return what was forced: {@link #SYNC_CLEAN} when no fsync ran - the file owed nothing, or its channel is closed and
   * it keeps what it owed - otherwise {@link #SYNC_DATA} or {@link #SYNC_METADATA}
   *
   * @throws IOException when the fsync failed; the file then still owes it, so the next call retries
   */
  public int forceIfModified() throws IOException {
    forceLock.lock();
    try {
      final int claimed = SYNC_STATE_UPDATER.getAndSet(this, SYNC_CLEAN);
      if (claimed == SYNC_CLEAN || !force(claimed, false))
        return SYNC_CLEAN;
      if (claimed == SYNC_METADATA)
        // Only ever written under forceLock, so a plain increment of the volatile is enough
        metadataForces = metadataForces + 1;
      return claimed;
    } finally {
      forceLock.unlock();
    }
  }

  /**
   * The metadata-force generation a directory force has to cover, or {@code 0} when the directory entry of the file is
   * already durable (issue #11932). Read after {@link #forceIfModified()} returned, it covers the forces that call waited
   * for. Read it BEFORE forcing the directory, and pass it to {@link #directorySynced(long)} afterwards.
   */
  long directorySyncOwed() {
    final long forced = metadataForces;
    return forced > directoryForces ? forced : 0L;
  }

  /** Records a directory force that covered the metadata forces up to {@code generation}, from {@link #directorySyncOwed()}. */
  void directorySynced(final long generation) {
    DIRECTORY_FORCES_UPDATER.accumulateAndGet(this, generation, Math::max);
  }

  /** Whether the file was written, created or renamed since its last successful fsync (issue #8626). */
  public boolean isModifiedSinceLastSync() {
    return syncState != SYNC_CLEAN;
  }

  /**
   * Makes the next {@link #forceIfModified()} force the file and its metadata whatever happened to it in this session.
   * Used after an unclean shutdown, when nothing is known about which of the previous process's writes reached the
   * disk (issue #8626).
   */
  public void markUnsynced() {
    raiseSyncState(SYNC_METADATA);
  }

  private void raiseSyncState(final int state) {
    SYNC_STATE_UPDATER.accumulateAndGet(this, state, Math::max);
  }

  /**
   * @param claimed the sync state the caller took over; given back when the force does not complete, so a failed or
   *                skipped fsync never lets the file look settled
   *
   * @return whether the file was forced; false when its channel is closed
   */
  private boolean force(final int claimed, final boolean metaData) throws IOException {
    boolean forced = false;
    channelLock.readLock().lock();
    try {
      if (channel == null)
        return false;

      final boolean withMetaData = metaData || claimed == SYNC_METADATA;
      try {
        FileUtils.force(channel, withMetaData);
      } catch (final ClosedChannelException e) {
        reopenAndRetry("force", () -> FileUtils.force(channel, withMetaData));
      }
      forced = true;
      return true;
    } finally {
      channelLock.readLock().unlock();
      if (!forced && claimed != SYNC_CLEAN)
        raiseSyncState(claimed);
    }
  }

  @Override
  public void close() {
    channelLock.writeLock().lock();
    try {
      closeChannel();
    } finally {
      this.open = false;
      channelLock.writeLock().unlock();
    }
  }

  /**
   * Releases the channel and the OS handle, and leaves {@link #open} alone. Called with the write lock held, by
   * {@link #close()} and by {@link #rename(String)}, whose file stays logically open throughout.
   */
  private void closeChannel() {
    LogManager.instance().log(this, Level.FINE, "Closing file %s (id=%d)...", null, filePath, fileId);
    try {
      if (channel != null) {
        channel.close();
        channel = null;
      }

      if (file != null) {
        file.close();
        file = null;
      }
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on closing file %s (id=%d)", e, filePath, fileId);
    }
  }

  /**
   * Renames the underlying OS file. {@code newFileName} is the complete file name, tail included; a name without a
   * path separator is resolved against the current parent directory.
   * <p>
   * To change only the component name and keep the {@code .fileId.pageSize.vVersion.ext} tail, call
   * {@link #renameComponent(String)}: this method cannot infer where the component name ends, and every heuristic
   * for doing so is wrong for a name that itself contains the delimiter being searched for.
   * <p>
   * A failure leaves the file open under its former name, moved back there when it had moved already (issue #15871).
   */
  public void rename(final String newFileName) throws IOException {
    channelLock.writeLock().lock();
    try {
      // NOT close(): THAT CLEARS `open`, WHICH THE PAGE FLUSH AND THE SNAPSHOT READ WITHOUT THIS LOCK. A PAGE FLUSHED WHILE THE
      // NAME CHANGES WOULD THEN BE REPORTED AS WRITTEN TO A CLOSED FILE AND LOST, AND A SNAPSHOT WOULD LEAVE THE FILE OUT. KEPT
      // OPEN, BOTH REACH THE CHANNEL LOCK AND WAIT HERE FOR THE NEW CHANNEL (ISSUE #12234)
      closeChannel();
      LogManager.instance().log(this, Level.FINE, "Renaming file %s (id=%d) to %s...", null, filePath, fileId, newFileName);

      final File newFile;
      if (newFileName.indexOf(File.separatorChar) > -1 || newFileName.indexOf('/') > -1)
        newFile = new File(newFileName);
      else
        newFile = new File(osFile.getParentFile(), newFileName);
      // open() takes the path it is given over the former one before it can fail
      final String formerFilePath = filePath;
      final Path formerPath = osFile.getAbsoluteFile().toPath();
      final Path newPath = newFile.getAbsoluteFile().toPath();
      boolean moved = false;
      try {
        Files.move(formerPath, newPath, StandardCopyOption.ATOMIC_MOVE);
        moved = true;
        // THE NEW NAME IS A METADATA CHANGE THE NEXT SYNC HAS TO PERSIST (ISSUE #8626)
        raiseSyncState(SYNC_METADATA);
        open(newFile.getAbsolutePath(), mode);
      } catch (final Exception e) {
        try {
          if (moved) {
            closeChannel();
            Files.move(newPath, formerPath, StandardCopyOption.ATOMIC_MOVE);
          }
          open(formerFilePath, mode);
        } catch (final IOException | RuntimeException reopen) {
          // THE FILE OPENS UNDER NEITHER NAME, OR COULD NOT GO BACK: IT IS CLOSED NOW, AND SAYS SO
          this.open = false;
          e.addSuppressed(reopen);
        }
        throw new IOException("Error renaming file " + formerFilePath + " to " + newFile.getAbsolutePath(), e);
      }
    } finally {
      channelLock.writeLock().unlock();
    }
  }

  /**
   * Renames only the component name, recomposing the file name from the fields the open-time parser already
   * resolved. Nothing is inferred from either the current or the new name, so a component name containing '.' or
   * '_' round-trips like any other.
   */
  public void renameComponent(final String newComponentName) throws IOException {
    if (newComponentName == null || newComponentName.isEmpty())
      throw new IOException("Invalid component name '" + newComponentName + "'");
    if (newComponentName.indexOf(File.separatorChar) > -1 || newComponentName.indexOf('/') > -1)
      throw new IOException("Component name '" + newComponentName + "' cannot contain a path separator");

    rename(fileNameOfComponent(newComponentName));
  }

  /** The name this file carries, or would carry, under the component name {@code componentName}: the name with the tail of this file. */
  public String fileNameOfComponent(final String componentName) {
    return componentName + "." + fileId + "." + pageSize + ".v" + version + "." + fileExtension;
  }

  @Override
  public long getSize() throws IOException {
    channelLock.readLock().lock();
    try {
      return channelSize();
    } finally {
      channelLock.readLock().unlock();
    }
  }

  /**
   * The length of the file while no page is being appended to it: waits for the append in progress, if any. {@link #getSize()} can be
   * asked in the middle of one, when the file ends with a part of the page that the flush thread is writing, so a caller that takes a
   * partial last page for damage has to ask here.
   */
  public long getSizeBetweenAppends() throws IOException {
    extendLock.lock();
    try {
      return getSize();
    } finally {
      extendLock.unlock();
    }
  }

  /**
   * Whole pages this file holds. A field read, not a syscall - see {@link #totalPages} for why the two are the same
   * number and why the difference matters (#6132).
   */
  public long getTotalPages() {
    return totalPages;
  }

  /**
   * The same number, read from the filesystem. Nothing in the engine calls this: it exists so a test can assert that
   * the in-memory counter and the file agree, which is the whole warrant for {@link #getTotalPages()} not being a
   * syscall.
   */
  public long getTotalPagesFromChannel() throws IOException {
    channelLock.readLock().lock();
    try {
      return channelSize() / pageSize;
    } finally {
      channelLock.readLock().unlock();
    }
  }

  public long calculateChecksum() throws IOException {
    channelLock.readLock().lock();
    try {
      final CRC32 crc = new CRC32();

      final long totalPages = channelSize() / pageSize;
      // An empty file needs no page buffer
      final ByteBuffer buffer = ByteBuffer.allocate(totalPages > 0 ? getPageSize() : 0);
      for (int i = 0; i < totalPages; i++) {
        final long pos = pageSize * (long) i;
        boolean complete;
        buffer.clear();
        try {
          complete = readFully(buffer, pos);
        } catch (final ClosedChannelException e) {
          complete = readAfterReopen(buffer, 0, pos);
        }
        if (!complete)
          throw new IOException("Unexpected EOF calculating checksum at page " + i + " of file '" + getFileName() + "'");

        // The whole page in one call: CRC32 is an intrinsic over an array, where one call per byte is not
        crc.update(buffer.array(), 0, pageSize);
      }

      return crc.getValue();
    } finally {
      channelLock.readLock().unlock();
    }
  }

  /**
   * Returns the byte written. Current implementation flushes always the entire page because (1) there is not a sensible increase of
   * performance and (2) in case a page is modified multiple times before the flush now it's overwritten in the writeCache map.
   */
  public int write(final MutablePage page) throws IOException {
    final int pageNumber = page.pageId.getPageNumber();
    if (pageNumber < 0)
      throw new IllegalArgumentException("Invalid page number to write: " + pageNumber);

    // A PAGE INSIDE THE FILE IS WRITTEN AS IT ALWAYS WAS. ONE AT OR PAST ITS END EXTENDS IT, UNDER THE LOCK THAT KEEPS THE
    // ZEROS WRITTEN IN FRONT OF IT OFF EVERY PAGE ANOTHER THREAD WRITES (ISSUE #14427)
    if (pageNumber < totalPages)
      return writePage(page, pageNumber, false);

    extendLock.lock();
    try {
      return writePage(page, pageNumber, true);
    } finally {
      extendLock.unlock();
    }
  }

  private int writePage(final MutablePage page, final int pageNumber, final boolean extending) throws IOException {
    channelLock.readLock().lock();
    try {
      if (channel == null)
        throw new IllegalArgumentException("Cannot write page " + pageNumber + " because the file '" + getFileName() + "' is closed");

      assert page.pageId.getFileId() == fileId;
      final ByteBuffer buffer = page.getContent();

      // NO NEED TO SYNCHRONIZE THE BUFFER BECAUSE MUTABLE PAGES ARE NOT SHARED
      buffer.clear();
      final long pos = page.getPhysicalSize() * (long) pageNumber;
      try {
        if (extending)
          writeZerosUpTo(pageNumber);
        writeFully(buffer, pos);
      } catch (final ClosedChannelException e) {
        reopenAndRetry("write", () -> {
          // THE GAP IS MEASURED AGAIN: THE REOPEN RE-SEEDED THE PAGE COUNT FROM THE FILE, WHICH MAY ALREADY HOLD PART OF IT
          if (extending)
            writeZerosUpTo(pageNumber);
          buffer.clear();
          writeFully(buffer, pos);
        });
      }

      // AFTER THE WRITE RETURNED, NOT BEFORE: the counter then never claims a page the file does not hold yet, which
      // is the direction that matters - a reader told a page exists goes on to read it. The write above is the ONLY
      // operation that extends this file, so this is where the length changes and the only place the counter has to
      // follow it (#6132).
      final int pagesAfterThisWrite = pageNumber + 1;
      if (pagesAfterThisWrite > totalPages)
        TOTAL_PAGES_UPDATER.accumulateAndGet(this, pagesAfterThisWrite, Math::max);

      // AFTER THE WRITE TOO, SO A SYNC THAT SEES THE FILE AS MODIFIED FORCES THESE BYTES (ISSUE #8626). A CAS ONLY
      // FROM CLEAN: A PENDING METADATA SYNC MUST NOT BE DOWNGRADED, AND A FILE ALREADY OWING ONE PAYS NO WRITE HERE
      if (syncState == SYNC_CLEAN)
        SYNC_STATE_UPDATER.compareAndSet(this, SYNC_CLEAN, SYNC_DATA);
    } finally {
      channelLock.readLock().unlock();
    }

    return pageSize;
//
//    final int[] range = page.getModifiedRange();
//
//    assert range[0] > -1 && range[1] < pageSize;
//
//    if (range[0] == 0 && range[1] == pageSize - 1) {
//      // FLUSH THE ENTIRE PAGE
//      buffer.rewind();
//      channel.write(buffer, (page.getPhysicalSize() * (long) page.getPageId().getPageNumber()));
//      return pageSize;
//    }
//
//    // FLUSH ONLY THE UPDATED VERSION + DELTA
//    buffer.position(range[1] + 1);
//    buffer.flip();
//    buffer.rewind(); // ALWAYS WRITE FROM 0 TO INCLUDE PAGE VERSION
//    final ByteBuffer delta = buffer.slice();
//
//    channel.write(delta, (page.getPhysicalSize() * (long) page.getPageId().getPageNumber()));
//
//    return range[1] - range[0] + 1;
  }

  public void read(final CachedPage page) throws IOException {
    final int pageNumber = page.getPageId().getPageNumber();
    if (page.getPageId().getPageNumber() < 0)
      throw new IllegalArgumentException("Invalid page number to read: " + pageNumber);

    channelLock.readLock().lock();
    try {
      if (channel == null)
        throw new IllegalArgumentException("Cannot read page " + pageNumber + " because the file '" + getFileName() + "' is closed");

      assert page.getPageId().getFileId() == fileId;
      final ByteBuffer buffer = page.getByteBuffer();
      buffer.clear();

      final long pos = page.getPhysicalSize() * (long) pageNumber;
      boolean read;
      try {
        read = readFully(buffer, pos);
      } catch (final ClosedChannelException e) {
        read = readAfterReopen(buffer, 0, pos);
      }
      if (!read)
        throw new IOException("Unexpected EOF reading page " + pageNumber + " from file '" + getFileName() + "'");
    } finally {
      channelLock.readLock().unlock();
    }
  }

  /**
   * Re-reads {@code buf} after its channel was found closed (#8944, #9306), through {@link #reopenAndRetry}. Every
   * attempt restarts at {@code start}, the buffer position the caller's read began at: 0 for a cleared page buffer, the
   * caller's own offset for {@link #readPages}, which does not clear. The limit is left as the caller set it. Must be
   * called with the channel read lock held.
   *
   * @return false on EOF
   */
  private boolean readAfterReopen(final ByteBuffer buf, final int start, final long pos) throws IOException {
    // A ONE-ELEMENT HOLDER, ALLOCATED ON THE RECOVERY PATH ONLY: THE FAST PATH NEVER GETS HERE
    final boolean[] read = new boolean[1];
    reopenAndRetry("read", () -> {
      buf.position(start);
      read[0] = readFully(buf, pos);
    });
    return read[0];
  }

  /**
   * Reads a RUN of consecutive pages in one call into {@code buf} at its current position, which must have at least
   * {@code pages * pageSize} bytes remaining. Unlike {@link #readPage} the buffer is NOT cleared, so several runs can
   * be assembled into one larger buffer.
   * <p>
   * Used by the point-in-time snapshot reader ({@link PageSnapshot}, issue #6075) to keep the copy sequential: the
   * copy-on-write shadow removes the need for a per-page interlock, so a megabyte can be read in one syscall instead
   * of sixteen and the OS readahead works exactly as it did for the bulk {@code transferTo} the snapshot replaced.
   */
  public void readPages(final int fromPageNumber, final int pages, final ByteBuffer buf) throws IOException {
    if (fromPageNumber < 0)
      throw new IllegalArgumentException("Invalid page number to read: " + fromPageNumber);

    final int expected = pages * pageSize;
    if (buf.remaining() < expected)
      throw new IllegalArgumentException(
          "Buffer too small to read " + pages + " pages of file '" + getFileName() + "': " + buf.remaining() + " < " + expected);

    final int limit = buf.limit();
    buf.limit(buf.position() + expected);
    channelLock.readLock().lock();
    try {
      if (channel == null)
        throw new IllegalArgumentException(
            "Cannot read pages from " + fromPageNumber + " because the file '" + getFileName() + "' is closed");

      final long pos = pageSize * (long) fromPageNumber;
      final int start = buf.position();
      boolean read;
      try {
        read = readFully(buf, pos);
      } catch (final ClosedChannelException e) {
        // #9306: THE POINT-IN-TIME SNAPSHOT'S PRE-IMAGE CAPTURE AND ITS INPUT STREAM BOTH READ THROUGH HERE, AND NEITHER
        // CAN RETRY FOR ITSELF - A CLOSED CHANNEL USED TO INVALIDATE EVERY OPEN WINDOW, OR KILL THE TRANSFER MID-ARCHIVE.
        // THE RETRY RESTARTS AT THE CALLER'S POSITION: THE BUFFER IS NOT CLEARED HERE (SEE THE JAVADOC)
        read = readAfterReopen(buf, start, pos);
      }
      if (!read)
        throw new IOException(
            "Unexpected EOF reading " + pages + " pages from page " + fromPageNumber + " of file '" + getFileName() + "'");
    } finally {
      channelLock.readLock().unlock();
      buf.limit(limit);
    }
  }

  public void readPage(final int pageNum, final ByteBuffer buf) throws IOException {
    channelLock.readLock().lock();
    try {
      if (channel == null)
        throw new IllegalArgumentException("Cannot read page " + pageNum + " because the file '" + getFileName() + "' is closed");

      buf.clear();
      final long pos = pageSize * (long) pageNum;
      boolean read;
      try {
        read = readFully(buf, pos);
      } catch (final ClosedChannelException e) {
        read = readAfterReopen(buf, 0, pos);
      }
      if (!read)
        throw new IOException("Unexpected EOF reading page " + pageNum + " from file '" + getFileName() + "'");
    } finally {
      channelLock.readLock().unlock();
    }
  }

  public int getPageSize() {
    return pageSize;
  }

  @Override
  protected void open(final String filePath, final MODE mode) throws FileNotFoundException {
    this.filePath = filePath;

    final int lastDotPos = filePath.lastIndexOf(".");
    String filePrefix = filePath.substring(0, lastDotPos);
    this.fileExtension = filePath.substring(lastDotPos + 1);

    final int versionPos = filePrefix.lastIndexOf(".");
    if (filePrefix.charAt(versionPos + 1) == 'v') {
      // STARTING FROM 21.10.2 COMPONENTS HAVE VERSION IN THE FILE NAME
      version = Integer.parseInt(filePrefix.substring(versionPos + 2));
      filePrefix = filePrefix.substring(0, versionPos);
    }

    final int pageSizePos = filePrefix.lastIndexOf(".");
    pageSize = Integer.parseInt(filePrefix.substring(pageSizePos + 1));
    filePrefix = filePrefix.substring(0, pageSizePos);

    final int fileIdPos = filePrefix.lastIndexOf(".");
    if (fileIdPos > -1) {
      fileId = Integer.parseInt(filePrefix.substring(fileIdPos + 1));
      final int pos = FileUtils.lastIndexOfSeparator(filePrefix);
      componentName = filePrefix.substring(pos + 1, filePrefix.lastIndexOf("."));
    } else {
      fileId = -1;
      final int pos = FileUtils.lastIndexOfSeparator(filePrefix);
      componentName = filePrefix.substring(pos + 1);
    }

    fileName = FileUtils.getFileNameFromPath(filePath);

    this.osFile = new File(filePath);
    // A FILE THIS OPEN CREATES OWES ITS METADATA TO THE NEXT SYNC (ISSUE #8626). AN EXISTING ONE OWES NOTHING: IT WAS
    // SYNCED BY THE CLEAN CLOSE THAT RELEASED IT, OR RECOVERY MARKS IT. A REOPEN (INTERRUPTED CHANNEL, RENAME) KEEPS
    // WHATEVER THE FILE ALREADY OWED
    final boolean creating = mode == MODE.READ_WRITE && !osFile.exists();
    this.file = new RandomAccessFile(osFile, mode == MODE.READ_WRITE ? "rw" : "r");
    this.channel = this.file.getChannel();
    doNotCloseOnInterrupt(this.channel);
    // (RE)SEED THE IN-MEMORY PAGE COUNT FROM THE REAL LENGTH: this is the only place the file's size can change
    // without this class having written it - a fresh open, a reopen after an interrupt closed the channel, or a
    // rename. set() and not max(), so a file whose content was replaced under a rename cannot leave a stale higher
    // count behind. A partial tail left by a kill is floored away exactly as PaginatedComponent does it.
    this.totalPages = (int) (osFile.length() / pageSize);
    if (creating)
      raiseSyncState(SYNC_METADATA);
    this.open = true;
  }

  /**
   * Keeps an interrupt landing on a thread doing I/O on {@code fc} from closing the channel for every thread using it.
   * Needs {@code --add-opens java.base/java.nio.channels.spi}; without it the channel stays interruptible and its users
   * fall back to reopening it. Shared with the snapshot shadow's spill file (#9444) and the time series sealed store
   * (#10372). Public only so the engine's own sub-packages can reach it: it is internal, not an API.
   */
  public static void doNotCloseOnInterrupt(final FileChannel fc) {
    try {
      final Field field = AbstractInterruptibleChannel.class.getDeclaredField("interruptor");
      final Class<?> interruptibleClass = field.getType();
      field.setAccessible(true);
      field.set(fc, Proxy.newProxyInstance(interruptibleClass.getClassLoader(), new Class[] { interruptibleClass },
          new InterruptibleInvocationHandler()));
    } catch (final Exception e) {
      if (!warningPrinted) {
        warningPrinted = true;
        LogManager.instance().log(PaginatedComponentFile.class, Level.FINE, "Unable to disable channel close on interrupt: %s",
            e.getMessage());
      }
    }
  }
}
