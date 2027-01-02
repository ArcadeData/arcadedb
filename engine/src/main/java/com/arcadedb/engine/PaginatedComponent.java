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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FailPoints;

import java.util.logging.Level;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Extends a FileComponent by supporting pages.
 * <p>
 * HEADER = [recordCount(int:4)] CONTENT-PAGES = [version(long:8),recordCountInPage(short:2),recordOffsetsInPage(512*ushort=2048)]
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public abstract class PaginatedComponent extends Component {
  public static final String                 TEMP_EXT  = "temp_";
  protected final     PaginatedComponentFile file;
  protected final     int                    pageSize;
  protected final     AtomicInteger          pageCount = new AtomicInteger();
  /**
   * Atomic counter used by allocators (e.g., {@link LocalBucket}) to reserve unique page numbers
   * across concurrent transactions <b>before</b> a tx commits. Unlike {@code pageCount}, which
   * reflects committed pages and is exposed via {@link #getTotalPages()}, this counter advances
   * eagerly at allocation time and is invisible to other transactions doing space lookups.
   * <p>
   * Without this separation, two concurrent transactions could both compute the same "next page
   * number" and end up writing different chunks to the same physical page slot &mdash; a silent
   * data-corruption bug that the MVCC version check did not catch reliably.
   * <p>
   * Not final: a component that replaces this one on a schema reload ADOPTS this very counter (see
   * {@link #carryOverFrom(PaginatedComponent)}, issue #9835), so the transactions still allocating through the retired
   * instance and the ones allocating through its replacement draw from one sequence. It is written only before the
   * replacement is published, and the publication is what makes it visible to everybody else.
   */
  protected           AtomicInteger          reservedPageCounter = new AtomicInteger();

  protected PaginatedComponent(final DatabaseInternal database, final String name, final String filePath, final String ext,
      final ComponentFile.MODE mode,
      final int pageSize, final int version) throws IOException {
    this(database, name, filePath, ext, database.getFileManager().newFileId(), mode, pageSize, version);
  }

  private PaginatedComponent(final DatabaseInternal database, final String name, final String filePath, final String ext,
      final int id,
      final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
    this(database, name, refuseExistingFile(filePath + "." + id + "." + pageSize + ".v" + version + "." + ext, mode), id, mode,
        pageSize, version);
  }

  /**
   * A component created here gets a file id no registered file has, so a file already on disk at its path is not one of the
   * database's: something left there, or put there, outside of it. Opening it would write the new component's pages over
   * its content, so the creation is refused instead and the file is left as it is.
   */
  private static String refuseExistingFile(final String filePath, final ComponentFile.MODE mode) throws IOException {
    if (mode == ComponentFile.MODE.READ_WRITE && new File(filePath).exists())
      throw new FileAlreadyExistsException(filePath, null, "a file not belonging to the database already exists at this path");
    return filePath;
  }

  protected PaginatedComponent(final DatabaseInternal database, final String name, final String filePath, final int id,
      final ComponentFile.MODE mode,
      final int pageSize, final int version) throws IOException {
    super(database, name, id, version, filePath);
    if (pageSize <= 0)
      throw new IllegalArgumentException("Invalid page size " + pageSize);

    this.pageSize = pageSize;
    this.file = (PaginatedComponentFile) database.getFileManager().getOrCreateFile(name, filePath, mode);

    // The component and the file it holds MUST agree on the id (issue #6283). getOrCreateFile() is keyed by the
    // component NAME and not by the path, so a name that is already registered hands back that file - carrying
    // whatever id it was created with - while this component keeps the id it was built with, which on the
    // id-allocating path above is a brand new one from FileManager.newFileId(). The component would then address
    // pages of a file id that is not the file it holds. In #6198 that surfaced as "File with id 2 was not found"
    // thrown from PageManager.loadPage, far from the cause; the variant where the bogus id happens to resolve to
    // some other component's file is considerably worse than an exception, hence the loud failure right here,
    // before a single page is addressed.
    // A caller that legitimately has to build on an already-registered file resolves it FIRST through
    // FileManager.getFileByComponentName() and constructs on that file's real id, as
    // TimeSeriesTagDictionary.openOrCreate() does.
    // The id newFileId() reserved for a construction that ends here is abandoned: nothing fills that slot and
    // nothing reclaims it. Deliberate - this is a programming error on a path that no legitimate caller takes,
    // and one leaked slot in the file table costs far less than a reclaim protocol racing concurrent creations. The same holds
    // for a construction that fails before this point (the file cannot be opened, or one is already at its path): the slot
    // stays reserved, and FileManager.getFiles() lists it as an empty slot, so no walk over the files meets it.
    if (file.getFileId() != fileId)
      throw new IllegalStateException(
          "Component '" + name + "' was built on file id " + fileId + " but the file registered under that name has id "
              + file.getFileId() + " ('" + file.getFilePath() + "')");

    // The same invariant as the id one, on the other field a component uses to address its file (issue #6314): the
    // page size IS the stride, so a component that disagrees with its file reads page N from N * theWrongNumber.
    // PageManager resolves every page with the CALLER's page size, and only the snapshot path ever consults the
    // file's own, so nothing downstream turns that into an exception - it is real bytes at the wrong offset, and
    // pageCount below is computed from the wrong divisor on top. The page size is baked into the file name, so this
    // can only be a component that re-derived it from somewhere else (a live configuration value, say) instead of
    // taking the one ComponentFactory parsed off the name.
    if (file.getPageSize() != pageSize)
      throw new IllegalStateException(
          "Component '" + name + "' was built with page size " + pageSize + " but its file '" + file.getFilePath()
              + "' has page size " + file.getPageSize());

    // The third and last fact baked into a component file's name - 'name.fileId.pageSize.vVersion.ext' - and so the
    // third guard of the same set (issue #6340). It decides how the pages are INTERPRETED where the other two decide
    // where they are: a LocalBucket version selects the record-header layout, a TimeSeriesBucket version selects
    // whether a TAG column is a 4-byte dictionary id or an inline string, and reading one as the other is a
    // misinterpretation of real bytes rather than an exception - the same failure shape as the page size.
    //
    // THIS IS A TRIPWIRE AND NOT A COMPATIBILITY GATE, and the difference is worth stating because #6314 had to
    // work through it twice: every load constructor passes the version ComponentFactory parsed OFF THE FILE NAME
    // straight through, and every creation path bakes the version it was given into the name it generates, so a
    // component and its file agree by construction whatever build wrote the file. An old database therefore cannot
    // trip this. What can is a component that re-derived its version from somewhere other than its file - claiming
    // CURRENT_VERSION for a file whose name says otherwise, which is exactly the defect #6314 removed from the two
    // TimeSeries factory handlers and exactly what nobody should reintroduce.
    if (file.getVersion() != version)
      throw new IllegalStateException(
          "Component '" + name + "' was built with version " + version + " but its file '" + file.getFilePath()
              + "' has version " + file.getVersion());

    // `fileSize == 0` is not a special case: 0 / pageSize is already 0, so the division below covers it too.
    // Asked between two appends: a component built on a live database can meet the flush thread in the middle of one, and
    // the part of the page written so far would be reported as a torn tail below (issue #16357).
    final long fileSize = file.getSizeBetweenAppends();
    pageCount.set((int) (fileSize / pageSize));

    // A file killed part way through writing a page leaves a tail shorter than one whole page, which the division
    // above silently floors away: nothing counts it, nothing repairs it. Unlike the file-id (#6283) and page-size
    // (#6314) guards above, this is NOT a tripwire, because the two thrown cases are programming errors that
    // cannot exist in a file written by a correct build, while a torn tail is exactly what a power cut produces -
    // refusing to open on it would turn an ordinary crash into a database that a previous build opened happily
    // into one this one won't. It is also not silent content loss for a bucket or index: the next page appended
    // to this file lands at `pageCount * pageSize` (see PaginatedComponentFile.write()), overwriting the stray
    // bytes wholesale rather than reading them, so the only cost is the wasted bytes on disk until that happens.
    final long tailBytes = fileSize % pageSize;
    if (tailBytes != 0)
      LogManager.instance().log(this, Level.WARNING,
          "Component '%s' file '%s' has a length (%d bytes) that is not a multiple of its page size (%d bytes): "
              + "%d trailing bytes past the last complete page (page count %d) are not a complete page and were ignored. This is consistent with "
              + "the process being killed while writing that page; it will be overwritten the next time a page is "
              + "appended to this file",
          null, name, file.getFilePath(), fileSize, pageSize, tailBytes, pageCount.get());

    // The file lags a commit until the flush thread writes the page, so a component built on a live database (a full schema
    // reload builds one on every file) also counts the committed pages the flush pipeline still holds past the end of the file
    // (issue #12101). Counted from the file alone, the mutable file of an LSM index created just before the reload had no page,
    // was taken for the header-less leftover of a compaction (#10046) and left out of the schema, and its index with it.
    pageCount.set(withPagesAwaitingFlush(pageCount.get()));

    reservedPageCounter.set(pageCount.get());
  }

  /**
   * {@code pagesOnDisk} raised by the committed pages that follow them in the flush pipeline (queued, deferred by a suspension,
   * being written, or failed to write), probed one by one up to the first page the pipeline does not hold. The file is read
   * again afterwards: a page leaves the pipeline only once its write reached the file, so a page written during the probe is
   * counted by the second read. That read can land past pages the pipeline still holds (the flush wrote the first of several
   * between the two), so the probe resumes from where the file now ends, until neither the pipeline nor the file moves: the
   * count is then exact, with one probe and one file read when nothing was pending, which is the common case. A page number
   * reserved by a transaction that did not commit leaves a gap the probe stops at; the pages past it are counted as they were
   * before, from the file once written and, on a schema reload, from the instance this one replaces at publication
   * ({@link #carryOverFrom(PaginatedComponent)}).
   * <p>
   * Goes through {@link PageManager#INSTANCE} and not through {@code database.getPageManager()}, which refuses a database that is
   * not open (yet) or is fenced: a component is built by the schema load that opens the database.
   */
  private int withPagesAwaitingFlush(final int pagesOnDisk) throws IOException {
    int pages = pagesOnDisk;
    int probedFrom;
    do {
      probedFrom = pages;
      while (PageManager.INSTANCE.getPendingVersionOfPage(new PageId(database, fileId, pages)) >= 0)
        ++pages;
      pages = Math.max(pages, (int) (file.getSize() / pageSize));
    } while (pages > probedFrom);
    return pages;
  }

  /** Renames the component and moves its file. A failure leaves both under the former name. */
  public void rename(final String newComponentName) throws IOException {
    try {
      moveComponentFile(database, file, componentName, newComponentName);
    } catch (final IOException | RuntimeException e) {
      // The former name, unless the file could not go back to it: the component follows its file either way (issue #15871)
      componentName = file.getComponentName();
      throw e;
    }
    componentName = newComponentName;
  }

  /**
   * Moves a component file under another component name, as {@link #rename} does. To be called on its own only for a file no
   * component is built on yet: one a replica created from an entry of a schema change still being delivered.
   * <p>
   * A failure after the move takes the file back (issue #15871). When it cannot go back, the file manager knows it by the name it has.
   */
  public static void moveComponentFile(final DatabaseInternal database, final PaginatedComponentFile file,
      final String componentName, final String newComponentName) throws IOException {
    // #4928: the bounded wait can give up on a wedged flush. Renaming with pages still in flight would let
    // the flush thread write to the file under its old identity: abort loudly instead, the rename can be
    // retried once the flush recovers.
    if (!PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(database))
      throw new IOException("Cannot rename component '" + componentName
          + "': pages are still pending flush after the no-progress timeout (see arcadedb.flushAllPagesTimeout)");
    final String formerFileName = file.getFileName();
    // LISTED BEFORE IT MOVES (ISSUE #15775): THE SCHEMA ON DISK NAMES THE FILE BY ITS OLD NAME UNTIL THE RENAME IS SAVED, AND THE OPEN
    // THAT FOLLOWS A CRASH IN BETWEEN MOVES IT BACK
    final Path formerPath = Path.of(file.getFilePath());
    database.getSchema().getEmbedded().journalFileRename(formerPath, formerPath.resolveSibling(file.fileNameOfComponent(newComponentName)));
    // The argument is the new component name, not a type name and not a file name: the file layer recomposes the
    // '.fileId.pageSize.vVersion.ext' tail itself, so nothing here has to locate where the name ends.
    file.renameComponent(newComponentName);
    try {
      FailPoints.hit(FailPoints.TYPE_RENAME_AFTER_FILE_MOVED);
    } catch (final RuntimeException e) {
      try {
        file.renameComponent(componentName);
      } catch (final IOException | RuntimeException moveBack) {
        e.addSuppressed(moveBack);
        database.getFileManager().renameFile(componentName, file.getComponentName());
      }
      throw e;
    }

    database.getFileManager().renameFile(componentName, newComponentName);

    // Saved with the schema that names the file anew (issue #14585)
    if (!formerFileName.equals(file.getFileName()))
      database.getSchema().getEmbedded().addFormerFileName(file.getFileId(), formerFileName);
  }

  public PaginatedComponentFile getComponentFile() {
    return file;
  }

  public File getOSFile() {
    return file.getOSFile();
  }

  public int getPageSize() {
    return pageSize;
  }

  public void updatePageCount(final int totalPages) {
    // USE IF TO SPEED UP THE CHECK
    if (totalPages > pageCount.get())
      pageCount.updateAndGet(current -> Math.max(totalPages, current));
    if (totalPages > reservedPageCounter.get())
      reservedPageCounter.updateAndGet(current -> Math.max(totalPages, current));
  }

  /**
   * Whether a page of this component is written once and never again after it is published, so that on a replica any image of it other
   * than the replicated one is a leftover of work this node never published, whatever its version says (issue #16394).
   */
  public boolean isNeverRewrittenOncePublished(final int pageNumber) {
    return false;
  }

  @Override
  public void close() {
    if (file != null)
      file.close();
  }

  /**
   * Takes over, from the component this one replaces on a schema reload, the state that has to survive the swap
   * (issue #9835). A reload builds a NEW instance for the same file while transactions that resolved the previous one
   * keep running on it, so anything those transactions reserved lives in the previous instance only, and a fresh
   * instance starting from the file would hand it out a second time.
   * <p>
   * The reservation counter is SHARED rather than copied: a copy is a snapshot, and a transaction allocating through
   * the retired instance between the copy and the publication would take a number the replacement then reissues.
   * Shared, both instances advance one sequence whatever the interleaving, and it is never lowered - the counter this
   * instance seeded from the file size is folded in with the same monotone raise {@link #updatePageCount(int)} uses.
   * The committed page count is raised the same way, as it always was on this path.
   * <p>
   * The knowledge of WHAT must survive lives here, next to the fields, rather than in the schema loader: a subclass
   * that keeps allocator state of its own extends this method, and a field added later is not silently dropped by a
   * loader that enumerates what to carry. Must be called before this instance is published; calling it with this
   * very instance is a no-op.
   */
  public void carryOverFrom(final PaginatedComponent previous) {
    if (previous == null || previous == this)
      return;

    final AtomicInteger shared = previous.reservedPageCounter;
    shared.accumulateAndGet(reservedPageCounter.get(), Math::max);
    reservedPageCounter = shared;

    updatePageCount(previous.getCommittedPageCount());
  }

  /**
   * The committed page count, ignoring the calling thread's transaction-local counter that {@link #getTotalPages()}
   * answers with first. What a component replacing this one on a schema reload has to carry over.
   */
  public int getCommittedPageCount() {
    return pageCount.get();
  }

  public int getTotalPages() {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null) {
      final Integer txPageCounter = tx.getPageCounter(fileId);
      if (txPageCounter != null)
        return txPageCounter;
    }
    return pageCount.get();
  }

  /**
   * How many pages a READ in the calling thread's transaction may find: the committed ones, and the ones the transaction allocated
   * past them. {@link #getTotalPages()} answers with the transaction's own counter once it allocated a page, and that counter stops
   * at the last page the transaction allocated, while other transactions commit pages past it (page numbers are reserved for each
   * transaction from one shared counter). A read bounded by it stopped short of their records (issue #11787). Allocation keeps
   * asking {@link #getTotalPages()}.
   */
  public int getReadablePageCount() {
    final int committed = pageCount.get();
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null) {
      final Integer txPageCounter = tx.getPageCounter(fileId);
      if (txPageCounter != null && txPageCounter > committed)
        return txPageCounter;
    }
    return committed;
  }

  /**
   * True when {@code fileName} is the file of a component built under {@link #TEMP_EXT}, i.e. the output of an index
   * compaction that has not yet been published by {@link #removeTempSuffix()}.
   * <p>
   * Such a file is NODE-LOCAL: only the node that happens to be compacting right now has one, and the moment the
   * compaction finishes the name stops existing. It is nonetheless a fully registered component file - the
   * constructor above calls {@code FileManager.getOrCreateFile} - so it is in {@code getFiles()}, in every page
   * snapshot window opened while it exists, and in a directory listing of the database. Everything that enumerates
   * files in order to COMPARE one node with another therefore has to exclude it by name, which is what this
   * predicate is for (issue #7955). The producers are the two classes that build a component on
   * {@code TEMP_EXT + ext}: {@link com.arcadedb.index.lsm.LSMTreeIndexAbstract} and
   * {@link com.arcadedb.index.vector.LSMVectorIndex}. Named rather than quoted as grep output with line numbers,
   * which goes stale the first time anything above them moves (code review on PR #8020).
   * <p>
   * The prefix is looked for in the EXTENSION - what follows the last dot, the same place
   * {@code LocalDatabase.isComponentFileName} takes it from - and not anywhere in the name, so a bucket of a type
   * called {@code temp_readings} is not mistaken for one. That direction of the discrimination is the one that
   * matters: a checksum map that is silently short of a real file reads as agreement.
   * <p>
   * Note this is deliberately NOT folded into {@code LocalDatabase.isComponentFileName}, which mirrors what
   * {@code FileManager.scanDirectoryForComponentFiles} registers at open time - and that scan tests the extension
   * against {@code SUPPORTED_FILE_EXT}, which holds {@code umtidx} and not {@code temp_umtidx}. The two answer
   * different questions and must keep answering them differently.
   *
   * @param fileName a file NAME, never a path: a directory component containing a dot would otherwise decide the
   *                 answer
   */
  public static boolean isTemporaryFileName(final String fileName) {
    final int lastDot = fileName.lastIndexOf('.');
    return lastDot >= 0 && fileName.startsWith(TEMP_EXT, lastDot + 1);
  }

  public void removeTempSuffix() {
    final String fileName = file.getFilePath();

    final int extPos = fileName.lastIndexOf('.');
    if (fileName.substring(extPos + 1).startsWith(TEMP_EXT)) {
      final String newFileName = fileName.substring(0, extPos) + "." + fileName.substring(extPos + TEMP_EXT.length() + 1);

      LogManager.instance().log(this, Level.FINE,
          "removeTempSuffix: fileId=%d componentName='%s' renaming '%s' -> '%s'",
          null, fileId, componentName, fileName, newFileName);

      try {
        file.rename(newFileName);
        database.getFileManager().renameFile(fileName, newFileName);
        // Sync the active FileManager recording session with the new on-disk file name so any
        // FileChange entry captured at file creation reflects the post-rename name (#4083).
        database.getFileManager().refreshRecordedFileName(file);
        LogManager.instance().log(this, Level.FINE,
            "removeTempSuffix completed: fileId=%d componentName='%s' postRenameFileName='%s'",
            null, fileId, componentName, file.getFileName());
      } catch (final IOException e) {
        throw new IndexException(
            "Cannot rename temporary index file '" + file.getFilePath() + "' to '" + newFileName + "' (exists=" + (new File(
                file.getFilePath()).exists()) + ")", e);
      }
    }
  }
}
