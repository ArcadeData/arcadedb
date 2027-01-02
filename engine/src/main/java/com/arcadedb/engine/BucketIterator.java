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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.exception.BrokenChunkChainException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.graph.ImmutableVertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.ScanPressureReporter;
import com.arcadedb.utility.WaitBound;

import java.io.IOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.logging.Level;

import static com.arcadedb.database.Binary.INT_SERIALIZED_SIZE;

public class BucketIterator implements Iterator<Record>, ScanPressureReporter {
  private final static int              PREFETCH_SIZE = 1_024;
  // #9404: AN ITERATOR MAY READ AHEAD AT MOST THIS FRACTION OF WHAT IS LEFT OF THE QUERY HEAP BUDGET, SO A BUDGET CLOSE TO FULL
  // SHRINKS THE BATCH DOWN TO ONE RECORD INSTEAD OF HOLDING MEMORY NO QUERY ACCOUNTS FOR
  private final static int              BUDGET_SHARE  = 64;
  // #9404: THE SAME FOR THE JVM-WIDE POOL OF READ-AHEAD BYTES (ScanReadAheadBudget): THE BATCHES SHRINK AS THE POOL FILLS
  private final static int              POOL_SHARE    = 32;
  private final        DatabaseInternal database;
  // THE INSTANCE A RECORD LOOKED UP BY RID BELONGS TO (e.g. THE SERVER/HA WRAPPER), SO A SCANNED RECORD MODIFIES AND
  // SAVES THROUGH THE SAME ONE
  private final        DatabaseInternal recordDatabase;
  // RESOLVED ONCE PER ITERATOR, NOT PER RECORD: A BUCKET MOVED TO ANOTHER TYPE (OR ITS TYPE DROPPED) WHILE A SCAN IS OPEN
  // IS SEEN BY THE NEXT ITERATOR ONLY. THIS ONE KEEPS THE TYPE IT STARTED WITH FOR EVERY BATCH, HOWEVER LONG IT STAYS OPEN
  private final        DocumentType     type;
  // #9404: THE BYTES A BATCH MAY KEEP IN THE HEAP, FROM arcadedb.queryBatchMaxBytes, READ ONCE PER ITERATOR
  private final        long             maxBatchBytes;
  private final        LocalBucket      bucket;
  final                Record[]         nextBatch     = new Record[PREFETCH_SIZE];
  private              int              prefetchIndex = 0;
  private final        boolean          forwardDirection;
  int      nextPageNumber;
  // READ ONLY AT ABSOLUTE POSITIONS, ACROSS CALLS TOO: THE PAGE CACHE'S SHARED VIEW SERVES IT, NO VIEW PER PAGE (#10820)
  BasePage currentPage = null;
  // #11590: the transaction's own image of the page in hand, on which the reads of that page are recorded: the page itself when the
  // transaction held it written when it was taken, the image it wrote later when the page was kept from a batch before
  // (see trackReadsOfKeptPage), null when the transaction holds no image of it. Bound to the transaction it was resolved in, by its
  // begin sequence (the context is reused): an iterator kept across a commit resolves the image of the next transaction
  private MutablePage currentPageImage;
  private long        currentPageImageTransaction = -1;
  // #15892: the committed page the slots without a record of the page in hand are read from, when that page is the transaction's own image
  // and hides what others committed there since; null otherwise, see LocalBucket.committedPageHiddenByImage
  private BasePage currentCommittedPage;
  int      recordCountInCurrentPage;
  int      totalPages;
  int      currentRecordInPage;
  private int  writeIndex     = 0;
  // RECORDS RESOLVED BY THE CURRENT fetchNext(), REPORTED TO THE readRecord STATISTIC ONCE PER BATCH
  private long recordsRead    = 0;
  // #9404: THE BYTES THE CURRENT BATCH COPIED OUT OF THE PAGES: A MULTI-PAGE OR PLACEHOLDER RECORD IS ASSEMBLED INTO A BUFFER OF ITS
  // OWN. THEY MAY END THE BATCH AT ANY RECORD
  private long copiedBytes    = 0;
  // #15811: THE BYTES THE RECORDS ON THEIR OWN PAGE KEEP. SUCH A RECORD IS A VIEW OF THE PAGE IMAGE, WHICH STAYS IN THE HEAP WITH IT
  // ONCE THE PAGE CACHE LETS IT GO: THE WHOLE IMAGE, ONCE FOR ALL THE RECORDS OF THE BATCH ON IT. THEY END THE BATCH ONLY BETWEEN TWO
  // PAGES: THE OTHER RECORDS OF A PAGE ALREADY HELD COST NOTHING MORE
  private long   pageBytes    = 0;
  // THE ARRAY LAST COUNTED IN pageBytes. THE PAGES ARE READ ONE AFTER THE OTHER, SO ONE IS ENOUGH TO COUNT EACH OF THEM ONCE
  private byte[] countedArray = null;
  // WHETHER pageBytes ENDED THE CURRENT BATCH, WITH MORE PAGES TO READ
  private boolean endedAtPage = false;
  // #9404: THE FIRST BATCH IS READ ON THE FIRST READ, NOT AT CREATION: A TYPE SCAN CREATES ONE ITERATOR PER BUCKET UP FRONT BUT READS THEM
  // ONE AFTER THE OTHER. THE PAGES THE ITERATOR COVERS ARE STILL FIXED AT CREATION
  private boolean started = false;
  // #9404: WHAT THE BATCH READ AHEAD HOLDS OF THE JVM-WIDE POOL, CREATED WHEN IT FIRST HOLDS ANYTHING; GIVEN BACK WHEN THE BATCH HAS
  // BEEN HANDED OVER, AND BY THE GARBAGE COLLECTOR IF THE ITERATOR IS ABANDONED
  private ScanReadAheadBudget.Reservation readAhead;
  // WHETHER THE LIMIT OF THE CURRENT BATCH IS A SHARE OF THE BUDGET OR THE POOL AND NOT THE SETTING
  private boolean limitedByBudget = false;
  // THE BATCHES READ WITH THE READ-AHEAD REDUCED BY MEMORY PRESSURE, WHICH A PROFILE REPORTS; WRITTEN BY THE SCANNING THREAD, READ ONCE
  // THE SCAN IS OVER
  private long shrunkBatches  = 0;
  private long skippedRecords = 0;
  // POSITIONS MODE (#8333): THE SORTED POSITIONS [positionIndex, positionsEnd) TO READ, INSTEAD OF EVERY SLOT OF THE PAGES
  private final long[] positions;
  private       int    positionIndex;
  private final int    positionsEnd;
  // #8610: the transaction the current batch is read in (-1 outside one), recorded on each record of the batch. Taken
  // per batch, not per iterator: an iterator kept across commit() and begin() reads its next batch in the new
  // transaction, and a record read there must be checked there
  private       long   readInTransaction = -1;
  // #16310: THE MEMORY THE SCAN READS THROUGH, REUSED FROM A BATCH TO THE NEXT. NULL UNTIL THE FIRST BATCH AND ONCE THE SCAN IS OVER
  private       ScanBuffers buffers;
  private       boolean     recordsGivenBack;
  private       WaitBound   refusalGuard;

  BucketIterator(final LocalBucket bucket, final boolean forwardDirection) {
    this(bucket, forwardDirection, 0, -1);
  }

  /**
   * Iterates the records at {@code positions[from, to)}, sorted ascending, rather than every record of the bucket: the
   * addresses an index range matched, loaded in physical order (issue #8333). A page is read once however many of the
   * positions it holds, and the records are built from it in batches under one read lock, exactly as a scan builds
   * them. A position whose record is gone - deleted since the index was read - is skipped, as a scan skips it.
   */
  BucketIterator(final LocalBucket bucket, final long[] positions, final int from, final int to) {
    this(bucket, true, 0, -1, positions, from, to);
  }

  /**
   * @param fromPage first page to scan, forward only (issue #8523: a bucket split in page ranges scanned in parallel)
   * @param toPage   page to stop at, excluded, or -1 to scan to the last page the bucket has when the iterator opens
   */
  BucketIterator(final LocalBucket bucket, final boolean forwardDirection, final int fromPage, final int toPage) {
    this(bucket, forwardDirection, fromPage, toPage, null, 0, 0);
  }

  private BucketIterator(final LocalBucket bucket, final boolean forwardDirection, final int fromPage, final int toPage,
      final long[] positions, final int positionsFrom, final int positionsTo) {
    final DatabaseInternal db = bucket.getDatabase();
    db.checkPermissionsOnFile(bucket.fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    this.database = db;
    this.recordDatabase = db.getWrappedDatabaseInstance();
    this.type = db.getSchema().getTypeByBucketId(bucket.fileId);
    this.bucket = bucket;
    this.forwardDirection = forwardDirection;
    this.positions = positions;
    this.positionIndex = positionsFrom;
    this.positionsEnd = positionsTo;
    this.totalPages = bucket.getReadablePageCount();

    if (toPage > -1 && toPage < this.totalPages) {
      if (!forwardDirection)
        throw new IllegalArgumentException("A page range is scanned forward only");
      this.totalPages = toPage;
    }

    maxBatchBytes = database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_BATCH_MAX_BYTES);

    if (forwardDirection) {
      currentRecordInPage = 0;
      nextPageNumber = fromPage;
    } else {
      nextPageNumber = this.totalPages - 1;
      currentRecordInPage = Integer.MAX_VALUE;
    }
  }

  public void setPosition(final RID position) throws IOException {
    started = true;
    releaseReadAhead();
    // WHATEVER BATCH WAS READ BEFORE IS DROPPED: THE POSITIONED RECORD IS A BATCH OF ONE, AND THE SCAN GOES ON FROM THE SLOT AFTER IT
    // WHEN IT IS CONSUMED
    Arrays.fill(nextBatch, 0, Math.max(writeIndex, 1), null);
    prefetchIndex = 0;
    nextBatch[prefetchIndex] = position.getRecord();
    writeIndex = 1;
    nextPageNumber = (int) (position.getPosition() / bucket.getMaxRecordsInPage());
    currentRecordInPage = (int) (position.getPosition() % bucket.getMaxRecordsInPage()) + 1;
    currentPage = database.getTransaction().getPageForAbsoluteReads(new PageId(database, position.getBucketId(), nextPageNumber),
        bucket.pageSize);
    // #11590: the scan goes on through this page: what it finds there, and what it does not, may come from the transaction's own
    // stale image of it, which its commit has to know
    bindCurrentPageImage(database.getTransaction().getBeginSequence());
    database.getTransaction().trackScanOfPage(currentPageImage);
  }

  /**
   * Number of records skipped so far for a known, tolerated corruption reason - a corrupted on-disk record
   * ({@link SerializationException}), page-layer corruption in a raw slot/pointer read, or a multi-page record
   * whose chunk chain the loader itself confirms is structurally broken ({@link BrokenChunkChainException}) - all via
   * {@link #logSkippedRecord(Exception)} in {@link #fetchNext()}. A correctness-sensitive caller (e.g. an exact
   * {@code COUNT}) can check this after exhausting the iterator to detect a truncated result; it is not
   * incremented for the benign concurrent-delete race handled by {@link RecordNotFoundException}, nor for a
   * {@link ConcurrentModificationException}, which the loader raises for a break it could NOT confirm and which
   * therefore propagates so a retry can resolve it (#6282), nor for any other exception, which likewise
   * propagates (#6015). It is
   * also, deliberately, not incremented for a slot whose position resolves to 0: since 24.1.1 that is a plain
   * deleted record (the delete zeroes the slot), not corruption, so it is skipped the same way
   * {@link RecordNotFoundException} is - this counter tracks skipped-due-to-corruption, not every reason a scan
   * can return fewer records than the bucket's raw slot count.
   */
  public long getSkippedRecordCount() {
    return skippedRecords;
  }

  /**
   * Counts and logs a record slot skipped for a known, tolerated reason: a corrupted on-disk record
   * ({@link SerializationException}), page-layer corruption in a raw slot/pointer read (an unchecked exception
   * from a {@code BasePage.read*}/{@code Binary} accessor), or a confirmed structurally-broken multi-page chunk
   * chain ({@link BrokenChunkChainException}) - see the call sites in {@link #fetchNext()}.
   */
  private void logSkippedRecord(final Exception e) {
    skippedRecords++;
    final String msg = "Error on loading record #%d:%d (error: %s)".formatted(currentPage.pageId.getFileId(),
        (nextPageNumber * bucket.getMaxRecordsInPage()) + currentRecordInPage, e.getMessage());
    LogManager.instance().log(this, Level.SEVERE, msg);
  }

  /**
   * Builds the record over its content and runs the after-read events on it.
   *
   * @param pageVersion  version of the page the content was read from when it was read whole from the record's own page,
   *                     -1 otherwise
   * @param fromOwnImage whether the slot of the record was read from the transaction's own image of its page
   *
   * @return the record, or {@code null} if an after-read event filtered it away
   */
  private Record newRecord(final RID rid, final Binary content, final long pageVersion, final boolean fromOwnImage) {
    final Record record = database.getRecordFactory().newImmutableRecord(recordDatabase, type, rid, content, null);
    if (record instanceof ImmutableDocument document) {
      if (pageVersion > -1)
        document.setContentPageVersion(pageVersion);
      document.setReadInTransaction(readInTransaction);
    }
    // #12320: a vertex read from the transaction's own image of its page carries the heads of that image
    if (fromOwnImage && record instanceof ImmutableVertex vertex)
      vertex.markReadFromOwnImage();
    return database.invokeAfterReadEvents(record);
  }

  /**
   * The scan is the one of a query, which fails when the process has no memory left for it, see
   * {@link QueryHeapBudget#checkMemoryPressure(WaitBound)}. Any other scan (an index build, a check) waits for the memory and goes on.
   */
  public void stopWhenOutOfMemory(final WaitBound guard) {
    refusalGuard = guard;
  }

  /**
   * Tells the scan that the consumer gives back with {@link #recycle} the records it does not keep, so that their memory is used for the
   * next ones (issue #16310). To call before the first read.
   */
  public void expectRecycledRecords() {
    recordsGivenBack = true;
  }

  /**
   * Gives back a record this iterator returned: the caller, and whatever it called with the record, holds no reference to it nor to a
   * value that is a view of it, like an embedded document. Its content is then overwritten by a record read later. Records the
   * scan did not read from a page, or that a read listener has seen (see {@link #readSlot()}), are left alone.
   */
  public void recycle(final Record record) {
    // NOTHING TO GIVE BACK FOR A SMALL RECORD OF A CACHED PAGE, WHICH IS WHAT MOST SCANS READ
    if (buffers != null && buffers.hasMemoryInUse())
      giveBack(record);
  }

  private void giveBack(final Record record) {
    if (record instanceof ImmutableDocument document) {
      final Binary content = document.getBuffer();
      if (content != null)
        buffers.recycle((int) (record.getIdentity().getPosition() / bucket.getMaxRecordsInPage()), content.getContent());
    }
  }

  private boolean hasReadListeners() {
    final RecordEventsRegistry events = (RecordEventsRegistry) database.getEvents();
    return events.hasAfterReadListeners() || events.hasBeforeReadListenersInDatabase()
        || type instanceof LocalDocumentType local && local.hasAfterReadListeners();
  }

  /**
   * The buffers of the scan, or null when it has no use for them: a transaction that keeps the pages it reads leaves nothing to reuse,
   * and an index range reads the pages it needs, not the bucket.
   */
  private ScanBuffers scanBuffers() {
    if (positions != null || database.getTransaction().isRepeatableRead())
      return null;
    if (buffers == null) {
      final boolean large = database.getPageManager().isLargeScan((long) bucket.getTotalPages() * bucket.pageSize);
      if (!large && !recordsGivenBack)
        return null;
      buffers = new ScanBuffers(this, database, bucket.fileId, bucket.pageSize, large, recordsGivenBack);
    }
    buffers.startBatch();
    return buffers;
  }

  @Override
  public boolean hasNext() {
    start();
    return prefetchIndex < writeIndex && nextBatch[prefetchIndex] != null;
  }

  private void start() {
    if (!started) {
      started = true;
      fetchNext();
    }
  }

  @Override
  public Record next() {
    start();
    if (prefetchIndex >= writeIndex || nextBatch[prefetchIndex] == null)
      throw new IllegalStateException();

    final Record record = nextBatch[prefetchIndex];
    nextBatch[prefetchIndex] = null; // EARLY CLEANSE FOR GC
    prefetchIndex++;
    fetchNext();
    return record;
  }

  /**
   * Reads the slot {@link #currentRecordInPage} of {@link #currentPage}, the page {@link #nextPageNumber}, and appends
   * its record to the batch when it holds one of its own. Under the read lock {@link #fetchNext()} holds.
   */
  private void readSlot() {
    try {
      // #15892: THE PAGE THE SLOT IS READ FROM: THE COMMITTED ONE FOR A RECORD THE TRANSACTION'S OWN IMAGE OF THE PAGE HIDES
      BasePage slotPage = currentPage;
      int recordPositionInPage;
      final long recordSize;
      final int recordHeaderSize;
      try {
        if (currentCommittedPage != null && bucket.isSlotUnused(currentPage, currentRecordInPage)) {
          slotPage = currentCommittedPage;
          recordPositionInPage = bucket.hiddenRecordPosition(currentCommittedPage, currentRecordInPage);
        } else
          recordPositionInPage = (int) currentPage.readUnsignedInt(
              LocalBucket.PAGE_RECORD_TABLE_OFFSET + currentRecordInPage * INT_SERIALIZED_SIZE);
        if (recordPositionInPage == 0)
          // DELETED RECORD (>= 24.1.1; it was "cleaned corrupted record" before), not corruption - a plain
          // delete zeroes the slot. Skip it silently like RecordNotFoundException below, not counted by
          // getSkippedRecordCount() (see its javadoc): matches LocalBucket's own treatment of the same
          // check (e.g. deleteRecordInternal's recordPositionInPage < 1 throws RecordNotFoundException).
          return;

        // ALLOCATION-FREE: ONE long[2] PER SCANNED SLOT WAS 7.7% OF A FILTERED SCAN'S BYTES (#10656)
        recordSize = slotPage.readNumber(recordPositionInPage);
        recordHeaderSize = slotPage.readNumberSize(recordPositionInPage);
      } catch (final RuntimeException | IOException e) {
        // CORRUPTED SLOT-TABLE ENTRY OR RECORD HEADER: these two calls only ever touch raw page bytes (no
        // application/listener code runs here), so an out-of-bounds read (IndexOutOfBoundsException /
        // IllegalArgumentException / BufferUnderflowException depending on which Binary accessor caught it
        // first) is provably page corruption, the same "bad slot" signal as the RECORD_POSITION==0 case
        // just above. Skip it like SerializationException below, scoped narrowly to just these two reads so
        // it cannot also catch a bug from database.lookupByRID()/AfterRecordReadListener (#6015).
        logSkippedRecord(e);
        return;
      }

      final boolean hiddenByOwnImage = slotPage != currentPage;
      final boolean inPage = recordSize > 0;
      if (!inPage && recordSize != LocalBucket.FIRST_CHUNK && recordSize != LocalBucket.RECORD_PLACEHOLDER_POINTER)
        // DELETED, OR THE CONTENT/CHUNK OF ANOTHER RECORD: NOT A RECORD OF ITS OWN
        return;

      // BOUND TO THE DATABASE THE RECORD WILL BELONG TO, SO BaseRecord.upgradeRID KEEPS IT INSTEAD OF COPYING A BARE RID
      // INTO A SECOND OBJECT FOR EVERY ROW OF A SCAN (#10655). IT EQUALS AND HASHES AS THE BARE RID DOES
      final RID rid = new DatabaseRID(recordDatabase, bucket.fileId,
          ((long) nextPageNumber) * bucket.getMaxRecordsInPage() + currentRecordInPage);
      // COUNTED HERE, BEFORE ANY EVENT CAN FILTER IT, AS lookupByRID() COUNTS EVERY LOOKUP ON ENTRY
      ++recordsRead;

      // A RECORD THIS TRANSACTION ALREADY HOLDS (POSSIBLY MODIFIED AND NOT SAVED YET) IS ANSWERED FROM IT, NOT
      // FROM THE PAGE, THE SAME WAY lookupByRID() DOES
      final Record inTransaction = database.getTransaction().getRecordFromCache(rid);
      if (inTransaction != null) {
        final Record readable = database.judgeCachedRecord(inTransaction);
        if (readable != null)
          nextBatch[writeIndex++] = readable;
        return;
      }

      // THE RECORD IS BUILT HERE, FROM THE PAGE ALREADY IN HAND, NOT HANDED OUT AS A LAZY SHELL THAT RE-READ IT
      // THROUGH A SECOND PAGE LOOKUP ON ITS FIRST PROPERTY ACCESS (#8312). THE READ EVENTS FIRE NOW, ONCE, AS FOR
      // ANY LOADED RECORD: A RECORD THE AFTER-READ EVENTS FILTER AWAY IS SKIPPED, AS lookupByRID(rid, true) DOES
      // A LISTENER MAY KEEP THE RECORD, AND UNREGISTER ITSELF BEFORE IT IS GIVEN BACK (#16310): LOOKED AT BEFORE ANY LISTENER RUNS, ONCE PER
      // RECORD WHOSE MEMORY COULD BE USED AGAIN
      final boolean seenByListeners = buffers != null && (!inPage || buffers.hasMemoryInUse()) && hasReadListeners();
      final Binary content;
      final long pageVersion;
      if (inPage) {
        content = slotPage.getImmutableView(recordPositionInPage + recordHeaderSize, (int) recordSize);
        if (seenByListeners)
          buffers.keep(nextPageNumber, content.getContent());
        if (!bucket.fireBeforeReadEvents(rid, content))
          return;
        // modify() CAN SKIP ITS RELOAD WHILE THIS PAGE VERSION IS STILL THE CURRENT ONE. A RECORD THE TRANSACTION'S OWN IMAGE HIDES IS NOT
        // ON THE PAGE modify() PINS
        pageVersion = hiddenByOwnImage ? -1 : slotPage.getVersion();
      } else {
        Binary loaded = null;
        final int lent = buffers != null ? buffers.getLentRecords() : 0;
        try {
          if (hiddenByOwnImage) {
            // EVERY PAGE OF IT FROM THE COMMITTED STATE, AS lookupByRID() READS IT
            final boolean eventsByContent = bucket.firesBeforeReadEventsByContent();
            if (!eventsByContent && !bucket.fireBeforeReadEvents(rid))
              return;
            loaded = bucket.getRecordFromCommittedPage(rid);
            if (eventsByContent && loaded != null && !bucket.fireBeforeReadEvents(rid, loaded))
              return;
          } else if (recordSize == LocalBucket.FIRST_CHUNK)
            // MULTI-PAGE RECORD: THE LOADER FIRES THE BEFORE-READ EVENTS AND WALKS THE CHUNK CHAIN
            loaded = bucket.getRecordInternal(rid, false);
          else {
            // PLACEHOLDER: THE CONTENT LIVES AT THE POSITION THE POINTER NAMES. Same page-bytes-only shape as the
            // slot-table resolution above: no application/listener code runs in this read, so a corrupted pointer
            // field is page corruption, not an application bug.
            final long placeholderTargetPosition;
            try {
              placeholderTargetPosition = currentPage.readLong(recordPositionInPage + recordHeaderSize);
            } catch (final RuntimeException e) {
              logSkippedRecord(e);
              return;
            }
            final boolean eventsByContent = bucket.firesBeforeReadEventsByContent();
            if (!eventsByContent && !bucket.fireBeforeReadEvents(rid))
              return;
            // THE EVENTS RUN FOR THE RECORD ITSELF: NOT AGAIN FOR THE INTERNAL POSITION OF ITS CONTENT
            loaded = bucket.getRecordInternal(new RID(bucket.fileId, placeholderTargetPosition), true, false);
            if (eventsByContent && loaded != null && !bucket.fireBeforeReadEvents(rid, loaded))
              return;
          }
        } catch (final BrokenChunkChainException e) {
          // THE LOADER ITSELF SAYS SO (#6258): a chain the read could not parse, confirmed broken against the
          // newest committed image with the read's own chunks proven current. No second walk needed here.
          logSkippedRecord(e);
          return;
        } finally {
          if (buffers != null)
            // THE ATTEMPTS THAT DID NOT BECOME THE RECORD: A LONG RUN OF BROKEN RECORDS MUST NOT PILE THEM UP (#16310)
            buffers.forgetLentSince(lent, loaded != null ? loaded.getContent() : null);
        }
        // NO ConcurrentModificationException ARM, AND ITS REMOVAL IS THE POINT (#6282). Until #6258 this
        // exception was the only thing the loader could say about a chain it could not parse, so the scan
        // re-walked the chain with isChunkChainBroken to tell corruption from contention and skipped the
        // record when the walk agreed. The loader now answers that question ITSELF, and it asks a strictly
        // STRONGER version of it: the committed image must fail to walk AND the chunks this read consumed
        // must still be current, which is what rules out a chain caught mid-publication. So a CME reaching
        // here means the break could NOT be confirmed - the record moved under the read - and a probe saying
        // "broken" about it is answering a weaker question about a chain that is no longer the one this read
        // followed. Skipping on that evidence silently drops a HEALTHY record from a scan; propagating lets
        // the caller's retry machinery re-read it, which is what getSkippedRecordCount's contract has said
        // all along.
        if (loaded == null)
          // FILTERED BY A BEFORE-READ EVENT, OR GONE
          return;
        content = loaded;
        if (seenByListeners)
          buffers.keep(nextPageNumber, content.getContent());
        // THE CONTENT IS NOT (ONLY) ON THE RECORD'S OWN PAGE, WHICH IS THE ONE modify() PINS: ALWAYS RELOAD THERE
        pageVersion = -1;
      }

      final Record record = newRecord(rid, content, pageVersion, currentPageImage != null && !hiddenByOwnImage);
      if (inPage && buffers != null && buffers.hasMemoryInUse())
        buffers.addUser(nextPageNumber, content.getContent());
      if (record != null) {
        nextBatch[writeIndex++] = record;
        // A RECORD THE TRANSACTION ALREADY HOLDS IS ANSWERED FROM IT ABOVE AND COUNTS FOR NOTHING
        if (!inPage)
          copiedBytes += content.size();
        else if (content.getContent() != countedArray) {
          // THE FIRST RECORD OF THE BATCH ON THIS PAGE, OR A RECORD OF A PAGE THE TRANSACTION WROTE, WHICH IS A COPY OF ITS OWN
          countedArray = content.getContent();
          pageBytes += countedArray.length;
        }
      }
    } catch (final RecordNotFoundException e) {
      // BENIGN RACE: the record existed a moment ago when its slot was read from currentPage above, but
      // was concurrently deleted before getRecordInternal() executed. Skip it silently, the
      // same way the other "turned out to be gone" checks above already do with a plain `return`.
    } catch (final SerializationException e) {
      // KNOWN-CORRUPT ON-DISK RECORD: log and skip so one bad record does not abort an otherwise healthy
      // full scan (the CHECK DATABASE-shaped case). Every OTHER exception - including one from a
      // user-supplied AfterRecordReadListener/trigger, and a ConcurrentModificationException, which the
      // loader raises only for a break it could NOT confirm - is deliberately NOT caught here and
      // propagates instead, so a real bug (or genuine contention needing a real retry) surfaces where it
      // can be diagnosed or retried instead of silently looking like "this bucket has fewer records"
      // (#6015; see #5976 for a listener bug this used to hide).
      logSkippedRecord(e);
    }
  }

  /**
   * Positions mode: reads the record at the next position, loading its page unless it is the one in hand.
   *
   * @return false when the batch is over: every position has been read, or the next one is on another page and the batch holds enough
   */
  private boolean readNextPosition(final long batchLimit) throws IOException {
    if (positionIndex >= positionsEnd)
      return false;

    final long position = positions[positionIndex];
    final int pageNumber = (int) (position / bucket.getMaxRecordsInPage());
    if (currentPage == null || pageNumber != nextPageNumber) {
      currentPage = null;
      if (position < 0 || pageNumber >= totalPages) {
        // GONE: THE BUCKET NEVER HAD THIS PAGE, OR NOT ANY MORE
        ++positionIndex;
        return true;
      }
      if (endsBeforeNextPage(batchLimit))
        return false;
      nextPageNumber = pageNumber;
      currentPage = database.getTransaction().getPageForAbsoluteReads(new PageId(database, bucket.file.getFileId(), pageNumber), bucket.pageSize);
      bindCurrentPageImage(readInTransaction);
    }

    ++positionIndex;
    currentRecordInPage = (int) (position % bucket.getMaxRecordsInPage());
    // #11590: a record looked for in the transaction's own image of the page, found or not, see LocalBucket.getRecordInternal. Not one read
    // from the committed page (#15892)
    if (currentPageImage != null && !isHiddenByOwnImage(currentRecordInPage))
      database.getTransaction().trackReadFromPage(currentPageImage, currentRecordInPage);
    if (currentRecordInPage < recordCountInCurrentPage)
      readSlot();
    return true;
  }

  /**
   * Whether the batch ends here, with another page to read: what it holds, page images included, reached its limit (#15811). Asked
   * between two pages only, so a batch of small records never holds less than the rest of a page, however little memory is left: one
   * record at a time would pay a batch for each of them and give no memory back.
   */
  private boolean endsBeforeNextPage(final long batchLimit) {
    endedAtPage = pageBytes > 0 && copiedBytes + pageBytes >= batchLimit;
    return endedAtPage;
  }

  /**
   * The bytes a batch may keep in the heap before it ends: {@link GlobalConfiguration#QUERY_BATCH_MAX_BYTES}, or less when the queries
   * running have taken most of the query heap budget, or the scans most of the read-ahead pool. A batch always holds at least one
   * record, and a record on its own page brings the ones after it on that page along, so the floor is a scan that copies one record,
   * or reads one page, at a time. The budget share is sampled once per batch and is a heuristic, not a reservation: every scan
   * running takes its share of what is left, so the read-ahead of many scans together is bounded by the budget only roughly.
   */
  private long batchByteLimit() {
    if (MemoryPressure.getLevel() >= MemoryPressure.HIGH) {
      // THE PROCESS IS SHORT OF MEMORY (#16310): THE SMALLEST BATCH THERE IS
      limitedByBudget = true;
      return 0L;
    }
    if (maxBatchBytes <= 0)
      return Long.MAX_VALUE;
    final long budgetShare = Math.min(QueryHeapBudget.getAvailableBytes() / BUDGET_SHARE,
        ScanReadAheadBudget.getAvailableBytes() / POOL_SHARE);
    if (budgetShare >= maxBatchBytes)
      return maxBatchBytes;
    limitedByBudget = true;
    return budgetShare;
  }

  @Override
  public long getBudgetShrunkBatches() {
    return shrunkBatches;
  }

  @Override
  public void releaseReadAhead() {
    releaseBatch();
    // THE CALLER CAN BE ANOTHER THREAD THAN THE ONE THAT SCANS, WHICH IS THE ONLY ONE TO SET THE FIELD
    final ScanBuffers current = buffers;
    if (current != null)
      current.release();
  }

  private void releaseBatch() {
    if (readAhead != null)
      readAhead.release();
  }

  private void holdReadAhead(final long bytes) {
    if (readAhead == null)
      readAhead = ScanReadAheadBudget.newReservation(this);
    readAhead.reserve(bytes);
  }

  /**
   * #11590: a batch that goes on with the page kept from the batch before reads it at the version it was taken, while the
   * transaction may have written that page in between (its first write took its own image of it): those reads then miss what
   * others committed there as that image does, and a commit-time merge of the page has to know them. They are recorded on the
   * image, the page read stays the same, so the rows the scan returns do not change. One lookup per batch, and only for a page
   * the transaction did not hold written when the scan took it.
   */
  private void trackReadsOfKeptPage() {
    if (currentPage == null || currentPageImage != null && currentPageImageTransaction == readInTransaction)
      return;
    currentPageImage = database.getTransaction().getOwnImageForTracking(currentPage.getPageId());
    currentPageImageTransaction = readInTransaction;
    if (currentPageImage == null)
      return;
    if (currentPage.getVersion() < currentPageImage.getVersion())
      // another transaction committed to the page after the scan took it and before this one wrote it: the scan goes on reading
      // what that commit replaced, while the image holds it and so passes every check at commit
      currentPageImage.markReadAtAnOlderVersion();
    if (positions == null)
      // a scan of the page: positions mode records each slot it reads instead
      database.getTransaction().trackScanOfKeptPage(currentPageImage);
  }

  /**
   * The page just taken is the transaction's own image when it is a written one (#11590), and then the committed page may have records
   * that image hides (#15892). Resolved once per page, and before the reads of the page are recorded, see
   * {@code TransactionContext.trackScanOfPage}.
   */
  private void bindCurrentPageImage(final long transaction) throws IOException {
    currentPageImage = currentPage instanceof MutablePage image ? image : null;
    currentPageImageTransaction = transaction;
    currentCommittedPage = bucket.committedPageHiddenByImage(currentPage);
    recordCountInCurrentPage = bucket.getSlotCountToScan(currentPage, currentCommittedPage);
  }

  /** Whether the slot holds a record the page in hand, the transaction's own image, does not have and the committed page does (#15892). */
  private boolean isHiddenByOwnImage(final int slot) {
    try {
      return currentCommittedPage != null && bucket.isSlotUnused(currentPage, slot)
          && bucket.hiddenRecordPosition(currentCommittedPage, slot) != 0;
    } catch (final RuntimeException | IOException e) {
      // A CORRUPTED SLOT: readSlot() REPORTS IT
      return false;
    }
  }

  private void fetchNext() {
    if (prefetchIndex < writeIndex)
      return;

    // AN ITERATOR CAN BE KEPT OPEN FOR LONG BETWEEN TWO READS: THE GRANT IS ASKED AGAIN FOR EVERY BATCH, NOT ONLY WHEN IT IS CREATED.
    // ONE LOOKUP OF THE BOUND USER PER BATCH OF UP TO PREFETCH_SIZE RECORDS
    database.checkPermissionsOnFile(bucket.fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    // THE BATCH BEFORE IS HANDED OVER: ITS BYTES GO BACK TO THE POOL, SO THAT THIS BATCH SEES WHAT IS REALLY LEFT
    releaseBatch();

    // One lookup per batch: every record of the batch is read now, in this transaction
    readInTransaction = database.getTransaction().getBeginSequence();

    recordsRead = 0;
    copiedBytes = 0L;
    pageBytes = 0L;
    // A PAGE KEPT FROM THE BATCH BEFORE IS HELD BY THIS ONE TOO, AND COUNTS AGAIN
    countedArray = null;
    endedAtPage = false;
    limitedByBudget = false;
    // #16310: BEFORE THE READ LOCK
    MemoryPressure.relieve(refusalGuard);
    if (refusalGuard != null)
      QueryHeapBudget.checkMemoryPressure(refusalGuard);
    // READ ONCE FOR THE WHOLE BATCH, BEFORE ANY RECORD IS: THE METHOD OF THE SAME NAME ONLY COMPUTES IT
    final long batchLimit = batchByteLimit();
    final ScanBuffers scan = scanBuffers();
    final ScanBuffers outerScan = PageManager.enterScan(scan);
    try {
      database.executeInReadLock(() -> {
        prefetchIndex = 0;
        nextBatch[prefetchIndex] = null;
        trackReadsOfKeptPage();

        // A BATCH OF LARGE RECORDS ENDS BY BYTES, NOT BY COUNT: 1,024 RECORDS OF 100KB WOULD BE 100MB PER BUCKET, PER SCAN (#9404)
        // copiedBytes == 0 KEEPS A BATCH OF RECORDS ON THEIR OWN PAGE GOING TO THE END OF THE PAGE, EVEN WHEN THE LIMIT IS 0: THE PAGES THEY
        // KEEP ARE WEIGHED BEFORE THE NEXT ONE IS TAKEN (#15811)
        for (writeIndex = 0; writeIndex < nextBatch.length && (copiedBytes == 0 || copiedBytes < batchLimit); ) {
          if (positions != null) {
            if (!readNextPosition(batchLimit))
              return null;
            continue;
          }

          if (currentPage == null) {
            if (forwardDirection) {
              // MOVE FORWARD
              if (nextPageNumber >= totalPages)
                return null;
            } else {
              // MOVE BACKWARDS
              if (nextPageNumber < 0)
                return null;
            }
            if (endsBeforeNextPage(batchLimit))
              return null;

            if (scan != null)
              scan.moveTo(nextPageNumber);
            // THE RECORDS OF THE PAGE THAT ARE VIEWS OF IT ARE COUNTED (addUser), SO IT IS A TRANSIENT READ FOR EVERYTHING ELSE
            currentPage = database.getTransaction()
                .getPageForTransientReads(new PageId(database, bucket.file.getFileId(), nextPageNumber), bucket.pageSize);
            // #11590: see setPosition
            bindCurrentPageImage(readInTransaction);
            database.getTransaction().trackScanOfPage(currentPageImage);

            if (!forwardDirection && currentRecordInPage == Integer.MAX_VALUE)
              currentRecordInPage = recordCountInCurrentPage - 1;
          }

          if (recordCountInCurrentPage > 0 &&
              (forwardDirection && currentRecordInPage < recordCountInCurrentPage) ||
              (!forwardDirection && currentRecordInPage > -1)
          ) {
            try {
              readSlot();
            } finally {
              if (forwardDirection)
                currentRecordInPage++;
              else
                currentRecordInPage--;
            }

          } else if (forwardDirection && currentRecordInPage >= recordCountInCurrentPage) {
            currentRecordInPage = 0;
            currentPage = null;
            nextPageNumber++;
          } else if (!forwardDirection && currentRecordInPage < 0) {
            currentRecordInPage = Integer.MAX_VALUE;
            currentPage = null;
            nextPageNumber--;
          } else {
            if (forwardDirection)
              currentRecordInPage++;
            else
              currentRecordInPage--;
          }
        }
        return null;
      });
    } finally {
      PageManager.exitScan(outerScan);
      if (writeIndex == 0 && scan != null && currentPage == null) {
        // NOTHING LEFT TO READ
        scan.release();
        buffers = null;
      }
      if (recordsRead > 0)
        database.countRecordsRead(recordsRead);
      countedArray = null;
      // WHAT THE BATCH KEEPS IN THE HEAP IS HELD IN THE POOL UNTIL THE BATCH IS HANDED OVER
      if (copiedBytes + pageBytes > 0 && ScanReadAheadBudget.isEnabled())
        holdReadAhead(copiedBytes + pageBytes);
      // A BATCH IS REDUCED WHEN THE BUDGET, NOT THE SETTING, ENDED IT: WHAT IT HOLDS REACHED THE SHARE (AN EMPTY BUCKET, OR RECORDS THAT
      // END WITH THEIR PAGE OR FILL THE BATCH BY COUNT, ARE NOT SLOWED BY IT)
      if (limitedByBudget && (endedAtPage || copiedBytes > 0 && copiedBytes >= batchLimit)) {
        ++shrunkBatches;
        QueryHeapBudget.scanBatchShrunk();
      }
    }
  }
}
