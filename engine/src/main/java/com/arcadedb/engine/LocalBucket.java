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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.database.RecordFactory;
import com.arcadedb.database.RecordInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.BrokenChunkChainException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.ExternalBucketNotFoundException;
import com.arcadedb.exception.PageCorruptionException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.IntIntHashMap;
import com.arcadedb.utility.LockManager;
import com.arcadedb.utility.LongHashSet;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.logging.Level;

import static com.arcadedb.database.Binary.INT_SERIALIZED_SIZE;
import static com.arcadedb.database.Binary.LONG_SERIALIZED_SIZE;

/**
 * PAGE CONTENT = [version(long:8),recordCountInPage(short:2),recordOffsetsInPage(2048*uint=8192)]
 * <br><br>
 * Record size is the length of the record, managing also the following special cases:
 * <ul>
 * <li>> 0 = active record</li>
 * <li>0 = deleted record</li>
 * <li>-1 = placeholder pointer that points to another record in another page</li>
 * <li>-2 = first chunk of a multi page record</li>
 * <li>-3 = after first chunk of a multi page record</li>
 * <li>-4 = first chunk of a placeholder content record that no page could host whole</li>
 * <li><-5 = placeholder content pointed from another record in another page</li>
 * </ul>
 * The record size is stored as a varint (variable integer size) + the length of the size itself.
 * So if the record size is 10, it would take 1 byte (to store the number 10 in 7 bits) + 1 byte (to store how many bytes is 10))
 * The minimum size of a record stored in a page is 5 bytes. If the record is smaller than 5 bytes,
 * it is filled with blanks.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LocalBucket extends PaginatedComponent implements Bucket {
  public static final    String                    BUCKET_EXT                       = "bucket";
  public static final    int                       CURRENT_VERSION                  = 0;
  // Bucket file-format version 1 is reserved for paired external-property buckets. They hold heavier records,
  // so the page-slot table is sized down to 256 (vs 2048 at v0). The bucket-page header (computed by
  // contentHeaderSize = PAGE_RECORD_TABLE_OFFSET + maxSlots*4) shrinks from 8194 bytes at v0 to 1026 bytes at
  // v1 - reclaiming ~7KB of header per page that becomes available for value blobs. Sized to host typical
  // 1-2KB records (especially with compression enabled).
  public static final    int                       EXTERNAL_BUCKET_VERSION          = 1;
  private static final   int                       DEF_MAX_RECORDS_IN_PAGE_V1       = 256;
  public static final    long                      RECORD_PLACEHOLDER_POINTER       = -1L;    // USE -1 AS SIZE TO STORE A PLACEHOLDER (THAT POINTS TO A RECORD ON ANOTHER PAGE)
  public static final    long                      FIRST_CHUNK                      = -2L;    // USE -2 TO MARK THE FIRST CHUNK OF A BIG RECORD. FOLLOWS THE CHUNK SIZE AND THE POINTER TO THE NEXT CHUNK
  public static final    long                      NEXT_CHUNK                       = -3L;    // USE -3 TO MARK THE SECOND AND FURTHER CHUNK THAT IS PART OF A BIG RECORD THAT DOES NOT FIT A PAGE. FOLLOWS THE CHUNK SIZE AND THE POINTER TO THE NEXT CHUNK OR 0 IF THE CURRENT CHUNK IS THE LAST (NO FURTHER CHUNKS)
  /** The reason a chain walk gives when a continuation slot was freed; the chunk index it left follows it (#10987). */
  private static final   String                    CHUNK_SLOT_CLEANED_REASON        = "chunk slot cleaned at chunk ";
  private static final   long                      HEAD_FREE_RECHECK_NANOS          = 50_000L;
  /**
   * What {@link #decodeNextChunkLink} answers for a chunk that is the last of its chain. Not a value the next-chunk field
   * stores (that is 0): the decoded link is a bucket position, where 0 is a real chunk (#10853).
   */
  static final           long                      NO_NEXT_CHUNK                    = -1L;
  /**
   * The head chunk of a placeholder CONTENT record - same on-page layout as {@link #FIRST_CHUNK}, and reached through a
   * {@link #RECORD_PLACEHOLDER_POINTER} on another page instead of standing for a record of its own (#6196).
   * <p>
   * A content record is otherwise recognised by the NEGATIVE size marker its slot carries, and every reader that walks
   * a page skips it on that basis. A content record no page can host whole has no size in its slot at all - it is a
   * chunk chain - so before this marker existed its head was written as a plain {@link #FIRST_CHUNK} and the "this slot
   * is somebody's content" information was lost at that moment: {@code scan()} handed the bytes out a second time as a
   * document of their own, {@code count()} counted them, and {@code check()} reported a multi-page record where there
   * was a surrogate.
   * <p>
   * It costs nothing in the stored format: -4 was the one value the marker namespace still had free between
   * {@link #NEXT_CHUNK} and {@link #RECORD_PLACEHOLDER_CONTENT}, and it is one zigzag byte exactly like the markers
   * either side of it. Databases written before it still hold the ambiguous shape; {@link #check} reports one and
   * repairs it in place with {@code fix}, so no reader has to tolerate the ambiguity for ever.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public static final    long                      FIRST_CHUNK_PLACEHOLDER_CONTENT  = -4L;
  protected static final int                       PAGE_RECORD_COUNT_IN_PAGE_OFFSET = 0;
  protected static final int                       PAGE_RECORD_TABLE_OFFSET         =
          PAGE_RECORD_COUNT_IN_PAGE_OFFSET + Binary.SHORT_SERIALIZED_SIZE;
  private static final   int                       DEF_MAX_RECORDS_IN_PAGE          = 2048;
  /**
   * Every record is padded to at least this many bytes of content, because the size a slot stores doubles as the
   * marker namespace: a placeholder CONTENT record stores its size NEGATED, so a record shorter than 5 bytes would
   * write a -1..-4 that {@link #RECORD_PLACEHOLDER_POINTER} (-1), {@link #FIRST_CHUNK} (-2) and
   * {@link #NEXT_CHUNK} (-3) already own. Hence {@link #RECORD_PLACEHOLDER_CONTENT} = -5: anything below it is a
   * size, anything above it is a marker.
   * <p>
   * It says nothing about how much room a record needs to SPILL - that is
   * {@link #MINIMUM_SPACE_FOR_FIRST_CHUNK}, and the two are independent. (The comment that used to sit here
   * conflated them, claiming a record "cannot be < 13 bytes in case of update and placeholder".)
   */
  private static final   int                       MINIMUM_RECORD_SIZE              = 5;
  /** Boundary between the size of a placeholder content record (stored negated, so &lt; -5) and the markers above it. */
  private static final   long                      RECORD_PLACEHOLDER_CONTENT       = MINIMUM_RECORD_SIZE * -1L;
  /**
   * Bytes a chunk's marker is BUDGETED at when room for the chunk is being asked for, as opposed to the bytes it
   * really took, which {@code writeNumber} reports once the marker is written. Two rather than one because the budget
   * has to hold for every marker a chunk can wear, and over-budgeting by a byte only ever leaves a chunk one byte of
   * content short - it can never make a request smaller than the write that follows it.
   */
  private static final   int                       CHUNK_MARKER_BUDGET              = 2;
  /**
   * Bytes a slot needs to host the HEAD chunk of a multi-page record: the {@link #FIRST_CHUNK} marker (at
   * {@link #CHUNK_MARKER_BUDGET}), the chunk size and the pointer to the next chunk, plus at least one byte of
   * content. That is {@link #chunkFootprint} of an empty chunk, which is what makes this the same arithmetic every
   * writer and every page walk uses. A slot that cannot reach it is the only case left where a record that outgrows
   * its page still spills into a placeholder instead of a chunk chain (#6149).
   * <p>
   * <b>The 2 budgeted for the marker is deliberately more than the 1 byte {@code writeNumber} really spends on
   * {@link #FIRST_CHUNK}, and that does not put this constant at odds with the {@code Binary.getNumberSpace} the
   * replay measures.</b> Both sides target the same TOTAL footprint, never the marker on its own:
   * {@code writeMultiPageRecord} derives {@code chunkSize} from the room it is given minus the marker it actually
   * wrote, so the spare byte simply becomes chunk content ({@code 14 - 1 - 4 - 8 = 1} byte of content), and
   * {@code rebaseRecordOnPage} re-derives the same 14 as {@code getNumberSpace(FIRST_CHUNK) + body.length}, the
   * body being the chunk image those very bytes produced. Raising the budget only makes the head chunk carry one
   * more byte of content; it can never make the two sides disagree.
   */
  private static final   int                       MINIMUM_SPACE_FOR_FIRST_CHUNK    = chunkFootprint(CHUNK_MARKER_BUDGET, 0);
  /**
   * Bytes of record area a page must keep after its header and its slot table, so that the minimum page size is not a degenerate
   * one. The slot table does not shrink with the page, so at the bare minimum of one head chunk (14 bytes) a record of a few
   * hundred bytes spans dozens of pages, and a batch of 500 records dirties hundreds of thousands of them: the transaction buffer
   * overflowed 2GB (issue #11286) or the JVM ran out of memory.
   */
  private static final   int                       MINIMUM_RECORD_AREA_IN_PAGE      = 4096;
  /**
   * The largest page a bucket can be created with, and the largest value of the default page size settings: 16 times the default
   * page of a bucket and 4 times the one of an external-property bucket. Enforced where a size is chosen only: a bucket that
   * already has larger pages is opened, read and written as before.
   */
  public static final    int                       MAXIMUM_PAGE_SIZE                = 1024 * 1024;
  /**
   * Bytes a {@link #RECORD_PLACEHOLDER_POINTER} takes in its slot: the marker plus the 8-byte position of the content
   * record. The same 1 + 8 every page walk charges a pointer slot ({@code getPageOccupiedInBytes}), and more than the
   * smallest slot holds, which is why the spill that writes one has to make room for it first (#10617).
   */
  private static final   int                       PLACEHOLDER_POINTER_FOOTPRINT    =
          Binary.getNumberSpace(RECORD_PLACEHOLDER_POINTER) + LONG_SERIALIZED_SIZE;
  /**
   * The content size every record of its own is padded to when it is written (#10859): with its one-byte size marker
   * it takes exactly a {@link #PLACEHOLDER_POINTER_FOOTPRINT}, so the day it outgrows its page the slot turns into a
   * pointer IN PLACE, without asking any other record of the page for the bytes it misses (#10617, #10637, #10669).
   * Padding is what the reader already tolerates below {@link #MINIMUM_RECORD_SIZE}: a record's deserializer stops at
   * the property count it reads, not at the end of the slot. A placeholder's CONTENT record is not padded to it: its
   * slot is referenced from another page and never becomes a pointer itself.
   */
  private static final   int                       MINIMUM_PADDED_RECORD_SIZE       = PLACEHOLDER_POINTER_FOOTPRINT - 1;
  /**
   * Bytes the smallest head chunk of a placeholder's content takes: its marker, the chunk header and one byte of
   * content. A content record holding more than this can give the rest to its page by becoming one (#10859).
   */
  private static final   int                       PLACEHOLDER_CONTENT_HEAD_MINIMUM_FOOTPRINT =
          chunkFootprint(Binary.getNumberSpace(FIRST_CHUNK_PLACEHOLDER_CONTENT), 1);
  /**
   * No fingerprint could be taken of the part of a record that lives off its own page: see
   * {@link #offPageContentFingerprint(RID, BasePage, boolean)}.
   */
  public static final    long                      NO_OFF_PAGE_FINGERPRINT          = 0L;
  /**
   * The record has nothing off its own page - a chunk chain of one chunk, all of it in the head. A real value,
   * distinct from "unknown", and also where a hash that lands on {@link #NO_OFF_PAGE_FINGERPRINT} is moved to.
   */
  private static final   long                      EMPTY_OFF_PAGE_FINGERPRINT       = 1L;
  private static final   long                      FNV_OFFSET_BASIS                 = 0xcbf29ce484222325L;
  private static final   long                      FNV_PRIME                        = 0x100000001b3L;
  private static final   int                       CHUNKS_BEFORE_LOOP_DETECTION     = 64;
  /**
   * Layout of the trace {@link #loadMultiPageRecord} keeps of the chain it walked, one stride per chunk consumed, so
   * the read can be validated against what it actually READ instead of against the version of the pages that read
   * happened to touch (#6217). Five longs in one flat array rather than an object per chunk: this is the read path of
   * every record too big for its page, and the trace is thrown away at the end of the read. The fifth says whether a
   * retry reads that chunk's page afresh (#9070): under {@code REPEATABLE_READ} only a page this read pinned itself can
   * be released and re-pinned, a page the transaction held before keeps answering with the image it already has.
   * <p>
   * The two things NOT in it are the ones that are derivable: a chunk's content offset inside the assembled record is
   * the sum of the sizes before it, and the pointer a chunk carries to the next one is that chunk's own
   * (page, slot) - which is why the validation can check the chain's SHAPE, and not only its bytes, without storing
   * anything more.
   */
  private static final   int                       CHAIN_TRACE_STRIDE               = 5;
  /** Chunks of a chain the walk of {@link #loadMultiPageRecord} keeps as views of their pages instead of copying them out. */
  private static final   int                       UNCOPIED_CHUNK_VIEWS             = 4;
  private static final   int                       CHAIN_TRACE_PAGE_NUMBER          = 0;
  private static final   int                       CHAIN_TRACE_PAGE_VERSION         = 1;
  private static final   int                       CHAIN_TRACE_SLOT                 = 2;
  private static final   int                       CHAIN_TRACE_CHUNK_SIZE           = 3;
  private static final   int                       CHAIN_TRACE_REFRESHABLE          = 4;
  /** No page the read walked has moved since: the chain is trivially the one that was read. */
  private static final   int                       CHAIN_READ_UNCHANGED             = 0;
  // #9620: the snapshot chain of a record read from pages not all pinned. Matches no traced chain, and still says the record
  // was read in the transaction
  private static final   long[]                    NO_SNAPSHOT_CHAIN                = new long[0];
  /** A page the read walked has moved, but not one byte this record owns on it: the read stands (#6217). */
  private static final   int                       CHAIN_READ_REVALIDATED           = 1;
  /** The record itself moved under the read: what was assembled may be a mix of two commits, so it is thrown away. */
  private static final   int                       CHAIN_READ_CHANGED               = 2;
  private static final   long                      MINIMUM_SPACE_LEFT_IN_PAGE       = 50L;
  private static final   int                       MAX_PAGES_GATHER_STATS           = 100;
  /** Pages an insert tries before opening a new one when running transactions have taken the room it found (#9694). */
  private static final   int                       MAX_INSERT_PAGE_ATTEMPTS         = 3;
  /** What a slot claim answers when the committed page moved after it was measured, so the measure has to be taken again (#15832). */
  private static final   int                       INSERT_PAGE_MOVED                = -2;
  /** Queued pages one allocation measures and lists again at most (#9694). */
  private static final   int                       MAX_RELISTS_PER_ALLOCATION       = 4;
  private static final   long                      MAX_TIMEOUT_GATHER_STATS         = 5000L;
  /**
   * Pages one gather scan reads at most (#9575). A scan that has not visited the whole file picks up where it stopped the next
   * time it runs, so a gather costs the same whatever the size of the bucket: about 0.3 s of reads every
   * {@value #MAX_TIMEOUT_GATHER_STATS} ms on a disk that serves 300 us per uncached page, where reading every page of a 3M-page
   * bucket stopped the writer for 20 minutes.
   */
  private static final   int                       GATHER_STATS_MAX_PAGES_PER_SCAN  = 1024;
  private static final   int                       GATHER_STATS_MIN_SPACE_PERC      = 10;
  /**
   * Whether the free-space claims the write paths make are held against the commit-time measurement (#6396). On
   * exactly when assertions are - surefire's default, never a production run - because the check IS an assertion:
   * it costs two field stores per write, and a comparison against a page walk the compression was doing anyway.
   * <p>
   * It is gated a second time, by {@code reuseSpaceMode}: {@link #updatePageStatistics} returns before stating a
   * claim below {@link REUSE_SPACE_MODE#HIGH}, so under a non-default {@code arcadedb.bucketReuseSpaceMode} every
   * page stays at {@link MutablePage#FREE_SPACE_CLAIM_UNKNOWN} and the check goes quiet. That is right rather than
   * an oversight - there are no deltas to keep honest when nothing is tracking free space - but it is worth knowing
   * before wondering why the assertion never fires.
   */
  private static final   boolean                   CHECK_FREE_SPACE_CLAIMS          = LocalBucket.class.desiredAssertionStatus();
  private static final   int                       SPARE_SPACE_FOR_GROWTH           = 32;
  /** Test-only seam run by a {@link #count()} recompute after it read its stamp, before its scan (#8640). */
  static volatile        Runnable                  recountScanHookForTesting;
  /**
   * Test-only seam run by every walk of {@link #assembleFromNewestCommitted} once it has read the head chunk, before it follows the
   * chain (Task 14 of #10662): where a test lands a commit, a replicated apply or a delete in the middle of a walk. Null in production.
   * Package-private; tests of other packages set it through the test-scope {@code LocalBucketTestAccess}.
   */
  static volatile        Runnable                  committedWalkHookForTesting;
  /**
   * Test-only seam run by {@link #claimInsertSlot} between the measurement of the page and the reservation of the slot (#15832): where
   * a test lands the commit of another transaction. Null in production.
   */
  static volatile        Runnable                  insertClaimHookForTesting;
  protected final        int                       contentHeaderSize;
  private final          int                       maxRecordsInPage;
  /** The first position past the last page an {@code int} can number: see {@link #namesNoSlot(long)}. */
  private final          long                      positionsLimit;
  private final          AtomicLong                cachedRecordCount                = new AtomicLong(-1);
  // Task 14 of #10662: walks of a newest committed chain redone because a publication overlapped them, and redos under the lock
  private final          AtomicLong                committedWalkRedos               = new AtomicLong();
  private final          AtomicLong                committedWalkLockRedos           = new AtomicLong();
  // #8640: bumped under this bucket's monitor by every replicated apply that writes its pages WITHOUT the file lock
  // while the counter is unknown; a count() recompute publishes only if it did not move since its scan started
  private                long                      unlockedApplyStamp;
  // #8640: set when a replicated apply timed out on this bucket's lock, so the following ones do not wait again for the
  // same long recompute; cleared by the first apply that gets the lock
  private volatile       boolean                   applyLockContended;
  // #8649: set once recomputes keep being refused: the applies then wait for a running recompute again, bounded by the
  // length of the last scan, so the next recompute gets the quiet window it needs to publish. Cleared by a publish (or
  // any known counter), or by a patient wait that still timed out, which also starts a back-off (below)
  private volatile       boolean                   applyLockPatient;
  // #8649: System.nanoTime() before which the applies do not turn patient again, set when a patient wait timed out so
  // the apply thread is not stalled behind every scan of a bucket whose scans outgrew the bound. 0 = no back-off
  private volatile       long                      applyLockPatientBackoffUntilNanos;
  // #8649: wall time of the last count() recompute scan that ran under the bucket lock, in ms. Sizes the patient wait.
  // A lock-free recompute (lock timeout) leaves it alone; while it is still 0 a patient wait is just the commit timeout,
  // and a timed-out one is corrected by the back-off, which the next locked scan sizes
  private volatile       long                      lastRecountScanMs;
  // #8649: recomputes refused because an unlocked apply overlapped their scan, in total and since the last publish.
  // Written under this bucket's monitor, like unlockedApplyStamp; the run is volatile so the applies read it lock-free
  private                long                      recountPublishesRefused;
  private volatile       long                      consecutiveRecountPublishesRefused;
  // Number of count() recomputes running while HOLDING this bucket's file lock. A replicated apply waits for the lock
  // only while one does: any other holder is a commit, and on a replica that commit holds the lock until this node
  // applies its own entry, so waiting for it stalls the apply thread for the whole commit lock timeout
  private final          AtomicInteger             recountsHoldingLock              = new AtomicInteger();

  /**
   * Bucket purpose tag. Declared up here (next to the {@link #purpose} field that uses it) so the enum is the
   * first thing a reader sees alongside the other bucket-level constants - the alternative was burying it
   * mid-file between unrelated state, which made the EXTERNAL property contract hard to discover.
   */
  public enum Purpose {
    /** Bucket holding the primary records of a type (vertex/edge/document). Targetable by user DML. */
    PRIMARY,
    /** Paired infrastructure bucket holding externalised property values. NOT targetable by user DML. */
    EXTERNAL_PROPERTY
  }

  // Buckets are PRIMARY by default (they hold the primary records of a type and are user-targetable via DML).
  // Internal kinds (e.g. EXTERNAL_PROPERTY) hold serializer infrastructure that user-facing DML must not target.
  // The purpose is persisted in schema.json (per-type) and restored at load time, see LocalDocumentType.
  private                Purpose                   purpose                          = Purpose.PRIMARY;
  // pageId → free-space-bytes. TreeMap ordering is unused (verified by grep), so a primitive
  // open-addressing map saves memory and avoids Integer boxing on every read/write/remove on
  // the page-allocation hot path. Bounded by MAX_PAGES_GATHER_STATS (100). Single-threaded
  // access is enforced by `synchronized (freeSpaceInPages)` blocks at every callsite.
  private final          IntIntHashMap             freeSpaceInPages                 = new IntIntHashMap();
  // #5279: pageNumber → slots/space handed out to the transactions that are currently inserting into that page but
  // have not committed yet. Without it, every concurrent transaction inserting into the same bucket picked the SAME
  // free slot of the SAME page (same optimistic RID) and all but the first failed at commit with a page-level
  // ConcurrentModificationException, even though two inserts of DIFFERENT records always commute. An entry exists
  // only while at least one transaction is inserting into that page, so the map is as small as the write
  // concurrency; see reserveInsertSlot().
  // Not final, like the two maps below: a replacement built by a schema reload adopts them (issue #9835, see
  // carryOverFrom()).
  private                Map<Integer, PageInsertReservation> insertReservations     = new ConcurrentHashMap<>();
  // #9694: pageNumber → the transaction that created that page and has not ended yet. The creator lists its page in
  // freeSpaceInPages, and page numbers are committed out of order, so other transactions could otherwise read it as an
  // empty page below their horizon and claim the slots its creator already wrote. Released when the creator ends.
  private                Map<Integer, TransactionContext> inFlightNewPages          = new ConcurrentHashMap<>();
  // #9694: pages whose reservations are gone and that wait to be measured and listed in freeSpaceInPages again by the
  // next allocation; filled from transaction teardown, which must not read pages (see relistPage()).
  private                Set<Integer>              pagesToRelist                    = ConcurrentHashMap.newKeySet();
  // #12336: position -> how many running statements hold it, for a record deleted while a statement may still refer to it by
  // RID (a Cypher label write replaces the record and keeps a statement-wide map keyed by the original RID). A freed slot is
  // handed to the next insert once the delete commits, which made the RID name two records; a held position is never handed
  // out until every statement holding it released it (two concurrent statements can both hold one before either commits).
  // Adopted by a schema reload like the reservations, since the statement releases into the instance it held on.
  private                Map<Long, Integer>        heldPositions                    = new ConcurrentHashMap<>();
  private final          REUSE_SPACE_MODE          reuseSpaceMode;
  // #4958: both fields are read/written outside the freeSpaceInPages monitor on some paths (delete,
  // updatePageStatistics), so they must be safe on their own: volatile timestamp + atomic counter.
  private volatile       long                      timeOfLastStats                  = 0L;
  // #8660: a gather stops at MAX_PAGES_GATHER_STATS entries. When it did, the next one resumes at the page after the one it
  // stopped on instead of rescanning the same head of the file, and is not held back by the timeout. Guarded by the
  // `freeSpaceInPages` monitor (gatherTruncated is also read outside it, hence volatile).
  private                int                       gatherResumePage                 = 0;
  private volatile       boolean                   gatherTruncated                  = false;
  // #9575: the gather goes round the file in slices of at most gatherPagesPerScan pages, starting at gatherResumePage. This
  // is what is left of the lap the last change asked for: while it is above 0 the next slice is due once the timeout is over,
  // with or without a new change. A change restarts a whole lap from the cursor, because the page it touched may be one this
  // lap has already passed: under a steady trickle of changes the lap never ends, and the scan keeps going round the file at
  // one slice per timeout, which is the bound it is held to either way. Guarded by the `freeSpaceInPages` monitor (also read
  // outside it, hence volatile).
  private volatile       int                       gatherPagesLeftInLap             = 0;
  // #10709: the lowest page whose room the full map turned away since the last gather, -1 for none. That room is known to exist
  // and known to nothing else, so like a scan cut short by the full map (#8660) it makes the next gather due whatever the clock
  // says, and the gather starts there. It takes a full map to set it, so it cannot ask for a scan per allocation. Guarded by the
  // `freeSpaceInPages` monitor (also read outside it, hence volatile).
  private volatile       int                       unlistedRoomFrom                 = -1;
  // GATHER_STATS_MAX_PAGES_PER_SCAN, changed only by setGatherPagesPerScanForTesting (volatile: from the test's thread)
  private volatile       int                       gatherPagesPerScan               = GATHER_STATS_MAX_PAGES_PER_SCAN;
  private final          AtomicLong                changesFromLastStats             = new AtomicLong();
  // how many gather scans ran (not how many were asked for): lets a test pin that a bulk write does not rescan the bucket per record
  private final          AtomicLong                gatherScans                      = new AtomicLong();
  // how many pages those scans read: what a scan costs is the pages it reads, which a count of scans cannot show (#9575)
  private final          AtomicLong                gatherPagesRead                  = new AtomicLong();
  // how many slots of a page's record table the inserts read to find where the next record goes: what an insert costs is the slots it
  // reads, which lets a test pin that a page with holes is not walked slot by slot for every record (#10612)
  private final          AtomicLong                insertSlotsRead                  = new AtomicLong();
  // how many record-table slots a growth that did not fit walked looking for holes to pack (#10700): lets a test pin that a
  // page every write of which kept it packed is not walked again for each record that spills out of it (#11925)
  private final          AtomicLong                growthHoleWalkSlots              = new AtomicLong();

  private enum REUSE_SPACE_MODE {
    LOW, MEDIUM, HIGH
  }

  /**
   * Reads {@code arcadedb.bucketReuseSpaceMode} from the OWNING DATABASE's configuration, not from the JVM-wide
   * {@link GlobalConfiguration} enum. The setting is declared {@code SCOPE.DATABASE} and {@code ALTER DATABASE}
   * persists it per database, but both constructors used to read the static value, so a database tuned to
   * {@code low} kept whatever the process default said and the persisted schema recorded a value the engine ignored
   * (issue #7121). Every other DATABASE-scoped setting in this class is already read this way - see
   * {@code COMMIT_LOCK_TIMEOUT}, {@code BUCKET_WIPEOUT_ONDELETE} and {@code TX_RETRIES} below.
   */
  private static REUSE_SPACE_MODE reuseSpaceModeOf(final DatabaseInternal database) {
    return REUSE_SPACE_MODE.valueOf(
        database.getConfiguration().getValueAsString(GlobalConfiguration.BUCKET_REUSE_SPACE_MODE).toUpperCase(Locale.ENGLISH));
  }

  /** The mode this bucket resolved at construction. Package-private for unit testing (issue #7121). */
  String reuseSpaceModeName() {
    return reuseSpaceMode.name();
  }

  /**
   * Slots and page space handed out to the transactions currently inserting into ONE bucket page (issue #5279).
   * Every access is made under the entry's own monitor, which serialises the claims on a given page.
   */
  private static final class PageInsertReservation {
    /** First slot index no transaction has been given yet: the append high-water mark of the page. */
    private int          nextFreeSlot;
    /** First content offset no transaction has been given yet: the space high-water mark of the page. */
    private int          nextFreeOffset;
    /** Slots reserved by still-running transactions. */
    private final BitSet reservedSlots = new BitSet();
    /** Number of reservations not released yet: the whole entry is dropped when it reaches zero. */
    private int          outstanding;
    /**
     * The only transaction holding reservations on this page, or {@code null} once a second one joined. While a page
     * is uncontended its owner's own view of it is authoritative and the high-water marks must NOT be used: they only
     * ever grow, so a long transaction that deletes and re-inserts (a bulk rewrite) would otherwise see the page as
     * permanently full and start a new one per record.
     */
    private volatile Object soleOwner;
    /** Set when the entry was taken out of the map, so a claim that raced with the removal retries on a fresh one. */
    private boolean         removed;
    /**
     * Set when an insert was turned away from this page and the page was taken out of freeSpaceInPages (#9694): the
     * room its committed image shows was promised to the running transactions. The last release lists it again, so
     * room those transactions give back by rolling back is not left unlisted until the next gather.
     */
    private boolean         delisted;
    /**
     * The layout of the committed page as last measured for a claim made with an older image (#15721), or {@code null}. Immutable
     * and checked against the committed version on every use, so it is read and replaced without the entry's monitor.
     */
    private volatile CommittedLayout committedLayout;
  }

  /** The record count and the content insertion offset of one committed version of a page (#11498). */
  private record CommittedLayout(long version, int recordCount, int contentEnd) {
  }

  private static final Function<Integer, PageInsertReservation> NEW_INSERT_RESERVATION = k -> new PageInsertReservation();

  /**
   * What a slot {@link #check} walked turned out to hold. Decided while the slot is read and counted ONCE at the end
   * of the block (#6293): the classification used to increment the counters inline while the repairs ran after it, so
   * a record CHECK DATABASE FIX deleted during the run was reported both under {@code totalDeletedRecords} and under
   * the category it had held before - one run describing the same record twice, which is exactly what an operator
   * diffs across runs to decide whether a FIX did anything.
   */
  private enum SlotCategory {
    /** Counted by nothing: a slot too corrupted to classify that this run was not asked to repair. */
    UNCLASSIFIED,
    DELETED,
    ACTIVE,
    PLACEHOLDER_POINTER,
    SURROGATE,
    MULTI_PAGE,
    CHUNK
  }

  /**
   * What the target of a placeholder POINTER turned out to be (see {@link #classifyPlaceholderTarget}).
   */
  private enum PlaceholderTarget {
    /** A content record of a shape this build recognises: a negated size marker, or a head chunk that says so. */
    CONTENT,
    /**
     * A head chunk still wearing the ambiguous {@link #FIRST_CHUNK} - what every release before #6196 wrote for a
     * content record no page could host whole, and what a scan hands out a second time as a document of its own.
     */
    LEGACY_AMBIGUOUS,
    /**
     * Nothing a pointer may lead to: a slot that was deleted, a position past the end of the bucket, or a marker that
     * is neither a negated size nor a content head. The record is then gone from every scan and still counted by
     * {@code count(*)}, which is the disagreement #6292 is about.
     */
    DANGLING,
    /** The target's page could not be read: an I/O fault, and evidence of nothing. */
    UNREADABLE
  }

  /**
   * The tallies {@link #check} accumulates. One object rather than a dozen locals so the passes that RECONCILE them
   * after the walk - the placeholder pointers (#6292, #6196) and the orphaned chunks (#6294) - can be named methods
   * instead of another few hundred lines inline.
   */
  private static final class CheckStats {
    private long totalAllocatedRecords;
    private long totalActiveRecords;
    private long totalPlaceholderRecords;
    private long totalSurrogateRecords;
    private long totalMultiPageRecords;
    private long totalDeletedRecords;
    private long totalMaxOffset;
    private long totalChunks;
    private long orphanedChunks;
    private long crossLinkedChunks;
    private long crossLinkedChunksRepaired;
    private long orphanedChunksReclaimed;
    private long danglingPlaceholderPointers;
    private long danglingPlaceholderPointersFixed;
    private long totalErrors;
    /**
     * Whether the walk's countable tally is an exact answer to "what would {@code count()} return on the state the
     * cached counter was taken from" (#8040). False as soon as the pass cannot read a slot or a page - the tally is
     * then short by an unknown amount - or as soon as a repair of its own changes how many slots are countable,
     * because the cached counter was read before that repair and no bucket delta records it.
     */
    private boolean recordCountComparable = true;

    private final List<String> warnings               = new ArrayList<>();
    private final List<RID>    deletedRecordsAfterFix = new ArrayList<>();
  }

  /** A head a FIX repairs, and the continuation chunks of its chain another head reaches too. */
  private record CrossLinkedHead(long position, long[] sharedChunks) {
  }

  /**
   * The continuation chunks a {@link #findBrokenChunkChain} walk went through, and whether it reached a conclusion.
   * <p>
   * The set is the walk's own loop detector - revisiting a continuation pointer is the only certain loop signal - so
   * a caller that needs to know WHICH chunks a record reaches (#6294) is asking the question the walk already answers,
   * and is handed the answer rather than costing a second walk.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static final class ChunkChainWalk {
    private final LongHashSet chunks = new LongHashSet();
    /**
     * The walk stopped without proving anything: a page it could not LOAD, which is an I/O fault and not a broken
     * chain (see {@link #findBrokenChunkChain}). The chunks past that point are neither reached nor known to be
     * unreachable, so a caller reasoning about reachability has to fail closed on it.
     */
    private boolean incomplete;
    /**
     * Where the walk broke: the index of the chunk whose continuation pointer could not be resolved, and the value
     * of that pointer, decoded ({@link #decodeNextChunkLink}). {@code -1}/{@link #NO_NEXT_CHUNK} while the walk has
     * proved nothing.
     * <p>
     * This is what lets a SECOND walk be compared against a first one rather than merely agreed with (#6282): the
     * delete path meets a break in the transaction's view and asks the newest committed image whether the same hop,
     * to the same target, still fails. A committed image that breaks somewhere else is a record that MOVED under the
     * delete, which is contention and must keep its retry - not the permanent corruption verdict.
     * <p>
     * Set exactly when {@link #findBrokenChunkChain} returns a reason, and back to {@code -1}/{@link #NO_NEXT_CHUNK} on
     * every exit that proves nothing - the clean walk included.
     */
    private int  brokenAtChunk   = -1;
    private long brokenAtPointer = NO_NEXT_CHUNK;

    private void reset() {
      chunks.clear();
      incomplete = false;
      brokenAtChunk = -1;
      brokenAtPointer = NO_NEXT_CHUNK;
    }
  }

  private static class PageAnalysis {
    public final BasePage page;
    public       int      newRecordPositionInPage     = -1;
    public       int      availablePositionIndex      = -1;
    public       boolean  createNewPage               = false;
    public       int      totalRecordsInPage          = -1;
    public       int      spaceAvailableInCurrentPage = -1;
    public       int      lastRecordPositionInPage    = -1;

    public PageAnalysis(final BasePage page) {
      this.page = page;
    }
  }

  public static class PaginatedComponentFactoryHandler implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public PaginatedComponent createOnLoad(final DatabaseInternal database, final String name, final String filePath, final int id,
                                           final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      return new LocalBucket(database, name, filePath, id, mode, pageSize, version);
    }
  }

  /**
   * Record position (the RID's long position) for a slot in a page. Package-private static so the overflow
   * regression test for #4931 can verify it directly: the pre-fix inline {@code int * int} arithmetic
   * overflowed for buckets beyond 2^31 positions, and {@code check(fix=true)} then deleted an innocent
   * record at the wrong RID.
   */
  static long recordPosition(final int pageId, final int maxRecordsInPage, final int positionInPage) {
    return (long) pageId * maxRecordsInPage + positionInPage;
  }

  /**
   * Called at creation time.
   */
  public LocalBucket(final DatabaseInternal database, final String name, final String filePath, final ComponentFile.MODE mode,
                     final int pageSize, final int version) throws IOException {
    super(database, name, filePath, BUCKET_EXT, mode, pageSize, version);
    this.maxRecordsInPage = maxRecordsInPageForVersion(version);
    this.positionsLimit = (Integer.MAX_VALUE + 1L) * maxRecordsInPage;
    this.contentHeaderSize = contentHeaderSizeForVersion(version);
    this.cachedRecordCount.set(0);
    this.reuseSpaceMode = reuseSpaceModeOf(database);
    this.purpose = purposeForVersion(version);
  }

  /**
   * Called at load time.
   * <p>
   * Free-space statistics are NOT pre-warmed here. {@link #findAvailableSpace} already calls
   * {@link #gatherPageStatistics()} lazily on the first allocation that needs it, so a leader
   * still gets reuse for free; a follower that only applies leader-shipped pages via the state
   * machine never triggers it at all. Pre-warming here would scan up to all pages of every
   * bucket during {@link com.arcadedb.schema.LocalSchema#load} - which on a follower under
   * heavy bulk-load fires repeatedly per LSM compaction SCHEMA_ENTRY and exhausts the heap
   * (issue #4219).
   */
  public LocalBucket(final DatabaseInternal database, final String name, final String filePath, final int id,
                     final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
    super(database, name, filePath, id, mode, pageSize, version);
    this.maxRecordsInPage = maxRecordsInPageForVersion(version);
    this.positionsLimit = (Integer.MAX_VALUE + 1L) * maxRecordsInPage;
    contentHeaderSize = contentHeaderSizeForVersion(version);
    this.reuseSpaceMode = reuseSpaceModeOf(database);
    // Derive purpose from the bucket file version - the version itself is persisted in the on-disk file name
    // (e.g. Doc_0_ext.<id>.<pageSize>.v1.bucket), so this assignment is reliable as soon as the LocalBucket
    // is constructed - long before LocalDocumentType.restoreExternalBuckets() runs. That closes the gap where
    // a write path firing between FileManager scan and schema-load completion would have seen purpose=PRIMARY
    // by default and bypassed the user-DML guard. Schema JSON still maps primary->external by name (which is
    // an orthogonal concern), but the write guard now no longer depends on schema-load ordering.
    this.purpose = purposeForVersion(version);
  }

  private static Purpose purposeForVersion(final int version) {
    return version >= EXTERNAL_BUCKET_VERSION ? Purpose.EXTERNAL_PROPERTY : Purpose.PRIMARY;
  }

  /**
   * Besides the reservation counter (see {@link PaginatedComponent#carryOverFrom}), a bucket keeps who owns what
   * until their transaction ends: the pages running transactions created ({@link #inFlightNewPages}, #9694), the
   * slots they reserved on existing pages ({@link #insertReservations}, #5279) and the pages waiting to be listed
   * again ({@link #pagesToRelist}). All three are ADOPTED, not copied, for the reason the counter is: a transaction
   * that resolved the retired instance keeps reserving into it, and releases into it when it ends - its teardown
   * holds the instance it reserved on, not the one the schema publishes by then. With the maps shared, that release
   * reaches the live instance too, so nothing is left owned forever.
   * <p>
   * The free-space statistics are a hint the next gather rebuilds, and are not carried.
   * <p>
   * The same contract as the counter's: call it only before this instance is published (the schema swap does, under
   * the file-table lock, ahead of the volatile publication). The adopted fields are not final, and that publication is
   * what makes them visible to every other thread.
   */
  @Override
  public void carryOverFrom(final PaginatedComponent previous) {
    super.carryOverFrom(previous);
    if (previous instanceof LocalBucket previousBucket && previousBucket != this) {
      insertReservations = previousBucket.insertReservations;
      inFlightNewPages = previousBucket.inFlightNewPages;
      pagesToRelist = previousBucket.pagesToRelist;
      heldPositions = previousBucket.heldPositions;
    }
  }

  /**
   * Clears the reservation maps, which after a schema reload are SHARED with the instance that replaced this one (see
   * {@link #carryOverFrom}, issue #9835). Only the instance the schema currently publishes may be closed, which is what
   * every caller does today: a reload retires the previous instance without closing it. Closing a retired instance is
   * a bug well beyond these maps - {@code super.close()} closes the {@link PaginatedComponentFile} both instances hold,
   * permanently - so the maps get no guard of their own that would make such a call look survivable.
   */
  @Override
  public void close() {
    super.close();
    freeSpaceInPages.clear();
    gatherTruncated = false;
    gatherResumePage = 0;
    gatherPagesLeftInLap = 0;
    unlistedRoomFrom = -1;
    insertReservations.clear();
    inFlightNewPages.clear();
    pagesToRelist.clear();
    heldPositions.clear();
  }

  /**
   * Keeps the slot at {@code position} from being handed to a new record, by any transaction, until
   * {@link #releaseHeldPosition(long)} (issue #12336). For a caller that deleted the record there and may still meet bindings
   * that name it by RID: once the delete commits, the allocator would otherwise give the slot - and so the RID - to the next
   * insert, and a binding could no longer tell the deleted record from the new one. A slot freed inside a transaction is
   * never reused by that transaction anyway; the hold is what spans its commit.
   * <p>
   * Held positions live in memory only: a restart releases them, which is right, since no statement survives it.
   */
  public void holdPosition(final long position) {
    heldPositions.merge(position, 1, Integer::sum);
  }

  /**
   * Gives back one hold {@link #holdPosition(long)} took: the position is reusable again once every holder released it, so a
   * statement that ends (or rolls back) never frees a slot another running statement still refers to.
   */
  public void releaseHeldPosition(final long position) {
    heldPositions.computeIfPresent(position, (key, holders) -> holders > 1 ? holders - 1 : null);
  }

  /** Whether {@link #holdPosition(long)} keeps {@code position} from reuse. */
  public boolean isPositionHeld(final long position) {
    return !heldPositions.isEmpty() && heldPositions.containsKey(position);
  }

  /**
   * Whether a free slot may not be handed to a new record: its record was deleted by the calling transaction (a position
   * deleted in the current transaction is not reused by it), or a running statement holds it ({@link #holdPosition(long)}).
   */
  private boolean isFreeSlotKeptFromReuse(final TransactionContext tx, final int bucketId, final long position) {
    return tx.isDeletedInTransaction(bucketId, position) || isPositionHeld(position);
  }

  public int getMaxRecordsInPage() {
    return maxRecordsInPage;
  }

  /**
   * Whether {@code position} can name no slot of this bucket, so it must be refused BEFORE it is split into a page and a slot
   * (#14518). A negative position (the temporary identity of a record not saved yet, or anything a client typed) divides into
   * page 0 and a NEGATIVE slot, which is read and written in the page header: the delete of {@code #N:-1} zeroed the record
   * count of the first page. A position past the last page an {@code int} can number wraps on the cast: page 2^32 is page 0,
   * so such a position named the live record {@code #N:0}. Every entry point that takes a position from a caller asks this
   * first; a pointer read from a page (a chunk link, a placeholder's content) is the bucket's own and is not checked here.
   */
  private boolean namesNoSlot(final long position) {
    return position < 0 || position >= positionsLimit;
  }

  /** Slot-table sizing for the bucket file format version. v0=2048 (legacy), v1=256 (paired external buckets). */
  private static int maxRecordsInPageForVersion(final int version) {
    return version >= EXTERNAL_BUCKET_VERSION ? DEF_MAX_RECORDS_IN_PAGE_V1 : DEF_MAX_RECORDS_IN_PAGE;
  }

  /** The content header of a page of the bucket file format version: the record count and the slot table. */
  private static int contentHeaderSizeForVersion(final int version) {
    return PAGE_RECORD_TABLE_OFFSET + maxRecordsInPageForVersion(version) * INT_SERIALIZED_SIZE;
  }

  /**
   * The smallest page a bucket of the file format {@code version} can write a record into: the page header, the content header
   * (whose slot table does not shrink with the page) and {@link #MINIMUM_RECORD_AREA_IN_PAGE} bytes of record area. The head chunk of a record
   * ({@link #MINIMUM_SPACE_FOR_FIRST_CHUNK}) is the bare floor under which an insert fails (issue #10876), but a page that small
   * makes every record a chain of one-chunk pages (issue #11286). 12298 bytes at {@link #CURRENT_VERSION}, 5130 at
   * {@link #EXTERNAL_BUCKET_VERSION}. A bucket created with a smaller page accepted the creation and then failed every
   * insert inside the page writer (issue #10876).
   */
  public static int minimumPageSize(final int version) {
    return BasePage.PAGE_HEADER_SIZE + contentHeaderSizeForVersion(version) + MINIMUM_RECORD_AREA_IN_PAGE;
  }

  public Purpose getPurpose() {
    return purpose;
  }

  public void setPurpose(final Purpose purpose) {
    this.purpose = purpose;
  }

  @Override
  public RID createRecord(final Record record, final boolean discardRecordAfter) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.CREATE_RECORD);
    // Provisional identity for Document records (and subtypes: vertex, edge) so the serializer can resolve the
    // target primary bucket for EXTERNAL property handling. EdgeSegment, ExternalValueRecord, and other internal
    // record types do not need this and must not be touched.
    if (record.getIdentity() == null && record instanceof Document && record instanceof RecordInternal ri)
      ri.setIdentity(RID.create(database, fileId, -1L));
    return createRecordInternal(record, false, discardRecordAfter);
  }

  @Override
  public void updateRecord(final Record record, final boolean discardRecordAfter) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
    updateRecordInternal(record, record.getIdentity(), false, discardRecordAfter);
  }

  @Override
  public Binary getRecord(final RID rid) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    final Binary rec = getRecordInternal(rid, false);
    if (rec == null)
      // DELETED
      throw new RecordNotFoundException("Record " + rid + " not found", rid);
    return rec;
  }

  @Override
  public boolean existsRecord(final RID rid) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);
    return isRecordPresent(rid);
  }

  /**
   * {@link #existsRecord(RID)} without the READ_RECORD check, for the engine's own integrity checks that never hand the record
   * out: the endpoint of a unidirectional edge is not read to create the edge (issue #10325), so asking whether it exists must
   * not need a grant the creation itself never needed. Reads the slot through the transaction, so a record this transaction
   * created is found.
   * <p>
   * Internal: the answer is an existence oracle for any RID of the bucket. A caller must never hand it to a user who has not been
   * checked for READ_RECORD on the bucket, except as the refusal of an operation on a RID that user named.
   */
  public boolean isRecordPresent(final RID rid) {
    if (namesNoSlot(rid.getPosition()))
      return false;

    try {
      // #6196: FIRST_CHUNK and not isChunkHead(), deliberately. A record EXISTS at this RID when the slot holds one of
      // its own; the head chunk of a placeholder's CONTENT holds somebody else's bytes and answers false here exactly
      // as the negated size marker of a content record that fitted its page always has.
      // committedWhenHidden = true: a record only the committed page has (see isRecordHiddenByOwnPageImage) is a record that is there
      final long recordSize = readRecordSizeMarker(rid, true);
      return recordSize > 0 || recordSize == RECORD_PLACEHOLDER_POINTER || recordSize == FIRST_CHUNK;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on checking record existence for " + rid, e);
    }
  }

  /**
   * {@link #isRecordHiddenByOwnPageImage} for a transaction that reads what is committed: under {@code READ_COMMITTED} the image of a
   * page the transaction wrote is an artifact of the write, so the committed record is the one it reads. {@code REPEATABLE_READ} asked
   * for a snapshot, and a record committed after it was taken is not in it, until the commit ends the snapshot to check the unique
   * keys (#14899, {@link TransactionContext#isRepeatableRead()}).
   */
  private boolean isHiddenFromReadCommittedByOwnPageImage(final RID rid) {
    return !database.getTransaction().isRepeatableRead() && isRecordHiddenByOwnPageImage(rid);
  }

  /**
   * Tells whether the record is stored entirely in place on its own page (positive size marker), as opposed to
   * a placeholder indirection or a multi-page record whose continuation chunks live on other pages. The
   * commit-time edge-append rebase ({@code TransactionContext.rebaseEdgeAppends}) relies on this: rebasing
   * re-reads and re-writes a record assuming its bytes live on the ONE conflicted page, so any record with
   * content on other pages must fall back to a full-transaction retry - re-writing it would publish the
   * transaction's stale copy of the continuation pages, silently reverting concurrently committed bytes there
   * (those pages pass the MVCC version check because their transaction copy is created only at drain time).
   * Reads the CURRENT state through the transaction (the caller holds the file's commit lock).
   */
  public boolean isRecordStoredInSinglePage(final RID rid) {
    if (rid == null || namesNoSlot(rid.getPosition()))
      return false;

    try {
      // committedWhenHidden = false: the slot of the transaction's own image, as the commit-time rebase has to see it
      return readRecordSizeMarker(rid, false) > 0;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on checking record layout for " + rid, e);
    }
  }

  /**
   * Reads the raw size marker of the record's slot on its page through the transaction (positive = in-place
   * record, {@link #RECORD_PLACEHOLDER_POINTER}, {@link #FIRST_CHUNK}, {@link #NEXT_CHUNK}, negative =
   * placeholder content), or {@code 0} (the deleted marker) when the page or slot does not exist or the record was
   * deleted. A plain long rather than the {size, bytes} pair: no caller needs the size of the marker (#10656).
   *
   * @param committedWhenHidden for a caller that only asks whether a record is there (#12644): a slot the transaction's own image of
   *                            the page has no record in, while a commit put one there after the image was taken, answers {@code 1},
   *                            a record of its own, as {@link #getRecordInternal} serves that record from the committed page, and
   *                            no read of the image is recorded. The marker of the committed record is not read. {@code false}
   *                            for a caller that wants the slot of the image itself, as the commit-time rebase does
   */
  private long readRecordSizeMarker(final RID rid, final boolean committedWhenHidden) throws IOException {
    final int pageId = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);

    if (pageId >= pageCount.get()) {
      final int txPageCount = getTotalPages();
      if (pageId >= txPageCount)
        return 0L;
    }

    final TransactionContext transaction = database.getTransaction();
    final BasePage page = transaction.getPage(new PageId(database, file.getFileId(), pageId), pageSize);

    final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
    final int recordPositionInPage = positionInPage < recordCountInPage ? getRecordPositionInPage(page, positionInPage) : 0;

    if (recordPositionInPage == 0 && committedWhenHidden && isHiddenFromReadCommittedByOwnPageImage(rid))
      return 1L;

    // #11590: an answer read from the transaction's own image of the page may be stale, which its commit has to know
    transaction.trackReadFromPage(page, positionInPage);

    if (recordPositionInPage == 0)
      // BEYOND THE RECORD COUNT, OR A DELETED RECORD (>= 24.1.1, IT WAS CLEANED CORRUPTED RECORD BEFORE)
      return 0L;

    return page.readNumber(recordPositionInPage);
  }

  /**
   * Whether the size marker of a slot says it holds the HEAD chunk of a multi-page record - a record of its own
   * ({@link #FIRST_CHUNK}) or the CONTENT of a placeholder ({@link #FIRST_CHUNK_PLACEHOLDER_CONTENT}, #6196). The two
   * carry the same header and the same chain behind it, so every reader that walks or rewrites the CHAIN asks this,
   * and only the readers that decide whether the slot is a RECORD tell them apart.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static boolean isChunkHead(final long recordSizeMarker) {
    return recordSizeMarker == FIRST_CHUNK || recordSizeMarker == FIRST_CHUNK_PLACEHOLDER_CONTENT;
  }

  /**
   * Whether the size marker of a slot says it holds the CONTENT of a placeholder, whichever of the two shapes it is
   * stored in: a negated size when a page could host it whole, or the head of a chunk chain when none could (#6196).
   * Such a slot is not a record - it is reachable only through the {@link #RECORD_PLACEHOLDER_POINTER} that references
   * it - which is what every scan, count and existence check has to know about it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static boolean isPlaceholderContent(final long recordSizeMarker) {
    return recordSizeMarker < RECORD_PLACEHOLDER_CONTENT || recordSizeMarker == FIRST_CHUNK_PLACEHOLDER_CONTENT;
  }

  @Override
  public void deleteRecord(final RID rid) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.DELETE_RECORD);
    deleteRecordInternal(rid, false, false, false);
  }

  /**
   * Frees a record the engine has JUST written on behalf of a caller that was authorized to write it, because the
   * indexing that followed refused it (#7467, #8051). Deliberately NOT permission-checked: {@code DELETE_RECORD} is a
   * grant independent of {@code CREATE_RECORD}, so an ingestion role that can create a record but not delete one
   * would otherwise see the compensation refused and the whole transaction marked rollback-only over one refused
   * row. The engine undoing its own write is not a user delete. Only for that caller: a user-initiated delete must
   * go through {@link #deleteRecord(RID)}.
   */
  public void retractRecord(final RID rid) {
    deleteRecordInternal(rid, false, false, false);
  }

  /**
   * Force-deletes a record even when its multi-page chunk chain is structurally broken. A normal delete walks the
   * chain to free every chunk and, on a broken link, throws {@link ConcurrentModificationException} as a retry
   * signal (#4932) so it never orphans chunks. That guard makes a genuinely-corrupt record undeletable by every
   * path. With {@code force=true} a broken link stops the chain walk instead of aborting: the head slot is still
   * freed so the record finally disappears, and any chunks past the break are orphaned - a bounded space leak that
   * {@code CHECK DATABASE FIX} reclaims, by finding the chunks no chain reaches (#6294). Compaction does not and
   * never did: {@code compressPage} re-flows a page's LIVE slots, and an orphaned chunk still has one.
   * Intended for admin repair (CHECK DATABASE FIX), not the hot path.
   */
  public void deleteRecord(final RID rid, final boolean force) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.DELETE_RECORD);
    deleteRecordInternal(rid, false, false, force);
  }

  /**
   * Deletes a record an integrity check has already judged beyond repair, escalating to {@link #deleteRecord(RID,
   * boolean) force} only for the one failure that force exists to clear: a structurally broken chunk chain.
   * <p>
   * The escalation is GATED, not unconditional, and that is the whole point of this method. Since #6282 the gate is
   * the delete's OWN verdict: {@link #deleteRecordInternal} confirms a break against the newest committed image, at
   * the same hop and to the same target, before naming it - and only that earns the force. A
   * {@link ConcurrentModificationException} is the other answer, and it does not prove corruption: the same
   * page-version validation fails when concurrent writes touch OTHER records sharing the chain's pages, so on a busy
   * bucket it is ordinary contention, and forcing through it would orphan chunks and skip index cleanup for a
   * healthy record. It propagates as the retry signal it is.
   * <p>
   * Deliberately does NOT consult {@code DELETE_TOLERATE_BROKEN_CHAIN}: that setting governs whether an ORDINARY
   * delete may force through, and its own documentation states that CHECK DATABASE FIX is unaffected by it either
   * way, so a broken record is never permanently stuck. {@link #check} already force-deletes such a record on the
   * bucket-wide pass; this is the same guarantee for the callers that reach one record directly, which is what the
   * RECORD-scoped check does after skipping the bucket-wide passes.
   * <p>
   * Note for the caller: like both {@code deleteRecord} overloads, this does NOT maintain {@code cachedRecordCount}
   * - the counter {@code count(*)} answers from. Pair it with {@code updateBucketRecordDelta(fileId, -1)}.
   */
  public void deleteCorruptedRecord(final RID rid) {
    try {
      deleteRecord(rid);
    } catch (final BrokenChunkChainException e) {
      // NO PROBE NEEDED: the delete's own walk confirmed the break against the newest committed image before saying
      // so (#6282). This is the case force exists for, and the one this method escalates for.
      LogManager.instance().log(this, Level.FINE, "Force-deleting record %s: %s", e, rid, e.getMessage());
      deleteRecord(rid, true);
    }
    // NO ConcurrentModificationException ARM, AND ITS REMOVAL IS THE POINT (#6282). It used to re-walk the chain
    // with isChunkChainBroken and force through when that walk agreed - but the delete has ALREADY asked a stronger
    // question and declined to answer it: a CME from deleteRecordInternal means the newest committed image either
    // walks cleanly or breaks somewhere else, i.e. the record moved under the delete. Forcing on the weaker walk is
    // how a healthy record caught mid-publication gets deleted, and this method's answer is not a message but a
    // removal. Let it propagate as the retry signal it is; the next attempt either succeeds or comes back as the
    // BrokenChunkChainException the arm above handles.
  }

  /**
   * Receives the slots of a committed page from {@link #visitCommittedPage}.
   */
  public interface CommittedSlotVisitor {
    /** A free or deleted slot. */
    int EMPTY    = 0;
    /** A record of its own: stored in place, behind a placeholder pointer, or as a chunk chain. */
    int RECORD   = 1;
    /** Not a record of its own: the content of a placeholder (negated size or chunk head) or a continuation chunk. */
    int CONTENT  = 2;

    /**
     * @param position       the RID position of the slot
     * @param kind           {@link #EMPTY}, {@link #RECORD} or {@link #CONTENT}
     * @param content        the record bytes for a {@link #RECORD} (a view valid only for the committed image it was read from),
     *                       fully resolved through a placeholder or a chunk chain; null for the other kinds, and for a RECORD whose
     *                       bytes cannot be read (a broken pointer or chain, a corrupted slot, a record in motion): the caller
     *                       keeps what it knew and retries on a later pass. A chunk chain deleted between the read of the page
     *                       and the walk of its chain is reported {@link #EMPTY}
     * @param offPagePages   the pages holding the placeholder target, or every chunk after the head of a chunk chain; only the
     *                       first {@code offPageCount} entries are valid, and the array is reused across calls of the same visit
     * @param offPageCount   number of valid entries in {@code offPagePages}, 0 when the record is stored in place
     */
    void onSlot(long position, int kind, Binary content, int[] offPagePages, int offPageCount);

    /**
     * A {@link #RECORD} whose bytes could not be read because the publications of the page manager stayed open through every attempt of
     * the read (#11364): nothing is known to be wrong with it, unlike a null-content {@link #onSlot}, and it reads on a later pass.
     * Reported as an unreadable record by default.
     */
    default void onRecordInMotion(final long position) {
      onSlot(position, RECORD, null, NO_PAGES, 0);
    }

    /**
     * Called by {@link #visitCommittedPage} once the page is read, before its first slot, with the version of that committed image;
     * nothing by default.
     */
    default void onPageVersion(final int pageNumber, final long version) {
    }
  }

  /**
   * Enumerates the slots of a COMMITTED page without a transaction: the page is read at its newest committed version through
   * the page manager, nothing is pinned and no transaction state is consulted, so it is safe to call from a background thread
   * while writers commit. Slots past the page's record count are not reported. Records behind a placeholder pointer or in a
   * chunk chain are resolved from the committed pages only, validated against one commit ({@link #getRecordFromCommittedPage}).
   * No permission check and no read event: this is the engine's own projection reader.
   * <p>
   * A placeholder owner is re-read when it is resolved, so one deleted or reshaped by a commit between the page read and that
   * re-read comes back as a RECORD with null content; this is transient, because that commit re-marks the page. A database
   * written before #6196 can hold a placeholder content head stored as a plain FIRST_CHUNK: it is reported as a RECORD at the
   * content position, consistent with {@code scan()} and {@code count()} ({@code CHECK DATABASE FIX} repairs it). A slot whose
   * header cannot be decoded is an unreadable RECORD (null content), never a failure of the page.
   *
   * @return the version of the page that was read, or -1 when the page is not committed yet (past the committed page count)
   */
  public long visitCommittedPage(final int pageNumber, final CommittedSlotVisitor visitor) {
    return visitCommitted(pageNumber, null, visitor);
  }

  /**
   * {@link #visitCommittedPage} for the slots set in {@code slots} only (bit {@code slot & 63} of word {@code slot >>> 6}), ascending:
   * the same committed read and the same report, for a caller that knows which records of the page changed (the columnar apply pass
   * re-reading the records a commit marked, Task 15 of #10662). Slots past the page's record count are not reported.
   *
   * @return the version of the page that was read, or -1 when the page is not committed yet (past the committed page count)
   */
  public long visitCommittedSlots(final int pageNumber, final long[] slots, final CommittedSlotVisitor visitor) {
    return visitCommitted(pageNumber, slots, visitor);
  }

  /**
   * The committed read of {@link #visitCommittedPage} and {@link #visitCommittedSlots}: every slot of the page when {@code slots} is
   * null, otherwise the slots set in it, ascending; slots past the page's record count are not reported.
   */
  private long visitCommitted(final int pageNumber, final long[] slots, final CommittedSlotVisitor visitor) {
    if (pageNumber < 0 || pageNumber >= pageCount.get())
      return -1L;

    try {
      final BasePage page = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, false);
      if (page == null)
        return -1L;

      final long version = page.getVersion();
      // clamped: a corrupted count must not send the loop past the slot table
      final int recordCountInPage = Math.min(page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET), maxRecordsInPage);
      OffPagePages offPages = null;
      visitor.onPageVersion(pageNumber, version);
      if (slots == null)
        for (int slot = 0; slot < recordCountInPage; ++slot)
          offPages = visitCommittedSlot(page, pageNumber, slot, offPages, visitor);
      else
        for (int word = 0; word < slots.length; word++)
          for (long bits = slots[word]; bits != 0; bits &= bits - 1) {
            final int slot = (word << 6) + Long.numberOfTrailingZeros(bits);
            if (slot >= recordCountInPage)
              return version;
            offPages = visitCommittedSlot(page, pageNumber, slot, offPages, visitor);
          }
      return version;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on reading the committed page " + pageNumber + " of bucket '" + componentName + "'", e);
    }
  }

  /**
   * The positions of the slots of a COMMITTED page that hold a record of their own (in place, behind a placeholder pointer, or the head
   * of a chunk chain), in ascending order: the slots {@link #visitCommittedPage} reports as RECORD, read the same way (newest committed
   * version through the page manager, no transaction, no permission check) but without resolving any record: only the record count,
   * the slot table and each slot's size marker are read. A slot whose marker cannot be decoded is reported, so a caller that confirms
   * each position by reading it never misses one.
   *
   * @return the version of the page that was read, or -1 when the page is not committed yet (nothing is reported)
   */
  public long forEachCommittedRecordSlot(final int pageNumber, final LongConsumer position) {
    if (pageNumber < 0 || pageNumber >= pageCount.get())
      return -1L;

    try {
      final BasePage page = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, false);
      if (page == null)
        return -1L;

      // clamped: a corrupted count must not send the loop past the slot table
      final int recordCountInPage = Math.min(page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET), maxRecordsInPage);
      for (int slot = 0; slot < recordCountInPage; ++slot) {
        boolean record;
        try {
          final int recordPositionInPage = getRecordPositionInPage(page, slot);
          if (recordPositionInPage == 0)
            continue;
          final long marker = page.readNumberAndSize(recordPositionInPage)[0];
          record = marker > 0 || marker == RECORD_PLACEHOLDER_POINTER || marker == FIRST_CHUNK;
        } catch (final PageCorruptionException | IllegalArgumentException | IndexOutOfBoundsException | BufferUnderflowException e) {
          record = true;
        }
        if (record)
          position.accept(recordPosition(pageNumber, maxRecordsInPage, slot));
      }
      return page.getVersion();
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on reading the committed page " + pageNumber + " of bucket '" + componentName + "'", e);
    }
  }

  /**
   * The version of a COMMITTED page without loading it, for the columnar projection's page check after an unclean open: the copy the
   * page manager still has to write to the file when there is one, otherwise the version in the page's header, read from the file
   * with one positional read of {@code header} (nothing goes through the read cache). A version read from the file can be older than
   * the committed one only for a page written meanwhile, which re-marks it: the caller may over-mark, never miss.
   *
   * @param header a buffer of {@link Binary#INT_SERIALIZED_SIZE} bytes, reused across calls
   *
   * @return the version, or -1 when the page is not committed or not in the file yet
   */
  public long getPageVersionWithoutLoading(final int pageNumber, final ByteBuffer header) {
    if (pageNumber < 0 || pageNumber >= pageCount.get())
      return -1L;
    final long pending = database.getPageManager().getPendingVersionOfPage(new PageId(database, file.getFileId(), pageNumber));
    if (pending >= 0)
      return pending;
    if (pageNumber >= file.getTotalPages())
      return -1L;
    try {
      file.readPage(pageNumber, header);
      return header.getInt(BasePage.PAGE_VERSION_OFFSET);
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on reading the header of page " + pageNumber + " of bucket '" + componentName + "'", e);
    }
  }

  /**
   * {@link #visitCommittedPage} for the one slot of the position: the same committed read, the same resolution and the same report,
   * for a caller that needs one record of a page it does not otherwise read (the columnar apply pass re-reading the owner of a content
   * page). Nothing is reported when the slot is past the page's record count, or the page is not committed.
   *
   * @return the version of the page that was read, or -1 when the page is not committed yet (past the committed page count)
   */
  public long visitCommittedRecord(final long position, final CommittedSlotVisitor visitor) {
    if (position < 0)
      return -1L;
    final long pageNumber = position / maxRecordsInPage;
    if (pageNumber >= pageCount.get())
      return -1L;

    try {
      final BasePage page = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), (int) pageNumber), pageSize, false, false);
      if (page == null)
        return -1L;

      final long version = page.getVersion();
      final int slot = (int) (position % maxRecordsInPage);
      if (slot < Math.min(page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET), maxRecordsInPage))
        visitCommittedSlot(page, (int) pageNumber, slot, null, visitor);
      return version;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on reading the committed page " + pageNumber + " of bucket '" + componentName + "'", e);
    }
  }

  /**
   * Reports one slot of a committed page; returns the collector of off-page pages, allocated on the first slot that needs one and
   * reused by the next slots.
   */
  private OffPagePages visitCommittedSlot(final BasePage page, final int pageNumber, final int slot, OffPagePages offPages,
          final CommittedSlotVisitor visitor) throws IOException {
    final long position = recordPosition(pageNumber, maxRecordsInPage, slot);
    int kind = CommittedSlotVisitor.RECORD;
    Binary content = null;
    int offPageCount = 0;
    boolean inMotion = false;

    try {
      final int recordPositionInPage = getRecordPositionInPage(page, slot);
      if (recordPositionInPage == 0) {
        visitor.onSlot(position, CommittedSlotVisitor.EMPTY, null, NO_PAGES, 0);
        return offPages;
      }

      final long[] recordSize = page.readNumberAndSize(recordPositionInPage);
      if (recordSize[0] == 0)
        kind = CommittedSlotVisitor.EMPTY;
      else if (recordSize[0] > 0)
        content = page.getImmutableView((int) (recordPositionInPage + recordSize[1]), (int) recordSize[0]);
      else if (recordSize[0] == RECORD_PLACEHOLDER_POINTER) {
        if (offPages == null)
          offPages = new OffPagePages();
        offPages.clear();
        content = committedPlaceholderContent(RID.create(database, fileId, position), offPages);
        offPageCount = offPages.count;
      } else if (recordSize[0] == FIRST_CHUNK) {
        if (offPages == null)
          offPages = new OffPagePages();
        offPages.clear();
        content = committedMultiPageRecord(RID.create(database, fileId, position), page.getPageId(), slot, FIRST_CHUNK,
                offPages);
        offPageCount = offPages.count;
        if (content == null)
          // NULL ONLY FOR A HEAD GONE SINCE THE PAGE WAS READ, A DELETE (Task 14 of #10662); A CHAIN IT CANNOT READ IS A CONFLICT
          kind = CommittedSlotVisitor.EMPTY;
      } else
        // NEXT_CHUNK, FIRST_CHUNK_PLACEHOLDER_CONTENT, a negated size: somebody else's bytes
        kind = CommittedSlotVisitor.CONTENT;
    } catch (final CommittedReadInMotionException e) {
      LogManager.instance().log(this, Level.FINE, "Slot %d of committed page %d of bucket '%s' stayed in motion", e, slot, pageNumber,
              componentName);
      content = null;
      offPageCount = 0;
      inMotion = true;
    } catch (final PageCorruptionException | ConcurrentModificationException | IllegalArgumentException
                   | IndexOutOfBoundsException | BufferUnderflowException e) {
      // A slot that cannot be decoded, or a record in motion: reported as an unreadable RECORD, never as a failure of the page
      LogManager.instance().log(this, Level.FINE, "Unreadable slot %d of committed page %d of bucket '%s'", e, slot, pageNumber,
              componentName);
      content = null;
      offPageCount = 0;
    }

    if (content == null)
      // the resolution may have collected pages before it failed validation
      offPageCount = 0;
    if (inMotion)
      visitor.onRecordInMotion(position);
    else
      visitor.onSlot(position, kind, content, offPages != null ? offPages.pages : NO_PAGES, offPageCount);
    return offPages;
  }

  /** Distinct page numbers collected while a committed record is resolved; reused across the slots of one visit. */
  private static final class OffPagePages {
    int[] pages = new int[4];
    int   count;

    void clear() {
      count = 0;
    }

    void add(final int page) {
      for (int i = 0; i < count; ++i)
        if (pages[i] == page)
          return;
      if (count == pages.length)
        pages = Arrays.copyOf(pages, count * 2);
      pages[count++] = page;
    }
  }

  private static final int[] NO_PAGES = new int[0];

  @Override
  public void scan(final RawRecordCallback callback, final ErrorRecordCallback errorRecordCallback) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    final int txPageCount = getReadablePageCount();

    try {
      for (int pageId = 0; pageId < txPageCount; ++pageId) {
        final TransactionContext transaction = database.getTransaction();
        final BasePage page = transaction.getPage(new PageId(database, file.getFileId(), pageId), pageSize);
        // #15892: BEFORE the scan is recorded, see trackScanOfPage
        final BasePage committedPage = committedPageHiddenByImage(page);
        final boolean ownImage = transaction.trackScanOfPage(page);
        // #12575: THE TRANSACTION THAT READ THE PAGE, HANDED TO EVERY RECORD OF IT AS ITS READ MARKER. A CALLBACK THAT COMMITS
        // MID-PAGE LEAVES THE REST OF THE PAGE MARKED WITH THE TRANSACTION THAT READ IT, WHICH IS WHAT THE MARKER SAYS
        final long readInTransaction = transaction.getBeginSequence();
        final int recordCountInPage = getSlotCountToScan(page, committedPage);

        if (recordCountInPage > 0) {
          for (int recordIdInPage = 0; recordIdInPage < recordCountInPage; ++recordIdInPage) {
            final RID rid = new RID(fileId, recordPosition(pageId, maxRecordsInPage, recordIdInPage));

            try {
              if (committedPage != null && isSlotUnused(page, recordIdInPage)) {
                // #15892: NOT A RECORD OF THE TRANSACTION'S OWN IMAGE: THE COMMITTED PAGE MAY HAVE ONE THE IMAGE HIDES
                final int hiddenPosition = hiddenRecordPosition(committedPage, recordIdInPage);
                if (hiddenPosition != 0) {
                  final long hiddenSize = committedPage.readNumber(hiddenPosition);
                  final Binary view = hiddenSize > 0 ?
                      committedPage.getImmutableView(hiddenPosition + committedPage.readNumberSize(hiddenPosition), (int) hiddenSize) :
                      getRecordFromCommittedPage(rid);
                  if (view != null && !callback.onRecord(rid, view, false, readInTransaction))
                    return;
                }
                continue;
              }

              final int recordPositionInPage = getRecordPositionInPage(page, recordIdInPage);
              if (recordPositionInPage == 0)
                // DELETED RECORD (>= 24.1.1, IT WAS CLEANED CORRUPTED RECORD BEFORE)
                continue;

              // ALLOCATION-FREE: ONCE PER SLOT OF THE SCAN (#10656)
              final long recordSize = page.readNumber(recordPositionInPage);
              final int recordHeaderSize = page.readNumberSize(recordPositionInPage);

              if (recordSize > 0) {
                // NOT DELETED
                final int recordContentPositionInPage = recordPositionInPage + recordHeaderSize;

                final Binary view = page.getImmutableView(recordContentPositionInPage, (int) recordSize);

                if (!callback.onRecord(rid, view, ownImage, readInTransaction))
                  return;

              } else if (recordSize == RECORD_PLACEHOLDER_POINTER) {
                // LOAD PLACEHOLDER CONTENT
                final RID placeHolderPointer = new RID(fileId,
                        page.readLong(recordPositionInPage + recordHeaderSize));
                final Binary view = getRecordInternal(placeHolderPointer, true, false);
                if (view != null && !callback.onRecord(rid, view, ownImage, readInTransaction))
                  return;
              } else if (recordSize == FIRST_CHUNK) {
                // LOAD THE ENTIRE RECORD IN CHUNKS. #6196: FIRST_CHUNK and not isChunkHead() - a scan hands out
                // records, and the head chunk of a placeholder's CONTENT is not one. Its bytes reach the caller
                // through the pointer branch above, under the RID the user knows, and exactly once.
                final Binary view = loadMultiPageRecord(rid, page, recordPositionInPage, recordSize, recordHeaderSize);
                if (!callback.onRecord(rid, view, ownImage, readInTransaction))
                  return;
              }

            } catch (final Exception e) {
              // A SCAN THAT GOES ON WITHOUT THE RECORDS WHOSE EXTERNAL VALUES ARE NOT THERE WOULD PASS FOR COMPLETE, A REBUILD
              // FOR DONE (ISSUE #16270)
              final boolean reThrowException =
                  e instanceof DatabaseIsReadOnlyException || errorRecordCallback == null && e instanceof ExternalBucketNotFoundException;

              if (errorRecordCallback != null) {
                if (!errorRecordCallback.onErrorLoading(rid, e))
                  // STOP THE SCAN
                  return;
              } else if (!reThrowException)
                // LOG THE EXCEPTION
                LogManager.instance()
                        .log(this, Level.SEVERE, "Error on loading record %s (error: %s)".formatted(rid, e.getMessage()));

              if (reThrowException)
                throw e;
            }
          }
        }
      }
    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot scan bucket '" + componentName + "'", e);
    }
  }

  /**
   * Fingerprint of the part of the record {@code rid} that does NOT live in its own slot, or
   * {@link #NO_OFF_PAGE_FINGERPRINT} when there is no such part (an ordinary record) or it cannot be read.
   * <p>
   * A record update is deferred: {@code TransactionContext.addUpdatedRecord} pins the record's own page at
   * {@code save()} time and the write runs at commit, after the file's commit lock is taken - so every OTHER page the
   * write touches is loaded fresh, at the newest committed version, and can never fail a page-version check. Whatever
   * a record keeps outside its own slot is therefore invisible to MVCC, and this is what makes it visible again:
   * taken twice, once when the record is taken for update and once at commit before the write, the two values are
   * equal exactly when no concurrent transaction has touched that part of the record meanwhile.
   * <p>
   * Two record shapes have such a part, and both are answered here because both are taken at the same moment, for the
   * same reason:
   * <ul>
   * <li>a multi-page record's chunk chain PAST its head chunk (#6129). The head chunk is the only part on the page
   * the disjoint-slot merge replays, so the byte-for-byte pre-image check it makes sees that and nothing else; a
   * mismatch here keeps the page on the ordinary retry path it took before that merge existed. Only walked when the
   * merge is on ({@code withChunkChainTail}): with it off the head chunk's page is poisoned unconditionally and a
   * concurrent write to the record fails the version check on it anyway, so the walk would buy nothing.</li>
   * <li>the CONTENT record behind a placeholder POINTER (#6141). Here the slot holds 8 bytes of pointer and the
   * record's WHOLE content is off-page, so nothing at all was version-checked: two transactions updating such a
   * record both loaded the content page fresh under the commit lock and the second one silently won. A mismatch is a
   * genuine concurrent modification and the update path raises a retryable
   * {@link com.arcadedb.exception.ConcurrentModificationException} on it. Always taken - unlike the chain tail, it is
   * the only thing standing between that record and a lost update.</li>
   * </ul>
   * <p>
   * {@code recordPage} is the page the record lives on, which every caller has just pinned
   * ({@link #fetchPageInTransaction(RID)} returns it): taking it as a parameter keeps this off the update path's
   * allocation budget, since resolving it again would cost a {@link PageId} per updated record.
   * <p>
   * It reads through the transaction, so a page this transaction has already rewritten is fingerprinted as this
   * transaction sees it, and the chain walk never allocates per chunk: one page-sized scratch buffer is reused for
   * the whole chain.
   * <p>
   * What goes into it is (RID, size, content) for every chunk of the tail or for the content record, which makes the
   * identity it establishes stronger than "the same bytes": two states with the same fingerprint hold byte-identical
   * data at the same slots. That is what makes an ABA - a chunk or a content record freed and its slot reused
   * meanwhile - a non-event: a concurrent transaction that ended up reproducing this exact image reproduced this
   * exact record content, so there is no write of theirs left to drop.
   * <p>
   * A 64-bit FNV-1a, not a cryptographic digest. An ACCIDENTAL collision has a ~2^-64 chance of costing a lost update
   * on a record two transactions are rewriting at the same time. A DELIBERATE one buys its author nothing: both
   * colliding images are content of the same record, so engineering one requires write access to that record - and
   * whoever has it can already overwrite it by committing last, which is the very outcome the collision would
   * produce. There is no third party whose data a collision could reach.
   *
   * @param withChunkChainTail whether a multi-page record's chain has to be walked, i.e. whether the disjoint-slot
   *                           merge that consumes it is enabled for this transaction.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public long offPageContentFingerprint(final RID rid, final BasePage recordPage, final boolean withChunkChainTail) {
    try {
      if (recordPage == null)
        return NO_OFF_PAGE_FINGERPRINT;

      final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
      final int recordPositionInPage = getRecordPositionInPage(recordPage, positionInPage);
      if (recordPositionInPage == 0)
        return NO_OFF_PAGE_FINGERPRINT;

      // ALLOCATION-FREE: ONCE PER RECORD TAKEN FOR UPDATE (#10656)
      final long recordSize = recordPage.readNumber(recordPositionInPage);
      final int recordHeaderSize = recordPage.readNumberSize(recordPositionInPage);
      if (recordSize == RECORD_PLACEHOLDER_POINTER)
        return placeholderContentFingerprint(new RID(fileId, recordPage.readLong(recordPositionInPage + recordHeaderSize)));

      if (!isChunkHead(recordSize) || !withChunkChainTail)
        // An ordinary record: the whole of it is in its own slot, nothing left to cover.
        return NO_OFF_PAGE_FINGERPRINT;

      return chunkChainTailFingerprint(recordPage, recordPositionInPage + recordHeaderSize);
    } catch (final Exception e) {
      // A record whose off-page part cannot be read (a page that is gone, a broken pointer) cannot be vouched for.
      return unwalkableChunkChain(e, rid);
    }
  }

  /**
   * Fingerprint of the CONTENT record a placeholder pointer references, {@code contentRID} included so that a content
   * record relocated onto another slot is a different image even when every byte of it is the same (#6141).
   * <p>
   * Never throws, and returns {@link #NO_OFF_PAGE_FINGERPRINT} for anything that is not a readable placeholder
   * content record. The two sides of the comparison read that differently, on purpose: at capture time it means
   * "there is nothing here to vouch for" and the update simply goes unchecked, exactly as it did before this existed;
   * at commit time it can only mean that what WAS a content record no longer is one, which is the concurrent
   * modification the caller is looking for.
   * <p>
   * A content record that is itself a chunk chain is covered too: {@code createRecordInternal} spills one into chunks
   * like any other record when no page can host it whole, and the chain then belongs to the image just as much as the
   * head does.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private long placeholderContentFingerprint(final RID contentRID) {
    try {
      final int contentPageId = (int) (contentRID.getPosition() / maxRecordsInPage);
      if (contentPageId >= getReadablePageCount())
        return NO_OFF_PAGE_FINGERPRINT;

      final BasePage contentPage = database.getTransaction()
              .getPage(new PageId(database, file.getFileId(), contentPageId), pageSize);
      if (contentPage == null)
        return NO_OFF_PAGE_FINGERPRINT;

      final int positionInPage = (int) (contentRID.getPosition() % maxRecordsInPage);
      if (positionInPage >= contentPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return NO_OFF_PAGE_FINGERPRINT;
      final int recordPositionInPage = getRecordPositionInPage(contentPage, positionInPage);
      if (recordPositionInPage == 0)
        return NO_OFF_PAGE_FINGERPRINT;

      final long[] recordSize = contentPage.readNumberAndSize(recordPositionInPage);

      long fingerprint = fnv1a(FNV_OFFSET_BASIS, contentRID.getPosition());
      fingerprint = fnv1a(fingerprint, recordSize[0]);

      final int contentOffset;
      final int contentSize;
      if (isChunkHead(recordSize[0])) {
        // The content record outgrew its own page in turn: its head chunk here, the rest through the chain below.
        // #6196 gave that head a marker of its own, and a database written before it holds the ambiguous FIRST_CHUNK:
        // both are accepted, so a fingerprint taken before a CHECK DATABASE FIX still describes the same record after.
        final int chunkHeaderPos = (int) (recordPositionInPage + recordSize[1]);
        contentSize = contentPage.readInt(chunkHeaderPos);
        contentOffset = chunkHeaderPos + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE;
        final long tail = chunkChainTailFingerprint(contentPage, chunkHeaderPos);
        if (tail == NO_OFF_PAGE_FINGERPRINT)
          return NO_OFF_PAGE_FINGERPRINT;
        fingerprint = fnv1a(fingerprint, tail);
      } else if (recordSize[0] < RECORD_PLACEHOLDER_CONTENT) {
        // A placeholder content record stores its size NEGATED.
        contentSize = (int) (recordSize[0] * -1L);
        contentOffset = (int) (recordPositionInPage + recordSize[1]);
      } else
        // Not a placeholder content record (nor a chunk head): the pointer does not lead where it used to.
        return NO_OFF_PAGE_FINGERPRINT;

      if (contentSize < 0 || contentOffset + contentSize > contentPage.getMaxContentSize())
        return NO_OFF_PAGE_FINGERPRINT;

      fingerprint = fnv1a(fingerprint, contentPage, contentOffset, contentSize);

      return fingerprint == NO_OFF_PAGE_FINGERPRINT ? EMPTY_OFF_PAGE_FINGERPRINT : fingerprint;
    } catch (final Exception e) {
      return unwalkableChunkChain(e, contentRID);
    }
  }

  /**
   * The one outcome every fingerprint walk shares: the record's off-page part could not be read, so there is nothing
   * to compare against - the head chunk stays unmergeable, and a placeholder's update stays unchecked at capture time
   * or is refused at commit time. Failing closed is always safe here, which is exactly why the catch that leads to it
   * must not become a place a real defect can hide: the assertion draws the line between "this database's chain is
   * broken" - which this method exists to tolerate, as {@link #findBrokenChunkChain} does - and a bug in the walk
   * itself, which under {@code -ea} (surefire's default) fails a test loudly instead of degrading into a page that is
   * silently never merged. It costs nothing in a production JVM, where the tolerance is unconditional.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private long unwalkableChunkChain(final Exception e, final Object walked) {
    // Deliberately named, rather than a positive list of what corrupted bytes may raise: the walk reads sizes and
    // offsets straight out of the page, so an I/O or bounds failure is data talking and must stay tolerated, while
    // neither of these two can come from the page content once the walk has checked for a page that is gone.
    assert !(e instanceof NullPointerException || e instanceof ClassCastException) :
        "the off-page fingerprint must only ever fail on an unreadable record: " + e;

    LogManager.instance().log(this, Level.FINE, "Unable to fingerprint the off-page content of %s", e, walked);
    return NO_OFF_PAGE_FINGERPRINT;
  }

  /**
   * The chunk-chain half of {@link #offPageContentFingerprint(RID, BasePage, boolean)}, starting from an
   * already-resolved head chunk. Never throws: a chain it cannot walk is simply one it cannot vouch for.
   *
   * @param headChunkHeaderPos offset of the head chunk's size field, i.e. right after its marker.
   */
  private long chunkChainTailFingerprint(final BasePage headChunkPage, final int headChunkHeaderPos) {
    try {
      return walkChunkChainTail(headChunkPage, headChunkHeaderPos);
    } catch (final Exception e) {
      return unwalkableChunkChain(e, headChunkPage.getPageId());
    }
  }

  private long walkChunkChainTail(final BasePage headChunkPage, final int headChunkHeaderPos) throws IOException {
    long pointer = decodeNextChunkLink(headChunkPage.readLong(headChunkHeaderPos + INT_SERIALIZED_SIZE));
    if (pointer == NO_NEXT_CHUNK)
      // A single-chunk record: its whole content is in the head chunk, which the pre-image check already covers.
      return EMPTY_OFF_PAGE_FINGERPRINT;

    long fingerprint = FNV_OFFSET_BASIS;
    final int totalPages = getReadablePageCount();
    // Exact loop detection, as in findBrokenChunkChain and for the same reason: a chain can legitimately hold more
    // chunks than the bucket has pages (chunks share pages after reuse), so any count-based bound either bails on a
    // valid chain or lets a corrupted one walk for a very long time first. Revisiting a pointer is the only certain
    // loop signal, and a chain that never revisits one is finite by construction. Allocated only if the chain turns
    // out to be long: a record of a handful of chunks - which is what every realistic one is - is the whole reason
    // this walk allocates nothing at all.
    LongHashSet visitedChunks = null;

    for (int chunk = 0; pointer != NO_NEXT_CHUNK; ++chunk) {
      if (chunk >= CHUNKS_BEFORE_LOOP_DETECTION) {
        if (visitedChunks == null)
          visitedChunks = new LongHashSet();
        if (!visitedChunks.add(pointer))
          return NO_OFF_PAGE_FINGERPRINT;
      }

      final int chunkPageId = (int) (pointer / maxRecordsInPage);
      final int chunkPositionInPage = (int) (pointer % maxRecordsInPage);
      if (chunkPageId >= totalPages)
        return NO_OFF_PAGE_FINGERPRINT;

      final BasePage chunkPage = database.getTransaction().getPage(new PageId(database, file.getFileId(), chunkPageId), pageSize);
      if (chunkPage == null)
        // The page the chain points at is gone: nothing to vouch for.
        return NO_OFF_PAGE_FINGERPRINT;
      final int chunkPositionInPageOffset = getRecordPositionInPage(chunkPage, chunkPositionInPage);
      if (chunkPositionInPageOffset == 0)
        return NO_OFF_PAGE_FINGERPRINT;

      final long[] chunkMarker = chunkPage.readNumberAndSize(chunkPositionInPageOffset);
      if (chunkMarker[0] != NEXT_CHUNK)
        return NO_OFF_PAGE_FINGERPRINT;

      final int headerPos = (int) (chunkPositionInPageOffset + chunkMarker[1]);
      final int chunkSize = chunkPage.readInt(headerPos);
      if (!chunkImageFitsPage(chunkPage, headerPos, chunkSize))
        return NO_OFF_PAGE_FINGERPRINT;

      // The chunk's own identity goes in too: a chain relocated onto other slots is a different tail even when every
      // byte of content is the same.
      fingerprint = fnv1a(fingerprint, pointer);
      fingerprint = fnv1a(fingerprint, chunkSize);
      fingerprint = fnv1a(fingerprint, chunkPage, headerPos + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE, chunkSize);

      pointer = decodeNextChunkLink(chunkPage.readLong(headerPos + INT_SERIALIZED_SIZE));
    }

    // A hash that lands on the "unknown" sentinel is moved onto the "no tail" one rather than being handed back as
    // unknown. The two therefore alias - a real tail can be indistinguishable from a single-chunk record - which is
    // sound because BOTH sides of the comparison go through this same remap, and is of the same ~2^-64 order as the
    // collision the fingerprint already accepts.
    return fingerprint == NO_OFF_PAGE_FINGERPRINT ? EMPTY_OFF_PAGE_FINGERPRINT : fingerprint;
  }

  /**
   * Folds {@code length} bytes of {@code page}, from {@code offset}, into {@code fingerprint}: the byte loop both
   * fingerprint walks share.
   * <p>
   * It reads the page one ABSOLUTE byte at a time rather than copying the range into a scratch array first, which is
   * what makes a fingerprint of any size allocate nothing - the walks run twice per update of the record they cover,
   * once when it is taken for update and once at commit, and a chunk or a content record is up to a page long. The
   * FNV loop has to touch every byte either way, so what the copy bought was a bulk read; what it cost was a
   * content-sized allocation per call. Absolute reads also leave the page buffer's position where they found it,
   * unlike the bulk read they replace.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static long fnv1a(final long fingerprint, final BasePage page, final int offset, final int length) {
    long folded = fingerprint;
    for (int i = 0; i < length; ++i)
      folded = (folded ^ (page.readByte(offset + i) & 0xFFL)) * FNV_PRIME;
    return folded;
  }

  /** Folds the 8 bytes of {@code value} into {@code fingerprint}, least significant first. */
  private static long fnv1a(final long fingerprint, final long value) {
    long folded = fingerprint;
    for (int shift = 0; shift < 64; shift += 8)
      folded = (folded ^ ((value >>> shift) & 0xFFL)) * FNV_PRIME;
    return folded;
  }

  /**
   * @return the page pinned for the record, or {@code null} when the RID could not name one - so a caller that needs
   * to read the record right after does not have to resolve the very same page a second time (#6129).
   */
  public MutablePage fetchPageInTransaction(final RID rid) throws IOException {
    if (namesNoSlot(rid.getPosition())) {
      LogManager.instance().log(this, Level.WARNING, "Cannot load a page from a record with invalid RID (" + rid + ")");
      return null;
    }

    final int pageId = (int) (rid.getPosition() / maxRecordsInPage);

    if (pageId >= pageCount.get()) {
      final int txPageCount = getTotalPages();
      if (pageId >= txPageCount) {
        LogManager.instance().log(this, Level.WARNING, "Record " + rid + " not found");
      }
    }

    return database.getTransaction().getPageToModify(new PageId(database, file.getFileId(), pageId), pageSize, false);
  }

  /**
   * Pins, for the delete about to remove {@code rid}, the pages a concurrent change of the record has to write, so that the
   * commit-time version check refuses the delete when such a change commits after the delete chose the image it cleans the
   * index entries up with (#11733).
   * <p>
   * The record's own page covers a plain record and a multi-page one: a rewrite of the chain goes through its head chunk. It
   * does not cover a placeholder: the slot holds a pointer that an update absorbed by the content record never touches, and
   * the delete pins the content's page only when it frees it, after the cleanup. A content-only update committed in between
   * was deleted with the record while the index entries removed were those of the content read before it. Pinning the
   * content's page here, before the comparison, leaves no such window: the delete of a placeholder poisons its pages for the
   * slot merge, so a newer version of either is a retryable conflict. It is the page the delete is about to modify anyway.
   *
   * @return the page of the record, as {@link #fetchPageInTransaction(RID)}
   */
  public MutablePage pinRecordForDelete(final RID rid) throws IOException {
    final MutablePage page = fetchPageInTransaction(rid);
    if (page == null)
      return null;

    try {
      final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
      if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return page;
      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0)
        return page;

      if (page.readNumber(recordPositionInPage) == RECORD_PLACEHOLDER_POINTER) {
        final long contentPosition = page.readLong(recordPositionInPage + page.readNumberSize(recordPositionInPage));
        if (contentPosition >= 0 && contentPosition / maxRecordsInPage < getTotalPages())
          fetchPageInTransaction(new RID(fileId, contentPosition));
      }
    } catch (final IOException e) {
      throw e;
    } catch (final Exception e) {
      // A SLOT THAT CANNOT BE READ IS THE DELETE'S TO REPORT (OR TO FORCE THROUGH), NOT THIS PIN'S
      LogManager.instance().log(this, Level.FINE, "Unable to read the slot of record %s while pinning it for delete", e, rid);
    }
    return page;
  }

  /**
   * Whether {@code page}, the page of {@code rid} that {@link #pinRecordForDelete} just pinned, holds no record in the slot of
   * {@code rid}: the slot is past the record count of the page, free, or deleted (issue #13190). Lets a delete through a handle
   * to a record that is gone be refused before it writes anything, instead of by the physical delete, after the index entries,
   * the EXTERNAL values and the edge lists of the image the handle carries were already cleaned up.
   * <p>
   * A slot the transaction's own image of the page has no record in, while the committed page has one (#12644), is not
   * reported: the record is there, and the delete of it is refused further on as the retryable conflict it is. A slot whose
   * content cannot be read is not reported either: what to do with a corrupted record is the delete's decision.
   * <p>
   * Reads the slot table and the size marker of a page already in hand: no allocation, no read recorded. The answer refuses
   * the operation, so no write of the transaction can rest on it.
   */
  public boolean holdsNoRecordAt(final RID rid, final BasePage page) {
    try {
      final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
      if (positionInPage < page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET)) {
        final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
        if (recordPositionInPage != 0 && (recordPositionInPage >= page.getContentSize() || page.readNumber(recordPositionInPage) != 0))
          return false;
      }
    } catch (final Exception e) {
      return false;
    }
    return !isRecordHiddenByOwnPageImage(rid);
  }

  /**
   * The {@link #hasRecordChangedSinceRead} answer for a record whose body is not in its own slot (#8985): a multi-page
   * record's head chunk, or a placeholder pointer. The record is assembled the way a read does, from the page just
   * pinned and the rest of it as the transaction sees it, and compared with the image the update started from.
   * <p>
   * Without this a commit landing between the read and the pin went unnoticed for these shapes: the pin takes the
   * newer head page, the off-page fingerprint is taken from it too, and the commit-time checks then compare the newer
   * state with itself, so a read-modify-write computed from the older read overwrote the other transaction's change
   * without any error. The off-page fingerprint is taken BEFORE this comparison (see
   * {@code TransactionContext.addUpdatedRecord}), so a change that lands after the comparison is still caught at commit.
   * <p>
   * A record that moves while it is read is a changed record, not an I/O failure: the read reports it as a
   * {@link ConcurrentModificationException}, which is the answer here too.
   */
  private boolean hasOffPageRecordChangedSinceRead(final RID rid, final BasePage page, final int recordPositionInPage,
      final long recordMarker, final int recordHeaderSize, final Binary readImage) {
    try {
      final Binary current;
      if (recordMarker == FIRST_CHUNK)
        current = loadMultiPageRecord(rid, page, recordPositionInPage, recordMarker, recordHeaderSize);
      else
        current = getRecordInternal(new RID(fileId, page.readLong(recordPositionInPage + recordHeaderSize)), true, false);

      if (current == null)
        // CANNOT BE RECONSTRUCTED: IT CANNOT BE VOUCHED FOR EITHER
        return true;
      final int size = current.size();
      return size != readImage.size() || !readImage.isSameRegionAs(0, current, 0, size);
    } catch (final ConcurrentModificationException | RecordNotFoundException e) {
      // #10944: A RECORD DELETED UNDER THE RE-READ IS A CHANGED RECORD TOO
      return true;
    } catch (final Exception e) {
      // FAIL CLOSED: A RECORD THAT CANNOT BE RE-READ IS NOT ONE THE UPDATE MAY BE LAID OVER
      LogManager.instance().log(this, Level.WARNING, "Unable to re-read the off-page record %s while taking it for update", e, rid);
      return true;
    }
  }

  /**
   * Whether the slot of {@code rid} on {@code page} no longer holds, byte for byte, the record image an update was
   * computed from (#6950).
   * <p>
   * The page a deferred update is validated against is pinned when the record is TAKEN for update
   * ({@code TransactionContext.addUpdatedRecord}), not when its content was read: under the default READ_COMMITTED
   * isolation a plain read caches nothing in the transaction, so a commit landing in between hands the pin the NEWER
   * version and the commit-time version check has nothing left to refuse. The read-modify-write is then applied on
   * top of a value it never saw - a silently lost update rather than a retryable conflict. Comparing the image the
   * update started from against the slot the pin just loaded is what tells the two apart, and it does so at RECORD
   * granularity, so a concurrent write to another slot of the same page stays the false conflict it is.
   * <p>
   * A plain record stored inside this very slot is compared in place. A placeholder pointer and a multi-page record's
   * head chunk keep their body elsewhere, so it is assembled and compared whole (#8985), and the off-page fingerprint
   * ({@link #offPageContentFingerprint(RID, BasePage, boolean)}) covers what changes AFTER that. A placeholder's
   * content returns {@code false}: it is not a record of its own. A freed or deleted slot also returns {@code false}:
   * {@link #holdsRecordAt} tells that one.
   * <p>
   * Throws only the retryable {@link ConcurrentModificationException} of a multi-page record found moving while it was
   * assembled. A page that cannot be read where a record was is not a reason to fail a write that would otherwise
   * succeed, and the commit-time version check is still behind it.
   *
   * @param readImage the image the update is diffed against - the record's own buffer, the same one
   *                  {@code LocalDatabase.getOriginalDocument} rebuilds the pre-update document from.
   */
  public boolean hasRecordChangedSinceRead(final RID rid, final BasePage page, final Binary readImage) {
    try {
      final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
      if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return false;

      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0)
        // FREE SLOT (NEVER USED OR DELETED)
        return false;

      // ALLOCATION-FREE: ONCE PER RECORD TAKEN FOR UPDATE (#10656)
      final long recordSize = page.readNumber(recordPositionInPage);
      final int recordHeaderSize = page.readNumberSize(recordPositionInPage);
      if (recordSize == FIRST_CHUNK || recordSize == RECORD_PLACEHOLDER_POINTER)
        // #8985: THE BODY IS ELSEWHERE, SO IT IS ASSEMBLED AND COMPARED WHOLE
        return hasOffPageRecordChangedSinceRead(rid, page, recordPositionInPage, recordSize, recordHeaderSize, readImage);

      if (recordSize <= 0)
        // DELETED, OR A SHAPE WHOSE BODY IS NOT (ENTIRELY) IN THIS SLOT: SEE THE JAVADOC
        return false;

      final int size = (int) recordSize;
      if (size != readImage.size())
        return true;

      // One intrinsified Arrays.equals over the two heap arrays, stopping at the first difference, rather than a
      // byte loop through the page accessors: this runs on the write path, once per record taken for update.
      return !page.isSameContentAs(recordPositionInPage + recordHeaderSize, readImage, 0, size);

    } catch (final ConcurrentModificationException e) {
      // #8982: assembling a multi-page record found it moving under the read - the conflict this check exists to report
      throw e;
    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.FINE, "Unable to re-read record %s on page %s while taking it for update", e, rid,
              page.getPageId());
      return false;
    }
  }

  /**
   * Whether the slot of {@code rid} on {@code page} holds a record of its own: in place, in parts, or behind a placeholder pointer. A free
   * slot does not, and neither does one that a part or the moved content of another record has taken. A slot that cannot be read answers
   * true: that is left to whoever reads the record.
   */
  public boolean holdsRecordAt(final RID rid, final BasePage page) {
    try {
      final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
      if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return false;
      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0)
        return false;
      final long marker = page.readNumber(recordPositionInPage);
      return marker > 0 || marker == RECORD_PLACEHOLDER_POINTER || marker == FIRST_CHUNK;
    } catch (final Exception e) {
      return true;
    }
  }

  @Override
  public Iterator<Record> iterator() {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);
    return new BucketIterator(this, true);
  }

  @Override
  public Iterator<Record> inverseIterator() {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);
    return new BucketIterator(this, false);
  }

  /**
   * Iterates, forward, the records whose slot lives in the pages {@code [fromPage, toPage)}: one of the ranges a
   * parallel scan splits a bucket in (issue #8523). A record spanning several pages is returned by the range holding
   * its head chunk, and only by that one.
   *
   * @param toPage page to stop at, excluded, or -1 for the last page the bucket has when the iterator opens
   */
  public BucketIterator iterator(final int fromPage, final int toPage) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);
    return new BucketIterator(this, true, fromPage, toPage);
  }

  /**
   * Iterates the records at {@code positions[from, to)}, which must be sorted ascending: the addresses an index range
   * matched, loaded in physical order (issue #8333). Every page is read once however many of the positions it holds,
   * and the records are built from it in batches, as a scan builds them, rather than looked up one by one. A position
   * whose record is gone is skipped.
   */
  public BucketIterator iterator(final long[] positions, final int from, final int to) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);
    return new BucketIterator(this, positions, from, to);
  }

  @Override
  public String toString() {
    return componentName;
  }

  @Override
  public boolean equals(final Object obj) {
    if (!(obj instanceof LocalBucket))
      return false;

    return ((LocalBucket) obj).fileId == this.fileId;
  }

  @Override
  public int hashCode() {
    return fileId;
  }

  @Override
  public long count() {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    final TransactionContext transaction = database.getTransactionIfExists();

    final long cached = cachedRecordCount.get();
    if (cached > -1)
      // O(1) fast path: the counter is kept up to date on every commit, so return it directly. With an active
      // transaction add its uncommitted delta; without one there is nothing pending, so the cached value is the
      // committed count. Only a still-unknown (-1) counter falls through to the full recompute below. Under
      // REPEATABLE_READ the committed part is the one the transaction first counted, so the count repeats (#10712)
      return transaction != null ?
          transaction.getRepeatableCommittedCount(fileId, cached) + transaction.getBucketRecordDelta(fileId) :
          cached;

    // #5152: the recompute below (scan + publish of cachedRecordCount) must be mutually exclusive with a
    // commit's publishPages + record-count fold on this bucket. A commit holds this bucket's file lock across
    // both (TransactionContext.commit2ndPhase, until reset()), so acquiring the same lock here serializes the
    // recompute with commits. Without it a commit could publish a record and then, seeing the still-(-1)
    // counter, drop its delta at the fold while our scan misses that just-published record (lost update), or
    // conversely our scan counts a published record whose delta the fold then re-adds (double count). The lock
    // is taken only on this rare recompute path (counter unknown) - never on the O(1) cached fast-path returned
    // above. The requester mirrors the transaction's so a recompute invoked while the same transaction already
    // holds the lock re-enters instead of self-deadlocking.
    final TransactionManager txManager = database.getTransactionManager();
    // Deliberately the pure getRequester() read (not captureRequester()): this call acquires and releases the
    // lock symmetrically on one thread, so there is nothing to capture, and reading avoids mutating the
    // transaction's requester field from a possibly-foreign counting thread. Falls back to the current thread.
    final Object requester = transaction != null ? transaction.getRequester() : Thread.currentThread();
    final long lockTimeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT);

    LockManager.LOCK_STATUS lockStatus = LockManager.LOCK_STATUS.NO;
    boolean holdingLock = false;
    try {
      lockStatus = txManager.tryLockFile(fileId, lockTimeout, requester);
      // Only once the lock is held: a recompute still queued behind a commit must not make the applies wait for that
      // commit (see recountsHoldingLock)
      if (lockStatus != LockManager.LOCK_STATUS.NO) {
        recountTookLock();
        holdingLock = true;
      }

      // Another thread may have recomputed the counter while we were queued on the lock. Re-check now that we
      // hold it (or timed out) and skip the duplicate O(N) scan, which also shortens how long we hold the lock.
      final long recomputed = cachedRecordCount.get();
      if (recomputed > -1)
        return transaction != null ?
            transaction.getRepeatableCommittedCount(fileId, recomputed) + transaction.getBucketRecordDelta(fileId) :
            recomputed;

      // #8640: read before the scan, so an apply that wrote pages without the lock while the scan ran is detected
      final long stampAtScanStart = getUnlockedApplyStamp();
      final long scanStartNanos = System.nanoTime();

      final Runnable scanHook = recountScanHookForTesting;
      if (scanHook != null)
        scanHook.run();

      long total = 0;
      int undecodableSlots = 0;

      // #15892: THE COMMITTED PAGES, NOT THE TRANSACTION'S OWN IMAGES OF THEM: AN IMAGE MISSES WHAT OTHERS COMMITTED TO THE PAGE SINCE IT
      // WAS TAKEN, AND THE BASE DERIVED FROM IT WAS CACHED WITHOUT THOSE RECORDS, FOR EVERYBODY. THE TRANSACTION'S OWN WRITES ARE ITS DELTA,
      // AS ON THE CACHED PATH ABOVE
      final int committedPageCount = pageCount.get();

      for (int pageId = 0; pageId < committedPageCount; ++pageId) {
        final BasePage page = database.getPageManager()
            .getSharedImmutablePage(new PageId(database, file.getFileId(), pageId), pageSize);

        final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);

        if (recordCountInPage > 0) {
          for (int recordIdInPage = 0; recordIdInPage < recordCountInPage; ++recordIdInPage) {
            final long recordSize;
            try {
              final int recordPositionInPage = getRecordPositionInPage(page, recordIdInPage);
              if (recordPositionInPage == 0)
                // DELETED RECORD (>= 24.1.1, IT WAS CLEANED CORRUPTED RECORD BEFORE)
                continue;

              recordSize = page.readNumber(recordPositionInPage);
            } catch (final PageCorruptionException | IllegalArgumentException e) {
              // A slot whose offset or size marker cannot be decoded is not a record a scan would hand out either, so
              // it is not counted - and it must not fail the count: count(*) answers from here once the counter is
              // invalidated, and so does CHECK DATABASE before it reaches the bucket walk that reports the slot and
              // repairs it.
              ++undecodableSlots;
              continue;
            }

            // #6196: the same three shapes a scan hands out, and for the same reason - FIRST_CHUNK and not
            // isChunkHead(), because the head chunk of a placeholder's CONTENT is counted through its pointer.
            if (recordSize > 0 || recordSize == RECORD_PLACEHOLDER_POINTER || recordSize == FIRST_CHUNK)
              total++;
          }
        }
      }

      if (undecodableSlots > 0)
        LogManager.instance().log(this, Level.WARNING,
                "Bucket '%s' has %d slot(s) that cannot be decoded; they are not counted. Run CHECK DATABASE FIX to remove them",
                componentName, undecodableSlots);

      // Publish the recomputed value only when this scan ran under the lock (acquired now, or already held by
      // an enclosing transaction). On a lock-acquisition timeout (NO) the scan ran lock-free and may be drifted,
      // so leave the counter at -1 and return a best-effort value: a later call recomputes cleanly.
      if (lockStatus != LockManager.LOCK_STATUS.NO) {
        // The scan reads the committed pages, so `total` is the COMMITTED base: the commit-time fold adds this
        // transaction's pending delta to it exactly once, and the caller gets base plus delta below.
        // #8649: the scan ran under the lock, so its length is what a replicated apply has to wait out to leave it alone
        lastRecountScanMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - scanStartNanos);
        final long refusedInARow = publishRecomputedCountOrRefusalRun(total, stampAtScanStart);
        if (refusedInARow > 0) {
          // #8649: one refusal is the expected cost of a catch-up, so it stays at FINE. A run of them means the
          // replication never leaves this bucket a quiet window and every count(*) is a full scan: WARNING on 4, 8,
          // 16... refusals in a row, so the condition is visible without one line per count()
          LogManager.instance().log(this, isRefusalRunWorthAWarning(refusedInARow) ? Level.WARNING : Level.FINE,
              "count() recompute on bucket '%s' overlapped a replicated apply that could not take the bucket lock; result not"
                  + " cached (%d refused in a row, %d in total, last scan %dms)", null, componentName, refusedInARow,
              getRecountPublishesRefused(), lastRecountScanMs);
        }
      } else
        LogManager.instance().log(this, Level.FINE,
                "count() recompute on bucket '%s' ran lock-free after a %dms lock-acquisition timeout; result not cached", componentName,
                lockTimeout);
      return transaction != null ?
          transaction.getRepeatableCommittedCount(fileId, total) + transaction.getBucketRecordDelta(fileId) :
          total;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot count bucket '" + componentName + "'", e);
    } finally {
      if (holdingLock)
        recountReleasedLock();
      // Release only if WE acquired it. ALREADY_ACQUIRED means an enclosing transaction owns the lock and is
      // responsible for releasing it; NO means the acquisition timed out and we ran the scan lock-free.
      if (lockStatus == LockManager.LOCK_STATUS.YES)
        txManager.unlockFile(fileId, requester);
    }
  }

  /**
   * Walks every slot of the bucket, reports what it finds and - under {@code fix} - repairs it.
   * <p>
   * <b>Under {@code fix} this owns the transaction its repairs are made in</b> (#6320), begins it here and commits it
   * before returning, nested inside whatever the caller has open exactly as {@code GraphDatabaseChecker}'s passes and
   * {@code DatabaseChecker.checkDocuments} already do. It has to: the repairs are batched
   * ({@link RepairTransaction#commitBatchIfFull}) and a batch commit must never land on a transaction someone else is
   * filling. A read-only run touches nothing and keeps the caller's transaction, so a caller checking its own
   * uncommitted work still sees it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public Map<String, Object> check(final int verboseLevel, final boolean fix) {
    // #6320: how many pages of repairs one transaction of this pass may accumulate before committing and opening the
    // next. Read once - it is a database-scoped setting and cannot change under a running check - and read here rather
    // than kept in a field because a bucket outlives any number of checks.
    final RepairTransaction repairTx = new RepairTransaction(database,
            fix ? RepairTransaction.configuredBatchPages(database) : 0);

    // #8040: read HERE - before the invalidation just below, and before the nested repair transaction that
    // repairTx.begin() opens - because this is the value count(*) has been answering with, read from the same
    // transaction the walk of a read-only run reads its pages through. A bucket the caller's transaction has
    // pending changes on is not offered for comparison at all (-1, the same "nothing known" sentinel the counter
    // itself uses): the counter carries the COMMITTED count, the walk sees the transaction's view, and the two
    // sides would differ by the pending delta alone. That is the state a full-scope CHECK DATABASE FIX reaches by
    // the time it gets here - DatabaseChecker.deleteCorruptedRecords books a delta per record it removed - and a
    // run that is repairing a database is the last one that should be inventing findings.
    final TransactionContext callerTransaction = database.getTransactionIfExists();
    final long cachedRecordCountBefore =
            callerTransaction != null && callerTransaction.getBucketRecordDelta(fileId) != 0 ? -1 : cachedRecordCount.get();

    if (!fix)
      return checkInternal(verboseLevel, false, repairTx, cachedRecordCountBefore);

    // #6320: the counter count(*) answers from is invalidated BEFORE the first repair, not only after the last one.
    // A repair used to be one transaction, so nothing it did was durable until the end and the invalidation at the
    // end of checkInternal became visible with it; batching makes every batch durable as it commits, and the records
    // those batches removed are removed through deleteRecordInternal, which registers no bucket delta for the
    // commit-time fold to apply. Left until the end, the counter would go on serving the pre-repair number - to any
    // concurrent count(*), and to the next one after a run that failed part-way - for as long as the repair takes,
    // which on the backlogs this exists to clear is the whole point of the run (PR review). Invalidated up front, a
    // reader falls through to the authoritative scan instead. Still invalidated at the end as well: a count() that
    // recomputes mid-run caches what it saw, and the batches after it move on again.
    cachedRecordCount.set(-1);

    repairTx.begin();
    boolean completed = false;
    try {
      final Map<String, Object> stats = checkInternal(verboseLevel, true, repairTx, cachedRecordCountBefore);
      completed = true;
      return stats;
    } finally {
      repairTx.finish(completed);
    }
  }

  /**
   * @param cachedRecordCountBefore the counter {@code count(*)} was answering from when {@link #check} was entered,
   *                                or -1 when there is nothing to compare the walk's tally against (see #8040 there).
   */
  private Map<String, Object> checkInternal(final int verboseLevel, final boolean fix, final RepairTransaction repairTx,
                                            final long cachedRecordCountBefore) {
    final Map<String, Object> stats = new HashMap<>();

    final int totalPages = getTotalPages();

    if (verboseLevel > 1)
      LogManager.instance()
              .log(this, Level.INFO, "- Checking bucket '%s' (totalPages=%d spaceOnDisk=%s pageSize=%s)...", componentName, totalPages,
                      FileUtils.getSizeAsString((long) totalPages * pageSize), FileUtils.getSizeAsString(pageSize));

    final CheckStats totals = new CheckStats();

    // #6292: every placeholder POINTER the walk found, followed AFTER it rather than while it runs. Both questions a
    // pointer raises - does it still lead to a content record at all, and is that record the pre-#6196 ambiguous shape
    // - are about a slot the walk may not have reached yet, or may be about to repair away, so asking inline makes the
    // answer depend on nothing but the order the allocator happened to place the two slots in.
    final LongHashSet placeholderPointers = new LongHashSet();

    // #6294: the two halves of the mark-and-sweep that finds continuation chunks nothing points at. A chunk is
    // REACHABLE when a head whose slot survives this pass walks through it, and the walk that establishes that is the
    // one findBrokenChunkChain already makes for every head. One entry per chunk, on a pass that already reads every
    // page and walks every chain.
    final LongHashSet chunkSlots = new LongHashSet();
    final LongHashSet reachableChunks = new LongHashSet();
    // The heads a FIX gives their own copy of the chunks another head already reaches. Repaired only after the walk
    // and the orphan sweep: see repairCrossLinkedChain.
    List<CrossLinkedHead> crossLinkedHeads = null;
    // FAIL CLOSED, exactly as the edge-segment reclaim does: a chain walk that could not read a page, or a page or
    // slot the pass could not read at all, leaves live chunks unmarked - and an unmarked live chunk deleted as an
    // orphan is destroyed data. Any such gap disables the sweep entirely rather than shrinking it.
    boolean chunkReachabilityComplete = true;
    final ChunkChainWalk chainWalk = new ChunkChainWalk();

    // Positions this run repaired away, so the pointer pass can tell a pointer left dangling by the repair it has
    // already booked from one that was dangling before the run started (#6292).
    final LongHashSet repairedAwaySlots = new LongHashSet();

    String warning = null;

    for (int pageId = 0; pageId < totalPages; ++pageId) {
      try {
        final BasePage page = database.getTransaction().getPage(new PageId(database, file.getFileId(), pageId), pageSize);
        final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);

        int pageActiveRecords = 0;
        int pagePlaceholderRecords = 0;
        int pageSurrogateRecords = 0;
        int pageDeletedRecords = 0;
        int pageMaxOffset = 0;
        int pageMultiPageRecords = 0;
        int pageChunks = 0;

        for (int positionInPage = 0; positionInPage < recordCountInPage; ++positionInPage) {
          // #4931: int*int overflowed here for buckets beyond 2^31 positions, and check(fix=true) then
          // deleted an innocent record at the wrong RID. recordPosition() widens to long.
          final RID rid = new RID(file.getFileId(), recordPosition(pageId, maxRecordsInPage, positionInPage));

          // #6293: what the slot IS, decided here and counted at the END of the block. It used to be counted inline,
          // by the branch that recognised it, with the repairs running afterwards - so a record CHECK DATABASE FIX
          // deleted during the run was reported both as a deleted record and as whatever category it had been before,
          // and one report described the same record twice. A category is a value now, and a slot the fix removed
          // simply carries the DELETED one.
          SlotCategory category = SlotCategory.UNCLASSIFIED;
          boolean allocated = false;

          final int recordPositionInPage = (int) page.readUnsignedInt(
                  PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE);

          if (recordPositionInPage == 0) {
            // DELETED RECORD (>= 24.1.1, IT WAS CLEANED CORRUPTED RECORD BEFORE)
            category = SlotCategory.DELETED;

          } else if (recordPositionInPage > page.getContentSize()) {
            ++totals.totalErrors;
            // The slot's offset is not readable, so what it held was never known: it may have been a chunk head whose
            // chain nothing walked, and chunks nobody marked must not be mistaken for orphans.
            chunkReachabilityComplete = false;
            // ... and count() cannot read it either, so the tally is not the number count(*) should be serving (#8040).
            totals.recordCountComparable = false;
            warning = "invalid record offset %d in page for record %s".formatted(recordPositionInPage, rid);
            if (fix) {
              deleteRecordInternal(rid, true, true, true);
              totals.deletedRecordsAfterFix.add(rid);
              repairedAwaySlots.add(rid.getPosition());
              category = SlotCategory.DELETED;
            }
          } else {

            try {
              final long[] recordSize = page.readNumberAndSize(recordPositionInPage);

              allocated = true;
              // Reset HERE and not only inside the walk: a slot that is not a chunk head never walks anything, and a
              // stale set left from the previous head would then be attributed to it.
              chainWalk.reset();

              if (recordSize[0] == 0) {
                category = SlotCategory.DELETED;
              } else if (recordSize[0] == RECORD_PLACEHOLDER_POINTER) {
                category = SlotCategory.PLACEHOLDER_POINTER;
                // Followed after the pass, not here: see placeholderPointers.
                placeholderPointers.add(rid.getPosition());
                recordSize[0] = MINIMUM_RECORD_SIZE;
              } else if (isChunkHead(recordSize[0])) {
                // #6196: a head chunk of either kind. Everything below is the same for the two - the chain, the walk
                // that checks it, the size the header declares - and the ONE thing that is not is what the slot is:
                // a record of its own, or the CONTENT of a placeholder, which is a surrogate exactly as a content
                // record small enough to fit its page is, and is counted as one rather than as an active record.
                final long headMarker = recordSize[0];
                category = headMarker == FIRST_CHUNK_PLACEHOLDER_CONTENT ?
                        SlotCategory.SURROGATE :
                        SlotCategory.MULTI_PAGE;

                // Walk the continuation chain to detect a structurally broken multi-page record (a dangling or
                // overwritten chunk pointer). check() otherwise validates only the first chunk's on-page size and
                // would never notice a broken chain, leaving the record undeletable by every normal path because
                // deleteRecordInternal throws the #4932 retry signal on it. On fix, force-delete it: the head slot is
                // freed so the record finally disappears - and since #6294 the chunks it can no longer reach are
                // freed too, by the sweep at the end of this method, rather than left to a compaction that never
                // collected them.
                final String chainProblem = findBrokenChunkChain(rid, page, recordPositionInPage, false, chainWalk);
                if (chainProblem != null) {
                  ++totals.totalErrors;
                  warning = "broken multi-page chunk chain for %srecord %s: %s".formatted(
                          headMarker == FIRST_CHUNK_PLACEHOLDER_CONTENT ? "placeholder content " : "", rid, chainProblem);
                  if (fix) {
                    // deletePlaceholderContent=true, so a content record is force-deleted here like any other head.
                    // The POINTER that referenced it is reconciled by the placeholder pass below, which removes it as
                    // part of this same repair instead of leaving a slot that a scan skips and count(*) counts.
                    deleteRecordInternal(rid, true, true, true);
                    totals.deletedRecordsAfterFix.add(rid);
                    repairedAwaySlots.add(rid.getPosition());
                    category = SlotCategory.DELETED;
                    allocated = false;
                    recordSize[0] = 0;
                    // A countable slot fewer than the cached counter describes, and deleteRecordInternal books no
                    // bucket delta: the two numbers are no longer comparable (#8040).
                    totals.recordCountComparable = false;
                  }
                }

                if (recordSize[0] == headMarker)
                  recordSize[0] = page.readInt((int) (recordPositionInPage + recordSize[1]));
              } else if (recordSize[0] == NEXT_CHUNK) {
                category = SlotCategory.CHUNK;
                chunkSlots.add(rid.getPosition());
                recordSize[0] = page.readInt((int) (recordPositionInPage + recordSize[1]));
              } else if (recordSize[0] < RECORD_PLACEHOLDER_CONTENT) {
                category = SlotCategory.SURROGATE;
                recordSize[0] *= -1;
              } else {
                category = SlotCategory.ACTIVE;
              }

              final long endPosition = recordPositionInPage + recordSize[1] + recordSize[0];
              if (endPosition > file.getPageSize()) {
                ++totals.totalErrors;
                warning = "wrong record size %d found for record %s".formatted(recordSize[1] + recordSize[0], rid);
                if (fix) {
                  deleteRecordInternal(rid, true, true, true);
                  totals.deletedRecordsAfterFix.add(rid);
                  repairedAwaySlots.add(rid.getPosition());
                  category = SlotCategory.DELETED;
                  allocated = false;
                  // See the chunk-chain repair above: one countable slot fewer, booked by no bucket delta (#8040).
                  totals.recordCountComparable = false;
                }
              }

              if (endPosition > pageMaxOffset)
                pageMaxOffset = (int) endPosition;

              // #6294: the chunks a head walks through are LIVE only while that head is. One this pass repaired away
              // marks NOTHING, so its whole chain - including the chunks before the break - is swept at the source,
              // which is what the issue's "free them at the source" asks for without walking past a broken pointer.
              if (chainWalk.incomplete)
                chunkReachabilityComplete = false;
              else if (category != SlotCategory.DELETED) {
                // A continuation chunk reached by a second head is CROSS-LINKED: two records share its bytes, both chains
                // still parse, and the first update or delete of either frees the chunk under the other. Nothing else
                // in this pass can see it - it is corruption that reads as healthy until it breaks. It is reported and
                // never repaired: which of the two heads the bytes belong to is not something the page records.
                final long[] sharedChunks = markReachableChunks(reachableChunks, chainWalk.chunks);
                if (sharedChunks != null) {
                  ++totals.totalErrors;
                  ++totals.crossLinkedChunks;
                  warning = ("multi-page record %s shares %d continuation chunk(s) with another record, e.g. #%d:%d (cross-"
                          + "linked chunk chain): one of the two records reads bytes that are not its own").formatted(rid,
                          sharedChunks.length, fileId, sharedChunks[0]);
                  if (fix) {
                    if (crossLinkedHeads == null)
                      crossLinkedHeads = new ArrayList<>();
                    crossLinkedHeads.add(new CrossLinkedHead(rid.getPosition(), sharedChunks));
                  }
                }
              }

            } catch (final Exception e) {
              ++totals.totalErrors;
              warning = "unknown error on loading record %s: %s".formatted(rid, e.getMessage());

              // A slot that could not even be read may have been a chunk head, and what it reached is now unknown:
              // the sweep must not conclude that the chunks nothing else claims are unreachable.
              chunkReachabilityComplete = false;
              // Unread, so uncounted, so the tally no longer answers for count(*) - whether or not it is repaired
              // away below (#8040).
              totals.recordCountComparable = false;

              if (fix && !(e instanceof RecordNotFoundException)) {
                deleteRecordInternal(rid, true, true, true);
                totals.deletedRecordsAfterFix.add(rid);
                repairedAwaySlots.add(rid.getPosition());
                category = SlotCategory.DELETED;
                allocated = false;
              }
            }
          }

          // #6293: the ONE place a slot is counted, after every branch above has had its say about what it is and
          // after any repair has had its say about whether it still exists.
          if (allocated)
            totals.totalAllocatedRecords++;

          switch (category) {
            case DELETED -> {
              pageDeletedRecords++;
              totals.totalDeletedRecords++;
            }
            case ACTIVE -> {
              pageActiveRecords++;
              totals.totalActiveRecords++;
            }
            case PLACEHOLDER_POINTER -> {
              pagePlaceholderRecords++;
              totals.totalPlaceholderRecords++;
            }
            case SURROGATE -> {
              pageSurrogateRecords++;
              totals.totalSurrogateRecords++;
            }
            case MULTI_PAGE -> {
              // Not counted among the page's ACTIVE records, as it is not counted among the total ones: the two
              // tallies used to disagree on this one category, the per-page log calling a multi-page record active and
              // the returned totals keeping it separate.
              pageMultiPageRecords++;
              totals.totalMultiPageRecords++;
            }
            case CHUNK -> {
              pageChunks++;
              totals.totalChunks++;
            }
            case UNCLASSIFIED -> {
              // A slot too corrupted to classify that this run was not asked to repair: counted by nothing, exactly as
              // it was before, because there is no category it can honestly be put in.
            }
          }

          if (warning != null) {
            totals.warnings.add(warning);
            if (verboseLevel > 0)
              LogManager.instance().log(this, Level.SEVERE, "- " + warning);
            warning = null;
          }
        }

        totals.totalMaxOffset += pageMaxOffset;

        if (verboseLevel > 2)
          LogManager.instance().log(this, Level.FINE,
                  "-- Page %d records=%d (actives=%d deleted=%d placeholders=%d surrogates=%d multiPageRecords=%d chunks=%d) maxOffset=%d",
                  pageId, recordCountInPage, pageActiveRecords, pageDeletedRecords, pagePlaceholderRecords, pageSurrogateRecords,
                  pageMultiPageRecords, pageChunks, pageMaxOffset);

      } catch (final Exception e) {
        ++totals.totalErrors;
        // The heads on a page that could not be read never walked their chains: their chunks are unmarked and must
        // not be mistaken for orphans.
        chunkReachabilityComplete = false;
        // A whole page of slots missing from the tally, so it is short by an unknown amount (#8040).
        totals.recordCountComparable = false;
        warning = "unknown error on checking page %d: %s".formatted(pageId, e.getMessage());
      }

      if (warning != null) {
        totals.warnings.add(warning);
        if (verboseLevel > 0)
          LogManager.instance().log(this, Level.SEVERE, "- " + warning);
        warning = null;
      }

      // #6320: at the PAGE boundary and nowhere inside it. The slot loop above reads its page through a reference
      // taken before any repair on it, and a commit half-way through would leave it reading an image whose
      // transaction is gone; here the next iteration takes a fresh one anyway.
      repairTx.commitBatchIfFull();
    }

    // Both reconciliations run AFTER the walk and against the state it left, which is what makes their answers
    // independent of the order the allocator happened to place the slots in - the same reason #6196 was reconciled
    // here rather than inline. Only the RETURNED totals are corrected; the per-page tallies the verbose log prints
    // have already gone out, and they describe the page as the walk found it, which is what a physical-layout log is
    // for.
    reconcilePlaceholderPointers(totals, placeholderPointers, repairedAwaySlots, totalPages, verboseLevel, fix, repairTx);
    reclaimOrphanedChunks(totals, chunkSlots, reachableChunks, chunkReachabilityComplete, verboseLevel, fix, repairTx);

    // AFTER the sweep: the chunks a repair allocates are in no reachability set, and a sweep running later would
    // reclaim them as orphans.
    if (crossLinkedHeads != null)
      for (final CrossLinkedHead head : crossLinkedHeads)
        repairCrossLinkedChain(totals, new RID(fileId, head.position), head.sharedChunks, verboseLevel, repairTx);

    // AFTER both reconciliations, because they are what make the tally the final answer, and BEFORE the
    // invalidation below, which is the repair it reports (#8040).
    reconcileCachedRecordCount(totals, stats, cachedRecordCountBefore, fix, verboseLevel);

    if (fix)
      // #5149: reconcile the cached record counter that count(*) relies on. Invalidating forces the next
      // count() to rescan authoritatively, and reusing the existing -1 sentinel means the value is
      // repopulated by count()'s own scan logic (no risk of a rule mismatch with this method's tallies) and
      // survives a rollback of the enclosing transaction. We invalidate rather than write the freshly scanned
      // value because check(fix=true) may run inside a caller-managed transaction: at commit TransactionContext
      // folds that transaction's accumulated bucket delta into the counter, but only when it is > -1. Writing a
      // scanned value would let unrelated inserts/deletes in that same transaction be double-counted on top of
      // it; leaving -1 makes the fold skip. (check()'s own corrupt-record deletions go through
      // deleteRecordInternal, which does not register a bucket delta, so they are not the concern here.)
      // Caveat: no count() must run on this bucket between here and the checker's commit - not from this caller
      // (DatabaseChecker does not) nor from a concurrent transaction. count() would repopulate the counter
      // (> -1) and let the commit-time fold re-apply the delta, reintroducing drift. That window (publishPages
      // then the fold in TransactionContext) is inherent to the incremental counter; CHECK FIX is an admin
      // operation, so it is expected to run without concurrent counts on the same bucket.
      cachedRecordCount.set(-1);

    final float avgPageUsed = totalPages > 0 ? ((float) totals.totalMaxOffset) / totalPages * 100F / pageSize : 0;

    if (verboseLevel > 1)
      LogManager.instance()
              .log(this, Level.INFO, "-- Total records=%d (actives=%d deleted=%d placeholders=%d surrogates=%d) avgPageUsed=%.2f%%",
                      totals.totalAllocatedRecords, totals.totalActiveRecords, totals.totalDeletedRecords,
                      totals.totalPlaceholderRecords, totals.totalSurrogateRecords, avgPageUsed);

    stats.put("pageSize", (long) pageSize);
    stats.put("totalPages", (long) totalPages);
    stats.put("totalAllocatedRecords", totals.totalAllocatedRecords);
    stats.put("totalActiveRecords", totals.totalActiveRecords);
    stats.put("totalPlaceholderRecords", totals.totalPlaceholderRecords);
    stats.put("totalSurrogateRecords", totals.totalSurrogateRecords);
    stats.put("totalDeletedRecords", totals.totalDeletedRecords);
    stats.put("totalMaxOffset", totals.totalMaxOffset);
    stats.put("totalMultiPageRecords", totals.totalMultiPageRecords);
    stats.put("totalChunks", totals.totalChunks);
    stats.put("orphanedChunks", totals.orphanedChunks);
    stats.put("orphanedChunksReclaimed", totals.orphanedChunksReclaimed);
    stats.put("crossLinkedChunks", totals.crossLinkedChunks);
    stats.put("crossLinkedChunksRepaired", totals.crossLinkedChunksRepaired);
    stats.put("danglingPlaceholderPointers", totals.danglingPlaceholderPointers);
    stats.put("danglingPlaceholderPointersFixed", totals.danglingPlaceholderPointersFixed);

    final DocumentType type = database.getSchema().getTypeByBucketId(fileId);
    if (type instanceof LocalVertexType) {
      stats.put("totalAllocatedVertices", totals.totalAllocatedRecords);
      stats.put("totalActiveVertices", totals.totalActiveRecords);
    } else if (type instanceof LocalEdgeType) {
      stats.put("totalAllocatedEdges", totals.totalAllocatedRecords);
      stats.put("totalActiveEdges", totals.totalActiveRecords);
    } else {
      stats.put("totalAllocatedDocuments", totals.totalAllocatedRecords);
      stats.put("totalActiveDocuments", totals.totalActiveRecords);
    }

    stats.put("deletedRecordsAfterFix", totals.deletedRecordsAfterFix);
    stats.put("warnings", totals.warnings);
    stats.put("autoFix", 0L);
    stats.put("totalErrors", totals.totalErrors);

    return stats;
  }

  /**
   * Follows every placeholder POINTER the walk of {@link #check} found, and answers the two questions a pointer raises
   * that its own slot cannot: does it still lead to a CONTENT record, and is that record the pre-#6196 ambiguous shape
   * a scan hands out twice.
   * <p>
   * <b>#6292 - the dangling pointer.</b> {@code check()} used to count a pointer as a placeholder and move on, never
   * following it. So a pointer whose content was gone - force-deleted by the very FIX that found its chain broken, or
   * lost to corruption or an interrupted repair - stayed on its page for good: {@code scan()} resolved it to nothing
   * and skipped it, {@code count()} counted the slot because a pointer IS a record as far as it is concerned, and this
   * method reported a clean database. Two counts of the same type disagreeing permanently, with nothing to say why.
   * Following the pointer costs the page fetch #6196 was already paying to read the target's marker; only the branch
   * that asks was missing.
   * <p>
   * A pointer left dangling by a deletion THIS run made is not booked as a second error: the record had one defect,
   * the FIX removed it, and the pointer is the other half of that removal rather than a new problem the operator has
   * to reconcile against the run that caused it.
   * <p>
   * <b>The repair frees the pointer SLOT and nothing else</b> ({@link #freeSlotOnly}), where the ordinary delete would
   * follow the pointer first: a pointer that is dangling because it was CORRUPTED names whatever record now lives at
   * that position, and deleting that record is exactly the damage this pass exists to prevent.
   *
   * @param repairedAwaySlots positions the walk removed, which is what tells a pointer orphaned by this run's own
   *                          repair from one that was already dangling when it started.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void reconcilePlaceholderPointers(final CheckStats totals, final LongHashSet placeholderPointers,
                                            final LongHashSet repairedAwaySlots, final int totalPages,
                                            final int verboseLevel, final boolean fix, final RepairTransaction repairTx) {
    if (placeholderPointers.isEmpty())
      return;

    // #6196: content records found behind a pointer while still wearing the ambiguous FIRST_CHUNK marker. The walk
    // counted each of them as a multi-page record of its own, which is precisely what they are NOT.
    final LongHashSet legacyContentHeads = new LongHashSet();
    /*
     * Of those, the ones MORE THAN ONE pointer leads to. The repair rests on the engine's own invariant - a placeholder
     * pointer references the content record written for it and nothing else - and this is the one way that invariant
     * can be caught failing without knowing what the bytes were meant to say: a content record belongs to exactly one
     * pointer, so a second one leading to the same slot is proof that a pointer is corrupted, and no reading of it
     * tells which. Refused rather than repaired, because the shape the repair would write is unrecoverable
     * information: it says whose the record is (code review on #6287).
     */
    final LongHashSet ambiguousHeadsWithSeveralPointers = new LongHashSet();

    for (final long pointerPosition : placeholderPointers.toArray()) {
      final RID pointerRID = new RID(fileId, pointerPosition);
      final long contentPosition = readPlaceholderPointer(totalPages, pointerPosition);
      if (contentPosition < 0)
        // The slot is no longer a pointer: this run's own repairs may have taken it, and a slot that is not a pointer
        // any more has nothing left for this pass to say about it.
        continue;

      switch (classifyPlaceholderTarget(totalPages, contentPosition)) {
      case CONTENT, UNREADABLE:
        // Nothing to do - and UNREADABLE deliberately with it: a target whose page could not be READ is an I/O fault,
        // not proof that the pointer leads nowhere, and this pass must never delete a pointer on that evidence.
        break;

      case LEGACY_AMBIGUOUS:
        if (!legacyContentHeads.add(contentPosition))
          ambiguousHeadsWithSeveralPointers.add(contentPosition);
        break;

      case DANGLING: {
        final RID contentRID = new RID(fileId, contentPosition);
        final boolean orphanedByThisRun = repairedAwaySlots.contains(contentPosition);

        ++totals.danglingPlaceholderPointers;
        if (!orphanedByThisRun)
          ++totals.totalErrors;

        // orphanedByThisRun implies fix: nothing is repaired away without it, so that branch always ends in a removal.
        String warning = orphanedByThisRun ?
                "placeholder pointer %s referenced the record %s this run removed: removed with it".formatted(pointerRID,
                        contentRID) :
                ("placeholder pointer %s leads to %s, which is not a content record: the record is invisible to every "
                        + "scan and still counted by count(*)%s").formatted(pointerRID, contentRID,
                        fix ? " - the pointer is removed" : "; run CHECK DATABASE FIX to remove the pointer");

        if (fix) {
          try {
            freeSlotOnly(pointerRID);
            totals.deletedRecordsAfterFix.add(pointerRID);
            ++totals.danglingPlaceholderPointersFixed;
            --totals.totalPlaceholderRecords;
            --totals.totalAllocatedRecords;
            ++totals.totalDeletedRecords;
            // A pointer IS a countable slot to count(), and freeing it books no bucket delta: the cached counter
            // was read before this removal, so the two are no longer comparable (#8040).
            totals.recordCountComparable = false;
          } catch (final Exception e) {
            if (orphanedByThisRun)
              // It was not going to be reported at all, and now it has to be: the pointer stays.
              ++totals.totalErrors;
            warning = "placeholder pointer %s leads to %s and could not be removed: %s".formatted(pointerRID, contentRID,
                    e.getMessage());
          }
        }

        totals.warnings.add(warning);
        if (verboseLevel > 0)
          LogManager.instance().log(this, Level.SEVERE, "- " + warning);
        // #6320: between two pointers, which is between two repairs - a freed pointer slot is one page and complete.
        repairTx.commitBatchIfFull();
        break;
      }
      }
    }

    for (final long contentPosition : legacyContentHeads.toArray()) {
      final RID contentRID = new RID(fileId, contentPosition);
      String warning;

      if (ambiguousHeadsWithSeveralPointers.contains(contentPosition)) {
        // Reported, never repaired: the counters are left saying multi-page record, which is what the slot itself
        // still says, because with two pointers leading here nothing in the bucket knows which of them is the lie.
        ++totals.totalErrors;
        warning = ("placeholder content record %s is stored as an ambiguous chunk chain (#6196) and is referenced by "
                + "more than one placeholder pointer: one of those pointers is corrupted, so the marker is left as it "
                + "is - repair the pointers first").formatted(contentRID);
      } else {
        --totals.totalMultiPageRecords;
        ++totals.totalSurrogateRecords;
        ++totals.totalErrors;
        // Unconditionally, fix or not (#8040). The two lines above have already re-classified the head out of the
        // countable categories - a surrogate is not counted, the ambiguous FIRST_CHUNK head the slot still carries
        // is - so from here the tally deliberately disagrees with what count() would answer, whether or not the
        // repair below goes on to make the slot say what the tally now says.
        totals.recordCountComparable = false;

        // A repair, never a deletion: the record is intact, only the marker that says whose it is was never written.
        // Reported as an error whether or not it is fixed, because unfixed it is one a user can see - the content is
        // returned twice by a scan, under two different RIDs.
        warning = "placeholder content record %s is stored as an ambiguous chunk chain (#6196) and is returned twice by a scan%s"
                .formatted(contentRID, fix ? ": repaired" : "; run CHECK DATABASE FIX to repair it");
        if (fix && !repairLegacyContentHead(contentRID)) {
          --totals.totalSurrogateRecords;
          ++totals.totalMultiPageRecords;
          warning = "placeholder content record %s is stored as an ambiguous chunk chain (#6196) and could not be repaired"
                  .formatted(contentRID);
        }
      }

      totals.warnings.add(warning);
      if (verboseLevel > 0)
        LogManager.instance().log(this, Level.SEVERE, "- " + warning);
      // Between two content heads, and a no-op on a run without FIX: the batch pages are 0 unless there are repairs.
      repairTx.commitBatchIfFull();
    }
  }

  /**
   * Marks the continuation chunks of one head as reachable and returns the ones another head already reached (the
   * cross-linked part of the chain), or {@code null} when every chunk is this head's alone. Keeps marking past a
   * cross-link so the orphan sweep still sees the whole chain as live. The set iterates in no particular order, so the
   * result says WHICH chunks are shared, not which one comes first in the chain.
   */
  private static long[] markReachableChunks(final LongHashSet reachableChunks, final LongHashSet headChunks) {
    final long[][] shared = { null };
    final int[] count = { 0 };
    headChunks.forEach(chunk -> {
      if (!reachableChunks.add(chunk)) {
        if (shared[0] == null)
          shared[0] = new long[4];
        else if (count[0] == shared[0].length)
          shared[0] = Arrays.copyOf(shared[0], count[0] * 2);
        shared[0][count[0]++] = chunk;
      }
    });
    return shared[0] == null ? null : Arrays.copyOf(shared[0], count[0]);
  }

  /**
   * Gives a record whose chunk chain runs into chunks another record already reaches ({@code sharedChunks}) its own copy
   * of that shared remainder: the content it reads today is read once, the chain is cut right before the shared chunk,
   * and the content is written back - which lays everything past the cut on newly allocated chunks. Both records then
   * read exactly what they read before (which of the two the bytes belonged to is recorded nowhere), and updating or
   * deleting one of them no longer frees chunks the other one still reads. A record that no longer has the shape the
   * walk saw is left alone.
   */
  private void repairCrossLinkedChain(final CheckStats totals, final RID rid, final long[] sharedChunks,
                                      final int verboseLevel, final RepairTransaction repairTx) {
    String warning;
    boolean cut = false;
    try {
      final TransactionContext tx = database.getTransaction();
      final int headPageId = (int) (rid.getPosition() / maxRecordsInPage);
      final MutablePage headPage = tx.getPageToModify(new PageId(database, file.getFileId(), headPageId), pageSize, false);
      final int recordPositionInPage = getRecordPositionInPage(headPage, (int) (rid.getPosition() % maxRecordsInPage));
      if (recordPositionInPage == 0)
        return;
      final long[] recordSize = headPage.readNumberAndSize(recordPositionInPage);
      if (!isChunkHead(recordSize[0]))
        return;

      // THE CONTENT AS IT READS TODAY, SHARED REMAINDER INCLUDED
      final Binary content = loadMultiPageRecord(rid, headPage, recordPositionInPage, recordSize[0], (int) recordSize[1]);

      // FIND THE POINTER THAT LEADS INTO THE FIRST SHARED CHUNK, IN CHAIN ORDER. Cutting anywhere later would write
      // into a chunk the other record reads too.
      final LongHashSet shared = new LongHashSet(sharedChunks.length * 2);
      for (final long chunk : sharedChunks)
        shared.add(chunk);
      MutablePage pointerPage = headPage;
      int pointerOffset = (int) (recordPositionInPage + recordSize[1] + INT_SERIALIZED_SIZE);
      long pointer = decodeNextChunkLink(pointerPage.readLong(pointerOffset));
      final LongHashSet visited = new LongHashSet();
      while (!shared.contains(pointer)) {
        if (pointer == NO_NEXT_CHUNK || !visited.add(pointer))
          return;
        pointerPage = tx.getPageToModify(new PageId(database, file.getFileId(), (int) (pointer / maxRecordsInPage)), pageSize,
                false);
        final int chunkPosition = getRecordPositionInPage(pointerPage, (int) (pointer % maxRecordsInPage));
        if (chunkPosition == 0)
          return;
        final long[] marker = pointerPage.readNumberAndSize(chunkPosition);
        if (marker[0] != NEXT_CHUNK)
          return;
        pointerOffset = (int) (chunkPosition + marker[1] + INT_SERIALIZED_SIZE);
        pointer = decodeNextChunkLink(pointerPage.readLong(pointerOffset));
      }

      // Writes no commit-time merge can replay: keep both pages out of it
      if (tx.isSlotMergeEnabled()) {
        tx.poisonSlotRebasePage(fileId, headPageId);
        tx.poisonSlotRebasePage(fileId, pointerPage.getPageId().getPageNumber());
      }

      // CUT, THEN WRITE THE CONTENT BACK: THE PART PAST THE CUT LANDS ON NEW CHUNKS
      pointerPage.writeLong(pointerOffset, 0L);
      cut = true;
      updateMultiPageRecord(rid, content, headPage, (int) (recordPositionInPage + recordSize[1]), 0,
              headChunkRegionEnd(headPage, headPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET), recordPositionInPage));

      ++totals.crossLinkedChunksRepaired;
      warning = "cross-linked chunk chain of record %s repaired: it now has its own copy of the chunks it shared".formatted(rid);
      repairTx.commitBatchIfFull();
    } catch (final Exception e) {
      if (cut)
        // The chain is cut and the content only partly written back: committing this batch would truncate the record.
        // Failing the run rolls the batch back (RepairTransaction.finish), and every earlier batch was committed with
        // its repairs complete.
        throw new DatabaseOperationException("Cannot repair the cross-linked chunk chain of record " + rid, e);
      warning = "cannot repair the cross-linked chunk chain of record %s: %s".formatted(rid, e.getMessage());
    }

    totals.warnings.add(warning);
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.SEVERE, "- " + warning);
  }

  /**
   * Frees every continuation chunk no chain reaches (#6294): a mark-and-sweep over the marks the single pass of
   * {@link #check} already collects, which is the same shape {@code GraphDatabaseChecker} uses for orphaned edge
   * segments, down to failing closed.
   * <p>
   * Force-deleting a record with a broken chunk chain frees its HEAD slot only, and three comments in this file used
   * to promise the rest would be "reclaimed by compaction or a database check". Neither did: this method counted a
   * {@code NEXT_CHUNK} slot and moved on, and {@code compressPage} re-flows a page's live slots - an orphaned chunk
   * still HAS a live slot entry, so it was re-flowed along with everything else rather than dropped. The leak was
   * bounded per incident and permanent, surviving every repair short of an export and reimport.
   * <p>
   * Reachability cannot be answered from a chunk's own slot - the same asymmetry that made #6196's content records
   * need a marker of their own - so it is answered from the other end: the chain walk every head already makes marks
   * the chunks that head reaches, and a head this run repaired away marks nothing, which frees its chunks at the
   * source as well.
   * <p>
   * <b>Fails closed.</b> An unmarked LIVE chunk deleted as an orphan is destroyed data, so any gap in the marking -
   * a page the walk could not read, a chain walk that stopped on an I/O fault, a slot that could not be classified -
   * disables the sweep entirely rather than shrinking it. That is the same rule the edge-segment reclaim follows and
   * for the same reason.
   * <p>
   * <b>A leak is not a corruption</b>, so an orphan is a COUNT and never an error or a per-chunk warning: no record is
   * wrong, no query is affected, no two counts disagree - the bucket is simply carrying dead space.
   * {@code orphanedEdgeSegments} and {@code orphanedExternalRecords} are reported exactly that way, and the scale is
   * the reason it matters here rather than being a matter of taste: measured on {@code CRUDTest.multiUpdatesOverlap},
   * a bucket of 1.5M chunks carries 243821 orphans, and one warning apiece would be a report nobody can read built
   * out of a quarter of a million strings.
   * <p>
   * <b>What it may spend</b> is bounded by {@link RepairTransaction#commitBatchIfFull}, shared with every other repair of the run
   * since #6320, where it used to keep a memory budget of its own and stop at it - leaving the rest of the backlog for
   * the next {@code FIX}. Committing the batch gives the pages back instead, so the whole backlog goes in one run.
   * <p>
   * <b>Same precondition the rest of {@code check(fix)} already carries</b>: it is an ADMIN operation, expected to run
   * without concurrent writers on the bucket. The marks are collected page by page, so a chain rewritten by a
   * concurrent commit half-way through the walk can leave its new chunk unmarked; the very same window is what lets
   * the broken-chain branch force-delete a record whose chain a concurrent writer was rebuilding, and what
   * {@code GraphDatabaseChecker}'s orphan reclaim and {@code count()}'s counter reconciliation are both stated to
   * require. This adds no exposure of its own, and buys none back either.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void reclaimOrphanedChunks(final CheckStats totals, final LongHashSet chunkSlots,
                                     final LongHashSet reachableChunks, final boolean reachabilityComplete,
                                     final int verboseLevel, final boolean fix, final RepairTransaction repairTx) {
    if (chunkSlots.isEmpty())
      return;

    if (!reachabilityComplete) {
      // Said out loud rather than left as a zero: "no orphans found" and "could not tell" are different answers, and
      // a report that gives the first when it means the second is the reason to look for orphans in the first place.
      final String warning = ("the orphaned-chunk sweep of bucket '%s' was skipped: the reachability walk did not "
              + "complete, so an unmarked chunk is not proof of an orphan - repair the errors reported above and run "
              + "CHECK DATABASE again").formatted(componentName);
      totals.warnings.add(warning);
      if (verboseLevel > 0)
        LogManager.instance().log(this, Level.WARNING, "- " + warning);
      return;
    }

    for (final long chunkPosition : chunkSlots.toArray()) {
      if (reachableChunks.contains(chunkPosition))
        continue;

      // Counted whether or not it is freed: "how much is leaked" and "how much this run gave back" are different
      // questions, and orphanedChunks/orphanedChunksReclaimed are the two answers.
      ++totals.orphanedChunks;

      if (!fix)
        continue;

      final RID chunkRID = new RID(fileId, chunkPosition);
      try {
        // The chain this chunk belonged to no longer exists to be walked, so only its own slot is freed.
        freeSlotOnly(chunkRID);
        // Deliberately NOT added to deletedRecordsAfterFix: that list is the RIDs of RECORDS this run removed, and a
        // continuation chunk is a fragment of one, under a RID no caller ever held.
        ++totals.orphanedChunksReclaimed;
        --totals.totalChunks;
        --totals.totalAllocatedRecords;
        ++totals.totalDeletedRecords;
      } catch (final Exception e) {
        // A warning, unlike the reclaim itself: this one is a repair that did not happen, which is worth telling the
        // operator about, where a chunk that WAS reclaimed is worth nothing more than the counter above.
        final String warning = "chunk %s is reachable from no record and could not be reclaimed: %s".formatted(chunkRID,
                e.getMessage());
        totals.warnings.add(warning);
        if (verboseLevel > 0)
          LogManager.instance().log(this, Level.SEVERE, "- " + warning);
      }

      // #6320: between two chunks, which is between two repairs. The memory this sweep can hold is what its own budget
      // used to bound by STOPPING; giving the pages back instead is what lets a backlog of any size be reclaimed by ONE
      // run rather than by as many runs as the backlog divided by the budget.
      repairTx.commitBatchIfFull();
    }
  }

  /**
   * The position a placeholder POINTER slot references, or {@code -1} when that slot no longer holds a pointer at all
   * (deleted, rewritten, or repaired away since the walk saw it). Never throws: an unreadable slot answers {@code -1}
   * like a missing one, and the caller leaves it alone either way.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private long readPlaceholderPointer(final int totalPages, final long pointerPosition) {
    try {
      final int pageId = (int) (pointerPosition / maxRecordsInPage);
      if (pageId >= totalPages)
        return -1L;

      final BasePage page = database.getTransaction().getPage(new PageId(database, file.getFileId(), pageId), pageSize);
      final int positionInPage = (int) (pointerPosition % maxRecordsInPage);
      if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return -1L;

      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0)
        return -1L;

      if (page.readNumber(recordPositionInPage) != RECORD_PLACEHOLDER_POINTER)
        return -1L;

      return page.readLong(recordPositionInPage + page.readNumberSize(recordPositionInPage));
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Unable to re-read the placeholder pointer at position %d of bucket '%s'", e,
              pointerPosition, componentName);
      return -1L;
    }
  }

  /**
   * Frees ONE slot and nothing else: the slot-table entry is zeroed, the record dropped from the transaction's cache
   * and both commit-time page merges excluded, exactly as every non-plain shape of {@link #deleteRecordInternal}
   * excludes them.
   * <p>
   * The two repairs {@link #check} makes that must NOT cascade use it. A dangling placeholder POINTER (#6292) cannot
   * go through the ordinary delete, which follows the pointer first: a pointer is dangling either because its content
   * is gone - nothing to follow - or because it was CORRUPTED, in which case it now names some unrelated record that
   * the ordinary delete would remove. An orphaned continuation chunk (#6294) has no chain left to walk either, and
   * only its own slot to give back.
   * <p>
   * No page statistics are updated here, and since #6339 that is a decision rather than an omission: what the page
   * has to offer once this slot is gone is settled by the compression the commit runs on it, which reports it
   * ({@link #compressPageInternal}). Until then the slot is a hole the allocator could not use anyway.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void freeSlotOnly(final RID rid) throws IOException {
    final int pageId = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);

    final TransactionContext slotTx = database.getTransactionIfExists();
    if (slotTx != null) {
      slotTx.poisonEdgeAppendPage(fileId, pageId);
      if (slotTx.isSlotMergeEnabled())
        slotTx.poisonSlotRebasePage(fileId, pageId);
    }

    database.getTransaction().removeRecordFromCache(rid);

    final MutablePage page = database.getTransaction()
            .getPageToModify(new PageId(database, file.getFileId(), pageId), pageSize, false);
    page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, 0L);
    freedWithoutClaiming(page);

    database.getTransaction().addDeletedRecord(rid);
  }

  /**
   * What the slot at {@code contentPosition} - the target of a placeholder POINTER - turns out to hold. Only
   * {@link #check} asks, and only about a slot a pointer led it to, so it costs one page fetch per placeholder
   * POINTER - every one of them, because the marker is the only thing that tells the shapes apart and reading it is
   * the whole question. That is the deliberate trade, and the scale to judge it against is what {@code check} already
   * spends on the same pass: it reads every page of the bucket and walks the FULL continuation chain of every
   * multi-page record. A pre-#6149 bucket dense with placeholders pays one more fetch each, of pages the walk itself
   * touches anyway, on an operation that is already O(pages + chunks).
   * <p>
   * It is paid on every run, including on a database that has already been repaired and on one this build created -
   * and the obvious saving, a persisted "no legacy shape here" flag set by a successful FIX, is deliberately not taken.
   * Such a flag would have to stay true through every way old bytes can arrive in a repaired database - a restore from
   * an older backup, an HA follower resynced from an older leader's snapshot, a file opened by an older binary and
   * handed back - and a flag that is wrong makes {@code check} skip the one question that finds the shape, which is
   * the failure this whole marker exists to end. A bounded, honest cost on an admin operation beats a cheap answer
   * that can be stale (code review on #6287).
   * <p>
   * Never throws: a target whose page cannot be read answers {@link PlaceholderTarget#UNREADABLE}, which is not
   * evidence of anything and is acted on by nobody.
   *
   * @param totalPages the page count {@link #check} snapshotted before its walk, so every question it asks is answered
   *                   against the same bucket the walk itself covered, rather than against a count that may have moved
   *                   under it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private PlaceholderTarget classifyPlaceholderTarget(final int totalPages, final long contentPosition) {
    try {
      if (contentPosition < 0)
        return PlaceholderTarget.DANGLING;
      final int contentPageId = (int) (contentPosition / maxRecordsInPage);
      if (contentPageId >= totalPages)
        return PlaceholderTarget.DANGLING;

      final BasePage contentPage = database.getTransaction()
              .getPage(new PageId(database, file.getFileId(), contentPageId), pageSize);
      final int positionInPage = (int) (contentPosition % maxRecordsInPage);
      if (positionInPage >= contentPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return PlaceholderTarget.DANGLING;

      final int recordPositionInPage = getRecordPositionInPage(contentPage, positionInPage);
      if (recordPositionInPage == 0)
        return PlaceholderTarget.DANGLING;

      final long marker = contentPage.readNumber(recordPositionInPage);
      if (marker == FIRST_CHUNK)
        return PlaceholderTarget.LEGACY_AMBIGUOUS;
      // <= and not the < every other classification site uses, and deliberately so: this is the ONE site whose answer
      // costs a record. RECORD_PLACEHOLDER_CONTENT (-5) is the boundary the class doc draws between the sizes and the
      // markers, and it is the one value on it - a content record of exactly MINIMUM_RECORD_SIZE bytes. Nothing else
      // in the engine writes -5 (the markers stop at -4 and a plain size is positive), so a slot holding it can only
      // be somebody's content, and calling it DANGLING here would have FIX delete a live pointer. Measured: the
      // smallest document this serializer produces is 6 bytes, so the value is not reachable today and
      // createRecordInternal/updateRecordInternal now pad content past it - this is the third guard, on the only path
      // where being wrong is unrecoverable (PR review).
      if (marker == FIRST_CHUNK_PLACEHOLDER_CONTENT || marker <= RECORD_PLACEHOLDER_CONTENT)
        return PlaceholderTarget.CONTENT;
      return PlaceholderTarget.DANGLING;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Unable to inspect the content record at position %d of bucket '%s'", e,
              contentPosition, componentName);
      return PlaceholderTarget.UNREADABLE;
    }
  }

  /**
   * Rewrites the marker of a legacy ambiguous content head (see {@link #classifyPlaceholderTarget}) into
   * {@link #FIRST_CHUNK_PLACEHOLDER_CONTENT}, which is the whole of the repair: the record's bytes, its chunk header,
   * its chain and its RID are all correct and untouched, and the one thing that was never written down is which of the
   * two kinds of head this is.
   * <p>
   * The rewrite is refused unless the new marker occupies EXACTLY the bytes the old one does. Both are one zigzag byte
   * as {@code writeNumber} produces them, so the refusal is unreachable through a marker this engine wrote; it exists
   * for the denormalised encoding a corrupted or hand-patched page can hold, where a shorter marker would leave the
   * chunk header a byte adrift and cost the record its chain.
   * <p>
   * What it takes on trust is the engine's own invariant: a placeholder POINTER references the CONTENT record written
   * for it and nothing else. A pointer corrupted into referencing an unrelated multi-page record would have this hide
   * that record from scans - but such a database is already handing that record's bytes out through the placeholder,
   * and unlike the force-delete {@code check(fix)} performs on a broken chain, this is reversible: not one byte of the
   * record, its chunk header or its chain is touched, so rewriting the marker back restores it exactly.
   * <p>
   * The one form of that corruption which can be RECOGNISED rather than merely tolerated - two pointers leading to the
   * same slot, which a healthy bucket cannot produce - is refused by the caller before it gets here, and reported
   * instead. See {@code ambiguousHeadsWithSeveralPointers} in {@link #check}.
   *
   * @return true when the marker was rewritten.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private boolean repairLegacyContentHead(final RID contentRID) {
    try {
      final int contentPageId = (int) (contentRID.getPosition() / maxRecordsInPage);
      final int positionInPage = (int) (contentRID.getPosition() % maxRecordsInPage);
      final MutablePage contentPage = database.getTransaction()
              .getPageToModify(new PageId(database, file.getFileId(), contentPageId), pageSize, false);

      final int recordPositionInPage = getRecordPositionInPage(contentPage, positionInPage);
      final long[] recordSize = contentPage.readNumberAndSize(recordPositionInPage);
      if (recordSize[0] != FIRST_CHUNK
              || recordSize[1] != Binary.getNumberSpace(FIRST_CHUNK_PLACEHOLDER_CONTENT))
        return false;

      // Not a single-slot change any merge could replay: the marker decides what the slot IS.
      final TransactionContext slotTx = database.getTransactionIfExists();
      if (slotTx != null && slotTx.isSlotMergeEnabled())
        slotTx.poisonSlotRebasePage(fileId, contentPageId);

      contentPage.writeNumber(recordPositionInPage, FIRST_CHUNK_PLACEHOLDER_CONTENT);
      return true;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Unable to repair the placeholder content record %s of bucket '%s'", e,
              contentRID, componentName);
      return false;
    }
  }

  /**
   * Fires the BEFORE READ listeners of the database and of the RID's type, and refuses to fire them AGAIN while one
   * of them is running on this thread.
   * <p>
   * The re-entrancy is not hypothetical: this dispatch happens from inside the read, so a listener that loads
   * anything at all re-enters {@link #getRecordInternal} and fires itself. Without the guard that recursion ends in
   * a {@code StackOverflowError} - which is exactly what a {@code BEFORE READ} trigger used to do, and what the
   * body of any READ trigger can still ask for, since that body is arbitrary SQL or JavaScript and
   * {@code SELECT FROM SameType} is a reasonable thing to write in one.
   * <p>
   * The rule the guard implements is the ordinary one: a listener's own reads do not fire listeners. It costs
   * one volatile read when nobody is listening - the database's count of the BEFORE READ listeners registered on it and
   * on all its types (#9997) - and neither the record's type nor the thread-local is looked up in that case, which is
   * every read on a database with no read listener.
   * <p>
   * The flag lives on {@code DatabaseContextTL} rather than in a thread-local of its own so that it is scoped per
   * DATABASE as well as per thread; see the field's javadoc for why that distinction matters.
   */
  public boolean fireBeforeReadEvents(final RID rid) {
    final RecordEventsRegistry databaseEvents = (RecordEventsRegistry) database.getEvents();
    if (!databaseEvents.hasBeforeReadListenersInDatabase())
      // NOBODY LISTENS ON THIS DATABASE OR ON ANY OF ITS TYPES: NO NEED TO FIND THE TYPE OF THE RECORD TO FIND ITS
      // REGISTRY, A CHECKED getSchema() AND A BUCKET-TO-TYPE LOOKUP FOR EVERY RECORD A SCAN HANDS OUT (#9997)
      return true;

    // The type's own listeners and the triggers of its lineage, a trigger on a super type included (issue #10207)
    final LocalDocumentType typeEvents = (LocalDocumentType) database.getSchema().getTypeByBucketId(rid.getBucketId());

    if (!databaseEvents.hasBeforeReadListeners() && (typeEvents == null || !typeEvents.hasBeforeReadListeners()))
      return true;

    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(
        database.getDatabasePath());
    if (context == null)
      // No context on this thread for this database, so there is no re-entrancy to track. Reads reach a bucket
      // through the database, which establishes one, so this is the defensive branch rather than a live path.
      return dispatchBeforeRead(rid, databaseEvents, typeEvents);

    if (context.isFiringReadEvents())
      // A listener is reading. Let the read through untouched - vetoing it here would break the listener's own
      // query, and firing again is the recursion this exists to stop.
      return true;

    if (context.getDeferredReadEvents() != null)
      // Asked once the lookup has settled on the records it returns
      return true;

    context.setFiringReadEvents(true);
    try {
      return dispatchBeforeRead(rid, databaseEvents, typeEvents);
    } finally {
      context.setFiringReadEvents(false);
    }
  }

  /**
   * {@link #fireBeforeReadEvents(RID)} for a caller that has the content of the record in hand: the listeners are not asked about the
   * records of an edge list, which the engine keeps to link the graph (issue #14358). They are asked about the value of an EXTERNAL
   * property, so a listener can hide it.
   */
  boolean fireBeforeReadEvents(final RID rid, final Binary content) {
    if (!hasBeforeReadListenersInDatabase())
      return true;
    return isEdgeListRecordOfUnownedBucket(content) || fireBeforeReadEvents(rid);
  }

  /**
   * Whether the content is a segment or the stripe directory of an edge list. Told by the type byte of the record and not by its bucket:
   * a bucket that was the application's can be adopted for the edge lists with its records in it, and the edge lists of a detached
   * vertex bucket belong to no type any more. A bucket a type owns holds none of them, so its records are not looked at.
   */
  private boolean isEdgeListRecordOfUnownedBucket(final Binary content) {
    return database.getSchema().getTypeByBucketId(fileId) == null && content.size() > 0
        && RecordFactory.isEdgeListRecordType(content.getByte(0));
  }

  /** Whether a BEFORE READ listener exists and no type owns this bucket: only the content tells whose its records are. */
  boolean firesBeforeReadEventsByContent() {
    return hasBeforeReadListenersInDatabase() && database.getSchema().getTypeByBucketId(fileId) == null;
  }

  private boolean hasBeforeReadListenersInDatabase() {
    return ((RecordEventsRegistry) database.getEvents()).hasBeforeReadListenersInDatabase();
  }

  private boolean dispatchBeforeRead(final RID rid, final RecordEventsRegistry databaseEvents,
      final LocalDocumentType typeEvents) {
    // #11590: only reached when a before-read listener is registered. The listener is the application, so its reads inside an
    // edge-append window are recorded as the application's (see TransactionContext#suspendEdgeAppend())
    final TransactionContext tx = database.getTransactionIfExists();
    final int edgeAppend = tx != null ? tx.suspendEdgeAppend() : 0;
    try {
      if (!databaseEvents.onBeforeRead(rid))
        return false;
      return typeEvents == null || typeEvents.fireBeforeRead(rid);
    } finally {
      if (edgeAppend > 0)
        tx.resumeEdgeAppend(edgeAppend);
    }
  }

  /**
   * The caller should call @{@link DatabaseInternal#invokeAfterReadEvents(Record)} after created the record and manage the result correctly.
   */
  public Binary getRecordInternal(final RID rid, final boolean readPlaceHolderContent) {
    return getRecordInternal(rid, readPlaceHolderContent, true);
  }

  /** Whether the transaction reads the record from a page of its own: one it modified, or pinned under {@code REPEATABLE_READ}. */
  public boolean isPageHeldInTransaction(final TransactionContext tx, final long position) {
    return tx.getPinnedPage(new PageId(database, file.getFileId(), (int) (position / maxRecordsInPage))) != null;
  }

  /**
   * The record as its slot holds it now, for the delete that is about to remove it and has to know which index entries and
   * EXTERNAL values go with it (#11733). Read without the before-read events: the delete was granted, the image is handed
   * to no caller and to no listener, and a listener hiding the record from users must not decide which entries the delete
   * removes. And for the MongoDB plugin, to correct the keys it derives from the content (#12592). Not a way to read a record:
   * {@link #getRecord(RID)} is, and this one asks for no permission.
   *
   * @return {@code null} when the slot holds no record
   */
  public Binary getRecordWithoutEvents(final RID rid) {
    return getRecordInternal(rid, false, false);
  }

  /**
   * @param fireEvents {@code false} to read the content a placeholder points to: the before-read events are about the
   *                   record the caller asked for, under the RID it knows, and already ran for it. Firing them again for
   *                   the internal position of its content notified a listener twice, the second time with a RID no
   *                   user ever sees (#8312). And for {@link #getRecordWithoutEvents(RID)}
   */
  Binary getRecordInternal(final RID rid, final boolean readPlaceHolderContent, final boolean fireEvents) {
    // A position that names no slot names no record: read as a slot, a negative one lands in the page header. Before the
    // events: a listener is not asked about the read of a record that cannot exist
    if (namesNoSlot(rid.getPosition()))
      throw new RecordNotFoundException("Record " + rid + " not found", rid);

    // INVOKE EVENT CALLBACKS
    if (fireEvents && hasBeforeReadListenersInDatabase()) {
      if (firesBeforeReadEventsByContent()) {
        // Loaded first, and handed out only if the listeners agree
        final Binary content = getRecordInternal(rid, readPlaceHolderContent, false);
        return content != null && fireBeforeReadEvents(rid, content) ? content : null;
      }
      if (!fireBeforeReadEvents(rid))
        return null;
    }

    final int pageId = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);

    if (pageId >= pageCount.get()) {
      final int txPageCount = getTotalPages();
      if (pageId >= txPageCount)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);
    }

    try {
      final TransactionContext readTransaction = database.getTransaction();
      final PageId headPageId = new PageId(database, file.getFileId(), pageId);
      // #9070: BEFORE the read pins it - only a head this very read pinned can be released and re-pinned by a retry of
      // the chain walk, one the transaction already held has been read by others in the image it has
      final BasePage heldPage = readTransaction.getPinnedPage(headPageId);
      final boolean headPrePinned = heldPage != null;
      // ONE LOOKUP OF THE TRANSACTION'S PAGES PER RECORD, NOT TWO: getPage() WOULD ASK THEM AGAIN (#11007). EVERY READ OF THE
      // PAGE BELOW IS AT AN ABSOLUTE POSITION, THE CONTENT IS HANDED OUT AS A VIEW OF ITS OWN: THE SHARED VIEW SERVES IT (#10820)
      final BasePage page = heldPage != null ? heldPage : readTransaction.getPageNotHeldForTransientReads(headPageId, pageSize);

      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      final int recordPositionInPage = positionInPage < recordCountInPage ? getRecordPositionInPage(page, positionInPage) : 0;

      // #12644: a slot the transaction's own image of the page has no record in is read from the committed page when a commit put
      // the record there after the image was taken, which only a transaction that holds the page can be told apart from. Under
      // READ_COMMITTED the image is an artifact of the transaction having written the page, not a snapshot it asked for. No read of
      // the image is recorded: the record read is the committed one
      if (recordPositionInPage == 0 && heldPage != null && !readPlaceHolderContent && isHiddenFromReadCommittedByOwnPageImage(rid)) {
        final Binary committed = getRecordFromCommittedPage(rid);
        if (committed != null)
          return committed;
      }

      // #11590: a record read from the transaction's own image of the page, which misses what others committed there after its
      // first write, is recorded so the commit does not merge the page when this read may have been stale. A slot found empty
      // too: the record may have been committed there since
      if (heldPage != null)
        readTransaction.trackReadFromPage(heldPage, positionInPage);

      if (positionInPage >= recordCountInPage)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

      if (recordPositionInPage == 0)
        // DELETED RECORD (>= 24.1.1, IT WAS CLEANED CORRUPTED RECORD BEFORE)
        return null;

      // ALLOCATION-FREE: ONCE PER RECORD LOOKUP (#10656)
      long recordSize = page.readNumber(recordPositionInPage);
      final int recordHeaderSize = page.readNumberSize(recordPositionInPage);

      if (recordSize == 0)
        // DELETED
        return null;

      // #6196: a placeholder CONTENT record is refused to a caller that did not ask for one, in BOTH the shapes it can
      // be stored in - a negated size when a page could host it whole, and a chunk head when none could. The two are
      // separated below only because the negated one has to be turned back into a size, while the chunk head is read
      // by the chain walk exactly as a record's own head chunk is.
      if (isPlaceholderContent(recordSize) && !readPlaceHolderContent)
        // PLACEHOLDER CONTENT: NOT A RECORD OF ITS OWN
        return null;

      if (recordSize < RECORD_PLACEHOLDER_CONTENT)
        recordSize *= -1;

      if (recordSize == RECORD_PLACEHOLDER_POINTER) {
        // FOUND PLACEHOLDER, LOAD THE REAL RECORD
        final RID placeHolderPointer = new RID(rid.getBucketId(),
                page.readLong(recordPositionInPage + recordHeaderSize));
        return getRecordInternal(placeHolderPointer, true, false);
      } else if (isChunkHead(recordSize)) {
        // FOUND 1ST CHUNK, LOAD THE ENTIRE MULTI-PAGE RECORD
        return loadMultiPageRecord(rid, page, recordPositionInPage, recordSize, recordHeaderSize, !headPrePinned);
      } else if (recordSize == NEXT_CHUNK)
        // CANNOT LOAD PARTIAL CHUNK
        return null;

      final int recordContentPositionInPage = recordPositionInPage + recordHeaderSize;

      final Binary content = page.getImmutableView(recordContentPositionInPage, (int) recordSize);
      // #16310: THE RECORD IS A VIEW OF THE PAGE AND OUTLIVES THIS READ: A SCAN THAT READ THE PAGE MUST NOT USE ITS MEMORY AGAIN
      final ScanBuffers scan = PageManager.currentScanOf(headPageId);
      if (scan != null)
        scan.keep(pageId, content.getContent());
      return content;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on lookup of record " + rid, e);
    }
  }

  /**
   * Locates the content of the record at {@code position} for a reader that reads it in place, at absolute positions of its
   * page, instead of through a {@link Binary} view and a record object per read (issue #11012: a full scan of the edge lists
   * read every segment that way). The page is the one {@link TransactionContext#getPageForAbsoluteReads} answers, so the read
   * sees what {@link #getRecord(RID)} would: the transaction's own copy of the page, its pinned image under
   * {@code REPEATABLE_READ}, the page cache's shared view otherwise. No read event is fired: a caller checks there is no read
   * listener first, or reads through the database.
   * <p>
   * Only a record that lies whole in its own slot is located. A placeholder pointer, a chunk chain, placeholder content, a
   * deleted slot or a position past the bucket answer {@code null}, and the caller reads the record through the database,
   * which knows every shape and raises what a missing record raises.
   *
   * @param location receives the offset of the content in the page at [0] and its length at [1]: reused by the caller across
   *                 reads, so the location costs no allocation
   *
   * @return the page holding the content, or {@code null} when the slot holds no plain record
   */
  public BasePage getPlainRecordForAbsoluteReads(final long position, final int[] location) throws IOException {
    return getPlainRecordForAbsoluteReads(position, location, null);
  }

  /**
   * {@link #getPlainRecordForAbsoluteReads(long, int[])} reusing {@code recentPageId}, the identifier of a page read before,
   * when the record is on that page: a scan reading records one after the other on the same page builds no identifier per
   * record (issue #11012).
   */
  public BasePage getPlainRecordForAbsoluteReads(final long position, final int[] location, final PageId recentPageId)
      throws IOException {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    if (namesNoSlot(position))
      return null;
    final int pageId = (int) (position / maxRecordsInPage);
    final int positionInPage = (int) (position % maxRecordsInPage);
    if (pageId >= getReadablePageCount())
      return null;

    final PageId id = recentPageId != null && recentPageId.getPageNumber() == pageId && recentPageId.getFileId() == file.getFileId()
        && recentPageId.getDatabase() == database ? recentPageId : new PageId(database, file.getFileId(), pageId);
    final TransactionContext transaction = database.getTransaction();
    final BasePage page = transaction.getPageForAbsoluteReads(id, pageSize);
    if (page instanceof MutablePage && isSlotUnused(page, positionInPage) && isHiddenFromReadCommittedByOwnPageImage(new RID(fileId, position)))
      // #15892: the record is on the committed page only, where the read through the database finds it. No read of the image
      return null;
    // #11590: see getRecordInternal
    transaction.trackReadFromPage(page, positionInPage);
    if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      return null;

    final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
    if (recordPositionInPage == 0)
      return null;

    final long recordSize = page.readNumber(recordPositionInPage);
    // A PLAIN RECORD HAS A POSITIVE SIZE: EVERY OTHER SHAPE (DELETED, PLACEHOLDER POINTER OR CONTENT, CHUNK) IS ZERO OR A MARKER
    if (recordSize <= 0 || isChunkHead(recordSize) || recordSize == NEXT_CHUNK)
      return null;

    location[0] = recordPositionInPage + page.readNumberSize(recordPositionInPage);
    location[1] = (int) recordSize;
    return page;
  }

  /**
   * Calls {@code consumer} with the position of every record of this bucket, the RIDs a scan of it would hand out, in the same
   * order, without reading any of them (issue #11012: collecting the vertices of a Graph Analytical View materialized each one
   * only to take its position). Fires no read event: a caller that must honour read listeners scans the records instead.
   */
  public void forEachRecordPosition(final LongConsumer consumer) {
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.READ_RECORD);

    final int txPageCount = getReadablePageCount();
    try {
      for (int pageId = 0; pageId < txPageCount; ++pageId) {
        final TransactionContext transaction = database.getTransaction();
        final BasePage page = transaction.getPageForAbsoluteReads(new PageId(database, file.getFileId(), pageId), pageSize);
        // #15892: see scan()
        final BasePage committedPage = committedPageHiddenByImage(page);
        transaction.trackScanOfPage(page);
        final int recordCountInPage = getSlotCountToScan(page, committedPage);
        for (int recordIdInPage = 0; recordIdInPage < recordCountInPage; ++recordIdInPage) {
          final long recordSize;
          try {
            if (committedPage != null && isSlotUnused(page, recordIdInPage)) {
              if (hiddenRecordPosition(committedPage, recordIdInPage) != 0)
                consumer.accept(recordPosition(pageId, maxRecordsInPage, recordIdInPage));
              continue;
            }
            final int recordPositionInPage = getRecordPositionInPage(page, recordIdInPage);
            if (recordPositionInPage == 0)
              continue;
            recordSize = page.readNumber(recordPositionInPage);
          } catch (final RuntimeException e) {
            // A CORRUPTED SLOT-TABLE ENTRY OR RECORD HEADER: SKIPPED AND LOGGED, AS BucketIterator SKIPS IT, SO THE POSITIONS
            // STAY THE RECORDS A SCAN HANDS OUT
            LogManager.instance().log(this, Level.SEVERE, "Error on reading record #%d:%d (error: %s)", fileId,
                recordPosition(pageId, maxRecordsInPage, recordIdInPage), e.getMessage());
            continue;
          }
          // THE RECORDS scan() HANDS OUT: A PLAIN ONE, A PLACEHOLDER POINTER, THE HEAD OF A CHUNK CHAIN
          if (recordSize > 0 || recordSize == RECORD_PLACEHOLDER_POINTER || recordSize == FIRST_CHUNK)
            consumer.accept(recordPosition(pageId, maxRecordsInPage, recordIdInPage));
        }
      }
    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot scan bucket '" + componentName + "'", e);
    }
  }

  public long getCachedRecordCount() {
    return cachedRecordCount.get();
  }

  public void setCachedRecordCount(final long count) {
    cachedRecordCount.set(count);
    // #8649: a counter made known some other way (statistics load, CHECK DATABASE) ends the episode too, or the next -1
    // would start out patient. Three volatile reads on the commit fold, and the reset itself only once per episode
    if (count > -1 && (applyLockPatient || applyLockContended || consecutiveRecountPublishesRefused != 0))
      resetApplyLockState();
  }

  /**
   * Called before and after a replicated apply writes this bucket's pages without holding its file lock (issue #8640):
   * a {@link #count()} recompute that started before either call does not publish its scan, and one that already
   * published is thrown away by the call after, because its scan may hold part of the apply and the apply's delta fold
   * cannot tell which part. The counter is left unknown and the next {@code count()} recomputes it.
   */
  synchronized void invalidateCachedRecordCountForUnlockedApply() {
    ++unlockedApplyStamp;
    cachedRecordCount.set(-1);
  }

  synchronized long getUnlockedApplyStamp() {
    return unlockedApplyStamp;
  }

  /** Whether a {@link #count()} recompute holds this bucket's file lock right now, see {@code recountsHoldingLock}. */
  boolean isRecountHoldingLock() {
    return recountsHoldingLock.get() > 0;
  }

  /** Called by a {@link #count()} recompute once it holds the bucket's file lock; package-private for the tests. */
  void recountTookLock() {
    recountsHoldingLock.incrementAndGet();
  }

  /** Called by a {@link #count()} recompute before it lets go of the bucket's file lock. */
  void recountReleasedLock() {
    recountsHoldingLock.decrementAndGet();
  }

  boolean isApplyLockContended() {
    return applyLockContended;
  }

  void setApplyLockContended(final boolean contended) {
    applyLockContended = contended;
  }

  boolean isApplyLockPatient() {
    return applyLockPatient;
  }

  void setApplyLockPatient(final boolean patient) {
    applyLockPatient = patient;
  }

  /**
   * Turns the applies patient if {@code minRefusals} recomputes in a row were refused, in one step with the publish
   * that would reset the run, so a recompute publishing in between cannot leave a known counter with a patient flag
   * that the next unknown-counter episode would inherit (issue #8649).
   *
   * @return the refusal run that made the bucket patient, or 0 when it did not
   */
  synchronized long turnApplyLockPatientIfRefused(final long minRefusals) {
    final long run = consecutiveRecountPublishesRefused;
    if (applyLockPatient || run < minRefusals)
      return 0;
    applyLockPatient = true;
    return run;
  }

  /**
   * Whether a patient wait timed out less than a back-off ago, so the applies must not turn patient yet (issue #8649).
   */
  boolean isApplyLockPatientBackingOff(final long nowNanos) {
    final long until = applyLockPatientBackoffUntilNanos;
    return until != 0L && nowNanos - until < 0;
  }

  /** Starts the back-off after a patient wait that timed out: no patient wait for {@code backoffMs} (issue #8649). */
  void startApplyLockPatientBackoff(final long backoffMs) {
    final long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(backoffMs);
    // 0 is the "no back-off" sentinel, and nanoTime() may legitimately land on it
    applyLockPatientBackoffUntilNanos = until != 0L ? until : 1L;
  }

  /** Wall time of the last {@code count()} recompute scan that ran under the bucket lock, in ms (issue #8649). */
  long getLastRecountScanMs() {
    return lastRecountScanMs;
  }

  /** Test seam: plants the length of the last recompute scan, which sizes the waits of the applies (#8649). */
  void setLastRecountScanMs(final long scanMs) {
    lastRecountScanMs = scanMs;
  }

  /**
   * How many {@code count()} recomputes of this bucket were not cached because a replicated apply wrote the bucket
   * without its lock while they scanned (issue #8649). A number that keeps growing means every {@code count(*)} on this
   * bucket is a full scan.
   */
  public synchronized long getRecountPublishesRefused() {
    return recountPublishesRefused;
  }

  /** The refused recomputes since the last one that published; 0 once a recompute is cached (issue #8649). */
  public long getConsecutiveRecountPublishesRefused() {
    return consecutiveRecountPublishesRefused;
  }

  /**
   * Whether a run of refused recomputes is long enough to log at WARNING: 4, 8, 16... in a row (issue #8649). One or two
   * are the expected cost of a catch-up; logging every one past that would add a line per {@code count()}.
   */
  static boolean isRefusalRunWorthAWarning(final long refusedInARow) {
    return refusedInARow >= 4 && Long.bitCount(refusedInARow) == 1;
  }

  /**
   * Forgets the apply-lock state of the last unknown-counter episode (issue #8649), so a later one starts clean.
   * Synchronized with the refusal counting in {@link #publishRecomputedCount}.
   */
  private synchronized void resetApplyLockState() {
    consecutiveRecountPublishesRefused = 0;
    applyLockContended = false;
    applyLockPatient = false;
    applyLockPatientBackoffUntilNanos = 0L;
  }

  /**
   * Publishes a recomputed counter unless an unlocked apply ran since {@code stampAtScanStart} was read (issue #8640).
   * Synchronized with {@link #invalidateCachedRecordCountForUnlockedApply()} so the check and the publish are one step.
   */
  boolean publishRecomputedCount(final long count, final long stampAtScanStart) {
    return publishRecomputedCountOrRefusalRun(count, stampAtScanStart) == 0;
  }

  /**
   * {@link #publishRecomputedCount} that tells a refusal by the run of refusals it brought the bucket to, read in the
   * same step as the increment, so the log of a concurrent recompute cannot report this one's run (issue #8649).
   *
   * @return 0 when published, otherwise the refused recomputes in a row including this one
   */
  synchronized long publishRecomputedCountOrRefusalRun(final long count, final long stampAtScanStart) {
    if (unlockedApplyStamp != stampAtScanStart) {
      ++recountPublishesRefused;
      if (database.getEmbedded() instanceof LocalDatabase local)
        local.recountPublishesRefused.incrementAndGet();
      return ++consecutiveRecountPublishesRefused;
    }
    cachedRecordCount.set(count);
    // A known counter makes the applies skip the lock, so nothing else would clear the marks before the next -1
    resetApplyLockState();
    return 0;
  }

  /** Appends blanks to {@code buffer} until it holds {@code size} bytes: see {@link #MINIMUM_PADDED_RECORD_SIZE}. */
  private static void padRecord(final Binary buffer, final int size) {
    while (buffer.size() < size)
      buffer.append((byte) 0);
  }

  private RID createRecordInternal(final Record record, final boolean isPlaceHolder, final boolean discardRecordAfter) {
    final Binary buffer = database.getSerializer().serialize(database, record);
    final RID rid = createRecordInternal(buffer, isPlaceHolder);
    if (!discardRecordAfter)
      ((RecordInternal) record).setBuffer(buffer.getNotReusable());
    return rid;
  }

  /**
   * Writes an already serialized record into the first page that can host it, padding {@code buffer} in place as
   * described below. Split from {@link #createRecordInternal(Record, boolean, boolean)} so a record that already lives
   * on a page can be moved behind a placeholder pointer from its raw bytes, without a {@link Record} to serialize
   * (#10637, {@link #relocateANeighbourOffPage}).
   */
  private RID createRecordInternal(final Binary buffer, final boolean isPlaceHolder) {
    // a placeholder's content is the engine moving the bytes of an existing record, not a record created
    if (!isPlaceHolder)
      FailPoints.hit(FailPoints.BUCKET_CREATE_RECORD);
    // A CONTENT record stores its size NEGATED, so its body may not be short enough to write a marker: not < 5 (which
    // would write a -1..-4 the marker namespace owns) and not exactly 5 either (which would write the -5 BOUNDARY that
    // every reader excludes with a strict `<`). A record of its own has no such constraint - its size is positive -
    // but it is padded to MINIMUM_PADDED_RECORD_SIZE, so its slot can always become a placeholder pointer in place
    // (#10859). Fill the difference with blanks, which the deserializer stops before: it reads the property count, not
    // the slot length.
    padRecord(buffer, isPlaceHolder ? MINIMUM_RECORD_SIZE + 1 : MINIMUM_PADDED_RECORD_SIZE);

    final int bufferSize = buffer.size();

    try {
      int newRecordPositionInPage = -1;
      int availablePositionIndex = -1;
      boolean createNewPage = false;
      BasePage foundPage = null;

      final int txPageCounter = getTotalPages();

      final int spaceNeeded = Binary.getNumberSpace(isPlaceHolder ? (-1L * bufferSize) : bufferSize) + bufferSize;

      if (txPageCounter > 0) {
        int avoidPageNumber = -1;
        for (int attempt = 0; ; ++attempt) {
          final PageAnalysis pageAnalysis = findAvailableSpace(-1, spaceNeeded, txPageCounter, false, avoidPageNumber);
          foundPage = pageAnalysis.page;
          newRecordPositionInPage = pageAnalysis.newRecordPositionInPage;
          availablePositionIndex = pageAnalysis.availablePositionIndex;
          createNewPage = pageAnalysis.createNewPage;
          if (createNewPage)
            break;

          // A record bigger than any page is written as a chain whose head chunk takes the whole free tail of its page
          // (writeMultiPageRecord), so the tail is what the page has to promise: the size of the whole record is more than a
          // page can ever promise, and claiming it refused every page, dropped it from the free-space map and opened a new one.
          final int claimedSpace = spaceNeeded > foundPage.getMaxContentSize() - contentHeaderSize ?
                  Math.min(spaceNeeded, foundPage.getMaxContentSize() - newRecordPositionInPage) :
                  spaceNeeded;
          final int reservedSlot = claimInsertSlot(foundPage, pageAnalysis, availablePositionIndex,
                  newRecordPositionInPage, claimedSpace);
          if (reservedSlot >= 0) {
            availablePositionIndex = reservedSlot;
            break;
          }

          // ONCE THE IN-FLIGHT RESERVATIONS ARE COUNTED THE PAGE CANNOT HOST THE RECORD ANYMORE. #9694: going straight to
          // a new page here made a transaction open one page PER RECORD while the free-space map kept offering it the
          // same page, whose room the committed image shows but running transactions have already been promised (4
          // async workers on one bucket spread 9,742 small records over ~100 pages instead of 5). The page is dropped
          // from the map - the commits that fill it re-list whatever room is really left - and the allocator is asked
          // once more with that page excluded, which also reaches the caller's own tail page.
          final int rejectedPage = foundPage.getPageId().getPageNumber();
          if (!isNewPageOfAnotherTransaction(rejectedPage, database.getTransaction()))
            // Another transaction's page is skipped by the allocator already, and its creator's entry stays valid
            delistReservedPage(rejectedPage);
          if (attempt == MAX_INSERT_PAGE_ATTEMPTS - 1) {
            createNewPage = true;
            break;
          }
          avoidPageNumber = rejectedPage;
        }
      } else
        createNewPage = true;

      final MutablePage selectedPage;
      if (createNewPage) {
        selectedPage = addNewPage();
        newRecordPositionInPage = contentHeaderSize;
        availablePositionIndex = 0;
      } else
        selectedPage = database.getTransaction().getPageToModify(foundPage);

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
                .log(this, Level.FINE, "Creating record (%s records=%d threadId=%d)", selectedPage, availablePositionIndex,
                        Thread.currentThread().threadId());
      final RID rid = new RID(file.getFileId(),
              ((long) selectedPage.getPageId().getPageNumber()) * maxRecordsInPage + availablePositionIndex);

      final int spaceAvailableInCurrentPage = selectedPage.getMaxContentSize() - newRecordPositionInPage;
      final boolean singleSlotInsert = !createNewPage && !isPlaceHolder && spaceNeeded <= spaceAvailableInCurrentPage;

      // #5596: a plain insert into a free slot of a REUSED page is exactly what the disjoint-slot merge replays
      // (writeRecordAtSlot writes the same three things: the slot pointer, the record count and the record itself),
      // so declare those bytes covered by it. Everything else here - a multi-page record, a placeholder, a record on
      // a brand-new page - stays undeclared, which is what makes a forgotten poison call harmless.
      final int previousCoverage = selectedPage.beginCoveredWrite(singleSlotInsert ? MutablePage.COVERAGE_SLOT_MERGE : 0);
      // #9483: a record that fits is appended at the end of the page's content, which leaves no hole. The multi-page
      // branch writes through paths that do not make that promise, so only the plain append is declared.
      final boolean packedAppend = spaceNeeded <= spaceAvailableInCurrentPage;
      final boolean previousPackedWrite = packedAppend && selectedPage.beginPackedWrite();
      final short recordCountInPage;
      // The record table summary of the page (see getFreeSpaceInPage) stays true across a plain insert into a page it described,
      // or into a brand-new page: the table writes below drop it, the insert re-states it. The slot taken is the one the summary
      // pointed at, be it a hole or the end of the table, or one past it when other transactions insert into the page too: the
      // slots skipped for them are holes of this image, so the first free slot stays where it was. Dropping the summary there
      // made every insert of a transaction walk the whole table as soon as it shared the page (#15721).
      final int recordCountBefore = packedAppend ? selectedPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET) : 0;
      final int firstFreeSlotBefore = createNewPage ? 0 : selectedPage.getSlotScanFirstFreeSlot();
      final boolean keepsSlotScan = packedAppend && (createNewPage ? recordCountBefore == 0 && availablePositionIndex == 0
              : selectedPage.hasSlotScan(recordCountBefore) && availablePositionIndex >= firstFreeSlotBefore);
      try {
        // RESERVE A SPOT IMMEDIATELY TO AVOID USAGE FOR MULTI PAGE RECORD
        selectedPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + availablePositionIndex * INT_SERIALIZED_SIZE,
                newRecordPositionInPage);

        short currentRecordCountInPage = selectedPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
        if (availablePositionIndex + 1 > currentRecordCountInPage) {
          // UPDATE RECORD NUMBER
          currentRecordCountInPage = (short) (availablePositionIndex + 1);
          selectedPage.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, currentRecordCountInPage);
        }
        recordCountInPage = currentRecordCountInPage;

        if (spaceNeeded > spaceAvailableInCurrentPage) {
          // MULTI-PAGE RECORD: a brand-new chunk chain also writes this page's record table and record count, which no
          // tracked slot image accounts for. Two things keep it out of the merge, and both are outside this call:
          // singleSlotInsert is false here, so the declaration opened above is 0 and every byte written stays
          // uncovered; and on a REUSED page the `if (!singleSlotInsert) poisonSlotRebasePage` at the end of this
          // method excludes it outright. A brand-new page needs neither - it is never rebase-tracked.
          //
          // The record is being created at the page's content end, so it owns nothing yet: the head chunk takes the
          // whole free tail and seals the page (#6154).
          //
          // #6196: this is the ONE place a placeholder's CONTENT record becomes a chunk chain (an update of one that
          // no longer fits refuses to spill and has the caller recreate it here), so it is the one place the head
          // chunk has to be told it is content rather than a record. Everything the negated size marker would have
          // said about the slot is said by the marker this stamps, and by nothing else.
          writeMultiPageRecord(rid, buffer, selectedPage, newRecordPositionInPage, spaceAvailableInCurrentPage, 0, 0,
                  isPlaceHolder);

        } else {
          final int byteWritten = selectedPage.writeNumber(newRecordPositionInPage,
                  isPlaceHolder ? (-1L * bufferSize) : bufferSize);
          selectedPage.writeByteArray(newRecordPositionInPage + byteWritten, buffer.getContent(), buffer.getContentBeginOffset(),
                  bufferSize);
          updatePageStatistics(selectedPage, spaceAvailableInCurrentPage, -spaceNeeded);
          if (keepsSlotScan) {
            // the record sits at the end of the content, so it is the highest one; the slots below the first free one are taken,
            // its own included when it took that one
            final int recordCountAfter = Math.max(recordCountBefore, availablePositionIndex + 1);
            selectedPage.rememberSlotScan(recordCountAfter, newRecordPositionInPage,
                    availablePositionIndex == firstFreeSlotBefore ? availablePositionIndex + 1 : firstFreeSlotBefore,
                    PAGE_RECORD_TABLE_OFFSET + recordCountAfter * INT_SERIALIZED_SIZE);
          }
        }
      } finally {
        if (packedAppend)
          selectedPage.endPackedWrite(previousPackedWrite);
        selectedPage.endCoveredWrite(previousCoverage);
      }

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
                .log(this, Level.FINE, "Created record %s (%s records=%d threadId=%d)", rid, selectedPage, recordCountInPage,
                        Thread.currentThread().threadId());

      // DISJOINT-SLOT MERGE (#5381): a brand-new record inserted into a FREE slot of an EXISTING (reused) page
      // commutes with concurrent writes to other slots of that page. Track it so a commit-time page-version
      // conflict can be resolved by replaying this insert on the newer committed page (see TransactionContext).
      // A record on a brand-new page (createNewPage) has no existing-page conflict to rebase; a multi-page or
      // placeholder record is not a plain single-slot insert, so it poisons the page instead.
      // #5279: an edge-list segment is tracked here too, unlike on the UPDATE path. Allocating a brand-new chunk
      // is an ordinary free-slot insert whose whole content this transaction wrote, so it is replayable; and it
      // is the dominant write of "create a vertex and its first edges", which otherwise made every concurrent
      // case-creation collide on the edge-segment bucket even though the chunks are unrelated.
      final TransactionContext slotTx = database.getTransactionIfExists();
      if (slotTx != null && slotTx.isSlotMergeEnabled() && !createNewPage) {
        final int slotPageNumber = selectedPage.getPageId().getPageNumber();
        if (!singleSlotInsert)
          slotTx.poisonSlotRebasePage(fileId, slotPageNumber);
        // Skip the record-image copy on a page that is already poisoned (it would be discarded anyway).
        else if (!slotTx.isSlotRebasePagePoisoned(fileId, slotPageNumber))
          // #10661: no copy of the record: the replay reads it back from this page, which already holds it
          slotTx.trackRebasableInsert(fileId, slotPageNumber, availablePositionIndex);
      }

      return rid;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot add a new record to the bucket '" + componentName + "'", e);
    }
  }

  /**
   * Emergency repair primitive: force-writes {@code record} into the EXPLICIT slot identified by {@code position},
   * bypassing the normal space allocator entirely. Used to recreate a record at the exact RID it held before an
   * out-of-band deletion (a raw delete that skipped graph cascade, or physical corruption), so existing references
   * to that RID - edge endpoints, adjacency-list entries - become valid again without rewriting every one of them.
   * <p>
   * Refuses if the slot is occupied by a live record (this can never silently overwrite data), or if its page does
   * not already exist (a RID that never held a record on this bucket has nothing to restore). A record too large
   * to fit in a single page is written as a multi-page chunk chain, same as a normal insert would - only the
   * FIRST chunk is pinned to the exact target slot (see {@link #writeMultiPageRecord}); continuation chunks need
   * no fixed position and are placed by the normal allocator, possibly on other pages. This includes position 0 of
   * the bucket: {@code getAvailableSpaceInPage}'s "never CHOOSE position 0 for a multi-page record" preference
   * (a legacy sentinel-collision guard - {@code nextChunkPointer == 0} also means "no next chunk") only applies
   * when the allocator is free to pick a different slot for a CONTINUATION chunk; it is never consulted for the
   * head/first chunk, whose position is fixed by the caller here exactly as it already is by an UPDATE that grows
   * an existing record into a chunk chain in place (same {@link #writeMultiPageRecord} call, no special-casing).
   * <p>
   * Unlike a normal allocator-driven insert, the content-insertion offset is computed directly against the target
   * page's CURRENT record count rather than via the allocator's free-page search - that search exists to let an
   * insert move to a DIFFERENT page when this one lacks room or its slot table is at capacity, which is not an
   * option here: the caller already committed to an exact slot on this exact page.
   * <p>
   * Always poisons the page for the commit-time disjoint-slot merge (unlike a normal allocator-driven insert):
   * this write's target slot was not discovered via the normal free-space search the merge's replay assumes, so any
   * real commit-time conflict on this page falls back to a full-transaction retry instead of attempting a replay.
   *
   * @throws DatabaseOperationException if the slot is occupied or its page does not exist.
   */
  public RID restoreRecordAtPosition(final long position, final Record record) {
    final int positionInPage = (int) (position % maxRecordsInPage);

    try {
      // Carries the CREATE_RECORD permission check, so there is no separate one here (PR #6130 review). Serializing
      // the record only afterwards means an unauthorized caller, a missing page and an occupied slot are all
      // rejected before anything is built.
      final MutablePage selectedPage = checkRestoreTargetIsFree(position);

      final Binary buffer = database.getSerializer().serialize(database, record);
      padRecord(buffer, MINIMUM_PADDED_RECORD_SIZE);
      final int bufferSize = buffer.size();
      final int spaceNeeded = Binary.getNumberSpace(bufferSize) + bufferSize;

      final short currentRecordCountInPage = selectedPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      final int newRecordPositionInPage = findContentInsertionOffset(selectedPage, currentRecordCountInPage);
      final int spaceAvailableInCurrentPage = selectedPage.getMaxContentSize() - newRecordPositionInPage;

      final RID rid = new RID(file.getFileId(), position);

      LogManager.instance()
              .log(this, Level.WARNING, "Restoring record %s at its original position (records=%d threadId=%d)", rid,
                      positionInPage, Thread.currentThread().threadId());

      // Out-of-band write: always poison, never attempt a disjoint-slot-merge replay of this insert (see javadoc).
      final int previousCoverage = selectedPage.beginCoveredWrite(0);
      try {
        selectedPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, newRecordPositionInPage);

        if (positionInPage + 1 > currentRecordCountInPage)
          selectedPage.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) (positionInPage + 1));

        if (spaceNeeded > spaceAvailableInCurrentPage) {
          // MULTI-PAGE RECORD: only the first chunk is pinned to this slot; writeMultiPageRecord places the rest.
          // Like a normal create, the restored record starts at the page's content end and owns nothing yet (#6154).
          // A record restored at an explicit RID is a record of its own, never a placeholder's content: the content of
          // a placeholder has no RID anyone outside the bucket knows to ask for.
          writeMultiPageRecord(rid, buffer, selectedPage, newRecordPositionInPage, spaceAvailableInCurrentPage, 0, 0,
                  false);
        } else {
          final int byteWritten = selectedPage.writeNumber(newRecordPositionInPage, bufferSize);
          selectedPage.writeByteArray(newRecordPositionInPage + byteWritten, buffer.getContent(), buffer.getContentBeginOffset(), bufferSize);
          updatePageStatistics(selectedPage, spaceAvailableInCurrentPage, -spaceNeeded);
        }
      } finally {
        selectedPage.endCoveredWrite(previousCoverage);
      }

      final TransactionContext slotTx = database.getTransactionIfExists();
      if (slotTx != null && slotTx.isSlotMergeEnabled())
        slotTx.poisonSlotRebasePage(fileId, selectedPage.getPageId().getPageNumber());

      ((RecordInternal) record).setBuffer(buffer.getNotReusable());
      ((RecordInternal) record).setIdentity(rid);

      return rid;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot restore record at position " + position + " in bucket '" + componentName + "'", e);
    }
  }

  /**
   * The two preconditions {@link #restoreRecordAtPosition} enforces before it writes anything: {@code position}'s
   * page must exist, and its slot must not already hold a live record. So a restore can never silently overwrite
   * data.
   * <p>
   * Public because {@code LocalDatabase.restoreRecord} calls it FIRST, ahead of the record's own validation and the
   * beforeCreate listeners (#6127 review): aiming at a RID that is still live is the likeliest mistake to make with
   * this statement, and it used to be the only error a restore could return - reporting a mandatory-property
   * violation instead would send the caller off to fix the wrong thing. That early call is a diagnostic ordering
   * only: it does not license the write, because {@code restoreRecordAtPosition} repeats this check on the page it
   * is about to write, inside the same transaction, and that later call is the one the write depends on.
   *
   * @return the page holding the target slot, already fetched for modification.
   *
   * @throws DatabaseOperationException if the page does not exist or the slot is occupied by a live record.
   */
  public MutablePage checkRestoreTargetIsFree(final long position) {
    // Gated on the same permission the write is: this runs BEFORE the record's own validation, so without it a
    // caller with no CREATE_RECORD on the bucket could use the two error messages to probe which slots are live.
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.CREATE_RECORD);

    // #14518: before the position is split. A negative one names page 0 and a slot in the page header, which the restore
    // would write as if it were the slot table
    if (namesNoSlot(position))
      throw new DatabaseOperationException(
          "Cannot restore record at position " + position + " in bucket '" + componentName + "': it is not a valid record position");

    final int pageId = (int) (position / maxRecordsInPage);
    final int positionInPage = (int) (position % maxRecordsInPage);

    try {
      if (pageId >= getTotalPages())
        throw new DatabaseOperationException(
            "Cannot restore record at position " + position + " in bucket '" + componentName + "': its page (" + pageId
                + ") does not exist");

      final MutablePage selectedPage = database.getTransaction()
              .getPageToModify(new PageId(database, file.getFileId(), pageId), pageSize, false);

      final short currentRecordCountInPage = selectedPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      if (positionInPage < currentRecordCountInPage) {
        final int existingPos = getRecordPositionInPage(selectedPage, positionInPage);
        if (existingPos != 0)
          throw new DatabaseOperationException(
              "Cannot restore record at position " + position + " in bucket '" + componentName
                  + "': the slot is occupied by a live record");
      }

      return selectedPage;

    } catch (final IOException e) {
      throw new DatabaseOperationException(
          "Cannot restore record at position " + position + " in bucket '" + componentName + "'", e);
    }
  }

  /**
   * Computes the content-byte offset where a new record's bytes should start within {@code page}, given the
   * page's CURRENT record count - i.e. right after the last live record/placeholder/chunk head on the page, which is
   * also where the page's free tail starts.
   * Mirrors the core of {@link #getFreeSpaceInPage}, minus the free-slot search (the caller already has an exact
   * target slot, or only wants the tail measured) and minus its {@code totalRecordsInPage >= maxRecordsInPage}
   * short-circuit: that short-circuit exists only to make the ALLOCATOR give up on this page and try a different one,
   * which is not an option for {@link #restoreRecordAtPosition} - the target page is fixed - and would leave a
   * MEASUREMENT of the free tail with no answer at all (#8401).
   */
  private int findContentInsertionOffset(final BasePage page, final int totalRecordsInPage) throws IOException {
    return contentEndOffset(page, getLastRecordPositionInPage(page, totalRecordsInPage));
  }

  /**
   * Content-byte offset right past the record whose bytes end last in the page, i.e. where the next record's bytes
   * can start. {@code lastRecordPositionInPage} is what {@link #getLastRecordPositionInPage} returned, so -1 means
   * the page holds no live slot at all and the content starts right after the header.
   * <p>
   * #6096: this used to be duplicated between the allocator ({@link #getFreeSpaceInPage}) and
   * {@link #findContentInsertionOffset}, and the two copies had already drifted - the restore-side copy took the
   * max over the record table without skipping the 0 entries a delete leaves behind, so on a page whose every slot
   * was a hole it read the entry as a record starting at content offset 0 (the record-count header) and placed the
   * restored record inside the page header, corrupting the slot table it had just written. Both callers now share
   * the one implementation.
   */
  private int contentEndOffset(final BasePage page, final int lastRecordPositionInPage) throws IOException {
    if (lastRecordPositionInPage == -1)
      // EMPTY PAGE (OR EVERY SLOT IS A HOLE): START RIGHT AFTER THE HEADER
      return contentHeaderSize;

    if (lastRecordPositionInPage < contentHeaderSize)
      // A LIVE SLOT POINTING INSIDE THE PAGE HEADER: THERE IS NO RECORD THERE, THE RECORD TABLE IS CORRUPTED. FAIL
      // LOUDLY INSTEAD OF DERIVING AN INSERTION OFFSET FROM HEADER BYTES AND OVERWRITING THE SLOT TABLE (#6096).
      // Unreachable through today's two callers - both derive the argument from getLastRecordPositionInPage(),
      // whose getRecordPositionInPage() already rejects a non-zero entry below contentHeaderSize with an
      // IOException. It is kept because this method is what a third caller would reuse, and a caller deriving the
      // offset its own way is precisely how #6096 happened: guarding here makes contentEndOffset() safe to reuse
      // on its own terms rather than only in the company of the current two. Mirrors getPageOccupiedInBytes().
      throw new DatabaseOperationException(
          "Invalid record position " + lastRecordPositionInPage + " in page " + page.getPageId() + " of bucket '" + componentName
              + "'");

    // ALLOCATION-FREE: ONCE PER RECORD CREATED (#10656)
    final long lastRecordSize = page.readNumber(lastRecordPositionInPage);
    final int lastRecordHeaderSize = page.readNumberSize(lastRecordPositionInPage);
    if (lastRecordSize == 0)
      // DELETED (V<24.1.1)
      return lastRecordPositionInPage + lastRecordHeaderSize;
    else if (lastRecordSize > 0)
      // RECORD PRESENT, CONSIDER THE RECORD SIZE + VARINT SIZE
      return lastRecordPositionInPage + (int) lastRecordSize + lastRecordHeaderSize;
    else if (lastRecordSize == RECORD_PLACEHOLDER_POINTER)
      // PLACEHOLDER, CONSIDER NEXT 9 BYTES
      return lastRecordPositionInPage + LONG_SERIALIZED_SIZE + lastRecordHeaderSize;
    else if (isChunkHead(lastRecordSize) || lastRecordSize == NEXT_CHUNK) {
      // CHUNK (of a record, or of a placeholder's content - the footprint is the same either way)
      final int chunkSize = page.readInt(lastRecordPositionInPage + lastRecordHeaderSize);
      return lastRecordPositionInPage + chunkFootprint(lastRecordHeaderSize, chunkSize);
    } else
      // PLACEHOLDER CONTENT, CONSIDER THE RECORD SIZE (CONVERTED FROM NEGATIVE NUMBER) + VARINT SIZE
      return lastRecordPositionInPage + (int) (-1 * lastRecordSize) + lastRecordHeaderSize;
  }

  /**
   * Reserves, for the current transaction, the slot the record being created will occupy on the REUSED page the
   * allocator picked (issue #5279), and registers the reservation so it is given back when the transaction ends.
   *
   * @return the slot to use, or -1 when the page cannot host the record once the in-flight reservations of the
   * other transactions are accounted for - the caller must then allocate a new page.
   */
  private int claimInsertSlot(final BasePage foundPage, final PageAnalysis pageAnalysis, final int candidateSlot,
                              final int candidateOffset, final int spaceNeeded) {
    final int reusedPageNumber = foundPage.getPageId().getPageNumber();
    final TransactionContext tx = database.getTransaction();
    if (isNewPageOfAnotherTransaction(reusedPageNumber, tx))
      // #9694: the allocator keeps off these pages already; this covers any path that still reaches one
      return -1;
    // Measured again when another transaction committed into the page after it was measured (#15832): each new round is owed to a
    // commit that went through, so the loop cannot spin on its own
    int reservedSlot;
    do {
      reservedSlot = measureAndReserveInsertSlot(tx, foundPage, pageAnalysis, candidateSlot, candidateOffset, spaceNeeded);
    } while (reservedSlot == INSERT_PAGE_MOVED);

    if (reservedSlot >= 0) {
      tx.trackInsertSlotReservation(this, reusedPageNumber, reservedSlot);
      // #11788: a transaction took the page for its continuation chunks between the check above and the reservation. It
      // looked for reservations after registering, so one of the two sees the other: this one steps back, and the
      // reservation it tracked is given back when the transaction ends.
      if (isNewPageOfAnotherTransaction(reusedPageNumber, tx))
        return -1;
    }
    return reservedSlot;
  }

  /**
   * One round of {@link #claimInsertSlot}: measures what the committed page holds that this transaction's image does not, and
   * reserves a slot by that measure.
   *
   * @return the slot, -1 when the page cannot host the record, or {@link #INSERT_PAGE_MOVED} when the measure was outdated by the time
   * the slot was to be reserved
   */
  private int measureAndReserveInsertSlot(final TransactionContext tx, final BasePage foundPage, final PageAnalysis pageAnalysis,
                                          final int candidateSlot, final int candidateOffset, final int spaceNeeded) {
    final int reusedPageNumber = foundPage.getPageId().getPageNumber();
    // A slot BELOW the record count is a hole left by a delete. The page image the allocator walked may be this
    // transaction's own - dirty, and therefore older than the committed page - so on a page somebody ELSE is
    // inserting into, the hole is confirmed against the committed page with a single O(1) record-table read. On an
    // uncontended page the caller's image is the truth and the extra lookup would just cost a page read per insert.
    boolean holeCandidate = candidateSlot < pageAnalysis.totalRecordsInPage;
    int appendBase = pageAnalysis.totalRecordsInPage;
    int offset = candidateOffset;
    // #11498: the reservations only tell apart the transactions inserting into the page RIGHT NOW. One that is alone there
    // measures the page with its own image of it, and that image is older than the committed page when the transaction
    // pinned it before a concurrent commit into it: the slot it offers can be one that commit used, and the room it sees
    // can be gone. The insert then failed its replay at commit, as a conflict on a record nobody else wrote. The committed
    // page is asked only when the image is older, so the common case pays a version read and nothing else.
    final long committedVersion = committedVersionOf(foundPage.getPageId());
    final CommittedLayout committedLayout = committedLayoutIfNewer(foundPage, committedVersion);
    if (committedLayout != null) {
      if (holeCandidate && !isSlotFreeInCommittedPage(reusedPageNumber, candidateSlot))
        holeCandidate = false;
      appendBase = Math.max(appendBase, committedLayout.recordCount());
      offset = Math.max(offset, committedLayout.contentEnd());
    }
    final PageInsertReservation probe = insertReservations.get(reusedPageNumber);
    final boolean holeVerified = holeCandidate && (committedLayout != null || probe != null && probe.soleOwner != tx//
            && isSlotFreeInCommittedPage(reusedPageNumber, candidateSlot));

    final Runnable claimHook = insertClaimHookForTesting;
    if (claimHook != null)
      claimHook.run();

    return reserveInsertSlot(tx, foundPage.getPageId(), committedLayout != null ? committedLayout.version() : committedVersion,
            holeCandidate ? candidateSlot : -1, holeVerified, appendBase, offset, spaceNeeded, foundPage.getMaxContentSize());
  }

  /**
   * Claims, for the calling transaction, the slot a brand-new record will occupy on an EXISTING page of this bucket
   * (issue #5279). Concurrent transactions inserting into the same page used to be handed the very same free slot -
   * and therefore the very same optimistic RID - because each of them picked it from its own snapshot of the page,
   * with nothing to make the choices disjoint. Every commit but the first then failed with a page-level
   * {@link ConcurrentModificationException} that no application-level retry could avoid, although two inserts of
   * DIFFERENT records always commute.
   * <p>
   * All the claims on one page are serialised on its reservation entry. The claim hands out:
   * <ul>
   * <li>a slot: {@code holeSlot} when the caller offers a hole (a slot freed by a delete) nobody else reserved -
   * on a shared page only if the caller could also verify it is still a hole on the COMMITTED page, since the
   * caller's own image of a page it already modified can be older than that; otherwise the first slot at or after
   * BOTH the caller's append position and the page high-water mark;</li>
   * <li>internally, a content offset - never returned, only used to decide whether the record still FITS once the
   * space promised to the other in-flight transactions is accounted for. The record itself is written at the
   * caller's own offset (its page image is private until commit) and, on a commit-time page conflict, the
   * disjoint-slot merge recomputes the offset on the newer committed page.</li>
   * </ul>
   * Both are derived with a {@code max()} against the caller's own snapshot, so a transaction inserting several
   * records into the same page is never charged twice for the records it already wrote there - and while the page
   * is uncontended the snapshot is used alone, since then it is the whole truth about the page.
   *
   * @param measuredVersion the committed version of the page the other arguments account for
   *
   * @return the reserved slot, -1 when the page can no longer host the record and the caller must allocate a new
   * page, or {@link #INSERT_PAGE_MOVED} when the page has to be measured again.
   */
  private int reserveInsertSlot(final Object owner, final PageId pageId, final long measuredVersion, final int holeSlot,
                                final boolean holeVerified, final int appendBase, final int candidateOffset,
                                final int spaceNeeded, final int maxContentSize) {
    final int pageNumber = pageId.getPageNumber();
    for (;;) {
      PageInsertReservation res = insertReservations.get(pageNumber);
      if (res == null)
        res = insertReservations.computeIfAbsent(pageNumber, NEW_INSERT_RESERVATION);

      synchronized (res) {
        // The entry was dropped (its last reservation was released) between the lookup and the lock: it is no
        // longer the page's entry, so claiming on it would not be visible to anybody. Take a fresh one.
        if (res.removed)
          continue;

        // #15832: a transaction that committed into the page after it was measured and gave its reservations back is in
        // neither: it is not in the measure, and nothing here remembers its slots. Its pages were published before the
        // release, so the version read here, under the monitor every release takes, shows it. An owner that has been alone on
        // the page since its last claim has nobody to miss, which keeps the inserts of a transaction at one version read.
        if ((res.outstanding == 0 || res.soleOwner != owner) && committedVersionOf(pageId) != measuredVersion) {
          dropReservationIfUnused(pageNumber, res);
          return INSERT_PAGE_MOVED;
        }

        if (res.outstanding == 0)
          res.soleOwner = owner;
        else if (res.soleOwner != owner)
          res.soleOwner = null;

        final boolean uncontended = res.soleOwner != null;

        final int slot;
        if (uncontended)
          slot = holeSlot >= 0 ? holeSlot : appendBase;
        else if (holeSlot >= 0 && holeVerified && !res.reservedSlots.get(holeSlot))
          slot = holeSlot;
        else {
          int candidate = Math.max(appendBase, res.nextFreeSlot);
          while (candidate < maxRecordsInPage && res.reservedSlots.get(candidate))
            ++candidate;
          slot = candidate;
        }

        final int offset = uncontended ? candidateOffset : Math.max(candidateOffset, res.nextFreeOffset);
        // Physical fit only, exactly like the page selection this claim refines: SPARE_SPACE_FOR_GROWTH is a
        // preference there, not a requirement (findAvailableSpace deliberately retries with half the size to
        // squeeze a record into the tail of an almost full page), so turning it into a hard limit here would
        // send every record landing in that tail to a brand-new page.
        // A held slot (#12336) is never handed out: reached here only by an append past the table, which the caller's walk
        // could not see because the reservations of other transactions moved it there
        if (slot >= maxRecordsInPage || offset + spaceNeeded > maxContentSize
                || isPositionHeld(((long) pageNumber) * maxRecordsInPage + slot)) {
          dropReservationIfUnused(pageNumber, res);
          return -1;
        }

        res.reservedSlots.set(slot);
        if (slot >= res.nextFreeSlot)
          res.nextFreeSlot = slot + 1;
        if (uncontended || offset + spaceNeeded > res.nextFreeOffset)
          res.nextFreeOffset = offset + spaceNeeded;
        ++res.outstanding;
        return slot;
      }
    }
  }

  /** Takes an entry a claim left without any reservation out of the map. The caller holds its monitor. */
  private void dropReservationIfUnused(final int pageNumber, final PageInsertReservation res) {
    if (res.outstanding == 0) {
      res.removed = true;
      insertReservations.remove(pageNumber, res);
    }
  }

  /**
   * Asks the page for {@code additionalSpace} more bytes on behalf of a record the calling transaction INSERTED there and
   * is now growing in place (issue #11788), and promises them when the page has them.
   * <p>
   * The insert claimed its footprint through {@link #reserveInsertSlot}, which is what lets the transactions inserting
   * into one page all fit it at commit. A growth of that record is more of the same page, taken after the claim: the
   * transaction's own image has the room, because it holds none of the other transactions' records, and the commit-time
   * replay then finds a page that cannot host the grown record. So the growth is charged to the same space high-water
   * mark the claims use, measured like a claim: from this transaction's own content end while it is alone on the page,
   * from the mark once somebody else joined, and in both cases no lower than the committed page when that is newer than
   * the image this transaction holds (#11498).
   *
   * @param ownContentEnd the content end of the page as this transaction wrote it, before the growth
   *
   * @return true when the bytes are promised (or the page keeps no reservation to charge them to, and the caller's image
   * is the whole truth); false when the page cannot promise them and the record has to spill
   */
  private boolean reserveGrowthOfInsert(final Object owner, final BasePage page, final int ownContentEnd,
                                        final int additionalSpace) {
    final PageInsertReservation res = insertReservations.get(page.getPageId().getPageNumber());
    if (res == null)
      return true;

    // Unlike a claim, not checked again under the monitor (#15832): the reservation this transaction holds keeps the entry alive, so
    // whoever inserted since is in the high-water mark, released or not
    final CommittedLayout committedLayout = committedLayoutIfNewer(page, committedVersionOf(page.getPageId()));
    int contentEnd = committedLayout != null ? Math.max(ownContentEnd, committedLayout.contentEnd()) : ownContentEnd;
    synchronized (res) {
      if (res.removed)
        return true;
      final boolean uncontended = res.soleOwner == owner;
      // Alone on the page with an image as new as the committed one, the image is the whole truth and the mark is not
      // read: it only grows, so a transaction rewriting its own records would find the page full. With an OLDER image the
      // inserts of this transaction were claimed past the committed content the image does not hold, and the mark is
      // where they end.
      if (!uncontended || committedLayout != null)
        contentEnd = Math.max(contentEnd, res.nextFreeOffset);
      if (contentEnd + additionalSpace > page.getMaxContentSize())
        return false;
      if (uncontended || contentEnd + additionalSpace > res.nextFreeOffset)
        res.nextFreeOffset = contentEnd + additionalSpace;
      return true;
    }
  }

  /** The version of the committed page, or -1 when it cannot be read. */
  private long committedVersionOf(final PageId pageId) {
    try {
      return database.getPageManager().getMostRecentVersionOfPage(pageId, pageSize);
    } catch (final Exception e) {
      return -1L;
    }
  }

  /**
   * The record count and the content insertion offset of the committed version of {@code page}, when it is newer than
   * {@code page} (issue #11498), or {@code null} when it is not, or cannot be read.
   * <p>
   * Measuring it walks the whole record table, and the image of a transaction stays older until it ends, so the layout is
   * remembered with the reservations of the page and measured again only once the committed version moved (#15721).
   */
  private CommittedLayout committedLayoutIfNewer(final BasePage page, final long committedVersion) {
    if (committedVersion == -1L || committedVersion == page.getVersion())
      return null;

    try {
      final PageId pageId = page.getPageId();
      final PageInsertReservation res = insertReservations.get(pageId.getPageNumber());
      final CommittedLayout known = res != null ? res.committedLayout : null;
      if (known != null && known.version() == committedVersion)
        return known;

      final BasePage committed = database.getPageManager().getImmutablePage(pageId, pageSize, false, false);
      if (committed == null)
        return null;
      final int recordCount = committed.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      insertSlotsRead.addAndGet(recordCount);
      final CommittedLayout measured = new CommittedLayout(committed.getVersion(), recordCount,
              findContentInsertionOffset(committed, recordCount));
      if (res != null)
        res.committedLayout = measured;
      return measured;
    } catch (final Exception e) {
      // not being able to read the committed page leaves the claim as it was before #11498
      return null;
    }
  }

  /**
   * Tells whether {@code slot} is still a hole on the CURRENT COMMITTED version of the page, bypassing the calling
   * transaction's own (possibly older) image of it. One record-table read, no scan: it is what makes hole reuse safe
   * for a transaction that already modified the page and would otherwise keep offering a slot a concurrent
   * transaction has committed into meanwhile (#5279). A page with no committed version yet (created by this
   * transaction) has no hole to confirm.
   */
  private boolean isSlotFreeInCommittedPage(final int pageNumber, final int slot) {
    try {
      final BasePage committed = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, false);
      if (committed == null)
        return false;
      return slot < committed.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET) && getRecordPositionInPage(committed, slot) == 0;
    } catch (final Exception e) {
      // Not being able to confirm the hole (page not on disk yet, unreadable, ...) is not an error: fall back to
      // appending, which is always safe.
      return false;
    }
  }

  /**
   * Tells whether a record is present at {@code rid} in the CURRENT COMMITTED state of its page, ignoring the
   * calling transaction's own (possibly older) image of that page. Only the record table is consulted - no content
   * is loaded - so it answers "is this slot taken right now?" at the cost of one page lookup.
   * <p>
   * Used by the unique-index check to tell a genuinely dangling entry (its record was deleted or its bucket is
   * gone) from one this transaction simply cannot see yet because a concurrent transaction inserted the record into
   * a page THIS transaction has also modified (#5279).
   */
  public boolean existsRecordInCommittedPage(final RID rid) {
    // A ZERO SIZE MARKS A RECORD DELETED BEFORE v24.1.1; ANY OTHER VALUE (INCLUDING PLACEHOLDERS AND CHUNKS) IS A RECORD
    return committedSizeMarker(rid) != 0L;
  }

  /**
   * The size marker of the slot of {@code rid} in the CURRENT COMMITTED state of its page, ignoring the calling transaction's own
   * image of that page, or {@code 0} when no record is committed there (a free slot, a page that is not there or not readable).
   * See {@link #readRecordSizeMarker} for the values.
   */
  private long committedSizeMarker(final RID rid) {
    final long position = rid.getPosition();
    if (namesNoSlot(position))
      return 0L;

    final int pageNumber = (int) (position / maxRecordsInPage);
    final int positionInPage = (int) (position % maxRecordsInPage);
    try {
      final BasePage committed = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, false);
      if (committed == null || positionInPage >= committed.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return 0L;

      final int recordPositionInPage = getRecordPositionInPage(committed, positionInPage);
      if (recordPositionInPage == 0)
        // FREE SLOT (NEVER USED OR DELETED)
        return 0L;

      return committed.readNumber(recordPositionInPage);

    } catch (final Exception e) {
      // The page is not there (or not readable): the record is certainly not committed at that position.
      return 0L;
    }
  }

  /**
   * Tells whether the calling transaction holds an image of the page of {@code rid} that cannot contain the record, while the
   * committed page has it (#12644). The image is older than a commit that created the record there: the transaction pinned or
   * wrote the page first, so every read of the page goes through that image, which stops at the record count the page had then,
   * and no wait makes the record visible to it. It is not a publication in flight, which a retry outlasts.
   * <p>
   * The slot is beyond the record count of the image, or a hole below it: the transaction's own insert past the committed
   * count leaves the slots it skipped as holes of its image, which is where a concurrent commit put its record. A hole the
   * transaction made itself, by deleting the record, is not hidden: the committed page still holds it, and for the transaction
   * it is gone.
   * <p>
   * Cheap on the common path: a transaction that holds no page of the record answers without reading any page.
   */
  public boolean isRecordHiddenByOwnPageImage(final RID rid) {
    final long position = rid.getPosition();
    if (namesNoSlot(position))
      return false;

    final TransactionContext tx = database.getTransactionIfExists();
    if (tx == null)
      return false;

    final int pageNumber = (int) (position / maxRecordsInPage);
    if (pageNumber >= pageCount.get())
      // A page no commit has published yet: the transaction's image of it is the only one there is
      return false;

    final BasePage held = tx.getPinnedPage(new PageId(database, file.getFileId(), pageNumber));
    if (held == null)
      return false;

    final int slot = (int) (position % maxRecordsInPage);
    if (slot < held.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      try {
        if (getRecordPositionInPage(held, slot) != 0 || tx.isDeletedInTransaction(rid))
          return false;
      } catch (final IOException e) {
        // not being able to read the image does not make the record hidden
        return false;
      }

    // A record of its own, the shapes isRecordPresent accepts and getRecordFromCommittedPage serves: the continuation chunk of a
    // multi-page record or the content behind a placeholder pointer, which a concurrent commit can put there as well, is not one
    final long committedMarker = committedSizeMarker(rid);
    return committedMarker > 0 || committedMarker == RECORD_PLACEHOLDER_POINTER || committedMarker == FIRST_CHUNK;
  }

  /**
   * The content of the record at {@code rid} in the CURRENT COMMITTED state of its page, ignoring the calling
   * transaction's own image of that page and its record caches, or null when no record is committed there. The
   * companion of {@link #existsRecordInCommittedPage} for a caller that needs the bytes too.
   * <p>
   * Every shape is answered from the committed pages (#10304): a record stored in place from its own page, a placeholder
   * pointer from its page and the content record's, read with no commit published in between, and a multi-page record
   * assembled from its chain and validated against one commit as {@link #assembleFromNewestCommitted} does. A
   * multi-page record that cannot be assembled whole raises a retryable {@link ConcurrentModificationException} rather
   * than answering "no record".
   * <p>
   * Used by the edge removal (#10263) to tell an entry that is genuinely missing from a vertex's edge list from one
   * this transaction cannot see because the list it read is older than the edge being deleted.
   */
  public Binary getRecordFromCommittedPage(final RID rid) {
    final long position = rid.getPosition();
    if (namesNoSlot(position))
      return null;

    final int pageNumber = (int) (position / maxRecordsInPage);
    if (pageNumber >= pageCount.get())
      // A page no commit has published yet: reading it would load it from the file ahead of its commit
      return null;
    final int positionInPage = (int) (position % maxRecordsInPage);
    final long recordSize;
    final int recordHeaderSize;
    final int recordPositionInPage;
    final BasePage committed;
    try {
      committed = database.getPageManager()
              .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, false);
      if (committed == null || positionInPage >= committed.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return null;

      recordPositionInPage = getRecordPositionInPage(committed, positionInPage);
      if (recordPositionInPage == 0)
        // FREE SLOT (NEVER USED OR DELETED)
        return null;

      recordSize = committed.readNumber(recordPositionInPage);
      recordHeaderSize = committed.readNumberSize(recordPositionInPage);
    } catch (final IOException e) {
      // NOT "NO RECORD": THE CALLER WOULD TAKE AN UNREADABLE PAGE FOR AN ABSENT ENTRY AND COMMIT THE DELETE IT GUARDS
      throw new DatabaseOperationException("Error on reading the committed page of record " + rid, e);
    }

    if (recordSize == 0 || recordSize == NEXT_CHUNK || isPlaceholderContent(recordSize))
      // DELETED, OR NOT A RECORD OF ITS OWN
      return null;

    try {
      if (recordSize == RECORD_PLACEHOLDER_POINTER)
        return committedPlaceholderContent(rid);

      if (recordSize == FIRST_CHUNK)
        // #10304: ASSEMBLED FROM THE COMMITTED PAGES ONLY, VALIDATED AGAINST ONE COMMIT, NOT THROUGH THE TRANSACTION
        return committedMultiPageRecord(rid, new PageId(database, file.getFileId(), pageNumber), positionInPage, FIRST_CHUNK);
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on reading the committed pages of record " + rid, e);
    }

    return committed.getImmutableView(recordPositionInPage + recordHeaderSize, (int) recordSize);
  }

  /**
   * The committed content behind the placeholder POINTER at {@code rid} (#10304). The pointer and the content record
   * live on two pages, which a commit publishes one at a time, so the two are read with no publication in between: once no
   * publication is open (waiting up to {@link #PUBLICATION_WAIT_NANOS} for one to end), and again with the publications held off
   * ({@link #callAgainstOneCommit}) when one overlapped the read. The page-manager lock the redo took before did not exclude the
   * replicated apply of a replica (#11283), which on a busy replica was open again on every attempt (#11505).
   */
  private Binary committedPlaceholderContent(final RID rid) throws IOException {
    return committedPlaceholderContent(rid, null);
  }

  private Binary committedPlaceholderContent(final RID rid, final OffPagePages offPages) throws IOException {
    final PageManager pageManager = database.getPageManager();
    // #11505: WAIT OUT A PUBLICATION IN FLIGHT, AS validateChainReadAgainstOneCommit DOES (#11455): A REPLICA UNDER WRITE LOAD ALWAYS
    // HAS ONE OPEN
    final long sequence = pageManager.awaitPublicationEnd(PUBLICATION_WAIT_NANOS);
    if ((sequence & 1) == 0) {
      final Binary content = readCommittedPlaceholderContent(rid, offPages);
      if (pageManager.getPublicationSequence() == sequence)
        return content;
    }
    // The content can be null (the pointer no longer leads to a record), so whether the redo ran is told apart from what it read
    final boolean[] ran = new boolean[1];
    final Binary content = callAgainstOneCommit(() -> {
      // A hold is granted only with no publication open and none can start under it: a move here is a publisher that bypassed it
      final long held = pageManager.getPublicationSequence();
      if ((held & 1) != 0)
        return null;
      final Binary heldContent = readCommittedPlaceholderContent(rid, offPages);
      ran[0] = pageManager.getPublicationSequence() == held;
      return heldContent;
    });
    if (ran[0])
      return content;
    final String message = "Record " + rid
            + " was being replicated while it was read: the pointer and its content may belong to different commits";
    if (offPages != null)
      // see committedMultiPageRecord (#11364)
      throw new CommittedReadInMotionException(message);
    throw new ConcurrentModificationException(message);
  }

  private Binary readCommittedPlaceholderContent(final RID rid, final OffPagePages offPages) throws IOException {
    if (offPages != null)
      // A RE-READ (a publication overlapped the first one) starts from nothing
      offPages.clear();
    final int pageNumber = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
    final BasePage pointerPage = database.getPageManager()
            .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, false);
    if (pointerPage == null || positionInPage >= pointerPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      return null;
    final int pointerPosition = getRecordPositionInPage(pointerPage, positionInPage);
    if (pointerPosition == 0)
      return null;
    final long[] pointerSize = pointerPage.readNumberAndSize(pointerPosition);
    if (pointerSize[0] != RECORD_PLACEHOLDER_POINTER) {
      // A CONCURRENT COMMIT TURNED THE SLOT INTO ANOTHER SHAPE SINCE THE CALLER READ IT
      if (pointerSize[0] > 0)
        return pointerPage.getImmutableView((int) (pointerPosition + pointerSize[1]), (int) pointerSize[0]);
      if (pointerSize[0] == FIRST_CHUNK)
        return committedMultiPageRecord(rid, pointerPage.getPageId(), positionInPage, FIRST_CHUNK, offPages);
      return null;
    }

    final RID contentRID = new RID(fileId, pointerPage.readLong((int) (pointerPosition + pointerSize[1])));
    final int contentPageNumber = (int) (contentRID.getPosition() / maxRecordsInPage);
    if (contentRID.getPosition() < 0 || contentPageNumber >= pageCount.get())
      return null;
    final int contentSlot = (int) (contentRID.getPosition() % maxRecordsInPage);
    final PageId contentPageId = new PageId(database, file.getFileId(), contentPageNumber);
    final BasePage contentPage = database.getPageManager().getImmutablePage(contentPageId, pageSize, false, false);
    if (contentPage == null || contentSlot >= contentPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      return null;
    final int contentPosition = getRecordPositionInPage(contentPage, contentSlot);
    if (contentPosition == 0)
      return null;
    final long[] contentSize = contentPage.readNumberAndSize(contentPosition);
    if (offPages != null)
      offPages.add(contentPageNumber);

    if (contentSize[0] < RECORD_PLACEHOLDER_CONTENT) {
      // A PLACEHOLDER CONTENT RECORD STORES ITS SIZE NEGATED
      final int size = (int) -contentSize[0];
      final int offset = (int) (contentPosition + contentSize[1]);
      if ((long) offset + size > contentPage.getMaxContentSize())
        return null;
      return contentPage.getImmutableView(offset, size);
    }

    if (isChunkHead(contentSize[0]))
      // A CONTENT RECORD NO PAGE COULD HOST WHOLE, WRITTEN WITH ITS OWN MARKER (#6196) OR WITH THE LEGACY FIRST_CHUNK
      return committedMultiPageRecord(contentRID, contentPageId, contentSlot, contentSize[0], offPages);

    // THE POINTER DOES NOT LEAD TO A CONTENT RECORD
    return null;
  }

  /**
   * How many times a read of a multi-page record walks its chain again after the first walk: {@code arcadedb.txRetries}, read as the
   * retries after the first run, so a negative value is no retry and the chain is always walked once. Bounded by the raw value, the
   * read loops ran zero times for a negative one: a read through the transaction failed with "Failed to load multi-page record" and
   * a read of the committed pages with a conflict, on every record larger than a page (#15574).
   */
  private int chainReadRetries() {
    return Math.max(0, database.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES));
  }

  /**
   * The committed content of the multi-page record whose head chunk sits at {@code headSlot} of {@code headPageId},
   * assembled from the committed pages only and validated against one commit ({@link #assembleFromNewestCommitted}).
   * A record no attempt could assemble whole is in motion or broken: it is not reported as missing, which a caller
   * deciding on its absence would act on, but as a retryable conflict.
   */
  private Binary committedMultiPageRecord(final RID rid, final PageId headPageId, final int headSlot, final long headMarker)
          throws IOException {
    return committedMultiPageRecord(rid, headPageId, headSlot, headMarker, null);
  }

  private Binary committedMultiPageRecord(final RID rid, final PageId headPageId, final int headSlot, final long headMarker,
                                          final OffPagePages offPages) throws IOException {
    final Binary content = assembleCommitted(headPageId, headSlot, headMarker, chainReadRetries(), offPages);
    if (content != null && content != GAVE_UP_IN_MOTION)
      return content;

    final BasePage head = database.getPageManager().getImmutablePage(headPageId, pageSize, false, false);
    if (head == null || headSlot >= head.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      return null;
    final int headPosition = getRecordPositionInPage(head, headSlot);
    if (headPosition == 0 || head.readNumber(headPosition) == 0)
      // DELETED MEANWHILE
      return null;

    final String message = "Multi-page record " + rid + " could not be read as one committed state. Please retry the operation";
    if (content == GAVE_UP_IN_MOTION && offPages != null)
      // only the visit of a committed page passes a collector, and it catches this: the conflict never leaves the bucket (#11364)
      throw new CommittedReadInMotionException(message);
    throw new ConcurrentModificationException(message);
  }

  /**
   * A committed read given up because publications stayed open through every attempt (#11364), as opposed to a record that is broken.
   * Thrown only to {@link #visitCommittedSlot}, which reports it through {@link CommittedSlotVisitor#onRecordInMotion}.
   */
  private static final class CommittedReadInMotionException extends ConcurrentModificationException {
    CommittedReadInMotionException(final String message) {
      super(message);
    }
  }

  /**
   * Releases one slot claimed by {@link #reserveInsertSlot}. Called for every reservation when the owning
   * transaction ends, whatever the outcome (commit, rollback or kill), from {@code TransactionContext.reset()}.
   */
  public void releaseInsertSlot(final int pageNumber, final int slot) {
    final PageInsertReservation res = insertReservations.get(pageNumber);
    if (res == null)
      return;
    final boolean relist;
    synchronized (res) {
      res.reservedSlots.clear(slot);
      relist = --res.outstanding <= 0 && res.delisted;
      if (res.outstanding <= 0) {
        res.removed = true;
        insertReservations.remove(pageNumber, res);
      }
    }
    if (relist)
      relistPage(pageNumber);
  }

  /**
   * Takes a page out of freeSpaceInPages because the room its committed image shows is promised to running
   * transactions (#9694), and marks its reservations so the last release lists it again (see
   * {@link PageInsertReservation#delisted}). Package-private: tests drive it directly.
   */
  void delistReservedPage(final int pageNumber) {
    synchronized (freeSpaceInPages) {
      freeSpaceInPages.remove(pageNumber, -1);
    }
    final PageInsertReservation res = insertReservations.get(pageNumber);
    if (res == null) {
      // Nobody holds the page any more (or never did): whatever room it has is free now
      relistPage(pageNumber);
      return;
    }
    final boolean releasedMeanwhile;
    synchronized (res) {
      releasedMeanwhile = res.removed;
      if (!releasedMeanwhile)
        res.delisted = true;
    }
    if (releasedMeanwhile)
      relistPage(pageNumber);
  }

  /**
   * Queues a page to be listed in freeSpaceInPages again after the reservations that hid its room are gone (#9694).
   * Called from transaction teardown, so it only records the page number: the next allocation, which reads pages
   * anyway, measures it (see {@link #relistQueuedPages}).
   */
  private void relistPage(final int pageNumber) {
    // Same mode the allocator reads freeSpaceInPages from, so a page delisted there is listed again there too
    if (reuseSpaceMode.ordinal() >= REUSE_SPACE_MODE.MEDIUM.ordinal())
      pagesToRelist.add(pageNumber);
  }

  /**
   * Lists the pages {@link #relistPage} queued, each with the free tail measured on the page and under the same
   * thresholds {@link #updatePageStatistics} applies: a page that is still full stays out, and the statistics never
   * advertise room the page does not have. Runs inside an allocation, holding the freeSpaceInPages monitor.
   */
  private void relistQueuedPages() {
    if (pagesToRelist.isEmpty())
      return;
    final TransactionContext tx = database.getTransaction();
    final int usableSpaceInPage = getPageSize() - BasePage.PAGE_HEADER_SIZE - contentHeaderSize;
    // Bounded per allocation, which holds the monitor every other allocation of this bucket waits on: the rest stays
    // queued for the next one
    int measured = 0;
    for (final Iterator<Integer> it = pagesToRelist.iterator(); it.hasNext() && measured < MAX_RELISTS_PER_ALLOCATION; ) {
      final int pageNumber = it.next();
      it.remove();
      // Dropped rather than kept queued when there is nothing to do now - already listed, the map full, or the page
      // still being created by another transaction (whose own writes list it): it is a hint, and the next gather
      // measures every page anyway
      if (freeSpaceInPages.containsKey(pageNumber) || isNewPageOfAnotherTransaction(pageNumber, tx))
        continue;
      if (freeSpaceInPages.size() >= MAX_PAGES_GATHER_STATS) {
        // the room it hid is known to nothing else now: a measurement no longer arms a gather by itself (#9575)
        changesFromLastStats.incrementAndGet();
        roomTurnedAway(pageNumber);
        continue;
      }
      ++measured;
      try {
        final BasePage page = tx.getPage(new PageId(database, file.getFileId(), pageNumber), pageSize);
        final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
        if (recordCountInPage >= maxRecordsInPage)
          continue;
        final int freeSpace = page.getMaxContentSize() - findContentInsertionOffset(page, recordCountInPage);
        if (freeSpace > MINIMUM_SPACE_LEFT_IN_PAGE && freeSpace * 100 / usableSpaceInPage > GATHER_STATS_MIN_SPACE_PERC)
          freeSpaceInPages.put(pageNumber, freeSpace);
      } catch (final Exception e) {
        // Only a hint: the next gather measures the page anyway
        LogManager.instance().log(this, Level.FINE, "Unable to measure page %d of bucket '%s' to list it again", e, pageNumber,
                componentName);
      }
    }
  }

  /**
   * Reserves the next page number of this bucket and adds it to the current transaction as a brand-new page, owned by
   * that transaction until it ends (issue #9694): see {@link #inFlightNewPages}. Every page this bucket creates goes
   * through here.
   */
  private MutablePage addNewPage() {
    final TransactionContext tx = database.getTransaction();
    // The page number is reserved atomically, so two concurrent transactions can never create the same page (both
    // commits would succeed and overwrite each other's records).
    final int pageNumber = reservedPageCounter.getAndIncrement();
    final MutablePage page = tx.addPage(new PageId(database, file.getFileId(), pageNumber), pageSize);
    // Registered before anything is written on the page, so before its creator can list it in freeSpaceInPages. Tracked
    // first: an entry the transaction does not track would never be released
    tx.trackNewPageReservation(this, pageNumber);
    inFlightNewPages.put(pageNumber, tx);
    tx.setLastAppendedPage(file.getFileId(), pageNumber);
    return page;
  }

  /**
   * Whether {@code pageNumber} is a page another transaction created and has not committed (or rolled back) yet
   * (issue #9694). Such a page reads as empty to everybody else, but it is not free: its creator is writing into it.
   */
  private boolean isNewPageOfAnotherTransaction(final int pageNumber, final TransactionContext tx) {
    if (inFlightNewPages.isEmpty())
      return false;
    final TransactionContext creator = inFlightNewPages.get(pageNumber);
    return creator != null && creator != tx;
  }

  /**
   * Gives back a page created by {@link #addNewPage()} when its transaction ends, whatever the outcome (issue #9694).
   * After a commit the page is published and is an ordinary page; after a rollback it was never written and is an
   * empty page any transaction may fill. Between the commit's publish and this call the page is still skipped, which
   * only costs the others that one short window.
   */
  public void releaseNewPage(final int pageNumber, final TransactionContext owner) {
    // Only the owner's own entry: a transaction that asked for a page somebody else owned tracked the attempt before it
    // knew (see claimPageForChunks), and must not take the page from its owner when it ends
    inFlightNewPages.remove(pageNumber, owner);
  }

  /**
   * Takes an EXISTING page for the continuation chunks of the calling transaction, which owns it from then on like a page
   * it created (issue #11788), or answers false when the page is not the transaction's to take.
   * <p>
   * A continuation chunk is written into a free slot through record-table writes no merge replays, so the page that
   * receives one is poisoned for its writer: any other transaction committing to it first refuses the writer's commit.
   * And the slot it takes is one the insert reservations know nothing about: on a page other transactions were inserting
   * into, the chunk took the very slot one of them had been promised, whose replay then found it taken. Transactions that
   * insert records and grow them past a page in the same transaction did both to each other, on every page with room.
   * So a chunk lands on an existing page only when no OTHER transaction holds an insert reservation on it, and the page
   * is then closed to every other transaction's allocator until its owner ends, as a page it created is.
   * <p>
   * The page is registered BEFORE the reservations are looked at, and an inserter looks at the registration AFTER it
   * reserved (see {@link #claimInsertSlot}): whichever of the two comes second sees the other and steps back.
   */
  private boolean claimPageForChunks(final int pageNumber, final TransactionContext tx) {
    final TransactionContext owner = inFlightNewPages.get(pageNumber);
    if (owner != null)
      return owner == tx;
    // Tracked first: an entry the transaction does not track would never be released
    tx.trackNewPageReservation(this, pageNumber);
    if (inFlightNewPages.putIfAbsent(pageNumber, tx) != null)
      return false;
    if (isReservedByAnotherTransaction(pageNumber, tx)) {
      inFlightNewPages.remove(pageNumber, tx);
      return false;
    }
    return true;
  }

  /** Whether a transaction other than {@code tx} holds an insert reservation on the page (issue #11788). */
  private boolean isReservedByAnotherTransaction(final int pageNumber, final TransactionContext tx) {
    final PageInsertReservation res = insertReservations.get(pageNumber);
    if (res == null)
      return false;
    synchronized (res) {
      return !res.removed && res.outstanding > 0 && res.soleOwner != tx;
    }
  }

  /**
   * Walks of {@link #assembleFromNewestCommitted} redone because the chain changed or a publication overlapped their validation, the
   * lock redo excluded.
   */
  long getCommittedWalkRedosForTesting() {
    return committedWalkRedos.get();
  }

  /** Walks of {@link #assembleFromNewestCommitted} redone under the page-manager lock once the optimistic ones were spent. */
  long getCommittedWalkLockRedosForTesting() {
    return committedWalkLockRedos.get();
  }

  /** How many pages of this bucket are owned by a running transaction (issue #9694). Package-private: for tests only. */
  int getInFlightNewPagesForTesting() {
    return inFlightNewPages.size();
  }

  /** The pages queued by {@link #relistPage}, not measured yet (issue #9694). Package-private: for tests only. */
  Set<Integer> getPagesToRelistForTesting() {
    return Set.copyOf(pagesToRelist);
  }

  /** Runs what the next allocation would: measures and lists the queued pages (issue #9694). For tests only. */
  void relistQueuedPagesForTesting() {
    synchronized (freeSpaceInPages) {
      relistQueuedPages();
    }
  }

  /**
   * A record UPDATE is a disjoint-slot-merge candidate unless it is an edge-list segment (record type 3): appending
   * to an existing chunk is owned by the commutative edge-append merge ({@link TransactionContext#trackEdgeAppend}),
   * which also handles the case the slot merge cannot - two transactions appending to the SAME chunk - so the two
   * mechanisms are kept from rebasing the same page. Creating a chunk is a different matter: see the caller in
   * updateRecordInternal and {@link TransactionContext#isSlotTrackedAsInsert} (#5279).
   */
  private static boolean isSlotMergeCandidate(final Record record) {
    return record.getRecordType() != EdgeSegment.RECORD_TYPE;
  }

  /**
   * The bytes past the end of the page's last record, the room a record of the page can grow into by shifting the ones that follow
   * it ({@code growRecordInPage}). Holes left by shrinks and deletes are not in it. {@code 0} when it cannot be read.
   */
  public int getFreeTailInPage(final BasePage page) {
    try {
      return Math.max(0, page.getMaxContentSize() - findContentInsertionOffset(page, page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET)));
    } catch (final IOException | DatabaseOperationException e) {
      return 0;
    }
  }

  /**
   * Reads the body (no size prefix) of the plain record held by {@code positionInPage}. The disjoint-slot merge uses it
   * to take the final image of a slot this transaction INSERTED from the page the transaction wrote, instead of
   * keeping a copy of every inserted record until commit (#10661).
   *
   * @return the body, or {@code null} when the slot is free or does not hold a plain record that fits the page (a
   * placeholder, a chunk, a corrupted entry), which the caller turns into a refusal to merge.
   */
  public byte[] readPlainRecordBody(final BasePage page, final int positionInPage) {
    try {
      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      if (positionInPage >= recordCountInPage)
        return null;
      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0)
        return null;
      // ALLOCATION-FREE: ONCE PER RECORD THE SLOT MERGE REPLAYS (#10656)
      final long recordSize = page.readNumber(recordPositionInPage);
      if (recordSize <= 0)
        return null;
      final long contentPos = recordPositionInPage + page.readNumberSize(recordPositionInPage);
      if (contentPos + recordSize > page.getMaxContentSize())
        return null;
      // both bounded by the page size checked above
      final byte[] body = new byte[(int) recordSize];
      page.readByteArray((int) contentPos, body, 0, body.length);
      return body;
    } catch (final IOException e) {
      // a page that cannot be read back cannot be replayed: the caller refuses the merge and the transaction retries
      LogManager.instance()
          .log(this, Level.FINE, "Cannot read back the record in slot %d of page %s for the slot merge", e, positionInPage,
              page.getPageId());
      return null;
    }
  }

  /**
   * The committed page a scan reads the slots without a record of {@code page} from, when {@code page} is the image this transaction took
   * at its first write to it and another transaction committed to the page since (#15892): the image has no room for the records of that
   * commit, which {@link #getRecordInternal} serves from the committed page one by one (#12644, {@link #isRecordHiddenByOwnPageImage}).
   * {@code null} when the image hides nothing: not an image of the transaction's own, nobody committed to the page since, a page no commit
   * has published yet, or a {@code REPEATABLE_READ} transaction, which asked for a snapshot. One look at the page cache per page of the
   * transaction's own, none for any other page. The page answered is read at absolute positions only.
   */
  BasePage committedPageHiddenByImage(final BasePage page) throws IOException {
    if (!(page instanceof MutablePage) || page.getPageId().getPageNumber() >= pageCount.get() || database.getTransaction()
        .isRepeatableRead())
      return null;
    final BasePage committed = database.getPageManager().getSharedImmutablePage(page.getPageId(), pageSize);
    return committed != null && committed.getVersion() > page.getVersion() ? committed : null;
  }

  /** The slots a scan of {@code page} goes through, the ones only {@code committedPage} has included, null when it hides none (#15892). */
  int getSlotCountToScan(final BasePage page, final BasePage committedPage) {
    final int slots = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
    return committedPage == null ? slots : Math.max(slots, committedPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET));
  }

  /** Whether the record table of {@code page} has no entry for {@code slot}: past its end, or a hole in it (#15892). */
  public boolean isSlotUnused(final BasePage page, final int slot) {
    return slot >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET)
        || page.readUnsignedInt(PAGE_RECORD_TABLE_OFFSET + slot * INT_SERIALIZED_SIZE) == 0;
  }

  /**
   * Where {@code committedPage}, a page {@link #committedPageHiddenByImage} answered, holds the record of a slot that is
   * {@link #isSlotUnused unused} in the transaction's own image, 0 when there is none to read: the rules of
   * {@link #isRecordHiddenByOwnPageImage}, for a scan that has both pages in hand. A record the transaction deleted itself is gone for it,
   * and a continuation chunk or the content behind a placeholder pointer is not a record of its own.
   */
  int hiddenRecordPosition(final BasePage committedPage, final int slot) throws IOException {
    if (isSlotUnused(committedPage, slot) || database.getTransaction()
        .isDeletedInTransaction(fileId, recordPosition(committedPage.getPageId().getPageNumber(), maxRecordsInPage, slot)))
      return 0;
    final int recordPositionInPage = getRecordPositionInPage(committedPage, slot);
    if (recordPositionInPage == 0)
      return 0;
    final long marker = committedPage.readNumber(recordPositionInPage);
    return marker > 0 || marker == RECORD_PLACEHOLDER_POINTER || marker == FIRST_CHUNK ? recordPositionInPage : 0;
  }

  /** The number of slots in the record table of {@code page}, free ones included (#11590). */
  public int getSlotCountInPage(final BasePage page) {
    return page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
  }

  /**
   * Whether {@code positionInPage} of {@code page} holds no record: past the record table, a freed entry or a deleted record. A
   * slot that cannot be read answers false. The commit compares a slot a transaction read from its own image of a page with the
   * committed page through it (#11590).
   */
  public boolean isSlotFree(final BasePage page, final int positionInPage) {
    try {
      if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return true;
      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      return recordPositionInPage == 0 || page.readNumber(recordPositionInPage) == 0;
    } catch (final IOException e) {
      return false;
    }
  }

  /**
   * Commit-time primitive for the disjoint-slot page merge (#5381). Re-applies ONE record write this transaction
   * made to a bucket page, on top of {@code page} freshly reloaded at its current committed version, keeping the
   * record's RID (page+slot) fixed. Called only on the leader/embedded commit while the bucket file's commit
   * lock is held, and only for a page whose every modification this transaction made was a tracked disjoint-slot
   * insert or an update that stayed inside the page (see {@code TransactionContext.rebaseSlots}).
   *
   * @param page           the reloaded committed page to re-apply the write onto.
   * @param positionInPage the record slot (RID position modulo maxRecordsInPage).
   * @param body           this transaction's final image of the slot: the serialized record body (no size prefix)
   *                       for a plain record or a placeholder content, the chunk header + content for a chunk head.
   * @param baseBody       for an UPDATE, the image the slot held when this transaction started - used to detect a
   *                       concurrent modification of the SAME record (a TRUE conflict); {@code null} for an INSERT.
   * @param kind           which shape the two images describe (see {@code TransactionContext.SLOT_KIND_*}). The
   *                       committed marker must still agree with it: the same bytes mean a different record behind a
   *                       different marker, so a slot whose shape changed under us is a conflict, never a merge.
   *
   * @return true when the write was safely re-applied; false when a concurrent commit took/changed the slot or the
   * page can no longer host the record - the caller then falls back to a full-transaction retry.
   */
  public boolean rebaseRecordOnPage(final MutablePage page, final int positionInPage, final byte[] body, final byte[] baseBody,
                                    final byte kind) {
    try {
      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      final int existingPos = positionInPage < recordCountInPage ? getRecordPositionInPage(page, positionInPage) : 0;

      if (baseBody == null) {
        // INSERT: the slot must still be free on the committed page (else a concurrent commit used it).
        if (existingPos != 0)
          return false;
        // #11788: an insert this transaction then grew past its page is the insert of a chunk HEAD, whose chain it
        // wrote on other pages. No other shape is ever inserted through the merge.
        if (kind != TransactionContext.SLOT_KIND_RECORD && kind != TransactionContext.SLOT_KIND_FIRST_CHUNK)
          return false;
        return writeRecordAtSlot(page, positionInPage, recordCountInPage, body, kind == TransactionContext.SLOT_KIND_FIRST_CHUNK);
      }

      // UPDATE: the slot must still hold the record this transaction started from, byte-for-byte, so we never
      // overwrite (lose) a concurrent update of the SAME record.
      if (existingPos == 0)
        return false;
      final long[] rs = page.readNumberAndSize(existingPos);

      if (kind == TransactionContext.SLOT_KIND_FIRST_CHUNK
              || kind == TransactionContext.SLOT_KIND_FIRST_CHUNK_PLACEHOLDER_CONTENT) {
        // #6129: the head chunk of a multi-page record. It keeps its slot and updateMultiPageRecord only rewrites
        // INSIDE the region that slot owns (the chunk size, the pointer to the next chunk and the chunk content), so
        // re-applying our final image at the same offset reproduces the page byte for byte - exactly as for a
        // same-or-smaller overwrite. What this check cannot see is the rest of the record, which lives on other
        // pages: that is covered before the write, by the chunk-chain fingerprint (see updateRecordInternal).
        // #6196: the head of a placeholder's CONTENT is the same shape behind a different marker, and the kind says
        // which one the write started from - a slot that changed from one to the other meanwhile is a conflict.
        if (rs[0] != (kind == TransactionContext.SLOT_KIND_FIRST_CHUNK ? FIRST_CHUNK : FIRST_CHUNK_PLACEHOLDER_CONTENT))
          return false;
        final int chunkHeaderPos = (int) (existingPos + rs[1]);
        final byte[] committedChunk = readChunkImage(page, chunkHeaderPos);
        if (committedChunk == null || !Arrays.equals(committedChunk, baseBody))
          return false;
        // #6163: the declared size may have grown back into the room the region still had. The write sized it
        // against the region of the page IT saw, so the one thing this replay may not do is take that on trust: it
        // re-derives the region from the COMMITTED page, exactly as growRecordInPage re-derives the free tail for a
        // plain record that grew. A concurrent commit that has taken those bytes - an insert into the tail a shrink
        // released - leaves a shorter region and sends this transaction to a normal retry, rather than writing our
        // longer head chunk straight over that record. A same-or-shorter image passes it by construction.
        final int chunkRegionEnd = headChunkRegionEnd(page, recordCountInPage, existingPos);
        if (chunkHeaderPos + body.length > chunkRegionEnd)
          return false;

        // #6154: same accounting the write makes, re-derived here for the same reason as the region - the write made
        // it against a page this one has moved on from. It is an absolute value, not an increment, so re-stating it
        // corrects the earlier one rather than doubling it.
        if (chunkRegionEnd == page.getMaxContentSize() && body.length != committedChunk.length)
          updatePageStatistics(page, chunkRegionEnd - (chunkHeaderPos + committedChunk.length),
                  committedChunk.length - body.length);

        page.writeByteArray(chunkHeaderPos, body, 0, body.length);
        return true;
      }

      if (kind == TransactionContext.SLOT_KIND_CHUNK_COLLAPSED_TO_RECORD
              || kind == TransactionContext.SLOT_KIND_CHUNK_COLLAPSED_TO_PLACEHOLDER_CONTENT) {
        // #6178: the record shrank back inside its own slot and stopped being a chunk chain. The pre-image is a head
        // chunk, so it is checked as one - and as for every other head-chunk replay, the rest of the chain is covered
        // by the chain fingerprint the write compared before collapsing, not by anything visible here.
        // #6286: the CONTENT record of a placeholder collapses the same way into the negated shape of its own, and the
        // kind says which of the two the write started from - the marker it must still find, and the sign it writes.
        final boolean toPlaceholderContent = kind == TransactionContext.SLOT_KIND_CHUNK_COLLAPSED_TO_PLACEHOLDER_CONTENT;
        if (rs[0] != (toPlaceholderContent ? FIRST_CHUNK_PLACEHOLDER_CONTENT : FIRST_CHUNK))
          return false;
        final int chunkHeaderPos = (int) (existingPos + rs[1]);
        final byte[] committedChunk = readChunkImage(page, chunkHeaderPos);
        if (committedChunk == null || !Arrays.equals(committedChunk, baseBody))
          return false;

        // The room is re-derived from the COMMITTED page for the same reason the head-chunk replay re-derives it
        // (#6163): the write measured it against a page this one has moved on from, and a concurrent commit is
        // allowed to have taken the bytes a shrink released. A region that can no longer host the plain record sends
        // the transaction to a normal retry instead of writing over whatever took them.
        //
        // No test reaches this refusal, and that is a statement about the engine rather than about the tests: a
        // region only shrinks when something is committed between this slot and its neighbour, and the room next to
        // a chunk head is released by the very transaction being replayed here - a collapse - which cannot have
        // committed yet. What could still do it is a compressPage that re-flows the page under us. So it stays, as
        // the head-chunk branch's own refusal above does, and neither is reachable by fabricating a page state
        // without testing the fabrication instead of the engine.
        final int chunkRegionEnd = headChunkRegionEnd(page, recordCountInPage, existingPos);
        final long sizeMarker = toPlaceholderContent ? -1L * body.length : body.length;
        final int sizeLen = Binary.getNumberSpace(sizeMarker);
        if (existingPos + sizeLen + body.length > chunkRegionEnd)
          return false;

        // #6154: same accounting the write makes, re-derived here against the committed page rather than trusted.
        if (chunkRegionEnd == page.getMaxContentSize()) {
          final int committedChunkEnd = chunkHeaderPos + committedChunk.length;
          updatePageStatistics(page, chunkRegionEnd - committedChunkEnd,
                  committedChunkEnd - (existingPos + sizeLen + body.length));
        }

        final int sizeLenWritten = page.writeNumber(existingPos, sizeMarker);
        assert sizeLenWritten == sizeLen :
            "the record size took " + sizeLenWritten + " bytes where " + sizeLen + " were budgeted";
        page.writeByteArray(existingPos + sizeLenWritten, body, 0, body.length);
        return true;
      }

      if (kind == TransactionContext.SLOT_KIND_RECORD_SPILLED_TO_CHUNK) {
        // #6129: the record outgrew its page and became a chunk HEAD without leaving its slot. The pre-image is still
        // a plain record, so it is checked as such; what has to be re-established is the room the spill used, which
        // is the record's own footprint plus - only when it is the last record - the free tail of the page. A
        // concurrent commit that appended after it, or that made the record any different, sends us back to a retry.
        if (rs[0] <= 0 || (int) rs[0] != baseBody.length)
          return false;
        if (!isCommittedRecordEqual(page, existingPos, rs, baseBody))
          return false;

        final int slotFootprint = (int) (rs[0] + rs[1]);
        int roomForTheChunk = slotFootprint;
        final int lastRecordPositionInPage = getLastRecordPositionInPage(page, recordCountInPage);
        final int pageOccupiedInBytes = getPageOccupiedInBytes(page, lastRecordPositionInPage, existingPos, rs);
        final int freeTailInPage = page.getMaxContentSize() - pageOccupiedInBytes;
        if (lastRecordPositionInPage == existingPos)
          roomForTheChunk += freeTailInPage;

        // The REAL marker cost, not the 2 bytes MINIMUM_SPACE_FOR_FIRST_CHUNK budgets for it - and the two agree,
        // because both sides size the whole footprint rather than the marker alone (see that constant's javadoc).
        final int markerSize = Binary.getNumberSpace(FIRST_CHUNK);
        // #6149: the write may have reached the chunk-header minimum by enlarging the slot through the in-page
        // shift. Re-do exactly that here - the records that follow merely move, and their offsets are recomputed
        // from THIS page, like the growth replay above. The decision runs through the SAME
        // slotEnlargementForChunkHead the write used, so the two can only differ in what they feed it: the slot
        // footprint is pinned by the pre-image just checked, while the free tail is not, and a committed page that
        // can no longer spare it sends the transaction to a normal retry.
        final int enlargement = slotEnlargementForChunkHead(markerSize + body.length, roomForTheChunk, freeTailInPage,
                lastRecordPositionInPage == existingPos);
        if (enlargement < 0)
          return false;
        if (enlargement > 0) {
          shiftFollowingRecordsRight(page, recordCountInPage, existingPos + slotFootprint, pageOccupiedInBytes,
                  enlargement);
          updatePageStatistics(page, freeTailInPage, -enlargement);
        }

        // The check above budgeted the marker at getNumberSpace(); the write below is the only other place that
        // decides how many bytes it takes. They agree by construction (writeNumber writes exactly that many), and a
        // future divergence would place the body past the room just proved - a silent overwrite of the next record
        // rather than a refusal, which is precisely the failure this assertion exists to make loud under -ea.
        final int markerSizeWritten = page.writeNumber(existingPos, FIRST_CHUNK);
        assert markerSizeWritten == markerSize :
            "the chunk marker took " + markerSizeWritten + " bytes where " + markerSize + " were budgeted";

        page.writeByteArray(existingPos + markerSizeWritten, body, 0, body.length);

        // #6396: a slot that spilled as the LAST record of its page eats into the free tail directly, and
        // slotEnlargementForChunkHead counts that tail as room the slot already has - so the enlargement above is 0
        // by construction there and reports nothing. How much of the tail the head chunk really took depends on the
        // COMMITTED page this replay landed on, not on the one the write measured, so it is measured here: the head
        // chunk ends where it ends, and everything past it is what the page has left.
        if (lastRecordPositionInPage == existingPos)
          updatePageStatistics(page, page.getMaxContentSize() - (existingPos + markerSizeWritten + body.length), 0);

        return true;
      }

      final boolean isPlaceHolder = kind == TransactionContext.SLOT_KIND_PLACEHOLDER_CONTENT;
      if (isPlaceHolder ? rs[0] >= RECORD_PLACEHOLDER_CONTENT : rs[0] <= 0)
        // Deleted, or no longer the shape our images describe (a plain record where we tracked placeholder content,
        // a placeholder/chunk marker where we tracked a plain record).
        return false;

      // From here on rs[0] is the record's SIZE, as the update path does before growing a placeholder content
      // record: the marker keeps its sign, only the size read out of it is made positive.
      if (isPlaceHolder)
        rs[0] *= -1L;

      final int committedSize = (int) rs[0];
      if (committedSize != baseBody.length)
        return false;
      if (!isCommittedRecordEqual(page, existingPos, rs, baseBody))
        // The committed record differs from our base: a concurrent transaction changed THIS record -> real conflict.
        return false;

      if (body.length > committedSize)
        // GROWTH (#5279): re-do the in-page growth on the committed page. The record keeps its slot (hence its RID)
        // and only its own content changes: the records that follow simply move, and their offsets are recomputed
        // from THIS page, so the result is the same page a serial execution would have produced. Refuses (false) when
        // the page cannot host the extra bytes anymore, which sends the transaction to a normal retry.
        return growRecordInPage(page, recordCountInPage, existingPos,
                getLastRecordPositionInPage(page, recordCountInPage), rs, isPlaceHolder, body, 0, body.length);

      final int sizeLen = page.writeNumber(existingPos, isPlaceHolder ? -1L * body.length : body.length);
      page.writeByteArray((int) (existingPos + sizeLen), body, 0, body.length);

      // #6396: the mirror of updateRecordInternal's same-or-shorter branch, and it gives bytes back the same way -
      // silently, because only the page's LAST record moves the free tail and nothing here knows whether this is it.
      // Saying so matters MORE on this path than on the live one: rebaseSlots replays every buffered slot onto ONE
      // page image and compresses it once at the end, so a shrink that stayed quiet would leave the exact claim
      // ANOTHER slot's replay made (a growth re-flowing the same page) standing over a page it no longer describes.
      if (sizeLen + body.length < rs[1] + committedSize)
        freedWithoutClaiming(page);

      return true;

    } catch (final IOException e) {
      // Intentional asymmetry: a "cannot rebase this slot" outcome returns false (the caller raises a clean CME
      // and the transaction retries), but a genuine I/O failure reading the page is not a retryable conflict - it
      // aborts the transaction like any other storage error rather than masquerading as a version conflict.
      throw new DatabaseOperationException("Error on slot rebase for page " + page.getPageId(), e);
    }
  }

  /**
   * Whether the record stored at {@code recordPositionInPage} holds exactly {@code baseBody}: the byte-for-byte
   * pre-image check every slot-merge replay makes before touching a slot, which is what tells a false page conflict
   * (a concurrent write to ANOTHER slot) from a true one (a concurrent write to THIS record).
   *
   * @param recordSize the {size, sizeLength} pair of the stored record, with the size already made positive.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static boolean isCommittedRecordEqual(final BasePage page, final int recordPositionInPage, final long[] recordSize,
                                                final byte[] baseBody) throws IOException {
    final byte[] committed = new byte[(int) recordSize[0]];
    page.readByteArray((int) (recordPositionInPage + recordSize[1]), committed, 0, committed.length);
    return Arrays.equals(committed, baseBody);
  }

  /**
   * The bytes a chunk record occupies on its page AFTER the marker: {@code [int chunkSize][long nextChunk][chunkSize
   * bytes of content]}. This is the image the disjoint-slot merge keeps for the head chunk of a multi-page record
   * (#6129) - the marker itself is excluded because it never changes while the slot stays a chunk head, and it is
   * verified separately against the committed page.
   *
   * @param chunkHeaderPos offset of the chunk size field, i.e. right after the marker.
   *
   * @return the image, or {@code null} when the header does not describe a chunk that fits the page (a corrupted or
   * concurrently rewritten slot), which the callers turn into a refusal to merge.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static byte[] readChunkImage(final BasePage page, final int chunkHeaderPos) throws IOException {
    final int chunkSize = page.readInt(chunkHeaderPos);
    if (!chunkImageFitsPage(page, chunkHeaderPos, chunkSize))
      return null;
    final int imageSize = INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE + chunkSize;
    final byte[] image = new byte[imageSize];
    page.readByteArray(chunkHeaderPos, image, 0, imageSize);
    return image;
  }

  /**
   * Commit-time primitive for the disjoint-slot page merge (#5569). Re-applies the DELETE of one plain in-place
   * record on top of {@code page} freshly reloaded at its current committed version. Called only on the
   * leader/embedded commit while the bucket file's commit lock is held, and only for a page whose every modification
   * this transaction made was a tracked single-slot write (see {@code TransactionContext.rebaseSlots}).
   *
   * @param page           the reloaded committed page to re-apply the delete onto.
   * @param positionInPage the record slot (RID position modulo maxRecordsInPage).
   * @param baseBody       the record body this transaction started from - used to detect a concurrent modification
   *                       of the SAME record (a TRUE conflict).
   *
   * @return true when the delete was safely re-applied; false when the committed slot no longer holds the very same
   * record - the caller then falls back to a full-transaction retry.
   */
  public boolean rebaseRecordDeleteOnPage(final MutablePage page, final int positionInPage, final byte[] baseBody) {
    try {
      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      final int existingPos = positionInPage < recordCountInPage ? getRecordPositionInPage(page, positionInPage) : 0;

      // The slot must still hold the record this transaction started from, byte-for-byte: a concurrent commit that
      // deleted or rewrote THIS record is a real conflict the application has to see.
      if (existingPos == 0 || baseBody == null)
        return false;
      final long[] rs = page.readNumberAndSize(existingPos);
      if (rs[0] <= 0)
        // Deleted, placeholder, or multi-page marker: not the plain in-place record we captured anymore.
        return false;
      final int committedSize = (int) rs[0];
      if (committedSize != baseBody.length)
        return false;
      final byte[] committed = new byte[committedSize];
      page.readByteArray((int) (existingPos + rs[1]), committed, 0, committedSize);
      if (!Arrays.equals(committed, baseBody))
        return false;

      if (database.getConfiguration().getValueAsBoolean(GlobalConfiguration.BUCKET_WIPEOUT_ONDELETE))
        // WIPE OUT RECORD CONTENT, EXACTLY AS deleteRecordInternal DOES
        page.writeZeros(existingPos + 1, (int) (committedSize + rs[1] - 1));

      // POINTER = 0 MEANS DELETED. The in-page record count is deliberately left alone, as on the normal delete
      // path: it is the size of the slot table, not the number of live records, and compressPage (which the commit
      // runs on the rebased page right after) shrinks it when the freed slots are the trailing ones.
      page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, 0);

      if (reuseSpaceMode.ordinal() >= REUSE_SPACE_MODE.HIGH.ordinal()) {
        // #6358: the free tail is MEASURED here, on the page the slot has just been freed on, and reported as the
        // measurement it is - the delta convention of updatePageStatistics carries an absolute value as
        // (theSpaceThereIs, 0). Subtracting the record's footprint from it, as this did, is the same double count
        // #6339 removed from the ordinary delete: the measurement already accounts for whatever the free released,
        // because it walks the page AFTER the slot was zeroed. On a record freed in the MIDDLE of its page the tail
        // does not move at all, so the subtraction was pure loss and could take the number below zero.
        //
        // Kept rather than left to the compressPage the commit runs on this page a moment later (which measures the
        // same thing), because the walk is already done here and dropping the call would also drop the
        // changesFromLastStats increment it makes when the map is full (#9575), the one case a later gather has to
        // find this page.
        //
        // #8401: measured with findContentInsertionOffset, NOT with the allocator's getFreeSpaceInPage. That one
        // answers a different question - "can a NEW record go here?" - and on a page whose slot table is full it gives
        // up before measuring anything, leaving its -1 default where the free tail should be. Small records reach that
        // shape routinely (2048 edges of ~14 bytes fill the slot table of a 64 KB page with half its bytes free), and
        // the -1 went to the statistics as if it were a measurement.
        updatePageStatistics(page, page.getMaxContentSize() - findContentInsertionOffset(page, recordCountInPage), 0);
      } else
        changesFromLastStats.incrementAndGet();

      return true;

    } catch (final IOException e) {
      // Same asymmetry as rebaseRecordOnPage: a "cannot rebase this slot" outcome returns false, a genuine I/O
      // failure aborts the transaction instead of masquerading as a version conflict.
      throw new DatabaseOperationException("Error on slot delete rebase for page " + page.getPageId(), e);
    }
  }

  /**
   * @param chunkHead whether {@code body} is the image of a chunk head (chunk size, next-chunk pointer, content), written
   *                  behind the {@link #FIRST_CHUNK} marker, rather than the body of a plain record, written behind its size
   */
  private boolean writeRecordAtSlot(final MutablePage page, final int positionInPage, final short recordCountInPage,
                                    final byte[] body, final boolean chunkHead) throws IOException {
    final long marker = chunkHead ? FIRST_CHUNK : body.length;
    final int spaceNeeded = Binary.getNumberSpace(marker) + body.length;

    // Measured on the committed page itself. #9694: NOT with the allocator's getAvailableSpaceInPage, which gives up
    // without measuring once the record count reaches maxRecordsInPage (the trap #8401 removed from the delete replay):
    // when the transaction holding a page's last slot committed first, every other insert into a free slot of that page
    // was refused. Nor with the SOFT SPARE_SPACE_FOR_GROWTH preference: the allocator may have squeezed this record
    // into the tail of an almost full page (#5279), so only a page with no room left refuses the replay.
    final int contentPos = findContentInsertionOffset(page, recordCountInPage);
    if (spaceNeeded > page.getMaxContentSize() - contentPos)
      // The page filled up under concurrency: fall back to a full retry (which will pick a new page/slot).
      return false;

    page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, contentPos);
    if (positionInPage + 1 > recordCountInPage)
      page.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) (positionInPage + 1));

    final int sizeLen = page.writeNumber(contentPos, marker);
    page.writeByteArray(contentPos + sizeLen, body, 0, body.length);
    updatePageStatistics(page, page.getMaxContentSize() - contentPos, -spaceNeeded);
    return true;
  }

  /**
   * Reads the image (chunk size, next-chunk pointer, content: what follows the marker) of the chunk HEAD held by
   * {@code positionInPage}. The disjoint-slot merge uses it to take the final image of a slot this transaction inserted and
   * then grew past its page from the page the transaction wrote, as {@link #readPlainRecordBody} does for a plain record
   * (issue #11788).
   *
   * @return the image, or {@code null} when the slot is free or does not hold the head chunk of a record of its own, which
   * the caller turns into a refusal to merge.
   */
  public byte[] readHeadChunkImage(final BasePage page, final int positionInPage) {
    try {
      if (positionInPage >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return null;
      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0 || page.readNumber(recordPositionInPage) != FIRST_CHUNK)
        return null;
      return readChunkImage(page, recordPositionInPage + page.readNumberSize(recordPositionInPage));
    } catch (final IOException e) {
      // a page that cannot be read back cannot be replayed: the caller refuses the merge and the transaction retries
      LogManager.instance()
          .log(this, Level.FINE, "Cannot read back the head chunk in slot %d of page %s for the slot merge", e, positionInPage,
              page.getPageId());
      return null;
    }
  }

  /**
   * Creates multiple records from pre-serialized Binary buffers in a single operation.
   * <p>
   * #10746: a record goes where {@link #createRecord} would put it as long as that is a page that already exists - a free slot
   * a delete left on an older page, the room left on the last one - and through the same code, so the slot reservation, the
   * disjoint-slot merge and the free-space statistics see it like any other insert. From the first record that needs a new page
   * on, the rest is appended sequentially to pages this call opens, without the per-record search: once the allocator found no
   * room for one record it would find none for the next, so a bulk import into a bucket with no free space pays one search,
   * not one per record. This used to start on a brand-new page whatever the bucket held, so under an insert/delete churn of
   * small flushes the bucket grew by one page per flush while the room of the deleted records stayed empty.
   * <p>
   * A record larger than a page is written as a chunk chain by {@link #createRecordInternal(Binary, boolean)}: it cannot be
   * appended in one piece (the writer failed with "Cannot write outside the page space").
   *
   * @param buffers    array of pre-serialized record content (NOT including the size prefix)
   * @param from       start index in buffers array (inclusive)
   * @param to         end index in buffers array (exclusive)
   * @param ridsOut    output array for assigned RIDs (must have length >= to - from)
   */
  public void createRecordsBulk(final Binary[] buffers, final int from, final int to, final RID[] ridsOut) {
    // Enforce the per-type CREATE_RECORD ACL once for the whole bulk (a no-op when no principal is bound,
    // e.g. internal import or HA apply). The single-record createRecord() path checks this per record; the
    // bulk edge path (GraphBatch flush) previously skipped it, so an authenticated user with no createRecord
    // grant on this type could still write edges here once the request thread bound the principal
    // (defense-in-depth for GHSA-c23x-pqcj-7hfm).
    database.checkPermissionsOnFile(fileId, SecurityDatabaseUser.ACCESS.CREATE_RECORD);

    final TransactionContext tx = database.getTransaction();
    // the most an empty page holds: a record that needs more is a chunk chain
    final int maxRecordSpaceInPage = getPageSize() - BasePage.PAGE_HEADER_SIZE - contentHeaderSize;
    // The page the sequential append writes to: null while the records still go where createRecord puts them
    MutablePage currentPage = null;
    int recordPositionInPage = 0;
    int availablePositionIndex = 0;
    // where the append started on currentPage: what it took from the page is reported to the statistics once, when it leaves it
    int appendStartInPage = 0;

    try {
      for (int i = from; i < to; i++) {
        final Binary buffer = buffers[i];
        padRecord(buffer, MINIMUM_PADDED_RECORD_SIZE);

        final int actualSize = buffer.size();
        final int spaceNeeded = Binary.getNumberSpace(actualSize) + actualSize;

        if (currentPage != null && spaceNeeded > maxRecordSpaceInPage) {
          // A record no page holds in one piece goes to the allocator, which reads the record count of the page being appended
          // to (it is the last page of the file): the append writes it only when it leaves the page, so it leaves it first
          leaveAppendedPage(currentPage, availablePositionIndex, appendStartInPage, recordPositionInPage);
          currentPage = null;
        }

        if (currentPage == null) {
          final int pagesBefore = getTotalPages();
          final RID rid = createRecordInternal(buffer, false);
          ridsOut[i - from] = rid;

          final int pageNumber = (int) (rid.getPosition() / maxRecordsInPage);
          if (pageNumber >= pagesBefore && spaceNeeded <= maxRecordSpaceInPage && inFlightNewPages.get(pageNumber) == tx) {
            // THE ALLOCATOR HAD TO OPEN A PAGE: THE REST IS APPENDED, STARTING ON THAT ONE, WHICH NO OTHER TRANSACTION CAN USE
            currentPage = tx.getPageToModify(new PageId(database, file.getFileId(), pageNumber), pageSize, false);
            availablePositionIndex = currentPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
            recordPositionInPage = findContentInsertionOffset(currentPage, availablePositionIndex);
            appendStartInPage = recordPositionInPage;
          }
          continue;
        }

        // a record the allocator placed reached the point in createRecordInternal, one appended here reaches it now
        FailPoints.hit(FailPoints.BUCKET_CREATE_RECORD);

        if (availablePositionIndex >= maxRecordsInPage || recordPositionInPage + spaceNeeded > currentPage.getMaxContentSize()) {
          leaveAppendedPage(currentPage, availablePositionIndex, appendStartInPage, recordPositionInPage);
          currentPage = addNewPage();
          recordPositionInPage = contentHeaderSize;
          appendStartInPage = recordPositionInPage;
          availablePositionIndex = 0;
        }

        // Write the record offset in the record table, then the record size and content
        currentPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + availablePositionIndex * INT_SERIALIZED_SIZE, recordPositionInPage);
        final int sizeBytes = currentPage.writeNumber(recordPositionInPage, actualSize);
        currentPage.writeByteArray(recordPositionInPage + sizeBytes, buffer.getContent(), buffer.getContentBeginOffset(), actualSize);

        ridsOut[i - from] = new RID(file.getFileId(),
            ((long) currentPage.getPageId().getPageNumber()) * maxRecordsInPage + availablePositionIndex);

        recordPositionInPage += sizeBytes + actualSize;
        availablePositionIndex++;
      }

      if (currentPage != null)
        leaveAppendedPage(currentPage, availablePositionIndex, appendStartInPage, recordPositionInPage);

    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot add new records to the bucket '" + componentName + "'", e);
    }
  }

  /**
   * Closes the sequential append of {@link #createRecordsBulk} on a page: writes its record count, and tells the free-space
   * statistics what the append took from it, as one write that takes space (so it arms no gather, #9575). The room left on the
   * page is then listed like the room any other insert leaves (#10746): the next flush fills it before it opens a page.
   */
  private void leaveAppendedPage(final MutablePage page, final int recordCount, final int appendStart, final int appendEnd) {
    page.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) recordCount);
    if (appendEnd > appendStart)
      updatePageStatistics(page, page.getMaxContentSize() - appendStart, appendStart - appendEnd);
  }

  private boolean updateRecordInternal(final Record record, final RID rid, final boolean updatePlaceholderContent,
                                       final boolean discardRecordAfter) {
    // the content behind a placeholder pointer is rewritten by the update that already reached the point
    if (!updatePlaceholderContent)
      FailPoints.hit(FailPoints.BUCKET_UPDATE_RECORD);
    if (namesNoSlot(rid.getPosition()))
      throw new IllegalArgumentException("Cannot update a record with invalid RID");

    final Binary buffer = database.getSerializer().serialize(database, record);

    // A CONTENT record stores its size NEGATED, so a body shorter than MINIMUM_RECORD_SIZE would write a -1..-4 that
    // the marker namespace already owns, and one of exactly MINIMUM_RECORD_SIZE would write the -5 BOUNDARY every
    // reader excludes with a strict `<` (see that constant). Pad past both, exactly as createRecordInternal pads the
    // record it creates behind a new pointer. It matters on every write that gives such a slot its size back - the
    // in-place overwrite far below, and since #6286 the collapse of a content chain into this very shape.
    if (updatePlaceholderContent)
      padRecord(buffer, MINIMUM_RECORD_SIZE + 1);

    final int pageId = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);

    if (pageId >= pageCount.get()) {
      final int txPageCount = getTotalPages();
      if (pageId >= txPageCount)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);
    }

    try {
      final MutablePage page = database.getTransaction()
              .getPageToModify(new PageId(database, file.getFileId(), pageId), pageSize, false);
      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      if (positionInPage >= recordCountInPage)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

      int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage == 0)
        // DELETED RECORD (>= 24.1.1, IT WAS CLEANED CORRUPTED RECORD BEFORE)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

      final long[] recordSize = page.readNumberAndSize(recordPositionInPage);
      if (recordSize[0] == 0L)
        // DELETED
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

//      LogManager.instance()
//          .log(this, Level.SEVERE, "UPDATE %s pageV=%d content %s (threadId=%d)", rid, page.getVersion(), record.toJSON(), Thread.currentThread().threadId());

      // DISJOINT-SLOT MERGE (#5381, #5279): only an update that stays INSIDE this page - an overwrite of the same
      // size or smaller, or a growth the page can host by shifting the records that follow (the two branches far
      // below) - touches just this record's slot and thus commutes with concurrent writes to other slots on the
      // page. Every other update shape here (placeholder pointer or content, multi-page chunk, a record that has to
      // spill OUT of the page) changes more than this slot, so it poisons the page: the merge must never rebase it.
      final TransactionContext slotTx = database.getTransactionIfExists();
      final boolean slotMergeOn = slotTx != null && slotTx.isSlotMergeEnabled();
      // #5279: an edge-list segment is normally left to the edge-append merge, but a segment this transaction
      // CREATED (its slot is already tracked as an insert) has no committed image to append onto - the edge merge
      // cannot replay it and deliberately poisoned its page. The slot merge owns it instead: the whole chunk
      // content is ours, so re-applying the final image at the same free slot reproduces it exactly.
      final boolean slotInsertedHere = slotMergeOn && slotTx.isSlotTrackedAsInsert(fileId, pageId, positionInPage);
      // #9208: an edge-list segment rewritten on a page this transaction already EXCLUDED from the edge-append merge (an
      // edge removal, a relink) is no append any more, so that merge will never replay it. It is an in-place rewrite
      // of one slot like any other record's, whose replay is guarded by the pre-image comparison of that very slot:
      // a concurrent commit that changed the same segment is a true conflict, one that changed another slot is not.
      final boolean edgeSegmentRewrite = slotMergeOn && record.getRecordType() == EdgeSegment.RECORD_TYPE//
              && slotTx.isEdgeAppendPagePoisoned(fileId, pageId);
      final boolean slotCandidate = slotMergeOn && (isSlotMergeCandidate(record) || slotInsertedHere || edgeSegmentRewrite);
      // A NON-candidate update (an edge-list segment, owned by the edge-append merge) still modifies this page:
      // it must POISON the slot map, not stay invisible to it. Since super-node striping (#5156) a segments page
      // can also host a StripeDirectory - a slot-merge candidate - and a page carrying a tracked directory write
      // plus an untracked segment change would otherwise be slot-rebased from the directory write alone, silently
      // dropping this transaction's in-chunk appends. Mirrors the !isSlotMergeCandidate poison in createRecord.
      if (slotMergeOn && !slotCandidate)
        slotTx.poisonSlotRebasePage(fileId, pageId);

      // #5596: an in-chunk edge append is invisible to the slot map on purpose - the commutative edge-append merge
      // owns it - so the in-place rewrite of the segment below is declared covered by THAT merge instead. Only when
      // the append was really registered (TransactionContext.trackEdgeAppend) and the page is not already
      // excluded: a write to a segment nobody appended to (addAll, a bulk load) stays undeclared and can therefore
      // never be rebased away. A segment that DID receive tracked appends is declared as a whole, whatever else this
      // transaction changed in it: an append-plus-removal buffer looks exactly like an append-only one, so a removal
      // from such a segment is safe only because its writer excluded the page (EdgeLinkedList.updateRewrittenSegment,
      // #10375).
      final boolean edgeAppendReplayable = !slotCandidate && slotTx != null && slotTx.isEdgeAppendMergeEnabled()//
              && slotTx.isEdgeAppendTracked(rid) && !slotTx.isEdgeAppendPagePoisoned(fileId, pageId);

      boolean isPlaceHolder = false;
      if (recordSize[0] == RECORD_PLACEHOLDER_POINTER) {

        // FOUND A RECORD POINTED FROM A PLACEHOLDER
        final RID placeHolderContentRID = new RID(fileId, page.readLong((int) (recordPositionInPage + recordSize[1])));

        // #6141: this slot holds 8 bytes of pointer and the record's WHOLE content lives on another page - a page
        // this transaction pinned nothing on, and which the write below therefore reaches at its newest committed
        // version, under the commit lock. Neither the version check nor any pre-image check can see a concurrent
        // update of this record: both writers read the content page fresh and the second one used to win silently.
        // Comparing the content against the fingerprint taken when the record was taken for update
        // (TransactionContext.addUpdatedRecord) is what makes that conflict visible, and it is the only thing that
        // can - so this check is NOT conditional on any merge being enabled. Absent fingerprint = this update never
        // went through addUpdatedRecord (a commit-time replay), and there is no "before" to compare against.
        final Long capturedContent = slotTx == null ? null : slotTx.getOffPageFingerprint(rid);
        if (capturedContent != null && capturedContent != placeholderContentFingerprint(placeHolderContentRID))
          throw new ConcurrentModificationException(
                  "Record " + rid + " was modified by a concurrent transaction. Please retry the operation");

        if (updateRecordInternal(record, placeHolderContentRID, true, discardRecordAfter)) {
          // UPDATE PLACEHOLDER CONTENT, THE PLACEHOLDER POINTER STAY THE SAME. Nothing was written to THIS page, so
          // it is left exactly as this transaction found it - no poisoning (#6129): the content record's page is the
          // one that changed, and the nested call tracked or poisoned that one on its own. Poisoning here used to
          // cost the merge of a page whose only real change was some OTHER record this transaction updated.
          if (!discardRecordAfter)
            ((RecordInternal) record).setBuffer(buffer.getNotReusable());
          return true;
        }

        // DELETE OLD PLACEHOLDER, A NEW PLACEHOLDER WILL BE CREATED WITH ENOUGH SPACE
        deleteRecordInternal(placeHolderContentRID, true, false, false);

        // The slot is being turned from a placeholder POINTER back into a record, and the content record it pointed
        // to (on another page) has just been deleted: this is not a single-slot change, and the "pre-image" the
        // branches below would capture is the 8-byte pointer, not record content. Poison the page so no merge can
        // ever rebase this slot from it.
        if (slotCandidate)
          slotTx.poisonSlotRebasePage(fileId, pageId);

        recordSize[0] = LONG_SERIALIZED_SIZE;
        recordSize[1] = 1L;
      } else if (isChunkHead(recordSize[0])) {
        // #6196: a head chunk of either kind - a record of its own, or the CONTENT of a placeholder that no page could
        // host whole. Everything below treats the two identically (the chain, its region and its footprint are the
        // same) except the two places the difference is the whole point: the un-spill further down, which would have
        // to write back a marker this branch is not equipped to write, and the slot kind the merge is told.
        final boolean placeholderContentHead = recordSize[0] == FIRST_CHUNK_PLACEHOLDER_CONTENT;
        if (placeholderContentHead && !updatePlaceholderContent)
          // A CONTENT RECORD IS NOT UPDATABLE ON ITS OWN, exactly as the negated-size shape below is not.
          throw new RecordNotFoundException("Record " + rid + " not found", rid);

        // DISJOINT-SLOT MERGE (#6129): the head chunk of a multi-page record. It keeps its slot and its region on
        // THIS page - updateMultiPageRecord rewrites the chunk size, the pointer to the next chunk and the chunk
        // content, all inside the bytes the region covers - so the change this page sees is a single-slot write that
        // commutes with writes to every other slot, exactly like an in-place overwrite. Before this, a bucket whose
        // records had all outgrown their page serialized every writer on the page holding their heads.
        // #6163: the declared size may go UP as well as down inside that region, which is why the replay re-derives
        // the region from the committed page rather than refusing every head chunk longer than the one it finds.
        final int chunkHeaderPos = (int) (recordPositionInPage + recordSize[1]);
        final int chunkRegionEnd = headChunkRegionEnd(page, recordCountInPage, recordPositionInPage);
        // A slot this transaction CREATED cannot be a chunk head (writeMultiPageRecord poisons the page it spills
        // on), so there is no insert variant to keep here: refuse to track and let the page fall back to a retry.
        //
        // The chain fingerprint is the other half of the pre-image check, and it is not optional: the images tracked
        // below describe the head chunk ONLY, while the rest of the record lives on pages this transaction reads
        // fresh under the commit lock - so the page-version check cannot see a concurrent write to them either. A
        // transaction that rewrote this record past its head chunk would therefore be replayed over and silently
        // dropped. Comparing the chain against the fingerprint taken when the record was taken for update
        // (TransactionContext.addUpdatedRecord) is what rules that out; when they differ this falls back to what
        // happened before #6129 - the page is poisoned, and the version conflict a concurrent write to the record
        // always raises on it (it rewrites the head chunk too) sends the transaction to a retry.
        final boolean chunkRebasable = slotCandidate && !slotInsertedHere//
                && !slotTx.isSlotRebasePagePoisoned(fileId, pageId)//
                && slotTx.isChunkChainTailUnchanged(rid, chunkChainTailFingerprint(page, chunkHeaderPos));
        final byte[] chunkBaseImage = chunkRebasable ? readChunkImage(page, chunkHeaderPos) : null;
        if (chunkBaseImage == null && slotMergeOn)
          slotTx.poisonSlotRebasePage(fileId, pageId);

        // #6178: THE RECORD HAS SHRUNK BACK INSIDE THE REGION ITS OWN SLOT OWNS: UN-SPILL IT.
        //
        // Nothing used to do this, so a record that had spilled once stayed a chunk chain for the rest of its life -
        // 13 bytes of header for ever, every read and write on the chunk path, and check() reporting a multi-page
        // record that is not one. It is the exact mirror of the spill (SLOT_KIND_RECORD_SPILLED_TO_CHUNK), bounded by
        // the same rule #6163 sizes the head chunk with: the region, and not a byte more - shrinking is no licence to
        // take a neighbour's bytes.
        //
        // #6286: the CONTENT record of a placeholder collapses too, into the NEGATED size marker that says whose the
        // slot is. Which sign to write is decided by the FLAG and not by the marker found, and it has to be: a
        // database written before #6196 holds a content head still wearing the ambiguous FIRST_CHUNK, which the marker
        // cannot tell from a record's own - and collapsing THAT with a positive marker would make the placeholder's
        // content show up a second time as a document in its own right, which is #6196 all over again on a record that
        // had escaped it. The collapse of such a legacy head is therefore right, and it even ends the ambiguity for
        // good; what it cannot be is REPLAYED, because the two collapse kinds each name the one committed marker the
        // replay may write over and neither of them is FIRST_CHUNK-into-content. So it is handed no pre-image, which
        // is how it is told not to track, and the page is poisoned instead - but only if the collapse REALLY happened.
        // A legacy content head that stays a chain is the shape it always was, replayable under SLOT_KIND_FIRST_CHUNK
        // by the tracking further down, and poisoning it up front would have cost it that for nothing (PR review).
        final boolean legacyAmbiguousContentHead = updatePlaceholderContent && !placeholderContentHead;

        if (!updatePlaceholderContent)
          // #10859: a record collapsing back into its slot is written as a record created now is. The region is at
          // least a chunk header plus a byte, so the padding always fits it.
          padRecord(buffer, MINIMUM_PADDED_RECORD_SIZE);

        if (collapseChunkChainToRecord(rid, buffer, page, pageId, positionInPage, recordPositionInPage, chunkHeaderPos,
                chunkRegionEnd, legacyAmbiguousContentHead ? null : chunkBaseImage, updatePlaceholderContent, slotTx)) {
          // The slot changed and no tracked image accounts for it: a page rebased from some OTHER slot's write would
          // re-derive this one from the committed image and quietly resurrect the chain.
          if (legacyAmbiguousContentHead && slotMergeOn)
            slotTx.poisonSlotRebasePage(fileId, pageId);

          if (!discardRecordAfter)
            ((RecordInternal) record).setBuffer(buffer.getNotReusable());
          return true;
        }

        // #5596: the chunk-header and chunk-content writes below are what rebaseRecordOnPage re-does on the newer
        // committed page. Only THIS page's writes are declared: updateMultiPageRecord leaves the ones it makes to
        // the other pages of the chain undeclared, and poisons them.
        updateMultiPageRecord(rid, buffer, page, chunkHeaderPos,
                chunkBaseImage != null ? MutablePage.COVERAGE_SLOT_MERGE : 0, chunkRegionEnd);

        // updateMultiPageRecord may have poisoned this very page meanwhile (a continuation chunk of the chain landed
        // on it, or a chunk it freed lives on it): re-check before trusting the images.
        if (chunkBaseImage != null && !slotTx.isSlotRebasePagePoisoned(fileId, pageId)) {
          final byte[] chunkFinalImage = readChunkImage(page, chunkHeaderPos);
          if (chunkFinalImage != null)
            slotTx.trackRebasableUpdate(fileId, pageId, positionInPage, chunkBaseImage, chunkFinalImage,
                    placeholderContentHead ?
                            TransactionContext.SLOT_KIND_FIRST_CHUNK_PLACEHOLDER_CONTENT :
                            TransactionContext.SLOT_KIND_FIRST_CHUNK);
          else
            // The header no longer describes a chunk that fits the page: nothing here can be replayed safely.
            slotTx.poisonSlotRebasePage(fileId, pageId);
        }

        if (!discardRecordAfter)
          ((RecordInternal) record).setBuffer(buffer.getNotReusable());

        return true;

      } else if (recordSize[0] == NEXT_CHUNK) {
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

      } else if (recordSize[0] < RECORD_PLACEHOLDER_CONTENT) {
        if (!updatePlaceholderContent)
          throw new RecordNotFoundException("Record " + rid + " not found", rid);

        isPlaceHolder = true;
        recordSize[0] *= -1L;
      }

      if (!isPlaceHolder)
        // #10859: a record of its own keeps the slot it has, up to a pointer's footprint, however short its new content:
        // padded to that, an in-place overwrite never turns a slot that could host a pointer into one that cannot, and
        // a slot that already holds less (written before #10859) is never asked to grow for padding's sake alone.
        padRecord(buffer, (int) Math.min(MINIMUM_PADDED_RECORD_SIZE, recordSize[0]));

      final int bufferSize = buffer.size();
      if (bufferSize > recordSize[0]) {
        // UPDATED RECORD IS LARGER THAN THE PREVIOUS VERSION: MAKE ROOM IN THE PAGE IF POSSIBLE
        int lastRecordPositionInPage = getLastRecordPositionInPage(page, recordCountInPage);

        // #10700: the room a growth (and every rung of the spill below) is judged against is the page's free TAIL. The
        // bytes a shrink or a delete of this same transaction gave back are not in it: they are holes, packed only by
        // the compression the commit runs on the page afterwards. A page whose tail is gone (a spill sealed it) then
        // refused a 9-byte pointer while holding tens of KB of dead bytes, and every retry rebuilt the same page. So a
        // growth the tail cannot host packs the holes first. Only a page some write left unpacked can have any, which
        // keeps the walk off every other growth.
        if (!page.hasOnlyPackedWrites() && !growthFitsFreeTail(page, lastRecordPositionInPage, recordPositionInPage,
                recordSize, isPlaceHolder, buffer.size()) && packPageHoles(page, recordCountInPage)) {
          // Every offset past the first hole moved, and no tracked image of this page describes the move: the merges
          // re-derive a page from its committed image plus what was tracked, which would bring the holes back under
          // the growth that relied on them being gone.
          if (slotMergeOn)
            slotTx.poisonSlotRebasePage(fileId, pageId);
          if (slotTx != null)
            slotTx.poisonEdgeAppendPage(fileId, pageId);
          recordPositionInPage = getRecordPositionInPage(page, positionInPage);
          lastRecordPositionInPage = getLastRecordPositionInPage(page, recordCountInPage);
        }

        // DISJOINT-SLOT MERGE (#5279): growing a record INSIDE its own page changes only this record's content - the
        // records that follow merely move, and their new offsets are recomputed from the page itself - so the write
        // is replayable on a newer committed version of the page exactly like a same-or-smaller overwrite. Growth is
        // the normal update shape (a longer string, one more property), so leaving it out made concurrent updates of
        // unrelated records on one page conflict for good. The pre-image must be copied BEFORE the shift overwrites
        // it, but the tracking itself happens only if the growth really fits: spilling the record out of the page
        // (placeholder pointer or multi-page chunks) changes more than this slot and poisons the page.
        // #6129: a PLACEHOLDER CONTENT record grows here too. It is the same single-slot write - the pointer that
        // references it lives on ANOTHER page and is not touched by a growth that stays on this one, and its RID
        // (page+slot) does not move - so it is tracked with its own kind, which is what makes the replay put the
        // negative size marker back. A slot this transaction INSERTED is never a placeholder content record
        // (createRecordInternal poisons the page for those), hence no insert variant below.
        final boolean growRebasable = slotCandidate && !(isPlaceHolder && slotInsertedHere)//
                && !slotTx.isSlotRebasePagePoisoned(fileId, pageId);
        final byte[] growBaseBody;
        if (growRebasable && !slotInsertedHere) {
          growBaseBody = new byte[(int) recordSize[0]];
          page.readByteArray((int) (recordPositionInPage + recordSize[1]), growBaseBody, 0, growBaseBody.length);
        } else
          growBaseBody = null;

        // #5596: the in-page growth (the shift of the following records plus their recomputed offsets) is exactly
        // what rebaseRecordOnPage re-does on the newer committed page, so those bytes are covered by the slot merge.
        // A growth that does NOT fit writes nothing here and falls through to the spill branch below, undeclared.
        final int growCoverage = page.beginCoveredWrite(growRebasable ?
                MutablePage.COVERAGE_SLOT_MERGE :
                (edgeAppendReplayable ? MutablePage.COVERAGE_EDGE_APPEND_MERGE : 0));
        // #11788: a record this transaction inserted into a page it shares grows there only inside what the page still has
        // once the room promised to the other in-flight inserters is counted. The image the growth is measured against is
        // this transaction's own, which shows none of their records: grown by that measure, the replay found the committed
        // page full and the commit was refused, by transactions that had written no record of this one. A growth the page
        // cannot promise spills instead, and the head chunk it leaves keeps the footprint the insert reserved.
        final boolean growthPromised = !growRebasable || !slotInsertedHere//
                || !growthFitsFreeTail(page, lastRecordPositionInPage, recordPositionInPage, recordSize, isPlaceHolder, bufferSize)//
                || reserveGrowthOfInsert(slotTx, page, getPageOccupiedInBytes(page, lastRecordPositionInPage, recordPositionInPage,
                recordSize), growthAdditionalSpace(recordSize, isPlaceHolder, bufferSize));
        final boolean grown;
        try {
          grown = growthPromised && growRecordInPage(page, recordCountInPage, recordPositionInPage, lastRecordPositionInPage,
                  recordSize, isPlaceHolder, buffer.getContent(), buffer.getContentBeginOffset(), bufferSize);
        } finally {
          page.endCoveredWrite(growCoverage);
        }

        if (grown) {
          if (slotCandidate) {
            if (growRebasable) {
              if (growBaseBody != null)
                slotTx.trackRebasableUpdate(fileId, pageId, positionInPage, growBaseBody,
                        Arrays.copyOfRange(buffer.getContent(), buffer.getContentBeginOffset(),
                                buffer.getContentBeginOffset() + bufferSize),
                        isPlaceHolder ? TransactionContext.SLOT_KIND_PLACEHOLDER_CONTENT : TransactionContext.SLOT_KIND_RECORD);
              else
                // The slot holds a record CREATED by this transaction: there is no committed pre-image to diff
                // against, so it stays an insert whose final image the merge reads back from this page and re-writes
                // at the same free slot (#10661: no copy is kept).
                slotTx.trackRebasableInsert(fileId, pageId, positionInPage);
            } else
              slotTx.poisonSlotRebasePage(fileId, pageId);
          }

          if (LogManager.instance().isLoggable(this, Level.FINE))
            LogManager.instance()
                    .log(this, Level.FINE, "Updated record %s by allocating new space on the same page (%s threadId=%d)", null, rid, page,
                            Thread.currentThread().threadId());

        } else {
          // THE RECORD MUST SPILL OUT OF THE PAGE.
          if (isPlaceHolder) {
            // CANNOT CREATE A PLACEHOLDER OF PLACEHOLDER
            if (slotCandidate)
              slotTx.poisonSlotRebasePage(fileId, pageId);
            return false;
          }

          final int pageOccupiedInBytes = getPageOccupiedInBytes(page, lastRecordPositionInPage, recordPositionInPage,
                  recordSize);
          final int slotFootprint = (int) (recordSize[0] + recordSize[1]);
          final int freeTailInPage = page.getMaxContentSize() - pageOccupiedInBytes;
          // #11788: a record this transaction INSERTED into a page it shares and then grew past it, the shape of "insert
          // the row, then set its large property" in one transaction. It has no committed pre-image, so it stays an
          // insert, one whose final image is a chunk head: the replay writes that head into the same free slot of the
          // newer committed page, at the end of its content, as it does for a plain record.
          // A slot smaller than a chunk header takes the bytes it misses, from the tail or through the shift: more of the page
          // than the insert claimed, so they are promised like a growth in place, or the spill is not replayable and the
          // page is poisoned as it was before.
          final boolean insertSpill = growRebasable && slotInsertedHere && (slotFootprint >= MINIMUM_SPACE_FOR_FIRST_CHUNK
                  || reserveGrowthOfInsert(slotTx, page, pageOccupiedInBytes, MINIMUM_SPACE_FOR_FIRST_CHUNK - slotFootprint));
          int availableSpaceInCurrentPage = slotFootprint;
          // what the head chunk is given that the free-space statistics already count as the slot's
          int headChunkBytesOwned = slotFootprint;
          if (lastRecordPositionInPage == recordPositionInPage) {
            if (!insertSpill)
              // SINCE IT'S THE LAST RECORD IN THE PAGE, GET ALSO THE REST OF THE SPACE AVAILABLE IN THE PAGE
              availableSpaceInCurrentPage += freeTailInPage;
            else if (slotFootprint < MINIMUM_SPACE_FOR_FIRST_CHUNK && MINIMUM_SPACE_FOR_FIRST_CHUNK - slotFootprint < freeTailInPage) {
              // The head keeps the footprint the insert had, so the replay needs on the committed page exactly the room the
              // insert would have needed there, whatever concurrent commits appended meanwhile: a head that took this
              // page's tail would fit no page another transaction had written to, and the tail stays for other inserts.
              // Only a slot too small for a chunk header takes the bytes it misses.
              updatePageStatistics(page, freeTailInPage, slotFootprint - MINIMUM_SPACE_FOR_FIRST_CHUNK);
              availableSpaceInCurrentPage = MINIMUM_SPACE_FOR_FIRST_CHUNK;
              headChunkBytesOwned = MINIMUM_SPACE_FOR_FIRST_CHUNK;
            }
          }

          // #6149: the slot is too small to host a chunk header, which is the ONLY thing that still makes a record
          // spill into a placeholder - the pre-chunk mechanism, the one shape the disjoint-slot merge cannot replay
          // (the pointer rewrite changes two pages at once) and the one behind the silent lost update of #6141.
          // Reaching this branch means the page could not host the record's FULL new size, which says nothing about
          // the handful of bytes that separate a 9-byte slot from a chunk header: ask for them through the same
          // in-page shift a growth uses. The decision itself lives in slotEnlargementForChunkHead, shared with the
          // commit-time replay so the two cannot drift apart.
          final int slotEnlargement = slotEnlargementForChunkHead(MINIMUM_SPACE_FOR_FIRST_CHUNK,
                  availableSpaceInCurrentPage, freeTailInPage, lastRecordPositionInPage == recordPositionInPage);
          if (slotEnlargement > 0)
            availableSpaceInCurrentPage += slotEnlargement;

          // TODO: LOOK FOR 1/2 OF THE RECORD SIZE
          if (availableSpaceInCurrentPage < MINIMUM_SPACE_FOR_FIRST_CHUNK) {
            // #10617: the pointer is a marker plus an 8-byte position, more than the smallest slot holds (a record is
            // padded to MINIMUM_RECORD_SIZE only). Writing it into a smaller slot overwrote the start of the next
            // record, or ran past the content area when the slot was the page's last. Ask the page for the missing
            // bytes through the same in-page shift the chunk head uses.
            int pointerPositionInPage = recordPositionInPage;
            int pointerRoom = availableSpaceInCurrentPage;
            int pointerPageOccupiedInBytes = pageOccupiedInBytes;
            int pointerFreeTailInPage = freeTailInPage;
            int pointerEnlargement = slotEnlargementForChunkHead(PLACEHOLDER_POINTER_FOOTPRINT, pointerRoom,
                    pointerFreeTailInPage, lastRecordPositionInPage == recordPositionInPage);

            if (pointerEnlargement < 0) {
              // #10637: the page cannot spare the missing bytes as it stands, and it will not on a retry either - the
              // shape is a 6-8 byte slot on a page whose free tail is gone (typically taken by the head chunk of a
              // record that spilled). Have ANOTHER record of the page give them: a plain record big enough is moved
              // behind a placeholder pointer of its own, which releases its footprint minus the pointer's into the
              // free tail. One byte more than missing, so the arithmetic below holds whether this slot is the last
              // record of the page (the tail is part of its room) or not (the shift must leave a byte spare).
              // #10669: a page with no such plain record - its tail taken by the head chunk of a record that spilled -
              // has a CHUNK give them instead: its trailing content moves into a new continuation chunk.
              final int bytesNeeded = PLACEHOLDER_POINTER_FOOTPRINT - pointerRoom + 1;
              // #10859: and a page with neither has a placeholder's CONTENT record give them, or several records a part each.
              if (releaseBytesFromOtherRecords(page, recordCountInPage, positionInPage, bytesNeeded, recordSize)) {
                if (slotCandidate)
                  slotTx.poisonSlotRebasePage(fileId, pageId);

                // The records after the donor moved left, possibly this one too: re-derive the page from itself.
                pointerPositionInPage = getRecordPositionInPage(page, positionInPage);
                final int newLastRecordPositionInPage = getLastRecordPositionInPage(page, recordCountInPage);
                pointerPageOccupiedInBytes = getPageOccupiedInBytes(page, newLastRecordPositionInPage, pointerPositionInPage,
                        recordSize);
                pointerFreeTailInPage = page.getMaxContentSize() - pointerPageOccupiedInBytes;
                final boolean isLast = newLastRecordPositionInPage == pointerPositionInPage;
                pointerRoom = slotFootprint + (isLast ? pointerFreeTailInPage : 0);
                pointerEnlargement = slotEnlargementForChunkHead(PLACEHOLDER_POINTER_FOOTPRINT, pointerRoom,
                        pointerFreeTailInPage, isLast);
              }
            }

            // When no record of the page can give the bytes either, nothing at all is written.
            if (pointerEnlargement < 0)
              throw new DatabaseOperationException(
                      "Cannot update record " + rid + ": it no longer fits page " + pageId + " of bucket '" + componentName
                              + "', and its slot of " + pointerRoom + " bytes cannot host a placeholder pointer ("
                              + PLACEHOLDER_POINTER_FOOTPRINT + " bytes) with only " + pointerFreeTailInPage
                              + " bytes left free in the page and no other record of the page able to release them");

            // The slot becomes a placeholder POINTER to a record created on another page: two pages change together
            // and the slot stops holding record content at all, so no merge can replay it from this page alone.
            if (slotCandidate)
              slotTx.poisonSlotRebasePage(fileId, pageId);

            if (pointerEnlargement > 0) {
              // Declared under no coverage span: the poison above already keeps every merge off this page, shift
              // included, so unlike the chunk-head enlargement below there is no replay to reproduce it.
              shiftFollowingRecordsRight(page, recordCountInPage, pointerPositionInPage + slotFootprint,
                      pointerPageOccupiedInBytes, pointerEnlargement);
              updatePageStatistics(page, pointerFreeTailInPage, -pointerEnlargement);
            } else if (pointerRoom > slotFootprint && slotFootprint != PLACEHOLDER_POINTER_FOOTPRINT)
              // The LAST record of the page: the pointer ends where the page's content now ends, so the free tail moves
              // by the difference between the pointer and the slot it replaces - into the tail for a slot smaller than
              // a pointer, back out of it for a bigger one. Reported, so the free-space claim keeps describing the page.
              updatePageStatistics(page, pointerFreeTailInPage, slotFootprint - PLACEHOLDER_POINTER_FOOTPRINT);

            final int bytesWritten = page.writeNumber(pointerPositionInPage, RECORD_PLACEHOLDER_POINTER);

            final RID realRID = createRecordInternal(record, true, false);
            page.writeLong(pointerPositionInPage + bytesWritten, realRID.getPosition());

            if (LogManager.instance().isLoggable(this, Level.FINE))
              LogManager.instance()
                      .log(this, Level.FINE, "Updated record %s by allocating new space with a placeholder (%s threadId=%d)", null, rid,
                              page, Thread.currentThread().threadId());
          } else {
            // SPLIT THE RECORD IN CHUNKS AS LINKED LIST AND STORE THE FIRST PART ON CURRENT PAGE ISSUE https://github.com/ArcadeData/arcadedb/issues/332
            //
            // DISJOINT-SLOT MERGE (#6129): the record turns into a chunk HEAD without leaving its slot, and the bytes
            // written here never go past what the slot may use (its own footprint, plus the free tail of the page when
            // it is the last record). So this page's part of the spill is still a single-slot write - it just replaces
            // a plain record image with a chunk one, which is why it is tracked with its own kind. The continuation
            // chunks land on other pages, which writeMultiPageRecord poisons. Leaving this shape out was not a
            // one-off cost: a transaction whose spill loses the race retries and spills again, so on a contended page
            // the records that have to spill can starve instead of converging.
            final boolean spillRebasable = (growBaseBody != null || insertSpill) && !slotTx.isSlotRebasePagePoisoned(fileId, pageId);

            if (slotEnlargement > 0) {
              // #6149: make the slot reach the chunk-header minimum. Declared under the same coverage as the head
              // chunk itself: the replay of a spilled-to-chunk slot re-does this shift on the committed page.
              //
              // This span is deliberately CLOSED before writeMultiPageRecord opens its own, rather than left open
              // around both the way growRecordInPage wraps its shift and its write in one. The difference matters:
              // when the chunk chain comes back to this very page, writeMultiPageRecord writes a CONTINUATION chunk
              // onto it through inline record-table writes it does not wrap in a coverage span of their own - it
              // poisons the page instead. Those writes would inherit an outer span left open here and be declared
              // slot-merge replayable, which they are not. Do not merge the two spans.
              final int shiftCoverage = page.beginCoveredWrite(spillRebasable ? MutablePage.COVERAGE_SLOT_MERGE : 0);
              // #11925: the records that follow move right by exactly the bytes the head chunk below fills, as in
              // growRecordInPage, and the statistics are told the exact free tail right after: no hole is left.
              final boolean previousPackedWrite = page.beginPackedWrite();
              try {
                shiftFollowingRecordsRight(page, recordCountInPage, recordPositionInPage + slotFootprint,
                        pageOccupiedInBytes, slotEnlargement);
              } finally {
                page.endPackedWrite(previousPackedWrite);
                page.endCoveredWrite(shiftCoverage);
              }
              updatePageStatistics(page, freeTailInPage, -slotEnlargement);
            }

            // #6154: the slot's own footprint and the bytes the shift just claimed are already accounted for; the
            // rest of what the head chunk is given - the free tail, when this is the page's last record - is not.
            // A placeholder CONTENT record never reaches here: the "CANNOT CREATE A PLACEHOLDER OF PLACEHOLDER" branch
            // above returns first and has the caller delete and recreate it, which is where its chain is written.
            writeMultiPageRecord(rid, buffer, page, recordPositionInPage, availableSpaceInCurrentPage,
                    spillRebasable ? MutablePage.COVERAGE_SLOT_MERGE : 0,
                    headChunkBytesOwned + Math.max(slotEnlargement, 0), false);

            if (!spillRebasable) {
              if (slotMergeOn)
                slotTx.poisonSlotRebasePage(fileId, pageId);
            } else if (!slotTx.isSlotRebasePagePoisoned(fileId, pageId)) {
              // writeMultiPageRecord may have poisoned this very page meanwhile (a continuation chunk landed on it).
              final long[] chunkMarker = page.readNumberAndSize(recordPositionInPage);
              if (insertSpill) {
                // #11788: still an insert, and as for every insert no image is kept: the replay reads the head back from
                // this page (#10661)
                if (chunkMarker[0] == FIRST_CHUNK)
                  slotTx.trackRebasableInsertSpilledToChunk(fileId, pageId, positionInPage);
                else
                  slotTx.poisonSlotRebasePage(fileId, pageId);
              } else {
                final byte[] spillImage = chunkMarker[0] == FIRST_CHUNK ?
                        readChunkImage(page, (int) (recordPositionInPage + chunkMarker[1])) :
                        null;
                if (spillImage != null)
                  slotTx.trackRebasableUpdate(fileId, pageId, positionInPage, growBaseBody, spillImage,
                          TransactionContext.SLOT_KIND_RECORD_SPILLED_TO_CHUNK);
                else
                  slotTx.poisonSlotRebasePage(fileId, pageId);
              }
            }

            if (LogManager.instance().isLoggable(this, Level.FINE))
              LogManager.instance().log(this, Level.FINE,
                      "Updated record %s by splitting it in multiple chunks to be saved in multiple pages (%s threadId=%d)", null, rid,
                      page, Thread.currentThread().threadId());
          }
        }
      } else {
        // UPDATED RECORD CONTENT IS NOT LARGER THAN PREVIOUS VERSION: OVERWRITE THE CONTENT
        // CREATE A HOLE (REMOVED LATER BY COMPRESS-PAGE)

        // DISJOINT-SLOT MERGE (#5381): a plain in-place overwrite of a single record - the rebasable case (e.g.
        // the vertex edge-list head-pointer flip on super-node insertion). Capture the pre-image BEFORE writing:
        // at commit it lets the rebase tell a false page conflict (concurrent write to ANOTHER slot) from a true
        // one (a concurrent write to THIS record). #6129: placeholder CONTENT is rebasable here too - the pointer
        // that references it is on another page and stays untouched - it is just tracked with its own kind so the
        // replay writes the negative size marker back.
        final boolean slotTracked = slotCandidate && !(isPlaceHolder && slotInsertedHere)//
                && !slotTx.isSlotRebasePagePoisoned(fileId, pageId);
        // The bytes the slot held, when the pre-image below copied them: what a same-size overwrite is diffed against
        byte[] storedBody = null;
        if (slotCandidate) {
          // Skip the pre-image + final-image copies on a page that is already poisoned (they would be discarded).
          if (slotTracked) {
            if (slotInsertedHere)
              // The slot holds a record CREATED by this transaction: it stays an insert (there is no committed
              // pre-image to diff against), and its final image is the one this write leaves on the page, read back
              // by the merge only if the page conflicts (#10661) - so no image is copied at all.
              slotTx.trackRebasableInsert(fileId, pageId, positionInPage);
            else {
              final byte[] finalBody = Arrays.copyOfRange(buffer.getContent(), buffer.getContentBeginOffset(),
                      buffer.getContentBeginOffset() + bufferSize);
              final byte[] baseBody = new byte[(int) recordSize[0]];
              page.readByteArray((int) (recordPositionInPage + recordSize[1]), baseBody, 0, baseBody.length);
              storedBody = baseBody;
              slotTx.trackRebasableUpdate(fileId, pageId, positionInPage, baseBody, finalBody,
                      isPlaceHolder ? TransactionContext.SLOT_KIND_PLACEHOLDER_CONTENT : TransactionContext.SLOT_KIND_RECORD);
            }
          } else
            slotTx.poisonSlotRebasePage(fileId, pageId);
        }

        // #5596: the overwrite of ONE record's size marker and content is what the slot merge replays (or, for a
        // tracked in-chunk edge append, what the edge-append merge re-derives). Declare exactly those bytes.
        final int previousCoverage = page.beginCoveredWrite(slotTracked ?
                MutablePage.COVERAGE_SLOT_MERGE :
                (edgeAppendReplayable ? MutablePage.COVERAGE_EDGE_APPEND_MERGE : 0));
        final long footprintBefore = recordSize[0] + recordSize[1];
        // #9483: an overwrite of the same footprint moves nothing and frees nothing, so it cannot leave a hole. A
        // shorter one does, and stays undeclared. footprintBefore is what the read side calls a footprint (content plus
        // size marker, see recordFootprint), which is what the comparison below must keep meaning. The declaration spans
        // exactly the two writes below - the size marker and the content - and nothing that could move bytes may ever
        // be added between begin and end.
        final long sizeMarker = isPlaceHolder ? -1L * bufferSize : bufferSize;
        final boolean packedOverwrite = bufferSize + Binary.getNumberSpace(sizeMarker) == footprintBefore;
        final boolean previousPackedWrite = packedOverwrite && page.beginPackedWrite();
        try {
          // An overwrite of the same footprint that the pre-image above can be compared with writes only the bytes that differ: the
          // first edge of a vertex changes the 12 bytes of one head pointer of a 4.5 KB record, and the page, the write-ahead log and
          // the replicas had all been handed the whole record. The size marker is the same value (equal footprints mean equal sizes),
          // so it is not written either. The page ends up byte for byte what the whole write left, and a record that differs nowhere
          // is written whole as before.
          int writeFrom = 0;
          int writeTo = bufferSize;
          final byte[] bodyBytes = buffer.getContent();
          final int bodyBegin = buffer.getContentBeginOffset();
          if (packedOverwrite && storedBody != null && storedBody.length == bufferSize) {
            final int first = Arrays.mismatch(storedBody, 0, bufferSize, bodyBytes, bodyBegin, bodyBegin + bufferSize);
            if (first >= 0) {
              int last = bufferSize - 1;
              while (storedBody[last] == bodyBytes[bodyBegin + last])
                --last;
              writeFrom = first;
              writeTo = last + 1;
            }
          }
          if (writeFrom > 0 || writeTo < bufferSize)
            recordSize[1] = Binary.getNumberSpace(sizeMarker);
          else
            recordSize[1] = page.writeNumber(recordPositionInPage, sizeMarker);
          final int recordContentPositionInPage = (int) (recordPositionInPage + recordSize[1]);
          page.writeByteArray(recordContentPositionInPage + writeFrom, bodyBytes, bodyBegin + writeFrom, writeTo - writeFrom);
        } finally {
          if (packedOverwrite)
            page.endPackedWrite(previousPackedWrite);
          page.endCoveredWrite(previousCoverage);
        }

        // #6396: an overwrite that is SHORTER than what the slot held gives those bytes back, and - like the delete,
        // and for the same reason (#6339) - says nothing about them: telling the statistics would cost the
        // slot-table scan this branch exists to avoid, since only the LAST record of a page moves its free tail and
        // nothing here knows whether this is it. The compression the commit runs measures the packed page anyway. A
        // same-size overwrite (the edge-append rewrite, a property changed in place) moves nothing and leaves the
        // claim exactly as it was.
        if (bufferSize + recordSize[1] < footprintBefore)
          freedWithoutClaiming(page);

        if (LogManager.instance().isLoggable(this, Level.FINE))
          LogManager.instance()
                  .log(this, Level.FINE, "Updated record %s with the same size or less as before (%s threadId=%d)", null, rid, page,
                          Thread.currentThread().threadId());
      }

      if (!discardRecordAfter)
        ((RecordInternal) record).setBuffer(buffer.getNotReusable());

      return true;

    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on update record " + rid, e);
    }
  }

  /**
   * Structurally walks the chunk chain of a multi-page record WITHOUT MVCC version validation to detect a broken
   * chain: a continuation pointer to an out-of-range page, a slot that was cleaned, or a marker that is no longer
   * {@link #NEXT_CHUNK}. Used by {@link #check(int, boolean)}, which otherwise validates only the first chunk's
   * on-page size and would never notice a broken chain. Never throws.
   * <p>
   * Returns a short human-readable reason when the chain is broken, and {@code null} when it could not be PROVED
   * broken - which covers both a chain that walks cleanly and one whose walk hit an I/O fault. Every caller reads
   * the two the same way (leave the record alone), and conflating them is deliberate: an I/O fault is not evidence
   * of anything about the record, and since #6258 a confirmed break costs the record its retries and sends the
   * operator to {@code CHECK DATABASE FIX}, which deletes it.
   * <p>
   * The line between the two is drawn by TYPE and not by where a {@code try} sits (#6282): a page that cannot be
   * loaded, or any other {@link IOException}, proves nothing; a {@link PageCorruptionException} - a page that read
   * fine and whose bytes are nonsense - is a break, exactly like the marker and range checks in the walk itself.
   *
   * @param fromNewestCommitted reads the continuation pages straight from the {@link PageManager} instead of through
   *                            the transaction, so the walk sees the newest committed image rather than whatever this
   *                            transaction has pinned. What {@link #confirmBrokenChunkChain} needs (#6258); the
   *                            structural probes that answer for THIS transaction's view pass {@code false}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private String findBrokenChunkChain(final RID rid, final BasePage firstPage, final int firstRecordPositionInPage,
                                      final boolean fromNewestCommitted) {
    return findBrokenChunkChain(rid, firstPage, firstRecordPositionInPage, fromNewestCommitted, new ChunkChainWalk());
  }

  /**
   * @param walk collects the continuation chunks this walk went through, and records whether it reached a conclusion.
   *             The walk needs the set anyway - it is its loop detector - so a caller asking which chunks the record
   *             reaches (#6294) costs nothing beyond keeping it (see {@link ChunkChainWalk}). Reset by this method,
   *             so one instance can be reused across a whole {@link #check} pass.
   */
  private String findBrokenChunkChain(final RID rid, final BasePage firstPage, final int firstRecordPositionInPage,
                                      final boolean fromNewestCommitted, final ChunkChainWalk walk) {
    walk.reset();
    try {
      BasePage chunkPage = firstPage;
      int chunkPositionInPage = firstRecordPositionInPage;
      long[] chunkHeader = firstPage.readNumberAndSize(firstRecordPositionInPage); // [FIRST_CHUNK, headerBytes]
      final int totalPages = getReadablePageCount();

      // Exact loop detection: a chain can legitimately hold more chunks than the bucket has pages (chunk slots can
      // share pages after chain reuse/fragmentation), so any count-based heuristic risks a false positive - fatal
      // here, because check(fix) DELETES the record it flags. Revisiting a continuation pointer is the only certain
      // loop signal.
      final LongHashSet visitedPointers = walk.chunks;

      for (int chunkId = 0; ; ++chunkId) {
        // The chunk has to describe itself legally before its continuation pointer means anything (PR review). A
        // size that runs past the end of the page's content area - or a negative one - is the same provable
        // corruption the reader meets as an exception out of getImmutableView, and without this the walk followed
        // the pointer, reached the end of a chain of nonsense and reported it CLEAN: loadMultiPageRecord could then
        // never confirm the break, so a record with a corrupt chunk size spent its whole retry budget and was
        // reported as contention. Same bound, in the same words, as offPageContentFingerprint and chunkFootprint.
        final int chunkHeaderPosition = (int) (chunkPositionInPage + chunkHeader[1]);
        if (!chunkImageFitsPage(chunkPage, chunkHeaderPosition, chunkPage.readInt(chunkHeaderPosition))) {
          // NOT A FAILED HOP: the chunk this walk is STANDING on is malformed, so there is no pointer to name.
          //
          // The delete path never reads sizes, and deliberately so rather than by omission (PR review round 4 asked
          // for this scope to be stated rather than left implicit): the size field sits BESIDE the continuation
          // pointer, not in front of it, so a chain whose only fault is a declared size still walks perfectly - the
          // delete finds every chunk, frees every slot and simply succeeds. There is nothing there to name and
          // nothing to retry, which is what BucketChunkChainTest.BrokenChainDeleteAndProbe pins from the other side.
          //
          // The one shape where the two walks disagree is a bad size AND a bad pointer: this walk stops at the size,
          // the delete stops at the pointer, the hops do not match and the confirmation declines. That fails SAFE -
          // the delete keeps its retryable exception, and CHECK DATABASE FIX force-deletes on its own detection,
          // which does read sizes. Aligning the two indices would buy that shape a permanent verdict at the cost of
          // more index bookkeeping in the code that has already been the source of most of this issue's mistakes.
          walk.brokenAtChunk = chunkId;
          walk.brokenAtPointer = NO_NEXT_CHUNK;
          return "invalid chunk size at chunk " + chunkId;
        }

        final long nextChunkPointer = decodeNextChunkLink(chunkPage.readLong(chunkHeaderPosition + INT_SERIALIZED_SIZE));
        if (nextChunkPointer == NO_NEXT_CHUNK) {
          // REACHED THE LAST CHUNK CLEANLY. The break location is cleared rather than left pointing at the last
          // SUCCESSFUL hop: both current consumers read it only after a reason came back, but a documented invariant
          // that the code does not keep is a trap for the next one (PR review).
          walk.brokenAtChunk = -1;
          walk.brokenAtPointer = NO_NEXT_CHUNK;
          return null;
        }

        // FROM HERE UNTIL THE NEXT LAP, ANY FAILURE - RETURNED OR THROWN - HAPPENED FOLLOWING THIS HOP. Recorded up
        // front rather than at each exit because a corrupt slot offset leaves through an exception, and the catch
        // that answers for it is outside the loop and cannot see these (#6282).
        walk.brokenAtChunk = chunkId;
        walk.brokenAtPointer = nextChunkPointer;

        if (!visitedPointers.add(nextChunkPointer))
          return "chain loop detected at chunk " + chunkId;

        final int nextPageId = (int) (nextChunkPointer / maxRecordsInPage);
        final int nextPositionInPage = (int) (nextChunkPointer % maxRecordsInPage);
        if (nextPageId >= totalPages)
          return "next chunk pointer out of range at chunk " + chunkId;

        final PageId nextPageIdentity = new PageId(database, file.getFileId(), nextPageId);
        try {
          chunkPage = fromNewestCommitted ?
                  database.getPageManager().getImmutablePage(nextPageIdentity, pageSize, false, true) :
                  database.getTransaction().getPage(nextPageIdentity, pageSize);
        } catch (final IOException e) {
          // A page that cannot be LOADED AT ALL is an I/O fault, not a broken chain, and must not be answered as one
          // - the line #6217 drew for validateChainRead, which this walk had not been held to (code review on #6258).
          // It matters more here than it used to: since #6258 a confirmed break is a PERMANENT verdict that stops the
          // retries and tells the operator to run CHECK DATABASE FIX, which deletes the record. One bad read of a
          // healthy record must not reach that conclusion, and the callers all read null as "cannot prove a break":
          // this walk retries, the tolerant delete keeps its retry semantics, and check() reports nothing to fix.
          LogManager.instance().log(this, Level.FINE,
                  "Unable to load page %s while walking the chunk chain of %s", e, nextPageIdentity, rid);
          walk.incomplete = true;
          walk.brokenAtChunk = -1;
          return null;
        }

        if (chunkPage == null) {
          // Defensive: neither page source answers null while it is allowed to materialise a missing page. A null
          // here would still not be proof of a broken chain, so it must not be reported as one.
          walk.incomplete = true;
          walk.brokenAtChunk = -1;
          return null;
        }

        chunkPositionInPage = getRecordPositionInPage(chunkPage, nextPositionInPage);
        if (chunkPositionInPage == 0)
          return "chunk slot cleaned at chunk " + chunkId;

        chunkHeader = chunkPage.readNumberAndSize(chunkPositionInPage);
        if (chunkHeader[0] != NEXT_CHUNK)
          return "unexpected marker at chunk " + chunkId;
      }
    } catch (final PageCorruptionException e) {
      // THE PAGE WAS READ, ITS CONTENTS ARE NONSENSE: a proven break, and the only shape of IOException that is one.
      // Caught BEFORE the IOException arm below - and the compiler enforces that ordering, which is precisely the
      // point of giving this condition a type of its own (#6282, item 3).
      walk.incomplete = true;
      return "corrupt page content walking the chain: " + e.getMessage();
    } catch (final IOException e) {
      // THE OPPOSITE MEANING, a few lines from the one above: the disk failed, so nothing whatsoever is proved about
      // the record. Answering a break here is what #6258's third review round caught at the page LOAD, and until the
      // corrupt-offset case above got its own type this arm could not be written without swallowing it too.
      LogManager.instance().log(this, Level.FINE, "I/O error while walking the chunk chain of %s", e, rid);
      walk.incomplete = true;
      walk.brokenAtChunk = -1;
      return null;
    } catch (final Exception e) {
      // What is left is the unchecked family the page accessors raise for an offset that leaves the page
      // (IndexOutOfBounds / IllegalArgument / BufferUnderflow, depending on which one caught it first), which is the
      // same "provably bad bytes" signal BucketIterator reads them as. Reported as a break, which is what this has
      // always answered and what {@code check(fix)} deletes the record on. But NOT as a walk that reached a
      // conclusion: the caller that reasons about REACHABILITY is told the walk is incomplete and fails closed - the
      // chunks past this point are not proof of an orphan, and freeing them on this evidence would be unrecoverable
      // (PR review). The two shapes that are NOT bad bytes now leave through their own arms above.
      walk.incomplete = true;
      return "error walking chain: " + e.getMessage();
    }
  }

  /**
   * DIAGNOSTIC structural probe: does the chunk chain of {@code rid} walk cleanly against the NEWEST COMMITTED image
   * of its pages? Unlike {@link #loadMultiPageRecord} this walk ignores page versions, so a version race on a chain
   * that still walks is not reported as a break. Any failure to probe (including a record that is not multi-page, or
   * is already gone) conservatively returns {@code false}.
   * <p>
   * <b>Never use this as the verdict that force-deletes a record</b>, which is what it was written for and what
   * every caller of it did until #6282. It is the WEAKER of the two questions #6258 asks: a commit publishes its
   * pages one at a time and readers take no lock, so an independently loaded set of newest images can be a chain
   * caught HALF-PUBLISHED, and this walk reports it broken. {@link #confirmBrokenChunkChain} rules that out by
   * following the broken walk with a second question - are the chunks the read consumed still, byte for byte, the
   * ones the committed image holds - and {@link #confirmBrokenChunkChainOnDelete} rules it out by requiring the
   * committed image to fail at the SAME hop, to the SAME target, the delete itself failed at. This has neither a
   * read nor a hop to compare against, so it can rule out nothing; a caller that force-deletes on it deletes a
   * healthy record, skips its index cleanup and orphans its continuation chunks.
   * <p>
   * The callers that used to consult it now take the loader's or the delete's own confirmed verdict
   * ({@link BrokenChunkChainException}) and retry on anything weaker. What is left for this is what its name says:
   * answering the question, for {@code CHECK DATABASE}-shaped diagnostics and for tests.
   * <p>
   * It judges from the NEWEST COMMITTED image of every page and not from the caller's transaction (#6282, item 2).
   * The distinction is invisible under {@code READ_COMMITTED}, which pins nothing, and load-bearing under
   * {@code REPEATABLE_READ}: a transaction that has already walked these pages holds them pinned, so a chain a
   * concurrent commit has since REWRITTEN still presents as broken in the pinned image while walking cleanly in the
   * committed one. What the answer is used for is what makes that unacceptable rather than merely imprecise - every
   * caller escalates a {@code true} to a FORCE delete, and {@code check(fix)} deletes the record it flags, so a
   * false positive here removes a healthy record. The walk it delegates to is the one #6258 already built to confirm
   * a break authoritatively on the read path.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public boolean isChunkChainBroken(final RID rid) {
    try {
      return findBrokenChunkChainInNewestCommitted(rid) != null;
    } catch (final Exception e) {
      // CANNOT PROVE ANYTHING - INCLUDING AN I/O FAULT, WHICH MUST NEVER BECOME A LICENCE TO FORCE-DELETE
      LogManager.instance().log(this, Level.FINE, "Unable to probe the chunk chain of %s", e, rid);
      return false;
    }
  }

  private void deleteRecordInternal(final RID rid, final boolean deletePlaceholderContent, final boolean deleteChunks,
      final boolean force) {
    // once per record deleted: not again for the placeholder content or the chunks the delete frees, nor for a corrupted slot
    // CHECK DATABASE FIX clears (it passes both flags)
    if (!deletePlaceholderContent && !deleteChunks)
      FailPoints.hit(FailPoints.BUCKET_DELETE_RECORD);
    // A negative position names no record: its slot index falls in the page header, and zeroing it wiped the record count of
    // the page, so every record of the page was gone while the delete reported success
    if (namesNoSlot(rid.getPosition()))
      throw new RecordNotFoundException("Record " + rid + " not found", rid);
    final int pageId = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);

    // DISJOINT-SLOT MERGE (#5381, #5569): whether this delete is a pure single-slot change depends on the record's
    // marker, which is only known further down once the page has been read - so the poison lives in each non-plain
    // branch below (placeholder pointer or content, chunk chain, corrupted slot, and the error fallback) instead of
    // here. A plain in-place record is deleted by zeroing its slot-table entry (plus the optional content wipe-out),
    // which commutes with writes to every other slot exactly like an insert or an in-page update.
    final TransactionContext slotTx = database.getTransactionIfExists();
    final boolean slotMergeOn = slotTx != null && slotTx.isSlotMergeEnabled();

    // EDGE-APPEND MERGE: that merge re-derives the page from its committed image plus the tracked appends alone, so
    // a delete left on a page which also received a tracked append would be dropped at rebase time. Freeing a slot
    // is not an append: exclude the page from it, whatever the record shape turns out to be.
    if (slotTx != null)
      slotTx.poisonEdgeAppendPage(fileId, pageId);

    // #5596: the merges this delete's page writes may be replayed by. Raised to COVERAGE_SLOT_MERGE only once the
    // record turns out to be a plain in-place one whose delete really was tracked; every other shape leaves it 0, so
    // the writes stay undeclared and no merge can re-derive the page from them.
    int deleteCoverage = 0;

    database.getTransaction().removeRecordFromCache(rid);

    if (pageId >= pageCount.get()) {
      final int txPageCount = getTotalPages();
      if (pageId >= txPageCount)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);
    }

    MutablePage page = null;
    try {
      page = database.getTransaction().getPageToModify(new PageId(database, file.getFileId(), pageId), pageSize, false);

      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      if (positionInPage >= recordCountInPage)
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

      final int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      if (recordPositionInPage < 1)
        // CLEANED CORRUPTED RECORD
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

      // AVOID DELETION OF CONTENT IN CORRUPTED RECORD
      if (recordPositionInPage < page.getContentSize()) {
        // ALLOCATION-FREE: ONCE PER DELETED RECORD AND PER CHUNK OF ITS CHAIN (#10656)
        long recordSize = page.readNumber(recordPositionInPage);
        int recordHeaderSize = page.readNumberSize(recordPositionInPage);
        if (recordSize == 0)
          // ALREADY DELETED
          throw new RecordNotFoundException("Record " + rid + " not found", rid);

        if (recordSize == RECORD_PLACEHOLDER_POINTER) {
          // The slot holds an 8-byte pointer, and the content record it points to lives on ANOTHER page: not a
          // single-slot change, so the page can never be slot-rebased from this transaction's writes alone.
          if (slotMergeOn)
            slotTx.poisonSlotRebasePage(fileId, pageId);

          // FOUND PLACEHOLDER POINTER: DELETE THE PLACEHOLDER CONTENT FIRST
          final RID placeHolderContentRID = new RID(fileId, page.readLong((int) (recordPositionInPage + recordHeaderSize)));
          try {
            deleteRecordInternal(placeHolderContentRID, true, false, force);
          } catch (RecordNotFoundException e) {
            // PARTIAL RECORD NOT FOUND
          }

        } else if (isChunkHead(recordSize)) {
          // The record continues on other pages through a chunk chain: freeing it touches more than this slot.
          if (slotMergeOn)
            slotTx.poisonSlotRebasePage(fileId, pageId);

          // #6196: the head of a placeholder's CONTENT is freed by the same chain walk, but only on behalf of the
          // pointer that references it - a direct delete of it is refused exactly as it is for the negated-size shape
          // further down, which is what keeps a caller from leaving a pointer dangling.
          if (recordSize == FIRST_CHUNK_PLACEHOLDER_CONTENT && !deletePlaceholderContent)
            throw new RecordNotFoundException("Record " + rid + " not found", rid);

          // 1ST CHUNK: DELETE ALL THE CHUNKS
          MutablePage chunkPage = page;
          int chunkRecordPositionInPage = recordPositionInPage;
          for (int chunkId = 0; ; ++chunkId) {
            final long nextChunkPointer = decodeNextChunkLink(chunkPage.readLong(
                    (int) (chunkRecordPositionInPage + recordHeaderSize + INT_SERIALIZED_SIZE)));

            if (nextChunkPointer == NO_NEXT_CHUNK)
              // LAST CHUNK
              break;

            // READ THE NEXT CHUNK
            final int chunkPageId = (int) (nextChunkPointer / maxRecordsInPage);
            final int chunkPositionInPage = (int) (nextChunkPointer % maxRecordsInPage);

            // Resolve the next chunk. A broken link (out-of-range pointer, a slot that was cleaned, or a marker that
            // is no longer NEXT_CHUNK) means the chain cannot be walked. Without force the record is left alone, so a
            // half-freed chain is never left behind - as WHICH exception, see the confirmation below. With force
            // (admin repair) the walk stops here instead: the head slot is still freed below, and the chunks past
            // this break are orphaned - a bounded space leak that the orphaned-chunk sweep of check(fix) reclaims
            // (#6294), which is the only thing that does: compaction re-flows LIVE slots, and an orphaned chunk
            // still has one.
            String chainProblem = null;
            try {
              if (chunkPageId >= getReadablePageCount())
                chainProblem = "next chunk pointer out of range";
              else {
                chunkPage = database.getTransaction()
                        .getPageToModify(new PageId(database, file.getFileId(), chunkPageId), pageSize, false);
                chunkRecordPositionInPage = getRecordPositionInPage(chunkPage, chunkPositionInPage);
                if (chunkRecordPositionInPage == 0)
                  chainProblem = "chunk slot was cleaned";
                else {
                  recordSize = chunkPage.readNumber(chunkRecordPositionInPage);
                  recordHeaderSize = chunkPage.readNumberSize(chunkRecordPositionInPage);
                  if (recordSize != NEXT_CHUNK)
                    chainProblem = "chunk marker is not NEXT_CHUNK";
                }
              }
            } catch (final PageCorruptionException e) {
              // The page read fine and its bytes are nonsense: a STRUCTURAL problem exactly like the three above,
              // and one no retry can resolve. It used to leave here as a plain IOException, which the arm below
              // rethrew to a caller with no way to tell it from a disk that had just failed (#6282, item 3).
              chainProblem = "corrupt chunk slot: " + e.getMessage();
            } catch (final IOException e) {
              if (!force)
                throw e;
              chainProblem = "error reading chunk: " + e.getMessage();
            }

            if (chainProblem != null) {
              if (!force) {
                // CORRUPTION IS NOT CONTENTION (#6258), and until #6282 this path said otherwise: it raised the
                // #4932 retry signal for a chain it had just positively identified as structurally broken, costing
                // the caller a full round of transactions before it gave up and forcing five call sites to walk the
                // chain a SECOND time just to find out which of the two they were holding.
                final String confirmed = confirmBrokenChunkChainOnDelete(rid, chunkId, nextChunkPointer);
                if (confirmed != null)
                  throw new BrokenChunkChainException(
                          "Multi-page record " + rid + " has a broken chunk chain at chunk " + chunkId + " ("
                                  + chainProblem + (confirmed.equals(chainProblem) ?
                                  "" :
                                  "; the committed image reports: " + confirmed)
                                  + "): the record is corrupted and cannot be deleted. Run CHECK DATABASE FIX to "
                                  + "repair it, or enable " + GlobalConfiguration.DELETE_TOLERATE_BROKEN_CHAIN.getKey()
                                  + " to force the delete through");

                // Chunk was modified/removed by a concurrent operation - signal retry (#4932)
                throw new ConcurrentModificationException(
                        "Multi-page record " + rid + " chunk " + chunkId + " was modified concurrently. Please retry");
              }

              LogManager.instance().log(this, Level.WARNING,
                      "Force-deleting multi-page record %s with a broken chunk chain at chunk %d (%s); orphaned chunks (if "
                              + "any) are reclaimed by CHECK DATABASE FIX.", rid, chunkId, chainProblem);
              break;
            }

            try {
              deleteRecordInternal(new RID(fileId, nextChunkPointer), false, true, force);
            } catch (RecordNotFoundException e) {
              // PARTIAL RECORD NOT FOUND
            }
          }

        } else if (recordSize == NEXT_CHUNK) {
          // A continuation chunk of a record whose head lives elsewhere: part of a multi-page structure.
          if (slotMergeOn)
            slotTx.poisonSlotRebasePage(fileId, pageId);

          if (!deleteChunks)
            // CANNOT DELETE A CHUNK DIRECTLY
            throw new RecordNotFoundException("Record " + rid + " not found", rid);

        } else if (recordSize < RECORD_PLACEHOLDER_CONTENT) {
          // Placeholder CONTENT: it is reachable only through a pointer on another page, so rebasing this page in
          // isolation would leave that pointer dangling.
          if (slotMergeOn)
            slotTx.poisonSlotRebasePage(fileId, pageId);

          if (!deletePlaceholderContent)
            // CANNOT DELETE A PLACEHOLDER DIRECTLY
            throw new RecordNotFoundException("Record " + rid + " not found", rid);
        } else if (recordSize > 0) {
          // PLAIN IN-PLACE RECORD: the delete is a single-slot change (zero the slot-table entry, optionally wipe the
          // content), so it commutes with concurrent writes to the other slots of the page and can be replayed on the
          // newer committed version at commit time (#5569). The pre-image must be captured BEFORE the wipe-out below,
          // and lets the replay tell a false page conflict from a concurrent write to THIS record.
          if (slotMergeOn) {
            // #9208: an edge-list segment is no exception. Appends to it are owned by the edge-append merge, but this
            // delete has just excluded the page from that merge (see the top of the method), so the two mechanisms
            // cannot rebase the same page, and a segment freed in place is the same single-slot change as any
            // other plain record's. What an earlier append of this transaction wrote on the page stays undeclared
            // for the slot merge (and poisons it), so a page mixing both is still never rebased.
            if (!slotTx.isSlotRebasePagePoisoned(fileId, pageId)) {
              final byte[] baseBody = new byte[(int) recordSize];
              page.readByteArray((int) (recordPositionInPage + recordHeaderSize), baseBody, 0, baseBody.length);
              slotTx.trackRebasableDelete(fileId, pageId, positionInPage, baseBody);
              // #5596: from here on the two writes this delete makes - the content wipe-out and the slot-pointer
              // zeroing below - are exactly what rebaseRecordDeleteOnPage re-applies, so declare them covered.
              deleteCoverage = MutablePage.COVERAGE_SLOT_MERGE;
            }
          }

          if (database.getConfiguration().getValueAsBoolean(GlobalConfiguration.BUCKET_WIPEOUT_ONDELETE)) {
            // WIPE OUT RECORD CONTENT
            final int previousCoverage = page.beginCoveredWrite(deleteCoverage);
            try {
              page.writeZeros(recordPositionInPage + 1, (int) (recordSize + recordHeaderSize - 1));
            } catch (Exception e) {
              // IGNORE IT
              LogManager.instance().log(this, Level.SEVERE, "Error on wiping out page content", e);
            } finally {
              page.endCoveredWrite(previousCoverage);
            }
          }
        } else if (slotMergeOn)
          // AN UNKNOWN NEGATIVE MARKER: NOT A PLAIN SINGLE-SLOT RECORD, KEEP THE PAGE OUT OF THE MERGE
          slotTx.poisonSlotRebasePage(fileId, pageId);

        // POINTER = 0 MEANS DELETED. deleteCoverage is COVERAGE_SLOT_MERGE only for the tracked plain-record delete
        // above; every other shape leaves it 0, so the page cannot be slot-rebased (#5596).
        final int previousCoverage = page.beginCoveredWrite(deleteCoverage);
        try {
          page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, 0);
        } finally {
          page.endCoveredWrite(previousCoverage);
        }
        freedWithoutClaiming(page);

        // Track deleted RID to prevent reuse within the same transaction
        database.getTransaction().addDeletedRecord(rid);

        // #6339: the delete no longer tells the free-space statistics anything, because everything it used to tell
        // them was wrong. It measured the page AFTER zeroing the slot - so the tail the delete had just released was
        // already in the number - and then subtracted the record's footprint from it, landing back on exactly the
        // free space the page had BEFORE the delete; mid-page it subtracted a footprint from a tail that had not
        // moved at all, and could drop the page's entry outright. It also skipped every negative marker, i.e. every
        // shape that is not a plain record, and tested that marker on `recordSize` AFTER the chunk-chain walk above
        // had reassigned it to the last chunk of the chain. What the page really has to offer is measured once, on
        // the packed page, by the compression the commit runs on it (compressPageInternal).

      } else {
        // CORRUPTED RECORD: WRITE ZERO AS POINTER TO RECORD. There is no readable pre-image to check the replay
        // against, so the page cannot take part in the slot merge.
        if (slotMergeOn)
          slotTx.poisonSlotRebasePage(fileId, pageId);

        page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, 0L);
        freedWithoutClaiming(page);
      }

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
                .log(this, Level.FINE, "Deleted record %s (%s threadId=%d)", null, rid, page, Thread.currentThread().threadId());

    } catch (final RecordNotFoundException e) {
      throw e;
    } catch (final BrokenChunkChainException e) {
      // #6282: the corruption verdict thrown above, and it needs this arm for exactly the reason the #4932 one below
      // does - the generic catch would swallow it, zero the slot pointer and report success, orphaning every chunk
      // past the break and telling the caller a corrupted record had been deleted cleanly. Rethrow so the operator
      // hears it, and so the tolerant path can decide whether to force the delete through.
      throw e;
    } catch (final ConcurrentModificationException e) {
      // #4932: this is the retry signal deliberately thrown above when a multi-page chunk chain was modified
      // concurrently. The generic catch below used to swallow it, zero the slot pointer and return success:
      // the retry never happened, the remaining NEXT_CHUNK records were orphaned (permanent space leak) and
      // the caller believed the delete succeeded. Rethrow so the retry machinery actually retries.
      throw e;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on deletion of record " + rid, e);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on deleting record %s content", e, rid);

      if (page != null) {
        // The delete failed half-way, so whatever was tracked for this page no longer describes it: never let the
        // slot merge re-derive the page from it.
        if (slotMergeOn)
          slotTx.poisonSlotRebasePage(fileId, pageId);

        // POINTER = 0 MEANS DELETED
        page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, 0);
        freedWithoutClaiming(page);
      }
    }
  }

  /**
   * Defragments the page in place, closing the holes an update or a delete left behind.
   * <p>
   * #5596: with {@code forceWipeOut=false} every byte written here is declared covered by ALL the commit-time page
   * merges. That is sound - and necessary to keep them effective - because the merge re-runs exactly this call on the
   * page it re-derived, so the compression is reproduced rather than lost: it is a layout-only transformation of
   * whatever records the page ends up holding, not a change of this transaction's own. A FORCED wipe-out (the
   * database checker) is not re-run by the merge path, so it declares nothing and disqualifies the page.
   * <p>
   * #5608: that re-run is the load-bearing half of the declaration, so it lives INSIDE the two methods that produce a
   * rebased page ({@code TransactionContext.rebaseEdgeAppends} and {@code rebaseSlots}) rather than in the commit loop
   * that calls them - where reordering or dropping it would have invalidated the declaration with no test failing.
   * {@code PageWriteCommitTest} pins the invariant from the outside.
   */
  public void compressPage(final MutablePage page, final boolean forceWipeOut) throws IOException {
    final int previousCoverage = page.beginCoveredWrite(forceWipeOut ? 0 : MutablePage.COVERAGE_ALL_MERGES);
    try {
      compressPageInternal(page, forceWipeOut);
    } finally {
      page.endCoveredWrite(previousCoverage);
    }
  }

  /**
   * What the commit runs on every bucket page the transaction modified or created (#9483). A page every write of
   * which was declared hole-free ({@link MutablePage#beginPackedWrite()}: records appended at the end of the content,
   * records overwritten in place by the same footprint, records grown inside the page) was packed when the
   * transaction found it and still is, so the proof of that ({@link #packedContentEnd}) - a walk of the whole slot
   * table, the largest single part of the commit of a small-record transaction - is not paid again. The accounting
   * {@link #compressPageInternal} does for a page it proves is not needed either: each of those writes already told
   * the free-space statistics the exact free tail it left, and an overwrite of the same footprint changes none.
   * <p>
   * "Packed when the transaction found it" holds by induction: every committed page went through this method or
   * through {@link #compressPage}, and the rebased pages of the commit-time merges are compressed in full by the two
   * rebase methods themselves (#5608), so they never arrive here already skipped. The one exception is a page an old
   * engine left a hole in: appended to now, it keeps the hole until a write that can free bytes lands on it, which
   * costs the space it always cost - nothing reads through a hole.
   * <p>
   * Under assertions (surefire's default) the skip is held to its word: the proof is run anyway, a page that fails
   * it is an assertion error unless the hole came in with the committed image ({@link #failedProofIsExplained}), and
   * the free-space claim check keeps confronting every write with the page.
   *
   * @return true when the full compression was skipped: the same answer with and without assertions, but on a page
   * that brought a hole in from an old engine, which the assertions send through the full compression.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public boolean compressPageAtCommit(final MutablePage page) throws IOException {
    if (page.hasOnlyPackedWrites()) {
      if (!CHECK_FREE_SPACE_CLAIMS)
        return true;

      final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
      final int contentEndInPage = packedContentEnd(page, recordCountInPage);
      if (contentEndInPage > 0) {
        verifyFreeSpaceClaim(page, page.getMaxContentSize() - contentEndInPage, recordCountInPage);
        // The other half of the contract: a declared write reports the exact free tail it leaves, because nothing
        // re-measures this page. A claim demoted to a floor means a write gave bytes back unreported, which only the
        // full compression would have accounted for - even when the floor itself is honest.
        assert page.getFreeSpaceClaim() == MutablePage.FREE_SPACE_CLAIM_UNKNOWN || page.isFreeSpaceClaimExact() :
            "page " + page.getPageId() + " of bucket '" + componentName
                + "' skips the commit-time compression, but a write on it gave bytes back without reporting them";
        return true;
      }

      assert failedProofIsExplained(page, recordCountInPage) :
          "page " + page.getPageId() + " of bucket '" + componentName + "' (" + recordCountInPage + " record slots) was "
              + "written only by writes declared hole-free (MutablePage.beginPackedWrite) and found packed, but has a "
              + "hole now: one of those writes broke its promise. Fix the write, or stop declaring it";
    }
    compressPage(page, false);
    return false;
  }

  /**
   * Under assertions only: whether a page every write of which was declared hole-free may fail the proof that it is
   * packed without any of those writes being at fault (#9483). It may when it holds no live record - there is
   * nothing to pack, which the proof reports the same way - and when the hole came in with the committed image the
   * transaction started from, i.e. a page an old engine wrote. A brand-new page is born empty and a committed page is
   * packed by the commit that wrote it, so anything else is a declared write that left a hole.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private boolean failedProofIsExplained(final MutablePage page, final short recordCountInPage) throws IOException {
    if (getOrderedRecordsInPage(page, recordCountInPage).isEmpty())
      return true;

    // The commit holds this file's lock, so the committed image cannot move between the two reads below
    final PageManager pageManager = database.getPageManager();
    final int committedVersion = pageManager.getMostRecentVersionOfPage(page.getPageId(), pageSize);
    if (committedVersion != page.getVersion())
      // THE TRANSACTION STARTED FROM AN OLDER IMAGE, WHICH IS NOT HERE TO ASK: THE VERSION CHECK REFUSES OR REBASES IT
      return true;
    if (committedVersion == 0)
      // A BRAND-NEW PAGE: NOTHING CAN HAVE COME IN WITH IT
      return false;

    final ImmutablePage committed = pageManager.getImmutablePage(page.getPageId(), pageSize, false, false);
    if (committed == null)
      return true;
    final short committedRecordCount = committed.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
    return !getOrderedRecordsInPage(committed, committedRecordCount).isEmpty()
        && packedContentEnd(committed, committedRecordCount) < 0;
  }

  private void compressPageInternal(final MutablePage page, final boolean forceWipeOut) throws IOException {
    final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);

    if (!forceWipeOut) {
      // #8492: the page most commits touch has no hole at all - a record appended at its tail, one overwritten in
      // place with a value of the same size - and packing it moves nothing. Proving that takes one walk of the slot
      // table with no allocation, where the full path below builds, sorts and walks a list of every record. Anything
      // the fast walk cannot vouch for (a hole, a slot to repair, an empty page) takes the full path unchanged.
      final int contentEndInPage = packedContentEnd(page, recordCountInPage);
      if (contentEndInPage > 0) {
        if (CHECK_FREE_SPACE_CLAIMS)
          verifyFreeSpaceClaim(page, page.getMaxContentSize() - contentEndInPage, recordCountInPage);
        accountCompressedPage(page, contentEndInPage);
        return;
      }
    }

    final List<int[]> orderedRecordContentInPage = getOrderedRecordsInPage(page, recordCountInPage, page);

    // #6396: the one moment both descriptions of this page's free tail exist at once - what the writes SAID it would
    // be, and what the page HAS. See verifyFreeSpaceClaim; the derivation has to happen BEFORE the defrag below moves
    // the records.
    if (CHECK_FREE_SPACE_CLAIMS)
      verifyFreeSpaceClaim(page, freeTailInPage(page, orderedRecordContentInPage), recordCountInPage);

    if (orderedRecordContentInPage.isEmpty()) {
      if (recordCountInPage > 0) {
        // RESET RECORD COUNTER TO 0
        page.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) 0);
        if (LogManager.instance().isLoggable(this, Level.FINE))
          LogManager.instance().log(this, Level.FINE, "Update record count from %d to 0 in page %s", recordCountInPage, page.pageId);
        wipeOutFreeSpace(page, (short) 0);
      }
      accountCompressedPage(page, contentHeaderSize);
      return;
    }

    final List<int[]> holes = computePageHoles(orderedRecordContentInPage);

    defragPage(page, holes, recordCountInPage);

    if (!holes.isEmpty()) {
      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance().log(this, Level.FINE, "Compressed page %s removed %d holes", page.pageId, holes.size());

      // UPDATE THE RECORD COUNT
      // LAST POSITION IN THE PAGE, UPDATE THE TOTAL RECORDS IN THE PAGE GOING BACK FROM THE CURRENT RECORD
      int newRecordCount = -1;
      for (int i = recordCountInPage - 1; i > -1; i--) {
        final int pos = getRecordPositionInPage(page, i);
        if (pos == 0 || page.readNumber(pos) == 0)
          // DELETED RECORD
          newRecordCount = i;
        else
          break;
      }

      if (newRecordCount > -1) {
        // UPDATE TOTAL RECORDS IN THE PAGE
        if (LogManager.instance().isLoggable(this, Level.FINE))
          LogManager.instance()
                  .log(this, Level.FINE, "Update record count from %d to %d in page %s", recordCountInPage, newRecordCount, page.pageId);
        page.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) newRecordCount);
      }

    }

    if (forceWipeOut || !holes.isEmpty())
      wipeOutFreeSpace(page, recordCountInPage);

    // #6339: the page's occupancy is settled now, and this is the one place that knows it exactly - the records were
    // just packed from contentHeaderSize upwards, so their footprints sum to where the free tail begins. Everything
    // the free-space statistics are told anywhere else is a delta an individual write knows about its own bytes; this
    // is the whole page, measured, and it is what closes the gap the deltas cannot: a hole in the middle of a page is
    // NOT free tail while it is a hole - the allocator hands out the tail and nothing else - and it stops being one
    // right here.
    int contentEndInPage = contentHeaderSize;
    for (final int[] record : orderedRecordContentInPage)
      contentEndInPage += record[1];
    accountCompressedPage(page, contentEndInPage);
  }

  /**
   * Where the free tail of a page with NO hole begins, or {@code -1} when the page is not provably such a page: its
   * live records do not tile the content region from {@link #contentHeaderSize} without a gap, it holds no live
   * record, or one of its slots is one {@link #getOrderedRecordsInPage(BasePage, short, MutablePage)} would repair
   * (issue #8492). Records cannot overlap, so they tile the region up to the end of the last one exactly when their
   * footprints add up to its length - a sum and a maximum, which is why this needs neither the list nor the sort the
   * full walk builds. Reads only.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  int packedContentEnd(final BasePage page, final short recordCountInPage) {
    final int pageContentSize = page.getContentSize();
    final int maxFootprint = getPageSize() - contentHeaderSize;
    int footprints = 0;
    int contentEnd = 0;
    try {
      for (int positionInPage = 0; positionInPage < recordCountInPage; positionInPage++) {
        final int recordPositionInPage = (int) page.readUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE);
        if (recordPositionInPage < 1 || recordPositionInPage >= pageContentSize)
          // DELETED (OR CORRUPTED, WHICH THE FULL WALK SKIPS AS WELL)
          continue;

        // ALLOCATION-FREE: ONCE PER SLOT OF EVERY PAGE A COMMIT COMPRESSES (#10656)
        final long recordSize = page.readNumber(recordPositionInPage);
        if (recordSize == 0)
          // DELETED BY A PRE-24.1.1 ENGINE: A SLOT THE FULL WALK FREES
          return -1;

        final int footprint = recordFootprint(page, recordPositionInPage, recordSize, page.readNumberSize(recordPositionInPage));
        if (footprint < 0 || footprint > maxFootprint)
          // AN INVALID SIZE: THE FULL WALK REPORTS AND FREES IT
          return -1;

        footprints += footprint;
        contentEnd = Math.max(contentEnd, recordPositionInPage + footprint);
      }
    } catch (final Exception e) {
      // AN UNREADABLE SLOT: THE FULL WALK REPORTS IT
      return -1;
    }
    return contentEnd > 0 && contentEnd - contentHeaderSize == footprints ? contentEnd : -1;
  }

  /**
   * The caller is about to give bytes back on this page - free a slot, overwrite a record with a shorter one - and,
   * deliberately, will not tell the free-space statistics: the compression the commit runs measures the packed page
   * anyway, and accounting at the free itself was measured to be worth less than the slot-table scan per freed slot
   * it costs (#6339). So whatever a previous write claimed about the page's free tail stops being that tail and stays
   * a floor under it (#6396): the check that follows can no longer demand equality, but it still catches the writer
   * that claims MORE free space than the page has.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static void freedWithoutClaiming(final MutablePage page) {
    if (CHECK_FREE_SPACE_CLAIMS)
      page.relaxFreeSpaceClaim();
  }

  /**
   * The free TAIL of a page: everything past the last record it holds, measured against
   * {@link BasePage#getMaxContentSize()} - the usable content region, never {@code getAvailableContentSize()}, which
   * still counts the page header (#4958, #5067). The quantity every write path reports to the free-space statistics,
   * derived in ONE place so the scan that reads a page it did not write ({@link #gatherPageStatistics}) and the check
   * that holds the writers to it ({@link #verifyFreeSpaceClaim}) cannot come to describe it differently - which is
   * the very failure #6396 exists to make loud.
   *
   * @param orderedRecordsInPage the page's live records in position order, as {@link #getOrderedRecordsInPage}
   *                             returns them.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private int freeTailInPage(final BasePage page, final List<int[]> orderedRecordsInPage) {
    if (orderedRecordsInPage.isEmpty())
      return page.getMaxContentSize() - contentHeaderSize;

    final int[] lastRecord = orderedRecordsInPage.getLast();
    return page.getMaxContentSize() - (lastRecord[0] + lastRecord[1]);
  }

  /**
   * Holds what a transaction's writes SAID this page's free tail would be against what the page, read here, actually
   * has (#6396).
   * <p>
   * Everything the free-space statistics are told by a write is a delta that write computes about its own bytes.
   * Until #9483 nothing observable after a commit depended on it being right: every page a transaction touched was
   * compressed at commit, {@link #compressPageInternal} MEASURED its free tail there and {@link #accountCompressedPage}
   * overwrote whatever the deltas had accumulated. So a writer could be - and, until #6154, #6339 and #6358 were
   * each opened for one, repeatedly was - thousands of bytes wrong without a single red test. Two independent
   * descriptions of one quantity, and no mechanism keeping them honest. Since #9483 a page written only by writes
   * declared hole-free skips that compression ({@link #compressPageAtCommit}), so for such a page the deltas ARE what
   * the statistics keep, and this check is what holds them to it.
   * <p>
   * This is that mechanism, and it needs no fixture: every commit in every test becomes a check of the write-path
   * arithmetic. The comparison is an EQUALITY, against the tail the page has BEFORE the defrag - which is exactly
   * what a write reports, holes and all - rather than against the packed tail {@code accountCompressedPage} goes on
   * to record, because that one is larger by every hole the compression is about to close and a claim short by the
   * same amount would slip through it.
   * <p>
   * A write that GIVES BYTES BACK and deliberately does not report them - a delete (#6339), an in-place update that
   * shrank - demotes the claim to a lower bound ({@link #freedWithoutClaiming}) instead of dropping it, so the
   * equality relaxes to {@code <=} on that page and the over-reporting direction stays checked everywhere. A page no
   * write has spoken about carries {@link MutablePage#FREE_SPACE_CLAIM_UNKNOWN} and is skipped. If this fires on a
   * NEW write path, the answer is a corrected delta or that one call, never a widening of the comparison.
   *
   * @param freeTailInPage the free tail the page has before the compression moves any record, derived as
   *                       {@link #freeTailInPage} does (the fast path of #8492 derives the same number without the list).
   * @param slotsInPage    the page's record count, for the message.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void verifyFreeSpaceClaim(final MutablePage page, final int freeTailInPage, final int slotsInPage) {
    final int claimed = page.getFreeSpaceClaim();
    if (claimed == MutablePage.FREE_SPACE_CLAIM_UNKNOWN)
      return;

    final boolean exact = page.isFreeSpaceClaimExact();
    assert exact ? claimed == freeTailInPage : claimed <= freeTailInPage :
        "page " + page.getPageId() + " of bucket '" + componentName + "' was reported to the free-space statistics with "
            + claimed + (exact ? " free bytes" : " free bytes or more") + ", but holds " + freeTailInPage + " ("
            + slotsInPage + " record slots). A write described bytes it did not write: correct its "
            + "delta, or call freedWithoutClaiming() if it gives bytes back without reporting them";
  }

  /**
   * Records, in the free-space statistics, the free tail a page has once {@link #compressPageInternal} has packed it
   * (#6339). The delta convention of {@link #updatePageStatistics} carries an absolute value as
   * {@code (theSpaceThereIs, 0)}, which is what this is: a measurement, not a change - and a page packed to its
   * maximum content size lands on 0 and has its entry dropped, exactly as a page a spill has sealed does.
   * <p>
   * Costs nothing to derive: the sum comes from the ordered record list the compression already built.
   * <p>
   * What it trades, stated so the next reader does not take it for an oversight: a record deleted and another
   * inserted inside the SAME still-open transaction do not see the freed space as a hint, because the page is packed
   * at commit and not before. The allocator is never given a wrong answer by this - {@code findAvailableSpace}
   * re-reads every candidate page - only a placement it could have made and did not, and the freed page is offered
   * from the commit onwards. It was measured before being accepted: an accounting at the free itself, which is the
   * only thing that could close that window, moved 4 pages out of 239 on a transaction that deletes two thirds of
   * 4000 records and re-inserts as many, and cost a slot-table scan per freed slot to do it.
   *
   * <p>
   * A page a commit packs is stated in the map only once the commit has PUBLISHED it (#15287): the transaction keeps the
   * measurement ({@link TransactionContext#deferFreeSpaceAccounting}) and hands it back through
   * {@link #accountPublishedPage} after the publication, while it still holds the file lock. Stated in the first phase, the
   * room a delete or a shrink gives back was advertised while every other transaction still read the page as it was
   * before the commit: an allocation that probed it then found the records still there and lowered or dropped the entry
   * as an over-statement ({@link #findAvailableSpaceFromStatistics}), a gather did the same, and nothing listed the page
   * again once the commit published it, so under concurrent writers the pages a commit emptied stayed empty while the
   * bucket kept growing. Stated after the publication, the entry describes what every other transaction reads, and a
   * commit that fails between the two phases leaves no room in the map that the page never had.
   *
   * @param contentEndInPage first free byte of the packed page, i.e. where its free tail starts.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void accountCompressedPage(final MutablePage page, final int contentEndInPage) {
    final int freeSpace = page.getMaxContentSize() - contentEndInPage;
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.deferFreeSpaceAccounting(this, page, freeSpace)) {
      // The claim of #6396 is about the page image, which is settled now: kept on it right away, as the immediate path does
      if (CHECK_FREE_SPACE_CLAIMS && reuseSpaceMode.ordinal() >= REUSE_SPACE_MODE.HIGH.ordinal())
        page.claimFreeSpace(freeSpace);
      return;
    }
    updatePageStatistics(page, freeSpace, 0);
  }

  /**
   * States in the free-space statistics the free tail a commit measured on a page it packed, once that commit has published
   * the page (#15287, see {@link #accountCompressedPage}). Called by the committing transaction while it still holds the
   * file lock, so no other commit can have changed the page since it was measured.
   *
   * @param page      the published image the commit measured.
   * @param freeSpace the free tail measured on it.
   */
  public void accountPublishedPage(final MutablePage page, final int freeSpace) {
    updatePageStatistics(page, freeSpace, 0);
  }

  private void wipeOutFreeSpace(final MutablePage page, final short recordCountInPage) throws IOException {
    if (database.getConfiguration().getValueAsBoolean(GlobalConfiguration.BUCKET_WIPEOUT_ONDELETE)) {
      // WIPE OUT FREE SPACE IN THE PAGE. THIS HELPS WITH THE BACKUP OF DATABASE INCREASING THE COMPRESSION RATE
      try {
        // #8401: the free tail is measured directly. The allocator's getFreeSpaceInPage measures nothing on a page whose
        // slot table is full, which skipped the wipe on exactly the pages a delete of small records leaves behind.
        final int contentEnd = findContentInsertionOffset(page, recordCountInPage);
        if (contentEnd < page.getMaxContentSize())
          page.writeZeros(contentEnd, page.getMaxContentSize() - contentEnd);
      } catch (Exception e) {
        // IGNORE IT
        LogManager.instance().log(this, Level.SEVERE, "Error on wiping out page content", e);
      }
    }
  }

  private void defragPage(final MutablePage page, final List<int[]> holes, final short recordCountInPage) {
    final boolean fine = LogManager.instance().isLoggable(this, Level.FINE);
    int gap = 0;
    for (int i = 0; i < holes.size(); i++) {
      final int[] hole = holes.get(i);
      final int marginEnd = i < holes.size() - 1 ? holes.get(i + 1)[0] : page.getContentSize();

      final int from = hole[0] + hole[1];
      final int to = hole[0] - gap;
      final int length = marginEnd - from;
      if (length < 1)
        LogManager.instance().log(this, Level.SEVERE, "Error on reusing hole in page %s, invalid length %d", page.pageId, length);

      if (fine)
        LogManager.instance().log(this, Level.FINE, "Moving segment page %s %d-(%d)->%d...", page.pageId, from, length, to);
      page.move(from, to, length);

      // SHIFT ALL THE POINTERS FROM THE HOLE TO THE LAST
      for (int positionInPage = 0; positionInPage < recordCountInPage; positionInPage++) {
        final int recordPositionInPage = (int) page.readUnsignedInt(
                PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE);
        if (recordPositionInPage == 0 || recordPositionInPage >= page.getContentSize())
          // AVOID TOUCHING DELETED OR CORRUPTED RECORD
          continue;

        if (recordPositionInPage >= from && recordPositionInPage <= from + length) {
          page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE,
                  recordPositionInPage - hole[1] - gap);
          if (fine)
            LogManager.instance().log(this, Level.FINE, "- record %d %d->%d", positionInPage, recordPositionInPage,
                    recordPositionInPage - hole[1] - gap);
        }
      }

      gap += hole[1];
    }
  }

  private List<int[]> computePageHoles(final List<int[]> orderedRecordContentInPage) {
    final List<int[]> holes = new ArrayList<>(128);

    // USE INT BECAUSE OF THE LIMITED SIZE OF THE PAGE
    int[] lastPointer = new int[] { PAGE_RECORD_TABLE_OFFSET + maxRecordsInPage * INT_SERIALIZED_SIZE, 0 };
    for (int i = 0; i < orderedRecordContentInPage.size(); i++) {
      final int[] pointer = orderedRecordContentInPage.get(i);
      final int lastPointerEnd = lastPointer[0] + lastPointer[1];
      if (pointer[0] != lastPointerEnd) {
        final int[] lastHole = holes.isEmpty() ? null : holes.getLast();
        if (lastHole != null && lastHole[0] + lastHole[1] == pointer[0]) {
          // UPDATE PREVIOUS HOLE
          lastHole[1] += pointer[1];
        } else {
          final int delta = pointer[0] - lastPointerEnd;
          if (delta < 1)
            continue;
          // CREATE A NEW HOLE
          holes.add(new int[] { lastPointerEnd, delta });
        }
      }
      lastPointer = pointer;
    }
    return holes;
  }

  /**
   * READ-ONLY walk of a page's slot table: returns the {@code {offset, footprint}} of every record the page holds,
   * ordered by offset, and writes nothing at all.
   * <p>
   * #6441: this overload exists so that a caller with nothing but a {@link BasePage} in hand - a statistics scan, a
   * check - cannot free a slot as a side effect of reading. The repair belongs to
   * {@link #getOrderedRecordsInPage(BasePage, short, MutablePage)} below, whose signature demands the
   * {@link MutablePage} the caller already owns.
   */
  private List<int[]> getOrderedRecordsInPage(final BasePage page, final short recordCountInPage) {
    return getOrderedRecordsInPage(page, recordCountInPage, null);
  }

  /**
   * The same walk, optionally FREEING the slots it cannot make sense of: a slot deleted by a pre-24.1.1 engine (which
   * left the record table entry pointing at a zero-length record instead of zeroing it), and a slot whose declared
   * size cannot fit the page. Both are excluded from the returned list either way; {@code repairOn} decides whether
   * the record table entry that produced them is also zeroed.
   * <p>
   * #6441: the two branches used to be guarded on a {@code readOnly} flag in OPPOSITE directions, so the invalid-size
   * slot was freed by the statistics scan - which reached {@code database.getTransaction().getPageToModify()} from
   * inside an ordinary allocation and enlisted an unrelated page into whatever transaction happened to be inserting
   * a record - and walked past by the compression, the one caller that already holds the page for writing. A
   * {@code MutablePage} parameter states the same thing the flag was meant to state, except that the compiler
   * enforces it and there is no silent {@code getPageToModify} upgrade left to reintroduce it.
   * <p>
   * Freeing the slot here needs no {@code poisonSlotRebasePage} (unlike the corrupted-record arm of
   * {@link #deleteRecordInternal}): the only caller is {@link #compressPageInternal}, whose writes are declared
   * covered by ALL the commit-time merges precisely because the merge re-runs the compression on the page it
   * re-derived - so the repair is reproduced there rather than lost.
   *
   * @param repairOn the page to free unreadable slots on. Must be the very page being walked.
   */
  private List<int[]> getOrderedRecordsInPage(final BasePage page, final short recordCountInPage, final MutablePage repairOn) {
    assert repairOn == null || repairOn == page : "the repair must land on the page being walked";

    final List<int[]> orderedRecordContentInPage = new ArrayList<>(DEF_MAX_RECORDS_IN_PAGE);

    for (int positionInPage = 0; positionInPage < recordCountInPage; positionInPage++) {
      final int recordPositionInPage = (int) page.readUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE);
      if (recordPositionInPage < 1 || recordPositionInPage >= page.getContentSize())
        // SKIP DELETED RECORD (>=24.1.1), OR CORRUPTED
        continue;

      final int size;
      try {
        final long recordSize = page.readNumber(recordPositionInPage);
        if (recordSize == 0) {
          // DELETED <24.1.1
          if (repairOn != null)
            // SET 0 IN THE RECORD TABLE
            freeCorruptedSlot(repairOn, positionInPage);
          continue;
        }

        size = recordFootprint(page, recordPositionInPage, recordSize, page.readNumberSize(recordPositionInPage));

        if (size < 0 || size > getPageSize() - contentHeaderSize) {
          // INVALID SIZE. Say what was actually done with it: a read-only walk skips it and leaves it for the next
          // compression, and only the compression deletes it (#6441). The message used to claim the deletion on the
          // walk that performed none, so an operator reading it was told a record had gone when nothing had.
          LogManager.instance().log(this, Level.SEVERE,
                  "Invalid record size " + size + " for record #" + fileId + ":"
                          + recordPosition(page.pageId.getPageNumber(), maxRecordsInPage, positionInPage)
                          + (repairOn != null ?
                          ": deleting record" :
                          ": skipping record (run `CHECK DATABASE COMPRESS` to free the slot)"));

          if (repairOn != null)
            freeCorruptedSlot(repairOn, positionInPage);
          continue;
        }
      } catch (Exception e) {
        LogManager.instance().log(this, Level.SEVERE,
                "Error on loading record #" + fileId + ":" + recordPosition(page.pageId.getPageNumber(), maxRecordsInPage, positionInPage));
        continue;
      }

      orderedRecordContentInPage.add(new int[] { recordPositionInPage, size });
    }

    orderedRecordContentInPage.sort(Comparator.comparingLong(a -> a[0]));

    return orderedRecordContentInPage;
  }

  /**
   * The bytes a record occupies in its page from {@code recordPositionInPage}: its size marker plus whatever that
   * marker says follows it. One derivation shared by the ordered walk and the compression's fast path, so the two can
   * never measure a page differently.
   *
   * @param recordSize       the marker read at {@code recordPositionInPage}, as {@link BasePage#readNumber} returns it
   * @param recordHeaderSize the bytes that marker takes, {@link BasePage#readNumberSize(int)} at the same position
   */
  private static int recordFootprint(final BasePage page, final int recordPositionInPage, final long recordSize,
      final int recordHeaderSize) {
    if (recordSize == RECORD_PLACEHOLDER_POINTER)
      return LONG_SERIALIZED_SIZE + recordHeaderSize;
    if (isChunkHead(recordSize) || recordSize == NEXT_CHUNK)
      return chunkFootprint(recordHeaderSize, page.readInt(recordPositionInPage + recordHeaderSize));
    if (recordSize < RECORD_PLACEHOLDER_CONTENT)
      // PLACEHOLDER CONTENT, CONSIDER THE RECORD SIZE (CONVERTED FROM NEGATIVE NUMBER) + VARINT SIZE
      return (int) (-1 * recordSize) + recordHeaderSize;
    return (int) recordSize + recordHeaderSize;
  }

  /**
   * Zeroes a record-table entry the compression could not make sense of, and invalidates the cached record count
   * along with it.
   * <p>
   * #6441: this write, like every corrupt-record deletion in {@link #deleteRecordInternal} (see {@link #check}'s own
   * comment on the same subject), registers no bucket delta - it does not go through the transaction's
   * insert/delete bookkeeping, because it is a physical-layer repair rather than a semantic one. A record that was
   * live-counted (inserted and counted this session, not a shape inherited from a pre-24.1.1 database) would
   * otherwise leave {@code cachedRecordCount} one too high forever: nothing else would ever notice the slot is
   * gone. Invalidating costs nothing on the common path - this only runs at all when a slot could not be read - and
   * makes the next {@link #count()} fall through to its own authoritative scan instead of serving a stale number.
   */
  private void freeCorruptedSlot(final MutablePage repairOn, final int positionInPage) {
    repairOn.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE, 0L);
    cachedRecordCount.set(-1);
  }

  private Binary loadMultiPageRecord(final RID originalRID, final BasePage firstPage, final int recordPositionInPage,
                                     final long recordMarker, final int recordHeaderSize) throws IOException {
    return loadMultiPageRecord(originalRID, firstPage, recordPositionInPage, recordMarker, recordHeaderSize, false);
  }

  /** The buffer a multi-page record is assembled in: a used one when a scan that gives its records back is reading it (issue #16310). */
  private static Binary newRecordBuffer(final PageId headPageId, final int recordSize) {
    final ScanBuffers scan = PageManager.currentScanOf(headPageId);
    final byte[] array = scan != null ? scan.takeRecordBuffer(recordSize) : null;
    if (array == null)
      return new Binary(recordSize);
    // THE LIMIT OF AN ARRAY LARGER THAN THE RECORD: A READ PAST THE RECORD FAILS, AS ON AN ARRAY OF ITS SIZE
    final Binary buffer = new Binary(array, 0);
    buffer.getByteBuffer().limit(recordSize);
    return buffer;
  }

  /**
   * What the walk of a multi-page record keeps of a chunk past the first {@link #UNCOPIED_CHUNK_VIEWS} of its chain, until it
   * assembles the record (issue #12370): the chunk's view as it is, or a copy of its bytes when the view holds an array more than
   * twice the chunk's size. A view of an {@link ImmutablePage} shares the whole page array, which the walk would keep reachable
   * until it ends, even once the page cache has evicted the page: a chain of small chunks on many pages would hold far more
   * memory than the record itself. A chunk filling at least half of its page is kept as a view and copied only once, into the
   * record. The first chunks of a chain skip this copy (issue #13244): a chain that short pins few pages, and a small tail copied
   * here would be copied a second time into the record.
   */
  static Binary keptChunk(final Binary view) {
    return view.getContent().length > 2L * view.size() ? view.copyOfContent() : view;
  }

  /**
   * Loads a multi-page record, validating that what it assembled is one committed state of the record and not a mix
   * of two.
   * <p>
   * Under READ_COMMITTED isolation (the default) the transaction caches no page, so every chunk of the chain is
   * loaded independently and a concurrent commit landing between two of those loads would otherwise be assembled into
   * a record that never existed - typically a truncated one, surfacing as a {@code BufferUnderflowException} on
   * deserialization. A read that finds such a mix is retried (up to {@link GlobalConfiguration#TX_RETRIES} times), so
   * read-only queries absorb ordinary contention instead of failing with a
   * {@link ConcurrentModificationException}.
   * <p>
   * <b>What is validated is the RECORD, not the pages it lives on (#6217).</b> This walk used to re-check the VERSION
   * of every page the chain touched, and a page version moves when ANY record on it moves - continuation chunks of
   * different records share pages because the allocator packs them there on purpose - so a reader was failed by
   * writes that had not touched a single byte of its own record, and after the retry budget it raised a
   * {@code ConcurrentModificationException} on an untouched record. It is the read-path twin of the false conflict
   * the disjoint-slot merge removed from the write path in #5381/#6129/#6175.
   * <p>
   * The version is still the FAST path - a page that has not moved cannot hold a chunk that has - but a page that HAS
   * moved is now asked the precise question instead: is the chunk this record owns on it still, byte for byte, the
   * one this read consumed? Marker, declared size, next-chunk pointer and content are compared against the trace kept
   * during the walk ({@link #CHAIN_TRACE_STRIDE}), which covers the chain's shape as well as its bytes: a chunk that
   * moved to another slot, a chain that gained or lost one, a head chunk that collapsed back into a plain record
   * (#6178) all change one of the four. When every chunk answers yes, the assembled record is exactly what a fresh
   * read of the newest committed state would produce, so the read stands.
   * <p>
   * A byte comparison rather than the 64-bit fold {@code offPageContentFingerprint} uses on the commit side: it costs
   * the same walk, is paid only on a page that actually moved, and unlike a hash it cannot be wrong. The commit side
   * has to compare two points in TIME and can only carry a number across them; a read holds both images at once.
   * <p>
   * <b>Under {@code REPEATABLE_READ} the record must also read the same at every read of the transaction (#8987,
   * #9070).</b> Every page the walk fetches is pinned, but pins are taken one at a time and by different reads, so a head
   * pinned by the read of a neighbour on its page can sit on tails a later commit rewrote. Two rules keep a read from
   * pairing them. A chain read from images that differ from the newest commit is the transaction's snapshot only when
   * this very record was validated on exactly those images before ({@link TransactionContext#getSnapshotChunkChain}):
   * pages that merely happen to all be pinned prove nothing. And a chain that fails the validation is retried by
   * releasing and re-pinning only the pages THIS read pinned, never by reading a head the transaction does not hold: a
   * record assembled from an unpinned head is not the one the next read finds. A chunk on a page the transaction held
   * before the read that no longer matches the newest commit reads the same at every attempt, and the record its pages
   * belonged to is no longer there to complete, so the read fails with a {@link ConcurrentModificationException}.
   *
   * @param recordMarker         the marker read at {@code recordPositionInPage}
   * @param recordHeaderSize     the bytes that marker takes on the page, so the walk reads the chunk header past it
   * @param headPinnedByThisRead whether the head page was pinned by the very read that asks for the record (#9070), so
   *                             that a retry may release it and pin the newest copy. False when the caller already
   *                             held it - a neighbour's read, a scan reading the rest of the page, an update that took
   *                             it for modification - since releasing it would change what those already read.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private Binary loadMultiPageRecord(final RID originalRID, BasePage firstPage, int recordPositionInPage,
                                     long recordMarker, int recordHeaderSize, final boolean headPinnedByThisRead) throws IOException {
    final int maxRetries = chainReadRetries();
    final PageId firstPageId = firstPage.pageId;
    final int firstChunkSlot = (int) (originalRID.getPosition() % maxRecordsInPage);
    final TransactionContext walkTransaction = database.getTransactionIfExists();
    final boolean repeatableRead = walkTransaction != null && walkTransaction.isRepeatableRead();
    // Whether a retry can read the head chunk from a newer image: under READ_COMMITTED it re-reads it from the page
    // manager, under REPEATABLE_READ only a head this read pinned itself can be released and pinned again.
    final boolean headRefreshable = !repeatableRead || headPinnedByThisRead;

    if (repeatableRead) {
      // #9620: a record first served from the newest committed images, because the pages the transaction holds could not
      // assemble it, reads the same at every later read of the transaction
      final byte[] servedContent = walkTransaction.getSnapshotRecordContent(originalRID);
      if (servedContent != null)
        return new Binary(servedContent.clone());
    }

    // The head the caller found and asked to read: a retry that re-reads the slot must find that one again
    final long requestedHeadMarker = recordMarker;
    for (int retry = 0; retry <= maxRetries; retry++) {
      // Trace of the chunks this attempt consumed, in chain order: where each one was, at which version of its page,
      // and how long it was. Sized for the chains that exist in practice and grown only by a record that has more.
      long[] chainTrace = new long[CHAIN_TRACE_STRIDE * 2];
      int chunks = 0;
      // The continuation pointer the LAST traced chunk carried, so a chain the walk could not finish can be validated
      // too: for a chain walked to its end this is NO_NEXT_CHUNK, which is what the last chunk really holds.
      long lastNextChunkPointer = NO_NEXT_CHUNK;

      // Set ONLY by the branches that could not PARSE the chain, never by the read-vs-write validation below: the two
      // have opposite answers and used to share one flag (#6258).
      String brokenChainReason = null;
      Exception brokenChainCause = null;

      // Which kind of head this attempt started from - a record's own, or a placeholder's CONTENT (#6196). Read here
      // rather than assumed, because a retry re-reads the slot and could find the other one.
      final long headMarker = recordMarker;

      // Exact cycle detection, on the same terms as offPageContentFingerprint's walk: revisiting a continuation
      // pointer is the only certain loop signal, and a chain that never revisits one is finite by construction. The
      // set is allocated only once a chain turns out to be long, so the records that exist in practice - a handful of
      // chunks - pay nothing for it. The self-reference check further down stays: it is free, and it names the loop
      // for the chain that doubles back on its very first hop, long before this threshold (code review on #6258).
      LongHashSet visitedChunks = null;

      // #9070: whether the chunk about to be consumed is on a page a retry reads afresh, and how many such chunks the walk
      // met - the count only spares the backward look-up of isPageReadAfreshByARetry to a chain read from held pages.
      boolean currentRefreshable = headRefreshable;
      int refreshableChunks = 0;
      // The page fetched by a hop that then broke: not in the trace, but pinned by this read like the chunks that are.
      int brokenHopPage = -1;
      boolean brokenHopRefreshable = false;

      boolean chainInconsistent = false;
      // The chunks are kept as views of their pages and copied once, into a buffer of the record's exact size, when the walk
      // is over (issue #12370). Appended one at a time, the buffer grew half again at each overflow, so a record of a few
      // pages was allocated and copied about three times over.
      Binary[] chunkViews = new Binary[2];
      long recordSize = 0;
      try {
        BasePage page = firstPage;
        int currentSlot = firstChunkSlot;
        int currentRecordPositionInPage = recordPositionInPage;
        int currentRecordHeaderSize = recordHeaderSize;

        while (true) {
          final int chunkSize = page.readInt((int) (currentRecordPositionInPage + currentRecordHeaderSize));
          final long nextChunkPointer = decodeNextChunkLink(page.readLong(
                  (int) (currentRecordPositionInPage + currentRecordHeaderSize + INT_SERIALIZED_SIZE)));
          final Binary chunk = page.getImmutableView(
                  (int) (currentRecordPositionInPage + currentRecordHeaderSize + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE),
                  chunkSize);
          // Refused BEFORE the chunk is counted, so the record assembled after the walk holds exactly the chunks it registered:
          // the partial record a broken chain is confirmed against, and never a size past 2GB cast to a negative int
          if (recordSize + chunkSize > Integer.MAX_VALUE)
            throw new IllegalArgumentException("Binary objects cannot be larger than 2GB");
          if (chunks == chunkViews.length)
            chunkViews = Arrays.copyOf(chunkViews, chunks * 2);
          // The first UNCOPIED_CHUNK_VIEWS chunks stay views: they are copied once, into the record, when the walk is over, and the
          // pages they pin are those of a chain this short. keptChunk copies each chunk past them, which a long chain needs (#12370)
          // and a chain of a head and a tail, the shape a record that outgrew its page takes, does not: it was copied twice
          chunkViews[chunks] = chunks < UNCOPIED_CHUNK_VIEWS ? chunk : keptChunk(chunk);
          recordSize += chunkSize;

          if (chunks * CHAIN_TRACE_STRIDE == chainTrace.length)
            chainTrace = Arrays.copyOf(chainTrace, chainTrace.length * 2);
          final int trace = chunks * CHAIN_TRACE_STRIDE;
          chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER] = page.pageId.getPageNumber();
          chainTrace[trace + CHAIN_TRACE_PAGE_VERSION] = page.getVersion();
          chainTrace[trace + CHAIN_TRACE_SLOT] = currentSlot;
          chainTrace[trace + CHAIN_TRACE_CHUNK_SIZE] = chunkSize;
          chainTrace[trace + CHAIN_TRACE_REFRESHABLE] = currentRefreshable ? 1L : 0L;
          if (currentRefreshable)
            ++refreshableChunks;
          ++chunks;
          lastNextChunkPointer = nextChunkPointer;

          if (nextChunkPointer == NO_NEXT_CHUNK)
            break;

          final int chunkPageId = (int) (nextChunkPointer / maxRecordsInPage);
          final int chunkPositionInPage = (int) (nextChunkPointer % maxRecordsInPage);

          // Every reason below names the chunk the failing HOP LEFT, which is the numbering findBrokenChunkChain
          // already uses - the two walks report the same break in the same words.
          if (chunkPageId >= getReadablePageCount()) {
            brokenChainReason = "next chunk pointer out of range at chunk " + (chunks - 1);
            break;
          }

          final PageId nextPageId = new PageId(database, file.getFileId(), chunkPageId);
          final boolean nextRefreshable = isPageReadAfreshByARetry(walkTransaction, repeatableRead, nextPageId, chainTrace,
                  chunks, refreshableChunks);

          // A getPage that throws pins nothing: the transaction caches a page only once it has loaded it
          // #16310: a view of the chunk lives until the record is assembled, below
          final BasePage nextPage = database.getTransaction().getPageForTransientReads(nextPageId, pageSize);
          brokenHopPage = chunkPageId;
          brokenHopRefreshable = nextRefreshable;

          final int nextRecordPositionInPage = getRecordPositionInPage(nextPage, chunkPositionInPage);
          if (nextRecordPositionInPage == 0) {
            brokenChainReason = CHUNK_SLOT_CLEANED_REASON + (chunks - 1);
            break;
          }

          // BY PAGE ID: BasePage.equals() ALSO COMPARES THE CLASS, AND A HEAD READ THROUGH THE SHARED VIEW IS NOT THE CLASS OF THE
          // PER-CALL VIEW THE HOP READS (#10820)
          if (nextPage.getPageId().equals(page.getPageId()) && currentRecordPositionInPage == nextRecordPositionInPage) {
            brokenChainReason = "chain loop detected at chunk " + (chunks - 1) + " (" + chunkPageId + "/"
                    + chunkPositionInPage + ")";
            break;
          }

          if (chunks >= CHUNKS_BEFORE_LOOP_DETECTION) {
            if (visitedChunks == null)
              visitedChunks = new LongHashSet();
            if (!visitedChunks.add(nextChunkPointer)) {
              brokenChainReason = "chain loop detected at chunk " + (chunks - 1) + " (" + chunkPageId + "/"
                      + chunkPositionInPage + " visited twice)";
              break;
            }
          }

          page = nextPage;
          currentSlot = chunkPositionInPage;
          currentRecordPositionInPage = nextRecordPositionInPage;

          // ALLOCATION-FREE, ONCE PER CHUNK OF THE CHAIN (#10656)
          final long currentMarker = page.readNumber(currentRecordPositionInPage);
          currentRecordHeaderSize = page.readNumberSize(currentRecordPositionInPage);

          if (currentMarker != NEXT_CHUNK) {
            brokenChainReason = "unexpected marker at chunk " + (chunks - 1);
            break;
          }
          // The hop landed on a chunk: the next iteration traces it, with the page it was read from
          brokenHopPage = -1;
          currentRefreshable = nextRefreshable;
        }
      } catch (final Exception e) {
        brokenChainReason = "error walking the chain: " + e.getMessage();
        brokenChainCause = e;
      }

      final Binary record = newRecordBuffer(firstPageId, (int) recordSize);
      for (int i = 0; i < chunks; i++)
        record.append(chunkViews[i]);

      if (brokenChainReason != null) {
        // A CHAIN THAT DOES NOT PARSE IS NOT CONTENTION (#6258). Retrying can only change the answer if the chain the
        // walk followed was not the committed one, so ask exactly that before spending the budget: prove the break
        // first against the newest committed image and then against this read's own chunks. When both agree, the
        // record is corrupted and every further attempt would walk into the same dead end and report a concurrency
        // problem that does not exist.
        final String confirmed = confirmBrokenChunkChain(originalRID, chainTrace, chunks, record, lastNextChunkPointer,
                headMarker);
        if (confirmed != null && brokenChainReason.startsWith(CHUNK_SLOT_CLEANED_REASON) && isHeadFreedAfterItsTails(firstPageId,
                firstChunkSlot, maxRetries))
          // #10987: A DELETE PUBLISHES ITS PAGES ONE AT A TIME, AND A TAIL CAN BE PUBLISHED BEFORE THE HEAD. THE CHAIN THAT LOOKED
          // CORRUPTED WAS A RECORD BEING DELETED, AND THE HEAD IS GONE NOW: A DELETED RECORD, WHICH THE SCAN SKIPS
          throw new RecordNotFoundException("Multi-page record " + originalRID + " was deleted during read", originalRID);

        if (confirmed != null)
          // Both reasons when they differ, and they can: this walk carries a loop detector the confirmation walk
          // answers as the wrong marker it finds where the chain doubles back. The first is what the READ hit, the
          // second what the committed image says - one diagnosis is not more true than the other, and an operator
          // holding a corrupted record wants the pair.
          throw new BrokenChunkChainException(
                  "Multi-page record " + originalRID + " has a broken chunk chain (" + brokenChainReason
                          + (confirmed.equals(brokenChainReason) ? "" : "; the committed image reports: " + confirmed)
                          + "): the record is corrupted and cannot be read. Run CHECK DATABASE FIX to repair it",
                  brokenChainCause);

        chainInconsistent = true;
      } else {
        // OUTSIDE the catch above, deliberately and as the page-version loop this replaced already was: everything
        // the validation reads OUT OF A PAGE is answered by isChunkStillTheOneRead, which never throws and reads a
        // chunk it cannot make sense of as a chunk that changed. What is left to come out of here is the failure to
        // LOAD a page at all, which is an I/O error and not a conflict - absorbing it would spend the retry budget
        // on a broken disk and then report it as "the record was modified during read".
        final int verdict;
        if (repeatableRead && isSnapshotOfThisTransaction(walkTransaction, originalRID, chainTrace, chunks))
          // #9070: exactly the images this record was validated on earlier in the transaction, so its snapshot, whatever
          // committed since. A commit made after that read is not a change made during this one.
          verdict = CHAIN_READ_UNCHANGED;
        else {
          verdict = validateChainReadAgainstOneCommit(chainTrace, chunks, record, lastNextChunkPointer, headMarker);
          if (verdict != CHAIN_READ_CHANGED && repeatableRead)
            // #9620: a chain read from pages not all pinned (a page past the component's page count is never pinned) is no
            // snapshot to compare against, but it is a read: the record is no longer one the transaction owes no image of
            walkTransaction.setSnapshotChunkChain(originalRID, isChainPinnedWhole(walkTransaction, chainTrace, chunks) ?
                    pagesAndVersions(chainTrace, chunks) :
                    NO_SNAPSHOT_CHAIN);
        }
        if (verdict == CHAIN_READ_REVALIDATED)
          database.getPageManager().incrementChunkChainReadRevalidations();
        chainInconsistent = verdict == CHAIN_READ_CHANGED;
      }

      if (!chainInconsistent) {
        record.position(0);
        return record;
      }

      database.getPageManager().incrementChunkChainReadRetries();

      // Decided BEFORE the pins are released: which chunks the next attempt reads from the same image is what the trace says
      final boolean worthRetrying = aRetryWouldReadSomethingElse(chainTrace, chunks, record, lastNextChunkPointer, headMarker,
              refreshableChunks > 0 || (brokenHopPage >= 0 && brokenHopRefreshable));

      if (repeatableRead)
        // #9070: a failed read leaves no pin behind. The pages it pinned itself may hold images of a commit the rest of
        // the chain predates, and kept pinned they would be taken by the retry, or by a later read, as images this
        // transaction already relied on.
        unpinPagesPinnedByThisRead(walkTransaction, chainTrace, chunks, brokenHopPage >= 0 && brokenHopRefreshable ?
                brokenHopPage :
                -1);

      if (!worthRetrying) {
        if (repeatableRead && walkTransaction.getSnapshotChunkChain(originalRID) == null
                && walkTransaction.getWrittenRecord(originalRID) == null) {
          // #9620: the transaction never read this record, so it owes no image of it: what refuses the read is only that
          // a page of its chain was pinned, before a concurrent rewrite, by the read of ANOTHER record living on it. The
          // newest committed state is the one complete image there is, exactly what a first read of a record on pages
          // the transaction does not hold returns. It is assembled without touching a pin (the reads that took them stay
          // repeatable) and kept, so every later read of the record in the transaction answers the same.
          final Binary newest = assembleFromNewestCommitted(firstPageId, firstChunkSlot, headMarker, maxRetries);
          if (newest != null) {
            walkTransaction.setSnapshotRecordContent(originalRID, newest.toByteArray());
            newest.position(0);
            return newest;
          }
        }
        throw new ConcurrentModificationException(
                "Multi-page record " + originalRID + " was modified during read and cannot be re-read in this "
                        + "transaction: its chunks are pinned by the transaction's own snapshot, so no retry can "
                        + "assemble a different one. Please retry the operation in a new transaction");
      }

      if (retry < maxRetries) {
        LogManager.instance().log(this, Level.FINE,
                "Multi-page record %s read inconsistent (attempt %d/%d), retrying...", originalRID,
                retry + 1, maxRetries);

        if (headRefreshable) {
          // Retry by re-fetching the first page with fresh data. Under REPEATABLE_READ through the transaction, which
          // pins it again: a head read from the page manager alone is not the one the next read of the record finds.
          final BasePage refreshedFirstPage = repeatableRead ?
                  walkTransaction.getPage(firstPageId, pageSize) :
                  database.getPageManager().getImmutablePage(firstPageId, pageSize, false, true);
          if (refreshedFirstPage == null)
            // #10944: THE PAGE THE RECORD LIVED ON IS GONE, SO IS THE RECORD: A DELETED RECORD, NOT A CONFLICT TO RETRY
            throw new RecordNotFoundException("First page of multi-page record " + originalRID + " was removed during read",
                    originalRID);

          firstPage = refreshedFirstPage;
          recordPositionInPage = getRecordPositionInPage(firstPage, firstChunkSlot);
          if (recordPositionInPage == 0)
            // #10944: THE HEAD SLOT WAS ZEROED UNDER THE READ, WHICH IS A DELETE. A RECORD THAT IS GONE IS NOT ONE A RETRY CAN
            // READ, AND THE SCAN SKIPS IT (BucketIterator) AS IT DOES A SINGLE-PAGE RECORD DELETED BETWEEN SLOT AND LOAD
            throw new RecordNotFoundException("Multi-page record " + originalRID + " was deleted during read", originalRID);
          recordMarker = firstPage.readNumber(recordPositionInPage);
          recordHeaderSize = firstPage.readNumberSize(recordPositionInPage);
          if (recordMarker != requestedHeadMarker)
            // THE SLOT NO LONGER HOLDS THE HEAD THIS READ WAS ASKED FOR. WALKING IT AS ONE HANDED OUT THE CONTENT OF ANOTHER
            // RECORD'S CONTINUATION CHUNK, TAKEN INTO THE SLOT OF A RECORD DELETED UNDER THE READ, AS THIS RECORD
            return readChangedHeadSlot(originalRID, firstPage, recordPositionInPage, recordMarker, recordHeaderSize,
                    requestedHeadMarker);
        }
        // Otherwise the head the transaction holds, which is the only one it can read: the tails are what can change
      } else
        throw new ConcurrentModificationException(
                "Multi-page record " + originalRID + " was modified during read after " + maxRetries
                        + " retries. Please retry the operation");
    }

    throw new DatabaseOperationException("Failed to load multi-page record " + originalRID);
  }

  /**
   * What a retry of {@link #loadMultiPageRecord} answers when the head slot it re-read no longer holds the head the read was
   * asked for. The slot is resolved on the page the retry just read, as a first read of the RID resolves it in
   * {@link #getRecordInternal(RID, boolean, boolean)}, and NOT by asking that method again: under {@code READ_COMMITTED} it
   * would start from the page the transaction holds, find the old head there and come back here for good.
   * <ul>
   *   <li>a plain record: the chain collapsed back into one (#6178), which is still this record;</li>
   *   <li>a placeholder pointer: the content is read where it points;</li>
   *   <li>anything else - a continuation chunk or the content of a placeholder taken into a slot the delete freed, or a head
   *   of the other kind - is not this record any more, which was deleted during the read.</li>
   * </ul>
   */
  private Binary readChangedHeadSlot(final RID originalRID, final BasePage headPage, final int recordPositionInPage,
                                     final long recordMarker, final int recordHeaderSize, final long requestedHeadMarker) {
    final boolean placeholderContentAsked = requestedHeadMarker == FIRST_CHUNK_PLACEHOLDER_CONTENT;
    final int contentPosition = recordPositionInPage + recordHeaderSize;

    if (recordMarker > 0)
      return headPage.getImmutableView(contentPosition, (int) recordMarker);
    if (placeholderContentAsked && recordMarker < RECORD_PLACEHOLDER_CONTENT)
      return headPage.getImmutableView(contentPosition, (int) -recordMarker);
    if (recordMarker == RECORD_PLACEHOLDER_POINTER)
      return getRecordInternal(new RID(originalRID.getBucketId(), headPage.readLong(contentPosition)), true, false);

    throw new RecordNotFoundException("Multi-page record " + originalRID + " was deleted during read", originalRID);
  }

  /**
   * Whether a chain broken by a freed chunk slot is a record whose delete is still being published (#10987). A delete frees
   * the chunks and the head in pages of their own, readers take no lock, and the pages are published in an order the
   * reader does not control: a tail page can be visible while the head still is, which is a chain indistinguishable from a
   * corrupted one for as long as the window lasts. Waits for the head to follow, a few microseconds at a time and for at most
   * {@code maxRetries} re-reads, and answers whether it did. A chain whose head never goes away is corrupted, and pays
   * only this bounded wait for its diagnosis.
   */
  private boolean isHeadFreedAfterItsTails(final PageId firstPageId, final int firstChunkSlot, final int maxRetries)
          throws IOException {
    for (int attempt = 0; attempt < maxRetries; attempt++) {
      LockSupport.parkNanos(HEAD_FREE_RECHECK_NANOS << Math.min(attempt, 6));
      database.getPageManager().incrementChunkChainReadRetries();

      // The page manager, not the transaction: this only looks, and must not pin an image the read does not rely on
      final BasePage head = database.getPageManager().getImmutablePage(firstPageId, pageSize, false, true);
      if (head == null || getRecordPositionInPage(head, firstChunkSlot) == 0)
        return true;
    }
    return false;
  }

  /**
   * Decides whether the chain {@link #loadMultiPageRecord} just walked is still the one it read (#6217).
   * <p>
   * Every chunk is checked against the NEWEST committed image of its page: unchanged page version means unchanged
   * chunk and costs a cache lookup, a moved page is compared byte for byte against what the read consumed. A page
   * that cannot be read at all is left alone, exactly as the version check that preceded this did - there is nothing
   * to compare against, and failing a read on it would be inventing a conflict.
   *
   * @param lastNextChunkPointer the continuation pointer the last traced chunk carried, decoded
   *                             ({@link #decodeNextChunkLink}): {@link #NO_NEXT_CHUNK} for a chain walked to its
   *                             end, and the pointer that could not be followed for a walk the chain broke (#6258) -
   *                             which is what lets a broken chain be validated by the same comparison as a whole one.
   * @param headMarker           the marker the head chunk carried when the walk started, {@link #FIRST_CHUNK} or
   *                             {@link #FIRST_CHUNK_PLACEHOLDER_CONTENT} (#6196). Carried rather than assumed because
   *                             it is part of what the comparison checks: a head whose marker changed under the read
   *                             is a slot that stopped being what it was, exactly like one whose size or pointer did.
   *
   * @param onlyChunksReadAgain  checks only the chunks a retry would read from the very same image, the ones not flagged
   *                             {@link #CHAIN_TRACE_REFRESHABLE} (#9070): whether one of them moved is whether a retry
   *                             is futile.
   *
   * @return {@link #CHAIN_READ_UNCHANGED}, {@link #CHAIN_READ_REVALIDATED} or {@link #CHAIN_READ_CHANGED}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private int validateChainRead(final long[] chainTrace, final int chunks, final Binary record,
                                final long lastNextChunkPointer, final long headMarker, final boolean onlyChunksReadAgain)
          throws IOException {
    int verdict = CHAIN_READ_UNCHANGED;
    int contentOffset = 0;

    for (int chunk = 0; chunk < chunks; ++chunk) {
      final int trace = chunk * CHAIN_TRACE_STRIDE;
      final int chunkSize = (int) chainTrace[trace + CHAIN_TRACE_CHUNK_SIZE];

      if (onlyChunksReadAgain && chainTrace[trace + CHAIN_TRACE_REFRESHABLE] != 0) {
        contentOffset += chunkSize;
        continue;
      }

      final BasePage currentPage = database.getPageManager()
              .getSharedPageForTransientReads(
                      new PageId(database, file.getFileId(), (int) chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER]), pageSize);

      if (currentPage != null && currentPage.getVersion() != chainTrace[trace + CHAIN_TRACE_PAGE_VERSION]) {
        // The pointer this chunk carries is the NEXT chunk's own (page, slot), so the chain's shape is checked with
        // the trace and nothing else: a chain that gained or lost a chunk, or whose next chunk was relocated, fails
        // here even when every byte of content is the same. The last chunk is the one exception - there is no next
        // trace entry to derive it from - so the walk hands its pointer over.
        final long nextChunkPointer = chunk + 1 < chunks ?
                chainTrace[(chunk + 1) * CHAIN_TRACE_STRIDE + CHAIN_TRACE_PAGE_NUMBER] * (long) maxRecordsInPage
                        + chainTrace[(chunk + 1) * CHAIN_TRACE_STRIDE + CHAIN_TRACE_SLOT] :
                lastNextChunkPointer;

        if (!isChunkStillTheOneRead(currentPage, (int) chainTrace[trace + CHAIN_TRACE_SLOT],
                chunk == 0 ? headMarker : NEXT_CHUNK, chunkSize, nextChunkPointer, record, contentOffset))
          return CHAIN_READ_CHANGED;

        verdict = CHAIN_READ_REVALIDATED;
      }

      contentOffset += chunkSize;
    }

    return verdict;
  }

  /**
   * Assembles a record from the newest committed images of its pages, through the page manager alone: no page is pinned
   * or released, so nothing any other read of the transaction relied on moves (#9620). The chain is validated like any
   * read ({@link #validateChainRead}) and walked again when a commit landed under the walk.
   * <p>
   * The validation is what makes the chain one commit's (Task 14 of #10662). A commit or a replicated apply puts its pages in the read
   * cache one at a time, so a walk can read the head chunk at one commit and the rest at another, and a validation running while that
   * publication is still open can find both equal to what the walk read. So the validation runs only once no publication is open,
   * waiting for an open one to end ({@link PageManager#awaitPublicationEnd}), and counts only when the publication sequence did not
   * move under it ({@link PageManager#getPublicationSequence()}): every chunk is then compared with the newest committed images of one
   * state, and a chunk a publication changed since the walk read it fails the comparison. A publication that touched none of the
   * chain's pages costs nothing but the wait. A walk that failed, or whose validation a publication overlapped, is walked again, up
   * to {@code maxRetries} times. When the last attempt was still in motion, the walk is redone once with the publications held off
   * ({@link PageManager#callWithPublicationsHeld}), which excludes both the local commits and the replicated apply of a replica
   * (#10941, #11455); it gives up only when no moment without a publication came within its wait. A head that is no chain any more is one page, so one commit, and is
   * answered at once.
   * <p>
   * Cost and liveness: a read waits at most {@code (maxRetries + 1)} x 20 ms, about 80 ms with the default {@code txRetries} of 3, and
   * only while publications stay open that long, plus the 100 ms the last redo can wait for one. The publication sequence is shared by
   * every database of the JVM, so a replica applying one entry for longer than that can keep it odd through all the attempts: the read
   * then fails with a retryable conflict (the apply pass retries the page), never with wrong data.
   * <p>
   * The walk mirrors the one in {@link #loadMultiPageRecord(RID, BasePage, int, long, int, boolean)}, chunk layout and trace
   * included, and must change with it. It is kept apart because that one reads through the transaction, which pins every
   * page it fetches, and diagnoses a chain it cannot follow, while this one may pin nothing and only gives up.
   *
   * @param headMarker the marker the head chunk carried in the image the caller read. A newest head of the same kind is
   *                   walked as a chain; a head that collapsed back into a plain record (#6178) is that record's content.
   *
   * @return the content, or null when the newest committed state is not one this read can serve: the record was
   * deleted, its slot now holds something else, or no attempt read the chain whole as one commit
   */
  private Binary assembleFromNewestCommitted(final PageId headPageId, final int headSlot, final long headMarker,
                                             final int maxRetries) throws IOException {
    return assembleFromNewestCommitted(headPageId, headSlot, headMarker, maxRetries, null);
  }

  /**
   * @param offPages when not null, receives the pages of every chunk AFTER the head of the chain that was served (nothing
   *                 is added for a head that collapsed into a plain record, or when null is returned)
   */
  private Binary assembleFromNewestCommitted(final PageId headPageId, final int headSlot, final long headMarker,
                                             final int maxRetries, final OffPagePages offPages) throws IOException {
    final Binary content = assembleCommitted(headPageId, headSlot, headMarker, maxRetries, offPages);
    return content == GAVE_UP_IN_MOTION ? null : content;
  }

  /** {@link #assembleCommitted}: the walk gave up with publications still open, not because the record is broken (#11364). */
  private static final Binary GAVE_UP_IN_MOTION = new Binary(0);

  /**
   * {@link #assembleFromNewestCommitted} that tells apart a give-up on a publication that never closed from a record no attempt could
   * assemble: the former is {@link #GAVE_UP_IN_MOTION}, which a caller must not return.
   */
  private Binary assembleCommitted(final PageId headPageId, final int headSlot, final long headMarker, final int maxRetries,
                                   final OffPagePages offPages) throws IOException {
    final PageManager pageManager = database.getPageManager();
    final CommittedWalk walk = new CommittedWalk();
    boolean inMotion = false;
    for (int retry = 0; retry <= maxRetries; retry++) {
      final long walkSequence = pageManager.getPublicationSequence();
      final int outcome = walkNewestCommitted(headPageId, headSlot, headMarker, walk);
      if (outcome == WALK_NOT_SERVABLE)
        return null;
      if (outcome == WALK_PLAIN)
        return walk.served(null);
      if (outcome == WALK_CHAIN) {
        if (validateAgainstOneCommit(pageManager, walk, headMarker) != CHAIN_READ_CHANGED)
          return walk.served(offPages);
        // CHANGED SINCE THE WALK, OR NO VALIDATION COULD RUN AGAINST ONE STATE
        inMotion = true;
      } else
        // NOT WALKED WHOLE: IN MOTION WHEN A PUBLICATION MOVED SINCE THE WALK STARTED, OTHERWISE A BROKEN CHAIN, WALKED AGAIN AS IT
        // ALWAYS WAS
        inMotion = (walkSequence & 1) != 0 || pageManager.getPublicationSequence() != walkSequence;
      if (inMotion)
        committedWalkRedos.incrementAndGet();
    }

    if (!inMotion)
      // A broken chain
      return null;

    committedWalkLockRedos.incrementAndGet();
    // The last redo holds the publications off (PageManager.callWithPublicationsHeld): the page-manager lock it took before excluded a
    // local commit but not the replicated apply of a replica (#10941), so a replica under write load gave up here on every busy read
    // Three answers besides a served record: NOT_SERVABLE_COMMITTED when the redo read one committed state and that state is no record
    // it can serve (a broken chain, or a head deleted or turned into another kind of slot), which the quiet path answers null;
    // GAVE_UP_IN_MOTION when it could not read one committed state; null from callAgainstOneCommit when the hold was not granted in
    // time. A broken chain reported as in motion was neither counted nor escalated by the COLUMNAR apply of a busy replica (#11784)
    final Binary served = callAgainstOneCommit(() -> {
      final long sequence = pageManager.getPublicationSequence();
      final int outcome = walkNewestCommitted(headPageId, headSlot, headMarker, walk);
      if (outcome == WALK_PLAIN)
        return walk.served(null);
      if ((sequence & 1) != 0)
        // A hold is granted only with no publication open and none can start under it: an odd sequence is a publisher that bypassed it
        return GAVE_UP_IN_MOTION;
      if (outcome == WALK_CHAIN) {
        if (validateChainRead(walk.chainTrace, walk.chunks, walk.record, NO_NEXT_CHUNK, headMarker, false) != CHAIN_READ_CHANGED
                && pageManager.getPublicationSequence() == sequence)
          return walk.served(offPages);
        return GAVE_UP_IN_MOTION;
      }
      // NOT WALKED WHOLE, OR NOT A RECORD THIS READ CAN SERVE, AGAINST ONE COMMITTED STATE: THE STATE ITSELF ANSWERS
      return pageManager.getPublicationSequence() == sequence ? NOT_SERVABLE_COMMITTED : GAVE_UP_IN_MOTION;
    });
    if (served == NOT_SERVABLE_COMMITTED)
      return null;
    return served != null ? served : GAVE_UP_IN_MOTION;
  }

  /**
   * What the redo of {@link #assembleCommitted} under the held publications answers for a committed state it read whole and could not
   * serve: a broken chain, or a head gone or turned into another kind of slot. Mapped to null before {@link #assembleCommitted} returns,
   * so it never leaves the method (#11784).
   */
  private static final Binary NOT_SERVABLE_COMMITTED = new Binary(0);

  /**
   * How long the redo of a read against one committed state waits for the publications in flight to end
   * ({@link PageManager#callWithPublicationsHeld}): longer than {@link #PUBLICATION_WAIT_NANOS}, since it is the last attempt and the
   * one that holds the next publication off.
   */
  private static final long PUBLICATION_HOLD_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

  /**
   * Runs {@code redo} with no publication open and the next one held off, so it reads one committed state whatever is being committed
   * or applied (#11455).
   *
   * @return what {@code redo} returned, or null when the publications in flight did not end in {@link #PUBLICATION_HOLD_WAIT_NANOS}
   */
  private <T> T callAgainstOneCommit(final Callable<T> redo) throws IOException {
    try {
      return database.getPageManager().callWithPublicationsHeld(PUBLICATION_HOLD_WAIT_NANOS, redo);
    } catch (final IOException | RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new DatabaseOperationException("Error reading a multi-page record against one committed state", e);
    }
  }

  /** How long a read or proof against one committed state waits for an open publication to end before it gives the attempt up. */
  private static final long PUBLICATION_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

  /**
   * {@link #validateChainRead} of a complete walk against the newest images of ONE committed state: run once no publication is open
   * (waiting up to {@link #PUBLICATION_WAIT_NANOS} for one to end), and taken only when the publication sequence did not move under it.
   *
   * @return the verdict, {@link #CHAIN_READ_CHANGED} also when no validation could run against one state
   */
  private int validateAgainstOneCommit(final PageManager pageManager, final CommittedWalk walk, final long headMarker)
          throws IOException {
    final long sequence = pageManager.awaitPublicationEnd(PUBLICATION_WAIT_NANOS);
    if ((sequence & 1) != 0)
      return CHAIN_READ_CHANGED;
    final int verdict = validateChainRead(walk.chainTrace, walk.chunks, walk.record, NO_NEXT_CHUNK, headMarker, false);
    return pageManager.getPublicationSequence() == sequence ? verdict : CHAIN_READ_CHANGED;
  }

  /** {@link #walkNewestCommitted}: the newest head is no record this read can serve (deleted, or now another kind of slot). */
  private static final int WALK_NOT_SERVABLE = 0;
  /** {@link #walkNewestCommitted}: the head collapsed back into a plain record, in {@link CommittedWalk#record}. */
  private static final int WALK_PLAIN        = 1;
  /** {@link #walkNewestCommitted}: the chain was walked to its end, in {@link CommittedWalk#record}; the caller validates it. */
  private static final int WALK_CHAIN        = 2;
  /** {@link #walkNewestCommitted}: the chain was not walked whole. */
  private static final int WALK_INCOMPLETE   = 3;

  /** The state of the walks of one {@link #assembleFromNewestCommitted}: the trace is reused by its attempts. */
  private static final class CommittedWalk {
    private long[] chainTrace = new long[CHAIN_TRACE_STRIDE * 8];
    private int    chunks;
    private Binary record;

    private Binary served(final OffPagePages offPages) {
      if (offPages != null)
        for (int chunk = 1; chunk < chunks; ++chunk)
          offPages.add((int) chainTrace[chunk * CHAIN_TRACE_STRIDE + CHAIN_TRACE_PAGE_NUMBER]);
      record.position(0);
      return record;
    }
  }

  /**
   * One walk of {@link #assembleFromNewestCommitted} over the newest committed images, tracing every chunk it read for the validation.
   *
   * @return {@link #WALK_NOT_SERVABLE}, {@link #WALK_PLAIN}, {@link #WALK_CHAIN} or {@link #WALK_INCOMPLETE}
   */
  private int walkNewestCommitted(final PageId headPageId, final int headSlot, final long headMarker, final CommittedWalk walk)
          throws IOException {
    walk.chunks = 0;
    walk.record = null;
    final BasePage head = database.getPageManager().getImmutablePage(headPageId, pageSize, false, true);
    if (head == null || headSlot >= head.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      return WALK_NOT_SERVABLE;
    final int headPosition = getRecordPositionInPage(head, headSlot);
    if (headPosition == 0)
      return WALK_NOT_SERVABLE;
    final long[] headSize = head.readNumberAndSize(headPosition);

    if (headSize[0] != headMarker) {
      // NO LONGER A CHAIN OF THE SAME KIND: SERVED ONLY WHEN IT IS NOW THE PLAIN SHAPE OF THE SAME KIND OF RECORD
      final long plainSize;
      if (headMarker == FIRST_CHUNK && headSize[0] > 0)
        plainSize = headSize[0];
      else if (headMarker == FIRST_CHUNK_PLACEHOLDER_CONTENT && headSize[0] < RECORD_PLACEHOLDER_CONTENT)
        plainSize = -headSize[0];
      else
        return WALK_NOT_SERVABLE;
      // A single page image is one commit by itself. A size that does not fit the page is not a record to serve
      final int contentPosition = (int) (headPosition + headSize[1]);
      if ((long) contentPosition + plainSize > head.getMaxContentSize())
        return WALK_NOT_SERVABLE;
      final Binary plain = new Binary((int) plainSize);
      plain.append(head.getImmutableView(contentPosition, (int) plainSize));
      walk.record = plain;
      return WALK_PLAIN;
    }

    long[] chainTrace = walk.chainTrace;
    int chunks = 0;
    boolean complete = false;
    LongHashSet visitedChunks = null;
    final Binary record = new Binary();
    try {
      BasePage page = head;
      int slot = headSlot;
      int position = headPosition;
      long[] size = headSize;
      while (true) {
        final int chunkSize = page.readInt((int) (position + size[1]));
        final long nextChunkPointer = decodeNextChunkLink(page.readLong((int) (position + size[1] + INT_SERIALIZED_SIZE)));
        record.append(page.getImmutableView((int) (position + size[1] + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE), chunkSize));

        if (chunks * CHAIN_TRACE_STRIDE == chainTrace.length)
          walk.chainTrace = chainTrace = Arrays.copyOf(chainTrace, chainTrace.length * 2);
        final int trace = chunks * CHAIN_TRACE_STRIDE;
        chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER] = page.pageId.getPageNumber();
        chainTrace[trace + CHAIN_TRACE_PAGE_VERSION] = page.getVersion();
        chainTrace[trace + CHAIN_TRACE_SLOT] = slot;
        chainTrace[trace + CHAIN_TRACE_CHUNK_SIZE] = chunkSize;
        ++chunks;
        if (chunks == 1) {
          final Runnable walkHook = committedWalkHookForTesting;
          if (walkHook != null)
            walkHook.run();
        }

        if (nextChunkPointer == NO_NEXT_CHUNK) {
          complete = true;
          break;
        }

        final int chunkPageId = (int) (nextChunkPointer / maxRecordsInPage);
        if (chunkPageId >= getReadablePageCount())
          break;
        if (visitedChunks == null)
          visitedChunks = new LongHashSet();
        if (!visitedChunks.add(nextChunkPointer))
          break;

        page = database.getPageManager().getImmutablePage(new PageId(database, file.getFileId(), chunkPageId), pageSize, false, true);
        slot = (int) (nextChunkPointer % maxRecordsInPage);
        if (page == null || slot >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
          break;
        position = getRecordPositionInPage(page, slot);
        if (position == 0)
          break;
        size = page.readNumberAndSize(position);
        if (size[0] != NEXT_CHUNK)
          break;
      }
    } catch (final RuntimeException e) {
      // A chunk read out of bounds: a chain in motion, or a broken one. Either way not one this read can serve as is
      LogManager.instance().log(this, Level.FINE, "Error assembling the newest committed image of the chain at %s/%d", e,
              headPageId, headSlot);
    }

    if (!complete)
      return WALK_INCOMPLETE;
    walk.chunks = chunks;
    walk.record = record;
    return WALK_CHAIN;
  }

  /**
   * {@link #validateChainRead} against the newest images of ONE committed state. A commit puts its pages in the read cache one
   * at a time, so a validation running while one is published can find the head chunk already at the new commit and a
   * continuation chunk still at the old one, both equal to what the walk read: a record that never existed accepted as
   * current, and under {@code REPEATABLE_READ} recorded as the transaction's snapshot of it. The publication sequence tells
   * whether a publication overlapped the validation ({@link PageManager#getPublicationSequence()}, #9369); when one did, the
   * validation runs again with the publications held off ({@link PageManager#callWithPublicationsHeld}): the page-manager lock it
   * ran under before did not exclude the replicated apply (#11283), which on a busy replica was open again on every attempt (#11455). A chain found changed needs no second look: a chunk that differs from the newest image belongs to a commit made after the walk read it.
   */
  private int validateChainReadAgainstOneCommit(final long[] chainTrace, final int chunks, final Binary record,
                                                final long lastNextChunkPointer, final long headMarker) throws IOException {
    final PageManager pageManager = database.getPageManager();
    // #11455: WAIT OUT A PUBLICATION IN FLIGHT BEFORE VALIDATING, AS validateAgainstOneCommit DOES. A REPLICA UNDER WRITE LOAD
    // ALWAYS HAS ONE OPEN, AND WITHOUT THE WAIT EVERY ATTEMPT FAILED AT ONCE ON THE ODD SEQUENCE, SO THE WHOLE RETRY BUDGET WAS SPENT
    // IN MICROSECONDS ON AN APPLY THAT TAKES MILLISECONDS, AND THE READ FAILED WITH A CONCURRENT MODIFICATION ON A RECORD NOBODY HAD
    // TOUCHED
    final long sequence = pageManager.awaitPublicationEnd(PUBLICATION_WAIT_NANOS);
    final int verdict = validateChainRead(chainTrace, chunks, record, lastNextChunkPointer, headMarker, false);
    if (verdict == CHAIN_READ_CHANGED || ((sequence & 1) == 0 && pageManager.getPublicationSequence() == sequence))
      return verdict;

    // #11455: THE REDO HOLDS THE PUBLICATIONS OFF. A REPLICA APPLIES ITS ENTRIES BACK TO BACK WITHOUT THE PAGE-MANAGER LOCK (#11283), SO
    // A REDO UNDER THAT LOCK FOUND THE NEXT APPLY OPEN ON EVERY ATTEMPT AND THE READ FAILED. THE SEQUENCE IS STILL CHECKED: A HOLD
    // IS GRANTED ONLY WITH NO PUBLICATION OPEN AND NONE CAN START UNDER IT, SO A MOVE HERE WOULD BE A PUBLISHER THAT BYPASSED IT
    final Integer held = callAgainstOneCommit(() -> {
      final long locked = pageManager.getPublicationSequence();
      if ((locked & 1) != 0)
        return CHAIN_READ_CHANGED;
      final int lockedVerdict = validateChainRead(chainTrace, chunks, record, lastNextChunkPointer, headMarker, false);
      return pageManager.getPublicationSequence() == locked ? lockedVerdict : CHAIN_READ_CHANGED;
    });
    // NO MOMENT WITHOUT A PUBLICATION CAME: THE CHAIN IS IN MOTION, WHICH IS WHAT THE RETRY IS FOR
    return held != null ? held : CHAIN_READ_CHANGED;
  }

  /**
   * Runs a proof that a chunk chain is broken against ONE committed state. The proof walks the newest committed images, and a
   * commit being published puts its pages there one at a time: a head chunk already pointing at a slot its commit has not
   * published yet reads as a cleaned slot, and that is a permanent verdict, the record reported as corrupted and handed to
   * CHECK DATABASE FIX. The proof runs once no publication is open (waiting up to {@link #PUBLICATION_WAIT_NANOS} for one to end), and
   * a proof that a publication overlapped is run again with the publications held off ({@link #callAgainstOneCommit}), the sequence
   * checked inside it too; a proof that a publication still overlapped, or that found no moment without one, is void. A proof that
   * finds nothing broken is never doubted: it is the one that changes nothing.
   */
  // Package-private: visible for testing
  String provenAgainstOneCommit(final Callable<String> proof) throws Exception {
    final PageManager pageManager = database.getPageManager();
    // #11505: WAIT OUT A PUBLICATION IN FLIGHT BEFORE PROVING, AS validateChainReadAgainstOneCommit DOES (#11455). A REPLICA UNDER
    // WRITE LOAD ALWAYS HAS ONE OPEN, AND WITHOUT THE WAIT A GENUINELY BROKEN CHAIN WAS NEVER PROVEN: THE READ RETRIED TO EXHAUSTION
    // AND REPORTED CONTENTION INSTEAD OF POINTING AT CHECK DATABASE FIX
    final long sequence = pageManager.awaitPublicationEnd(PUBLICATION_WAIT_NANOS);
    final String reason = proof.call();
    if (reason == null || ((sequence & 1) == 0 && pageManager.getPublicationSequence() == sequence))
      return reason;
    // #11505: THE REDO HOLDS THE PUBLICATIONS OFF. THE PAGE-MANAGER LOCK IT RAN UNDER BEFORE EXCLUDED A LOCAL COMMIT BUT NOT THE
    // REPLICATED APPLY (#11283), WHICH A BUSY REPLICA HAD OPEN AGAIN ON EVERY ATTEMPT. A PUBLICATION OPEN OR MOVED HERE STILL MAKES
    // THE PROOF VOID: NOT PROVEN, SO THE CALLER FALLS BACK TO ITS RETRY RATHER THAN CONDEMN A RECORD
    return callAgainstOneCommit(() -> {
      final long held = pageManager.getPublicationSequence();
      if ((held & 1) != 0)
        return null;
      final String heldReason = proof.call();
      return heldReason == null || pageManager.getPublicationSequence() == held ? heldReason : null;
    });
  }

  /** Whether every chunk of the traced chain was read from a page this transaction holds, at the version it read. */
  private boolean isChainPinnedWhole(final TransactionContext transaction, final long[] chainTrace, final int chunks) {
    for (int chunk = 0; chunk < chunks; ++chunk) {
      final int trace = chunk * CHAIN_TRACE_STRIDE;
      final BasePage pinned = transaction.getPinnedPage(
              new PageId(database, file.getFileId(), (int) chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER]));
      if (pinned == null || pinned.getVersion() != chainTrace[trace + CHAIN_TRACE_PAGE_VERSION])
        return false;
    }
    return true;
  }

  /**
   * Whether the traced chain was read from exactly the page images this transaction validated the record on before
   * (#9070). A page version names one committed image of the page, so the same (page, version) list is the same chain,
   * byte for byte.
   */
  private static boolean isSnapshotOfThisTransaction(final TransactionContext transaction, final RID rid,
                                                     final long[] chainTrace, final int chunks) {
    final long[] snapshot = transaction.getSnapshotChunkChain(rid);
    if (snapshot == null || snapshot.length != chunks * 2)
      return false;
    for (int chunk = 0; chunk < chunks; ++chunk) {
      final int trace = chunk * CHAIN_TRACE_STRIDE;
      if (snapshot[chunk * 2] != chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER]
              || snapshot[chunk * 2 + 1] != chainTrace[trace + CHAIN_TRACE_PAGE_VERSION])
        return false;
    }
    return true;
  }

  /** The (page, version) pairs of the traced chain, in chain order: what {@link #isSnapshotOfThisTransaction} compares. */
  private static long[] pagesAndVersions(final long[] chainTrace, final int chunks) {
    final long[] pairs = new long[chunks * 2];
    for (int chunk = 0; chunk < chunks; ++chunk) {
      final int trace = chunk * CHAIN_TRACE_STRIDE;
      pairs[chunk * 2] = chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER];
      pairs[chunk * 2 + 1] = chainTrace[trace + CHAIN_TRACE_PAGE_VERSION];
    }
    return pairs;
  }

  /**
   * Whether a retry of the chain walk reads the page {@code pageId} afresh (#9070): a page the transaction does not
   * hold is read from the page manager again, and under {@code REPEATABLE_READ} so is one this very read pinned, which
   * the retry releases first. A page the transaction held before the read (pinned by an earlier read, or modified by the
   * transaction itself) answers every attempt with the image it already has.
   */
  private static boolean isPageReadAfreshByARetry(final TransactionContext transaction, final boolean repeatableRead,
                                                  final PageId pageId, final long[] chainTrace, final int chunks,
                                                  final int refreshableChunks) {
    if (transaction == null || transaction.getPinnedPage(pageId) == null)
      return true;

    if (repeatableRead && refreshableChunks > 0) {
      // Pinned, but possibly by this very walk at an earlier chunk on the same page: the newest such chunk says by whom
      final int pageNumber = pageId.getPageNumber();
      for (int chunk = chunks - 1; chunk >= 0; --chunk) {
        final int trace = chunk * CHAIN_TRACE_STRIDE;
        if (chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER] == pageNumber)
          return chainTrace[trace + CHAIN_TRACE_REFRESHABLE] != 0;
      }
    }
    return false;
  }

  /**
   * Releases the pages a failed chain walk pinned itself, the chunks flagged {@link #CHAIN_TRACE_REFRESHABLE} plus the
   * page of a hop that broke ({@code brokenHopPage}, or -1), so a retry pins their newest copies (#9070).
   */
  private void unpinPagesPinnedByThisRead(final TransactionContext transaction, final long[] chainTrace, final int chunks,
                                          final int brokenHopPage) {
    for (int chunk = 0; chunk < chunks; ++chunk) {
      final int trace = chunk * CHAIN_TRACE_STRIDE;
      if (chainTrace[trace + CHAIN_TRACE_REFRESHABLE] != 0)
        transaction.unpinPage(new PageId(database, file.getFileId(), (int) chainTrace[trace + CHAIN_TRACE_PAGE_NUMBER]));
    }
    if (brokenHopPage >= 0)
      transaction.unpinPage(new PageId(database, file.getFileId(), brokenHopPage));
  }

  /**
   * Whether another attempt at {@link #loadMultiPageRecord} could possibly read anything other than what this one
   * just did (#6258).
   * <p>
   * The retry exists for {@code READ_COMMITTED}, where the transaction caches no page: every attempt re-reads the
   * whole chain from the {@link PageManager}, so a read torn by a commit landing mid-walk genuinely reassembles
   * cleanly on the next pass. Under {@code REPEATABLE_READ} a page the transaction held before the read answers every
   * attempt with the image it already has, so a chunk on such a page that no longer matches the newest commit is
   * matched against it again at every attempt and fails again: the whole retry budget spent on a verdict that was
   * settled before the first retry started, on the slowest read path there is, under contention, on the largest
   * records.
   * <p>
   * The question is answered from the trace rather than from the isolation level, because the isolation level is not
   * actually what decides it: a retry is worth making when some page is read afresh by it
   * ({@link #CHAIN_TRACE_REFRESHABLE}) and every chunk read from a page that is not still matches the newest committed
   * state (#9070). When either fails, the next walk reproduces the mismatch, and the read fails now instead of three
   * chain walks from now.
   *
   * @param anyPageReadAfresh whether a chunk of the trace, or the page of a hop that broke, is read afresh by a retry.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private boolean aRetryWouldReadSomethingElse(final long[] chainTrace, final int chunks, final Binary record,
                                               final long lastNextChunkPointer, final long headMarker,
                                               final boolean anyPageReadAfresh) throws IOException {
    if (chunks == 0)
      // Nothing was read: there is no evidence a retry is futile.
      return true;

    if (!anyPageReadAfresh)
      return false;

    // onlyChunksReadAgain: the chunks a retry reads afresh are skipped, a change there is exactly what a retry fixes
    return validateChainRead(chainTrace, chunks, record, lastNextChunkPointer, headMarker, true) != CHAIN_READ_CHANGED;
  }

  /**
   * Confirms that a chunk chain {@link #loadMultiPageRecord} could not parse is genuinely broken rather than a
   * record that moved under the read (#6258), and returns the reason it is broken, or {@code null} when the break
   * cannot be told apart from contention - in which case the caller retries exactly as it always did.
   * <p>
   * Two questions, in this order, because the second is the guard for the first:
   * <ol>
   * <li>Does the chain still fail to walk on the NEWEST committed image of its pages? A commit publishes its pages
   * one at a time and readers take no lock, so a chain caught mid-publication can look broken for a few microseconds
   * while being perfectly sound at both ends of it - and a walk that used this transaction's pinned pages can be
   * following a chain that has since been rewritten. A clean walk here answers both: this is contention.</li>
   * <li>Are the chunks this read consumed still, byte for byte, the ones the newest committed image holds? This is
   * the guard the pre-existing {@link #isChunkChainBroken} probe never had: it is what rules out the half-published
   * commit, whose new pages would have moved the record under this read.</li>
   * </ol>
   * Only when the fresh walk is broken AND the read's own chunks are current is the record corrupted, and only then
   * does the read stop retrying and say so.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private String confirmBrokenChunkChain(final RID rid, final long[] chainTrace, final int chunks, final Binary record,
                                         final long lastNextChunkPointer, final long headMarker) {
    try {
      return provenAgainstOneCommit(() -> {
        final String reason = findBrokenChunkChainInNewestCommitted(rid);
        if (reason == null)
          // THE COMMITTED CHAIN WALKS CLEANLY: what this read met was a chain in motion, which is what the retry is for.
          return null;

        return validateChainRead(chainTrace, chunks, record, lastNextChunkPointer, headMarker, false) == CHAIN_READ_CHANGED ?
                null :
                reason;
      });
    } catch (final Exception e) {
      // Could not prove corruption (an I/O fault, most likely): fall back to the retry rather than condemn a record.
      LogManager.instance()
              .log(this, Level.FINE, "Unable to confirm whether the chunk chain of %s is broken", e, rid);
      return null;
    }
  }

  /**
   * The delete path's counterpart of {@link #confirmBrokenChunkChain}: confirms that a chunk chain
   * {@link #deleteRecordInternal} could not walk is genuinely broken rather than a record that MOVED under the
   * delete, and returns the reason it is broken, or {@code null} when the break cannot be told apart from
   * contention - in which case the caller keeps the retryable {@link ConcurrentModificationException} it always
   * raised (#6282, item 1).
   * <p>
   * The read path answers its second question with the bytes it consumed; a delete consumes none, so it asks a
   * sharper one instead: does the newest committed image fail at the SAME HOP, to the SAME TARGET? Two facts make
   * that the right question. A commit publishes its pages one at a time and readers take no lock, so a chain caught
   * mid-publication can look broken while being sound at both ends of it - and a clean walk here rules that out. And
   * a chain that is broken in the committed image but broken SOMEWHERE ELSE is not the chain this delete walked at
   * all: the record was rewritten under it, which is contention and must keep its retry rather than earn the
   * permanent verdict.
   * <p>
   * Only when both agree does the delete stop calling corruption contention. Everything else - an I/O fault while
   * confirming, a record that has since been deleted or rewritten as a single-page one - falls back to the retry
   * rather than condemn a record, because the verdict is not merely a message: it is non-retryable, and it points
   * the operator at {@code CHECK DATABASE FIX}, which DELETES the record.
   *
   * @param chunkId          index of the chunk whose continuation pointer the delete could not follow
   * @param nextChunkPointer the pointer it could not follow
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private String confirmBrokenChunkChainOnDelete(final RID rid, final int chunkId, final long nextChunkPointer) {
    try {
      return provenAgainstOneCommit(() -> {
        final ChunkChainWalk walk = new ChunkChainWalk();
        final String reason = findBrokenChunkChainInNewestCommitted(rid, walk);
        if (reason == null)
          // THE COMMITTED CHAIN WALKS CLEANLY (or the record is no longer a chunked one): contention, which is what
          // the retry is for.
          return null;

        if (walk.brokenAtChunk != chunkId || walk.brokenAtPointer != nextChunkPointer)
          // BROKEN, BUT NOT WHERE THIS DELETE BROKE: a different chain, so a record that moved rather than a corrupt one.
          return null;

        return reason;
      });
    } catch (final Exception e) {
      // Could not prove corruption (an I/O fault, most likely): fall back to the retry rather than condemn a record.
      LogManager.instance()
              .log(this, Level.FINE, "Unable to confirm whether the chunk chain of %s is broken", e, rid);
      return null;
    }
  }

  /**
   * {@link #findBrokenChunkChain} against the newest committed image of every page, transaction snapshot and all
   * page versions ignored. Returns {@code null} when the chain walks cleanly, and also when the record is no longer
   * there to walk (deleted, or no longer a chunked record): that is a record that changed, not a broken chain.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private String findBrokenChunkChainInNewestCommitted(final RID rid) throws IOException {
    return findBrokenChunkChainInNewestCommitted(rid, new ChunkChainWalk());
  }

  /**
   * @param walk collects the chunks the confirmation walk went through and WHERE it broke, so a caller can compare
   *             the committed image's break against the one it met itself rather than merely agree with it (#6282).
   */
  private String findBrokenChunkChainInNewestCommitted(final RID rid, final ChunkChainWalk walk) throws IOException {
    if (namesNoSlot(rid.getPosition()))
      // #14518: no record to walk, and "broken" is what a caller escalates to a FORCE delete
      return null;
    final int pageNumber = (int) (rid.getPosition() / maxRecordsInPage);
    final int positionInPage = (int) (rid.getPosition() % maxRecordsInPage);
    if (pageNumber >= getReadablePageCount())
      return null;

    final BasePage head = database.getPageManager()
            .getImmutablePage(new PageId(database, file.getFileId(), pageNumber), pageSize, false, true);
    if (head == null)
      return null;

    if (positionInPage >= head.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
      return null;

    final int recordPositionInPage = getRecordPositionInPage(head, positionInPage);
    if (recordPositionInPage == 0)
      // DELETED UNDER THE READ
      return null;

    if (!isChunkHead(head.readNumber(recordPositionInPage)))
      // NO LONGER A MULTI-PAGE RECORD: the record was rewritten under the read.
      return null;

    return findBrokenChunkChain(rid, head, recordPositionInPage, true, walk);
  }

  /**
   * Whether {@code slot} of {@code page} still holds, byte for byte, the chunk a read consumed from it: the marker
   * that says which kind of chunk it is, the size it declares, the pointer it carries to the next one, and its
   * content - which lives in {@code record}, from {@code contentOffset}, because that is where the read copied it.
   * <p>
   * Never throws: a chunk that cannot be read where one was is a chunk that changed, which is the answer this
   * question wants for it anyway.
   */
  private boolean isChunkStillTheOneRead(final BasePage page, final int slot, final long expectedMarker,
                                         final int chunkSize, final long nextChunkPointer, final Binary record,
                                         final int contentOffset) {
    try {
      if (slot >= page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET))
        return false;

      final int chunkPositionInPage = getRecordPositionInPage(page, slot);
      if (chunkPositionInPage == 0)
        // The slot was freed: this chunk is no longer part of any record.
        return false;

      final long[] marker = page.readNumberAndSize(chunkPositionInPage);
      if (marker[0] != expectedMarker)
        return false;

      final int headerPos = (int) (chunkPositionInPage + marker[1]);
      if (page.readInt(headerPos) != chunkSize
              || decodeNextChunkLink(page.readLong(headerPos + INT_SERIALIZED_SIZE)) != nextChunkPointer)
        return false;

      final int contentPos = headerPos + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE;
      if (contentPos + chunkSize > page.getMaxContentSize())
        return false;

      // A chunk is up to a page long, so the content comparison is bulk (one intrinsified Arrays.equals over the two
      // heap arrays, stopping at the first difference) rather than a byte loop through the accessors.
      return page.isSameContentAs(contentPos, record, contentOffset, chunkSize);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Unable to re-read chunk %d of page %s during a chunked read", e, slot,
              page.getPageId());
      return false;
    }
  }

  /**
   * Whether the chunk whose size field sits at {@code chunkHeaderPos} describes itself legally: a non-negative size
   * whose {@code [int size][long nextChunk][content]} image fits inside the page's content area.
   * <p>
   * <b>LONG arithmetic, and that is the whole reason this is a method rather than three copies of an expression</b>
   * (PR review on #6282): {@code chunkHeaderPos + 12 + Integer.MAX_VALUE} overflows an int to a NEGATIVE number,
   * which passes any {@code > getMaxContentSize()} test - so the largest corrupt size representable walked straight
   * through the guard written to stop it, while smaller ones were caught. The {@code chunkSize < 0} half only ever
   * covered a size STORED as negative, not one that wraps the sum.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static boolean chunkImageFitsPage(final BasePage page, final int chunkHeaderPos, final int chunkSize) {
    return chunkSize >= 0
            && (long) chunkHeaderPos + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE + chunkSize <= page.getMaxContentSize();
  }

  /**
   * @throws PageCorruptionException when the slot-table entry points inside the page header, which no writer can
   *                                 produce: the page was READ fine, its CONTENTS are nonsense. A distinct type
   *                                 rather than a plain {@link IOException} because a few lines away in the same
   *                                 chunk-chain walk an {@code IOException} means the exact opposite - the disk
   *                                 failed, so nothing at all is proved about the record (#6282).
   */
  private int getRecordPositionInPage(final BasePage page, final int positionInPage) throws IOException {
    final int recordPositionInPage = (int) page.readUnsignedInt(PAGE_RECORD_TABLE_OFFSET + positionInPage * INT_SERIALIZED_SIZE);
    if (recordPositionInPage != 0 && recordPositionInPage < contentHeaderSize)
      throw new PageCorruptionException(
          "Invalid record #" + fileId + ":" + recordPosition(page.pageId.getPageNumber(), maxRecordsInPage, positionInPage));
    return recordPositionInPage;
  }

  /**
   * Splits a record that does not fit its page into a chunk chain, writing the head chunk in the space the slot
   * already has on {@code currentPage} and the rest on other pages.
   *
   * @param firstChunkCoverage {@link MutablePage#COVERAGE_SLOT_MERGE} when the caller tracked this slot's images so
   *                           the disjoint-slot merge can replay the head chunk (#6129), or 0 when it did not - in
   *                           which case the caller has ALREADY poisoned this page. Only the writes landing on it are
   *                           declared: the chunks placed on the other pages stay undeclared, and those pages are
   *                           poisoned below.
   * @param slotBytesAlreadyOwned how many of {@code availableSpaceForFirstChunk} the slot already held (and the page
   *                           statistics already knew about) before this call: 0 for a record being created, and for
   *                           a record spilling out of its page its own footprint plus whatever the in-page shift
   *                           just claimed for it (#6149). The rest is free tail this write takes, which is what
   *                           {@link #updatePageStatistics} has to be told (#6154).
   * @param isPlaceHolderContent whether the record being written is the CONTENT of a placeholder rather than a record
   *                           of its own, which decides the marker its head chunk is stamped with (#6196). The
   *                           chain behind it is identical either way - only the head says which it is, and it is the
   *                           only place that information exists once the negated size marker is out of reach.
   */
  private void writeMultiPageRecord(final RID originalRID, final Binary buffer, MutablePage currentPage, int newPosition,
                                    final int availableSpaceForFirstChunk, final int firstChunkCoverage,
                                    final int slotBytesAlreadyOwned, final boolean isPlaceHolderContent) throws IOException {
    // The page hosting the HEAD chunk is the caller's business (#6129): it either tracked the slot or poisoned the
    // page. The pages the continuation chunks land on are poisoned by writeContinuationChunks.
    final MutablePage firstPage = currentPage;
    final int headChunkPageToAvoid = headChunkPageToAvoid(firstPage, firstChunkCoverage);

    int bufferSize = buffer.size();

    final int previousCoverage = currentPage.beginCoveredWrite(firstChunkCoverage);
    // #11925: the head chunk fills exactly the availableSpaceForFirstChunk bytes it is given, and every caller gives it
    // either the slot's own footprint (plus what an in-page shift just claimed for it) or the run to the end of the
    // content area, so it leaves no hole. The chunks placed after it, on this page or another, are declared by
    // writeContinuationChunks: each one is appended at the content end of its page.
    final boolean previousPackedWrite = currentPage.beginPackedWrite();
    final int byteWritten;
    int chunkSize;
    try {
      // WRITE THE 1ST CHUNK
      byteWritten = currentPage.writeNumber(newPosition,
              isPlaceHolderContent ? FIRST_CHUNK_PLACEHOLDER_CONTENT : FIRST_CHUNK);

      newPosition += byteWritten;

      // WRITE CHUNK SIZE
      chunkSize = availableSpaceForFirstChunk - byteWritten - INT_SERIALIZED_SIZE - LONG_SERIALIZED_SIZE;
      currentPage.writeInt(newPosition, chunkSize);

      currentPage.writeByteArray(newPosition + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE, buffer.getContent(),
              buffer.getContentBeginOffset(), chunkSize);
    } finally {
      currentPage.endPackedWrite(previousPackedWrite);
      currentPage.endCoveredWrite(previousCoverage);
    }

    // #6154: the head chunk is the biggest bite anything takes out of a bucket page - a record spilling as the LAST
    // record of its page is given its own footprint PLUS the whole free tail, and a record being created is given the
    // tail outright - and it was the one chunk never fed into the free-space statistics, which then went on offering
    // the allocator a page with nothing left. Whatever the head chunk did not already own is tail it takes, and it
    // takes ALL of it whenever it takes any, so this lands the page's free space on exactly 0 and drops its entry.
    final int freeTailTakenByHeadChunk = availableSpaceForFirstChunk - slotBytesAlreadyOwned;
    if (freeTailTakenByHeadChunk > 0)
      updatePageStatistics(firstPage, freeTailTakenByHeadChunk, -freeTailTakenByHeadChunk);

    newPosition += INT_SERIALIZED_SIZE;

    // SAVE THE POSITION OF THE POINTER TO THE NEXT CHUNK
    int nextChunkPointerOffset = newPosition;

    bufferSize -= chunkSize;
    writeContinuationChunks(originalRID, currentPage, nextChunkPointerOffset, firstChunkCoverage, buffer.getContent(),
            buffer.getContentBeginOffset() + chunkSize, bufferSize, headChunkPageToAvoid, 0L);
  }

  /**
   * Writes {@code bufferSize} bytes of {@code content}, from {@code contentOffset}, as continuation ({@link #NEXT_CHUNK}) chunks on pages other than
   * {@code currentPage}, linking the first one from the next-chunk pointer at {@code nextChunkPointerOffset} of
   * {@code currentPage} and ending the last one with {@code chainTail}: 0 for a chain that ends there, or the pointer of
   * the chunk that used to follow when the content is spliced into the middle of an existing chain (#10669). Written
   * back exactly as it was read, in whichever encoding the chain used (#10853), so it is never decoded here.
   * <p>
   * DISJOINT-SLOT MERGE (#5381): a multi-page write places chunk records onto pages via inline record-table writes that
   * bypass create/update/deleteRecordInternal, so it is NOT tracked. A chunk landing on a REUSED page that also holds a
   * tracked single-slot write would let the rebase re-derive that page from the tracked slot alone and silently drop
   * the chunk (corrupting the record). Every page a chunk lands on is poisoned so none of them can be rebased. Poisoning
   * a brand-new page is harmless (new pages are never rebase-tracked).
   *
   * @param originalRID          the record the chain belongs to, named by the refusal of a link to position 0 (#10701).
   * @param firstPointerCoverage coverage the pointer written into {@code currentPage} is declared under: the head
   *                             chunk's coverage for a fresh spill (#6129), 0 otherwise.
   * @param pageToAvoid          a page the chunks may not land on, or -1 (see {@link #findAvailableSpace}).
   */
  private void writeContinuationChunks(final RID originalRID, MutablePage currentPage, int nextChunkPointerOffset,
                                       final int firstPointerCoverage,
                                       final byte[] content, int contentOffset, int bufferSize, final int pageToAvoid,
                                       final long chainTail) throws IOException {
    final TransactionContext slotTx = database.getTransactionIfExists();
    final boolean poisonSlots = slotTx != null && slotTx.isSlotMergeEnabled();
    final MutablePage firstPage = currentPage;
    int newPosition = 0;
    int chunkSize;

    // WRITE ALL THE REMAINING CHUNKS IN NEW PAGES
    int txPageCounter = getTotalPages();
    while (bufferSize > 0) {
      MutablePage nextPage = null;
      int recordIdInPage = 0;

      final int spaceNeededForChunk = chunkFootprint(CHUNK_MARKER_BUDGET, bufferSize);

      final PageAnalysis pageAnalysis = findAvailableSpace(currentPage.pageId.getPageNumber(), spaceNeededForChunk, txPageCounter,
              true, pageToAvoid);

      // #11788: an existing page other transactions are inserting into is not this chain's to write on
      if (!pageAnalysis.createNewPage && claimPageForChunks(pageAnalysis.page.pageId.getPageNumber(), database.getTransaction())) {
        nextPage = database.getTransaction().getPageToModify(pageAnalysis.page.pageId, pageSize, false);

        if (nextPage.getVersion() != pageAnalysis.page.getVersion()) {
          // Page was modified by another committed transaction since the space analysis — skip reuse
          nextPage = null;
        } else {
          newPosition = pageAnalysis.newRecordPositionInPage;
          recordIdInPage = pageAnalysis.availablePositionIndex;

          // Verify the slot is still available on the actual mutable page (guard against stale analysis)
          final int existSlotOff = (int) nextPage.readUnsignedInt(
                  PAGE_RECORD_TABLE_OFFSET + recordIdInPage * INT_SERIALIZED_SIZE);
          final short curRecCount = nextPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
          if (recordIdInPage < curRecCount && existSlotOff != 0) {
            // Slot was consumed by another operation — fall through to create a new page
            nextPage = null;
          } else {
            // #11925: newPosition is the page's content end (getFreeSpaceInPage sets newRecordPositionInPage to
            // contentEndOffset of the last record, and the version check above refuses an analysis of a page changed
            // since), so the chunk below is an append and its slot is declared with it
            final boolean previousPackedWrite = nextPage.beginPackedWrite();
            try {
              nextPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + recordIdInPage * INT_SERIALIZED_SIZE, newPosition);

              if (recordIdInPage >= pageAnalysis.totalRecordsInPage)
                nextPage.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) (recordIdInPage + 1));
            } finally {
              nextPage.endPackedWrite(previousPackedWrite);
            }
          }
        }
      }

      if (nextPage == null) {
        // CREATE A NEW PAGE
        nextPage = addNewPage();
        txPageCounter = nextPage.getPageId().getPageNumber() + 1;
        newPosition = contentHeaderSize;
        final boolean previousPackedWrite = nextPage.beginPackedWrite();
        try {
          nextPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET, newPosition);
          nextPage.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) 1);
        } finally {
          nextPage.endPackedWrite(previousPackedWrite);
        }
      }

      if (poisonSlots)
        slotTx.poisonSlotRebasePage(fileId, nextPage.pageId.getPageNumber());

      // WRITE IN THE PREVIOUS PAGE POINTER THE CURRENT POSITION OF THE NEXT CHUNK
      linkNextChunk(originalRID, currentPage, nextChunkPointerOffset, nextPage, recordIdInPage,
              currentPage == firstPage ? firstPointerCoverage : 0);

      // The free tail this chunk is about to bite into, measured against the page's maximum content size - the same
      // base every other accounting in this class uses (#6358).
      final int freeSpaceBeforeChunk = nextPage.getMaxContentSize() - newPosition;

      // #11925: the chunk starts at the page's content end (the allocator's newRecordPositionInPage, or the first byte
      // of a new page) and takes at most the free tail, which the statistics are told right after: an append, as the
      // plain insert in createRecordInternal is, so it is declared hole-free like that one. A last chunk shorter than the
      // free tail leaves the rest of the tail free after it, which is still no hole: the page stays packed.
      final boolean previousPackedWrite = nextPage.beginPackedWrite();
      final int chunkMarkerSize;
      try {
        chunkMarkerSize = nextPage.writeNumber(newPosition, NEXT_CHUNK);
        final int spaceAvailableInCurrentPage = freeSpaceBeforeChunk - chunkMarkerSize;

        // WRITE CHUNK SIZE
        chunkSize = spaceAvailableInCurrentPage - INT_SERIALIZED_SIZE - LONG_SERIALIZED_SIZE;
        final boolean lastChunk = bufferSize <= chunkSize;
        if (bufferSize < chunkSize)
          // LAST CHUNK, OVERWRITE THE SIZE WITH THE REMAINING CONTENT SIZE
          chunkSize = bufferSize;

        if (chunkSize < 1)
          throw new IllegalArgumentException("Chunk size invalid (" + chunkSize + ")");

        newPosition += chunkMarkerSize;
        nextPage.writeInt(newPosition, chunkSize);

        // SAVE THE POSITION OF THE POINTER TO THE NEXT CHUNK
        nextChunkPointerOffset = newPosition + INT_SERIALIZED_SIZE;
        if (lastChunk)
          nextPage.writeLong(nextChunkPointerOffset, chainTail);

        newPosition += INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE;

        nextPage.writeByteArray(newPosition, content, contentOffset, chunkSize);
      } finally {
        nextPage.endPackedWrite(previousPackedWrite);
      }

      updatePageStatistics(nextPage, freeSpaceBeforeChunk, -chunkFootprint(chunkMarkerSize, chunkSize));

      bufferSize -= chunkSize;
      contentOffset += chunkSize;
      currentPage = nextPage;
    }
  }

  /**
   * How many bytes a chunk occupies on the page that holds it: its marker, the {@code INT} declaring the content
   * size, the {@code LONG} pointing at the next chunk, and the content itself. The ONE derivation, called by all three
   * readers of a page's layout ({@link #contentEndOffset},
   * {@link #getOrderedRecordsInPage(BasePage, short, MutablePage)} - and therefore by the commit-time measurement of
   * {@link #accountCompressedPage}, which sums what the latter returned - and {@link #getPageOccupiedInBytes}) and by
   * every writer that places a chunk. Shared rather than merely agreed on, so the write path and the measurement path
   * cannot describe the same bytes differently again (#6358).
   * <p>
   * Before this existed each writer subtracted something of its own: the continuation chunk of a fresh spill left
   * the 12 header bytes out, the extension of an existing chain left the marker out and counted the whole remaining
   * buffer instead of the chunk it wrote, and the one landing on a brand-new page counted neither and measured
   * against a base that still included the page header. All three were absorbed by the thresholds in
   * {@link #updatePageStatistics} rather than by being right.
   *
   * @param markerSize bytes the chunk marker took, as {@code writeNumber} reported them.
   * @param chunkSize  content bytes the chunk carries, as its header declares them.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static int chunkFootprint(final int markerSize, final int chunkSize) {
    return markerSize + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE + chunkSize;
  }

  /**
   * The page the continuation chunks of a record must keep off, or -1 when there is none worth protecting (#6175).
   * <p>
   * It is the page holding the record's HEAD chunk, and only when the caller declared that slot replayable by the
   * disjoint-slot merge - which is exactly the case in which the page has something to lose. A continuation chunk
   * lands through inline record-table writes no slot image accounts for, so the page that receives one is poisoned
   * for the rest of the transaction; when the head chunk's page is the receiver, the poison falls on the one page
   * #6129 built its machinery (SLOT_KIND_FIRST_CHUNK, the chain fingerprint, the region re-derivation) to keep
   * mergeable, and it takes every unrelated record sharing that page down with it.
   * <p>
   * The reverse condition is just as deliberate: when the head chunk's slot was NOT declared (a record being created,
   * a spill onto an already-poisoned page), the page is unmergeable anyway and refusing its free tail would cost
   * space for nothing. That is also what keeps {@code createRecordInternal} allocating exactly as it did before -
   * there the head chunk is written at the page's content end and takes the whole free tail, so the question cannot
   * even arise.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static int headChunkPageToAvoid(final MutablePage headChunkPage, final int firstChunkCoverage) {
    return firstChunkCoverage == 0 ? -1 : headChunkPage.getPageId().getPageNumber();
  }

  /**
   * Links the chunk whose pointer field is at {@code offset} of {@code page} to the continuation chunk just placed at
   * {@code slot} of {@code nextPage}. Refuses a link whose value would be 0 - position 0 of the bucket - because 0 is the
   * pointer's "no next chunk" value: written, it would cut the chain at this chunk and leave the record undecodable on its
   * next read, while the commit reports nothing (#10701). The allocator never offers that slot to a continuation chunk; this
   * is what makes an allocator that one day does fail the write instead of truncating a record.
   */
  private void linkNextChunk(final RID originalRID, final MutablePage page, final int offset, final MutablePage nextPage,
                             final int slot, final int coverage) {
    final boolean selfDescribing = database.getConfiguration().getValueAsBoolean(GlobalConfiguration.BUCKET_SELF_DESCRIBING_CHUNK_LINKS);
    writeNextChunkPointer(page, offset,
            nextChunkLink(originalRID, getName(), nextPage.getPageId().getPageNumber(), slot, maxRecordsInPage, selfDescribing),
            coverage);
  }

  /**
   * The value of a link to a continuation chunk at {@code slot} of {@code pageNumber}, in the legacy form, refusing the one
   * value that reads as "no next chunk" (#10701): see {@link #linkNextChunk}.
   */
  static long nextChunkLink(final RID originalRID, final String bucketName, final int pageNumber, final int slot,
                            final int maxRecordsInPage) {
    return nextChunkLink(originalRID, bucketName, pageNumber, slot, maxRecordsInPage, false);
  }

  /**
   * The value of a link to a continuation chunk at {@code slot} of {@code pageNumber}. With {@code selfDescribing} off it is
   * the legacy absolute position, refusing the one value that reads as "no next chunk" (#10701); with it on it is
   * {@link #nextChunkLinkOf}, which can name position 0 too (#10949). Package-private and static so the refusal can be tested
   * without an allocator that hands out position 0.
   */
  static long nextChunkLink(final RID originalRID, final String bucketName, final int pageNumber, final int slot,
                            final int maxRecordsInPage, final boolean selfDescribing) {
    final long pointer = (long) pageNumber * maxRecordsInPage + slot;
    if (selfDescribing)
      return nextChunkLinkOf(pointer);
    if (pointer == 0L)
      throw new DatabaseOperationException("Cannot link a continuation chunk of record " + originalRID
              + " at position 0 of bucket '" + bucketName + "': that value means 'no next chunk' and would truncate the record");
    return pointer;
  }

  /**
   * The bucket position the "pointer to the next chunk" field of a chunk header links to, or {@link #NO_NEXT_CHUNK} when
   * the chunk is the last of its chain (#10853). Every reader that INTERPRETS the field goes through this and nothing else,
   * because the field has two encodings and only this method knows both. The one reader that does not interpret it, a
   * splice that writes the link back unchanged as the tail of a new chunk, goes through {@link #readNextChunkLinkAsStored}
   * instead, so a search for either name finds every reader of the field (#11036):
   * <ul>
   * <li>{@code 0} ends the chain. That is why a LEGACY link cannot name position 0 of the bucket (#10701);</li>
   * <li>a positive value is a legacy link: the absolute position {@code pageNumber * maxRecordsInPage + slot}, which is
   * what every database written so far holds;</li>
   * <li>a negative value is the self-describing form {@code -(position + 1)} ({@link #nextChunkLinkOf}), which can name
   * position 0. No writer ever stored a negative value in this field, so reading it as a link takes nothing away.</li>
   * </ul>
   * The returned value is what the walks compare, put in their loop detectors and hand to each other, so two links to
   * the same chunk in different encodings are the same link everywhere.
   * <p>
   * The writers store the new form only when {@link GlobalConfiguration#BUCKET_SELF_DESCRIBING_CHUNK_LINKS} is on (#10949,
   * default off), so a database written with the default stays readable by a release that predates the read support.
   */
  static long decodeNextChunkLink(final long link) {
    if (link > 0L)
      return link;
    return link == 0L ? NO_NEXT_CHUNK : -(link + 1L);
  }

  /**
   * The "pointer to the next chunk" field at {@code offset} of {@code page} exactly as stored, in whichever encoding the
   * chain used ({@link #decodeNextChunkLink}), for the one reader that never interprets it: a splice that hands it on
   * verbatim as the tail of the chunk it inserts ({@link #writeContinuationChunks}). The end of chain is 0 in both
   * encodings, so the copy stays correct whichever form a writer starts storing. Any reader that compares, follows or
   * frees the link must decode it instead (#11036).
   */
  private static long readNextChunkLinkAsStored(final BasePage page, final int offset) {
    return page.readLong(offset);
  }

  /**
   * The self-describing form of a link to the chunk at {@code position}: {@code -(position + 1)}, which
   * {@link #decodeNextChunkLink} reads back as {@code position}, position 0 included (#10853). Not written by any writer
   * by default - see {@link #decodeNextChunkLink} for the rollout.
   */
  static long nextChunkLinkOf(final long position) {
    if (position < 0L)
      throw new IllegalArgumentException("A chunk position cannot be negative: " + position);
    return -(position + 1L);
  }

  /**
   * Writes the "pointer to the next chunk" field of a chunk header, declaring it covered by {@code coverage}. The
   * field lives inside the chunk's own slot image, so on the page holding the HEAD chunk of the record it is part of
   * what the disjoint-slot merge replays (#6129); on any other page the caller passes 0 and the write is as
   * undeclared as it was before, which is what keeps those pages out of every merge.
   * <p>
   * #11925: an overwrite of 8 bytes inside a chunk that is already there moves nothing and frees nothing, so it is
   * declared hole-free on every page.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static void writeNextChunkPointer(final MutablePage page, final int offset, final long pointer, final int coverage) {
    final int previousCoverage = page.beginCoveredWrite(coverage);
    final boolean previousPackedWrite = page.beginPackedWrite();
    try {
      page.writeLong(offset, pointer);
    } finally {
      page.endPackedWrite(previousPackedWrite);
      page.endCoveredWrite(previousCoverage);
    }
  }

  /**
   * Rewrites a record that is already stored as a chunk chain, reusing the chain it has and extending, shrinking or
   * relocating it as the new content requires.
   *
   * @param firstChunkCoverage {@link MutablePage#COVERAGE_SLOT_MERGE} when the caller tracked the head chunk's slot
   *                           image so the disjoint-slot merge can replay this page's part of the write (#6129), or 0
   *                           when it did not - in which case the caller has ALREADY poisoned the head chunk's page.
   *                           Only the writes landing on that page are declared: every other page of the chain is
   *                           poisoned below and its writes stay undeclared, so neither merge can re-derive it.
   * @param headChunkRegionEnd first byte after the room the head chunk may use on this page, as
   *                           {@link #headChunkRegionEnd} derives it from the page's own slot table.
   */
  private void updateMultiPageRecord(final RID originalRID, final Binary buffer, MutablePage currentPage, int newPosition,
                                     final int firstChunkCoverage, final int headChunkRegionEnd) throws IOException {
    // DISJOINT-SLOT MERGE (#5381): like writeMultiPageRecord, this rewrites/relocates/frees chunk records on
    // existing pages through inline record-table writes that bypass the tracking hooks. Poison every page it
    // touches so a page carrying both a tracked single-slot write and a chunk write can never be rebased. The page
    // holding the HEAD chunk is the exception (#6129): the writes this method makes to it stay inside the head
    // chunk's own bytes, which the caller tracked - unless the chain comes back to it, and then the loops below
    // poison it like any other page.
    final TransactionContext slotTx = database.getTransactionIfExists();
    final boolean poisonSlots = slotTx != null && slotTx.isSlotMergeEnabled();
    final MutablePage firstPage = currentPage;
    final int headChunkPageToAvoid = headChunkPageToAvoid(firstPage, firstChunkCoverage);

    final int previousChunkSize = currentPage.readInt(newPosition);
    int bufferSize = buffer.size();

    // WRITE THE 1ST CHUNK, USING ALL THE ROOM THE HEAD CHUNK OWNS ON THIS PAGE
    //
    // #6163: sized from the PAGE, not from what the chunk header happens to declare today. Deriving it from the
    // header could only ever cap it downwards - a shrink rewrote the declared size and no path ever raised it again -
    // so a record that oscillated in size pinned its head chunk to the smallest size it had ever had and pushed the
    // difference into continuation chunks on other pages for the rest of its life. The room is the same one a fresh
    // spill would be given (writeMultiPageRecord's availableSpaceForFirstChunk), which is what makes an update place
    // its head chunk exactly as a spill of the new content would have.
    final int firstChunkContentOffset = newPosition + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE;
    final int headChunkRoom = headChunkRegionEnd - firstChunkContentOffset;

    // The two ways the region can disagree with the chunk it holds are NOT the same failure, and are answered
    // differently on purpose - the fatal one first, so it is the one that speaks when both are true.
    //
    // A region that cannot host a single byte of content is where the arithmetic stops being safe: a chunk size of 0
    // or below is not a shorter chunk, it is a header no reader can walk. Refused outright, in the same terms
    // writeMultiPageRecord refuses an invalid continuation chunk. Reaching it means the page is corrupted (a
    // neighbour's slot pointing inside this chunk's own header), and failing the transaction beats writing a header
    // that would make the record unreadable.
    if (headChunkRoom < 1)
      throw new DatabaseOperationException(
              "Head chunk of record " + originalRID + " has no room left in page " + currentPage.getPageId() + " (region ends at "
                      + headChunkRegionEnd + ", chunk content starts at " + firstChunkContentOffset + ")");

    // A region merely SMALLER than what the head chunk declares breaks an invariant of a healthy page (nothing may
    // start inside another record's bytes), but it cannot corrupt anything from here: the head chunk is written
    // shorter and the content that no longer fits leaves through the continuation loop below, which is the ordinary
    // path. That is an assertion's job - loud in the tests (surefire runs with -ea), harmless in production.
    assert previousChunkSize <= headChunkRoom :
        "the head chunk of " + originalRID + " declares " + previousChunkSize + " bytes in a region of " + headChunkRoom;

    int chunkSize = Math.min(bufferSize, headChunkRoom);

    final int previousCoverage = currentPage.beginCoveredWrite(firstChunkCoverage);
    try {
      currentPage.writeInt(newPosition, chunkSize);
      currentPage.writeByteArray(firstChunkContentOffset, buffer.getContent(), buffer.getContentBeginOffset(), chunkSize);
    } finally {
      currentPage.endCoveredWrite(previousCoverage);
    }

    // #6154: the head chunk moves the page's free tail - the only chunk that can - and only when it is the page's
    // LAST record, which is exactly when its region runs to the maximum content size. In every other case the region
    // is bounded by the neighbour that follows and the tail does not move, so there is nothing to account.
    if (headChunkRegionEnd == currentPage.getMaxContentSize() && chunkSize != previousChunkSize)
      updatePageStatistics(currentPage, headChunkRoom - previousChunkSize, previousChunkSize - chunkSize);

    newPosition += INT_SERIALIZED_SIZE;

    // SAVE THE POSITION OF THE POINTER TO THE NEXT CHUNK
    int nextChunkPointerOffset = newPosition;
    long nextChunkPointer = decodeNextChunkLink(currentPage.readLong(nextChunkPointerOffset));

    newPosition += LONG_SERIALIZED_SIZE;

    final byte[] content = buffer.getContent();
    int contentOffset = buffer.getContentBeginOffset();

    bufferSize -= chunkSize;
    contentOffset += chunkSize;

    // WRITE ALL THE REMAINING CHUNKS IN NEW PAGES
    long chunkToDeletePointer = bufferSize > 0 ? NO_NEXT_CHUNK : nextChunkPointer;

    while (bufferSize > 0) {
      MutablePage nextPage = null;

      // Only a chunk placed on space just TAKEN from a page moves that page's free tail; a chunk rewritten inside
      // the footprint the chain already owns moves nothing. -1 says "nothing to account", and the two below carry
      // the measurement to the single accounting at the end of the iteration, where the chunk's size is settled
      // (#6358) - before this, the two allocating branches each guessed at it from what they knew before the write.
      int freeSpaceBeforeChunk = -1;
      int chunkMarkerSize = 0;
      // #6396: what the reused chunk declared before this iteration rewrote it, so a chunk that comes out SHORTER
      // can say so. -1 while there is no reused chunk.
      int chunkSizeBefore = -1;

      if (nextChunkPointer != NO_NEXT_CHUNK) {
        final int chunkPageId = (int) (nextChunkPointer / maxRecordsInPage);
        final int chunkPositionInPage = (int) (nextChunkPointer % maxRecordsInPage);

        nextPage = database.getTransaction().getPageToModify(new PageId(database, file.getFileId(), chunkPageId), pageSize, false);
        final int recordPositionInPage = getRecordPositionInPage(nextPage, chunkPositionInPage);
        if (recordPositionInPage == 0)
          // Chunk was deleted by a concurrent update to the same record — signal retry
          throw new ConcurrentModificationException(
                  "Multi-page record " + originalRID + " chunk was modified concurrently. Please retry the operation");

        final long[] recordSize = nextPage.readNumberAndSize(recordPositionInPage);

        if (recordSize[0] != NEXT_CHUNK)
          // Chunk was overwritten by a concurrent operation — signal retry
          throw new ConcurrentModificationException(
                  "Multi-page record " + originalRID + " chunk was modified concurrently. Please retry the operation");

        newPosition = (int) (recordPositionInPage + recordSize[1]);
        chunkSize = nextPage.readInt(newPosition);
        chunkSizeBefore = chunkSize;
        nextChunkPointer = decodeNextChunkLink(nextPage.readLong(newPosition + INT_SERIALIZED_SIZE));

      } else {
        // CREATE NEW SPACE FOR THE CURRENT AND REMAINING CHUNKS
        int recordIdInPage = 0;
        int txPageCounter = getTotalPages();

        // #6358: budgeted for the marker too. Leaving it out asked for one byte less than the chunk goes on to
        // occupy, so a page with exactly that much left was accepted and the chunk written on it came out a byte
        // shorter than the request implied - harmless, and one more way this call site described a chunk differently
        // from the one in writeMultiPageRecord that asks the same question.
        final int totalSpaceNeeded = chunkFootprint(CHUNK_MARKER_BUDGET, bufferSize);

        final PageAnalysis pageAnalysis = findAvailableSpace(currentPage.pageId.getPageNumber(), totalSpaceNeeded, txPageCounter,
                true, headChunkPageToAvoid);
        // #11788: as in writeContinuationChunks, an existing page other transactions are inserting into is not this chain's
        if (!pageAnalysis.createNewPage && claimPageForChunks(pageAnalysis.page.pageId.getPageNumber(), database.getTransaction())) {
          nextPage = database.getTransaction().getPageToModify(pageAnalysis.page.pageId, pageSize, false);

          if (nextPage.getVersion() != pageAnalysis.page.getVersion()) {
            // Page was modified by another committed transaction since the space analysis — skip reuse
            nextPage = null;
          } else {
            newPosition = pageAnalysis.newRecordPositionInPage;
            recordIdInPage = pageAnalysis.availablePositionIndex;

            // Verify the slot is still available on the actual mutable page (guard against stale analysis)
            final int existSlotOff2 = (int) nextPage.readUnsignedInt(
                    PAGE_RECORD_TABLE_OFFSET + recordIdInPage * INT_SERIALIZED_SIZE);
            final short curRecCount2 = nextPage.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
            if (recordIdInPage < curRecCount2 && existSlotOff2 != 0) {
              // Slot was consumed by another operation — fall through to create a new page
              nextPage = null;
            } else {
              nextPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + pageAnalysis.availablePositionIndex * INT_SERIALIZED_SIZE,
                      newPosition);

              if (recordIdInPage >= pageAnalysis.totalRecordsInPage)
                nextPage.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) (recordIdInPage + 1));
            }
          }
        }

        if (nextPage == null) {
          // CREATE A NEW PAGE
          nextPage = addNewPage();
          newPosition = contentHeaderSize;
          nextPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET, newPosition);
          nextPage.writeShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET, (short) 1);
        }

        // WRITE IN THE PREVIOUS PAGE POINTER THE CURRENT POSITION OF THE NEXT CHUNK
        linkNextChunk(originalRID, currentPage, nextChunkPointerOffset, nextPage, recordIdInPage,
                currentPage == firstPage ? firstChunkCoverage : 0);

        // Both branches above - a page the allocator reused and a page created for this chunk - hand out the free
        // tail starting at newPosition, so the base is the same one and it is the page's maximum content size, never
        // getAvailableContentSize() (which still counts the page header, the overstatement #4958 and #5067 removed
        // from everywhere else).
        freeSpaceBeforeChunk = nextPage.getMaxContentSize() - newPosition;

        chunkMarkerSize = nextPage.writeNumber(newPosition, NEXT_CHUNK);
        final int spaceAvailableInCurrentPage = freeSpaceBeforeChunk - chunkMarkerSize;

        chunkSize = spaceAvailableInCurrentPage - INT_SERIALIZED_SIZE - LONG_SERIALIZED_SIZE;
        newPosition += chunkMarkerSize;
      }

      if (poisonSlots)
        slotTx.poisonSlotRebasePage(fileId, nextPage.pageId.getPageNumber());

      // WRITE CHUNK SIZE
      final boolean lastChunk = bufferSize <= chunkSize;
      if (lastChunk) {
        // LAST CHUNK: everything past it is chain the record no longer needs, and its pointer is what frees it below.
        //
        // #6319: the two facts have to be established by the SAME condition, and for a long time they were not - the
        // chain was cut whenever the content ended AT OR BEFORE this chunk, but the tail was handed to freeChunkChain
        // only when it ended strictly BEFORE it. Content that ends exactly on a chunk boundary therefore cut the chain
        // and freed nothing: the chunks past the cut kept their slots and their pointers to each other, reachable from
        // no record, for the life of the bucket. Far from a corner case - a record whose chunks were grown one field
        // at a time and then loses a field lands on a boundary by construction, because the boundary is where that
        // field's own bytes were appended. Measured on CRUDTest.multiUpdatesOverlap: every single record that stayed a
        // chain across the shrink round leaked its whole tail, 243821 orphaned chunks out of 1545495.
        chunkSize = bufferSize;
        chunkToDeletePointer = nextChunkPointer;
      }

      nextPage.writeInt(newPosition, chunkSize);

      // #6358: the chunk's footprint is known only here - the last-chunk branch above may have shortened it - and
      // it is one derivation shared with the spill and with the page walk, rather than a subtraction each writer
      // improvised.
      if (freeSpaceBeforeChunk > -1)
        updatePageStatistics(nextPage, freeSpaceBeforeChunk, -chunkFootprint(chunkMarkerSize, chunkSize));
      else if (chunkSize < chunkSizeBefore)
        // #6396: the LAST chunk of a record that shrank is rewritten shorter inside the footprint the chain already
        // owns. It takes nothing, so there is no delta to report - but when that chunk is the last record of its
        // page it hands bytes back to the free tail, which is the compression's to measure and no longer anything a
        // previous claim on this page describes.
        freedWithoutClaiming(nextPage);

      // SAVE THE POSITION OF THE POINTER TO THE NEXT CHUNK
      newPosition += INT_SERIALIZED_SIZE;

      nextChunkPointerOffset = newPosition;
      if (lastChunk)
        nextPage.writeLong(nextChunkPointerOffset, 0L);

      newPosition += LONG_SERIALIZED_SIZE;

      nextPage.writeByteArray(newPosition, content, contentOffset, chunkSize);

      bufferSize -= chunkSize;
      contentOffset += chunkSize;
      currentPage = nextPage;
    }

    // CHECK TO DELETE REMAINING CHUNKS IF THE RECORD SHRUNK
    if (chunkToDeletePointer != NO_NEXT_CHUNK) {
      // CUT THE CHAIN AT THE LAST CHUNK THAT SURVIVES, THEN FREE WHAT FOLLOWS
      writeNextChunkPointer(currentPage, nextChunkPointerOffset, 0L, currentPage == firstPage ? firstChunkCoverage : 0);
      freeChunkChain(originalRID, chunkToDeletePointer);
    }
  }

  /**
   * Turns the head chunk of a multi-page record back into a PLAIN record when the new content fits the region that
   * slot owns on its own page, freeing the whole chain behind it (#6178). The inverse of the spill, and the last of
   * the three transitions between the two shapes.
   * <p>
   * The bound is the region and nothing else - the same one {@link #headChunkRegionEnd} derives for the head chunk
   * itself - so a record that shrank a long way back but still does not fit its slot stays a chain rather than
   * claiming bytes that belong to its neighbours. That makes this reachable in exactly two ways, both real: a record
   * that spilled as the LAST record of its page owns the whole free tail and can come back from a very long way, and
   * a record in the middle of its page owns its own footprint and comes back when it returns to roughly the size it
   * had before it grew.
   * <p>
   * What is written here is one slot - the size marker and the content - inside the region, which is what makes it a
   * single-slot write the merge can replay. The chain, on the other pages, is freed and those pages poisoned, exactly
   * as an ordinary shrink already does with the chunks it drops.
   * <p>
   * It also means a chunk head that declares LESS than its region does not survive an update: content that fits the
   * head chunk (13 bytes of header) fits the region as a plain record (at most 5 bytes of size marker), so the two
   * conditions coincide and the chain-of-one-chunk is collapsed instead of being kept. That is the same state #6163's
   * grow-back exists to repair, which this removes at the source rather than compensating for.
   * <p>
   * #6286: the CONTENT record of a placeholder collapses here too, into the NEGATED size marker its shape is
   * recognised by rather than into a plain positive one. It was left out when this was written because the collapse
   * could only write a positive marker, and a positive marker is exactly what tells {@code scan()} and {@code check()}
   * that a slot holds a document of its own - so such a record kept its chain however far it shrank, 13 bytes of
   * header for ever and every read and write on the chunk path, on the one record shape that needs a placeholder to
   * exist at all. Writing the sign the shape calls for is all that was missing, and it makes this the mirror of the
   * spill for BOTH kinds of head chunk instead of only one.
   *
   * @param chunkBaseImage      the head chunk's pre-image when the caller found the slot rebasable, or {@code null}
   *                            when it did not - in which case it has already poisoned the page and this only writes.
   *                            When it is not null, {@code slotTx} is not null either: the caller could not have read
   *                            it.
   * @param isPlaceHolderContent whether this slot is the CONTENT of a placeholder POINTER rather than a record of its
   *                            own. Decided by the caller from the FLAG it was reached through and not from the marker
   *                            found on the page, because a database written before #6196 holds a content head still
   *                            wearing the ambiguous {@link #FIRST_CHUNK}.
   *
   * @return true when the record was collapsed and there is nothing left for the caller to write.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private boolean collapseChunkChainToRecord(final RID rid, final Binary buffer, final MutablePage page, final int pageId,
                                             final int positionInPage, final int recordPositionInPage, final int chunkHeaderPos,
                                             final int chunkRegionEnd, final byte[] chunkBaseImage,
                                             final boolean isPlaceHolderContent, final TransactionContext slotTx)
          throws IOException {
    final int bufferSize = buffer.size();
    // #6286: which shape the slot collapses INTO. A record of its own gets the plain positive size marker; the CONTENT
    // record of a placeholder gets that size NEGATED, the same marker every content record small enough for its page
    // has always carried - which is what keeps a scan from handing these bytes out as a document of their own.
    final long sizeMarker = isPlaceHolderContent ? -1L * bufferSize : bufferSize;
    final int sizeBytes = Binary.getNumberSpace(sizeMarker);
    if (recordPositionInPage + sizeBytes + bufferSize > chunkRegionEnd)
      // Still too big for its own slot: it stays a chunk chain.
      return false;

    // Read BEFORE the write below overwrites the header these two come from.
    final long chainToFree = decodeNextChunkLink(page.readLong(chunkHeaderPos + INT_SERIALIZED_SIZE));
    final int previousChunkEnd = chunkHeaderPos + INT_SERIALIZED_SIZE + LONG_SERIALIZED_SIZE + page.readInt(chunkHeaderPos);

    final int previousCoverage = page.beginCoveredWrite(chunkBaseImage != null ? MutablePage.COVERAGE_SLOT_MERGE : 0);
    try {
      final int sizeBytesWritten = page.writeNumber(recordPositionInPage, sizeMarker);
      // The offset the body is placed at was budgeted with getNumberSpace above, and writeNumber is the only other
      // place that decides how many bytes a size takes. They agree by construction; a future divergence would write
      // the body past the room just proved - a silent overwrite of the next record rather than a refusal, which is
      // exactly what this assertion exists to make loud under -ea (surefire's default).
      assert sizeBytesWritten == sizeBytes :
          "the record size of " + rid + " took " + sizeBytesWritten + " bytes where " + sizeBytes + " were budgeted";
      page.writeByteArray(recordPositionInPage + sizeBytesWritten, buffer.getContent(), buffer.getContentBeginOffset(),
              bufferSize);
    } finally {
      page.endCoveredWrite(previousCoverage);
    }

    // #6154: the same accounting an ordinary shrink of the head chunk makes, and for the same reason - only a slot
    // whose region runs to the page's maximum content size moves the free tail; anywhere else the region is bounded
    // by the neighbour that follows and nothing moves.
    if (chunkRegionEnd == page.getMaxContentSize())
      updatePageStatistics(page, chunkRegionEnd - previousChunkEnd,
              previousChunkEnd - (recordPositionInPage + sizeBytes + bufferSize));

    freeChunkChain(rid, chainToFree);

    // freeChunkChain may have poisoned this very page (a chunk of the chain lived on it): re-check before tracking.
    if (chunkBaseImage != null && !slotTx.isSlotRebasePagePoisoned(fileId, pageId))
      slotTx.trackRebasableUpdate(fileId, pageId, positionInPage, chunkBaseImage,
              Arrays.copyOfRange(buffer.getContent(), buffer.getContentBeginOffset(), buffer.getContentBeginOffset() + bufferSize),
              isPlaceHolderContent ?
                      TransactionContext.SLOT_KIND_CHUNK_COLLAPSED_TO_PLACEHOLDER_CONTENT :
                      TransactionContext.SLOT_KIND_CHUNK_COLLAPSED_TO_RECORD);

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE,
              "Updated record %s by collapsing its chunk chain back into a plain %srecord (%s threadId=%d)", null, rid,
              isPlaceHolderContent ? "placeholder content " : "", page, Thread.currentThread().threadId());

    return true;
  }

  /**
   * Frees every chunk of a chain, starting at {@code chunkPointer}, by zeroing its slot-table entry on the page that
   * holds it - and only once that slot is proven, from the page itself, to hold a continuation chunk (#10875): a slot
   * that is free, or holds anything but a {@code NEXT_CHUNK}, stops the walk with nothing written on it. Poisons every
   * page it frees a chunk on: the freed slot is a change no tracked slot image accounts for, so a page
   * that also carries a tracked write could otherwise be re-derived from that write alone and quietly resurrect the
   * chunk. Never throws on a chain it cannot walk - a broken pointer is logged and the walk stops there, exactly as
   * it did when this was inlined in {@link #updateMultiPageRecord} (the record's own slot has already been rewritten
   * by the caller, so the chunks left behind are unreachable rather than dangerous, and {@code check(fix=true)}
   * collects them).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void freeChunkChain(final RID originalRID, long chunkPointer) throws IOException {
    final TransactionContext slotTx = database.getTransactionIfExists();
    final boolean poisonSlots = slotTx != null && slotTx.isSlotMergeEnabled();

    while (chunkPointer != NO_NEXT_CHUNK) {
      final int chunkPageId = (int) (chunkPointer / maxRecordsInPage);
      final int chunkPositionInPage = (int) (chunkPointer % maxRecordsInPage);

      final MutablePage nextPage = database.getTransaction()
              .getPageToModify(new PageId(database, file.getFileId(), chunkPageId), pageSize, false);
      final int recordPositionInPage = getRecordPositionInPage(nextPage, chunkPositionInPage);

      // #10875: the slot is proven to hold a continuation chunk BEFORE its slot-table entry is touched - the same two
      // conditions updateMultiPageRecord checks on the same chain before it writes. Zeroing first and checking after
      // freed whatever the slot held when the check failed: harmless for a slot already free, but a slot a concurrent
      // insert had reused lost its record (gone from scan, count and lookup, in a transaction that committed normally).
      if (recordPositionInPage == 0) {
        LogManager.instance().log(this, Level.WARNING,
                "Stopped freeing the chunk chain of multi-page record %s after it shrunk: the next chunk pointer %d reaches slot %d of page %d, which is already free. The slot was left untouched",
                originalRID, chunkPointer, chunkPositionInPage, chunkPageId);
        break;
      }

      final long[] recordSize = nextPage.readNumberAndSize(recordPositionInPage);

      if (recordSize[0] != NEXT_CHUNK) {
        LogManager.instance().log(this, Level.WARNING,
                "Stopped freeing the chunk chain of multi-page record %s after it shrunk: the next chunk pointer %d reaches slot %d of page %d, which does not hold a continuation chunk (marker %d). The slot was left untouched",
                originalRID, chunkPointer, chunkPositionInPage, chunkPageId, recordSize[0]);
        break;
      }

      if (poisonSlots)
        slotTx.poisonSlotRebasePage(fileId, nextPage.pageId.getPageNumber());

      // DELETE THE CHUNK AS RECORD IN THE PAGE
      nextPage.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + chunkPositionInPage * INT_SERIALIZED_SIZE, 0L);
      freedWithoutClaiming(nextPage);

      // #6339: nothing is told to the free-space statistics here, deliberately. The bytes are the page's again, but
      // the chunk leaves a HOLE that the allocator cannot hand out, and what the page will really have on offer is
      // settled by the compression the commit runs on it (compressPageInternal, which reports what it packed). A
      // guess made here would have to be undone there.
      chunkPointer = decodeNextChunkLink(nextPage.readLong((int) (recordPositionInPage + recordSize[1]) + INT_SERIALIZED_SIZE));
    }
  }

  /**
   * Where the region a HEAD chunk may use on its own page ENDS: the content offset of the record stored right after
   * it, or the page's maximum content size when nothing is (which is exactly the case of a chunk head that is the
   * page's LAST record). Everything in between belongs to the head chunk and to nothing else - the allocator only
   * ever hands out the page's tail, and a record that is not the last one can only be followed by its neighbour or by
   * the dead bytes of a delete, which no other record can claim either.
   * <p>
   * This is the room {@code writeMultiPageRecord} was given when the record spilled, re-derived from the page instead
   * of remembered, and it is what makes an update size its head chunk exactly as a fresh spill would (#6163). It is
   * derived, never stored, for a reason: a chunk header declares its CONTENT length, not its footprint, so the room a
   * shrink left unused is invisible in the record's own bytes; and the page can hand it away meanwhile
   * ({@code compressPage} closes the hole, an insert takes the released tail), after which this returns the smaller
   * region and the head chunk simply stops there.
   * <p>
   * The slot-table scan is the same one {@link #getLastRecordPositionInPage} already costs the growth path on every
   * update that does not fit in place, against a write that then moves kilobytes of chunk content: there is nothing
   * to cache here, because the answer is exactly the page state a concurrent commit is allowed to change.
   *
   * @param recordPositionInPage content offset of the head chunk's slot, marker included.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private int headChunkRegionEnd(final BasePage page, final short recordCountInPage, final int recordPositionInPage)
          throws IOException {
    int regionEnd = page.getMaxContentSize();
    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int nextRecordPositionInPage = getRecordPositionInPage(page, pos);
      if (nextRecordPositionInPage > recordPositionInPage && nextRecordPositionInPage < regionEnd)
        regionEnd = nextRecordPositionInPage;
    }
    return regionEnd;
  }

  /**
   * The byte at which a bucket page's used content ends: the position right after the last record it stores, and therefore
   * the start of its free tail. Resolves the real size of that last record for every marker shape it can have (plain
   * record, placeholder pointer, placeholder content, multi-page chunk).
   *
   * @param lastRecordPositionInPage highest content offset in use in the page (see {@link #getLastRecordPositionInPage}).
   * @param recordPositionInPage     content offset of the record being written, whose size the caller already resolved
   *                                 in {@code recordSize} - avoids reading it twice when it IS the last one.
   */
  private int getPageOccupiedInBytes(final MutablePage page, final int lastRecordPositionInPage,
                                     final int recordPositionInPage, final long[] recordSize) throws IOException {
    final long[] lastRecordSize;
    if (lastRecordPositionInPage != recordPositionInPage) {
      // CURRENT RECORD IS NOT THE LATEST RIGHT IN THE PAGE

      if (lastRecordPositionInPage < contentHeaderSize)
        // IT SHOULD NEVER OCCUR BECAUSE THE CURRENT RECORD IS PRESENT IN THIS PAGE
        throw new DatabaseOperationException(
                "Invalid position " + lastRecordPositionInPage + " on expanding a record of page " + page.getPageId());

      lastRecordSize = page.readNumberAndSize(lastRecordPositionInPage);

      if (lastRecordSize[0] == RECORD_PLACEHOLDER_POINTER) {
        lastRecordSize[0] = LONG_SERIALIZED_SIZE;
        lastRecordSize[1] = 1L;
      } else if (isChunkHead(lastRecordSize[0]) || lastRecordSize[0] == NEXT_CHUNK) {
        // #6358: the chunk's footprint through the one derivation, and against the marker size readNumberAndSize
        // actually reported rather than a hardcoded 1. The 1 was right for every marker in use - they all encode to a
        // single byte - which is exactly the kind of agreement-by-coincidence the shared helper exists to replace:
        // this is the THIRD reader of a page's layout, and what it returns feeds updatePageStatistics through the
        // spill's slot enlargement and through growRecordInPage.
        final int chunkMarkerSize = (int) lastRecordSize[1];
        return lastRecordPositionInPage + chunkFootprint(chunkMarkerSize,
                page.readInt(lastRecordPositionInPage + chunkMarkerSize));
      } else if (lastRecordSize[0] < RECORD_PLACEHOLDER_CONTENT) {
        lastRecordSize[0] *= -1L;
      }
    } else
      lastRecordSize = recordSize;

    return (int) (lastRecordPositionInPage + lastRecordSize[0] + lastRecordSize[1]);
  }

  /**
   * Writes a record that no longer fits its own space INSIDE its page, shifting the content that follows it to the
   * right and fixing the slot offsets of the records that moved. Only the grown record's content changes: every other
   * slot keeps its record, merely at a different offset that is recomputed from the page - which is what makes the
   * write replayable on a newer committed version of the page by the disjoint-slot merge (#5279,
   * {@link #rebaseRecordOnPage}).
   * <p>
   * Shared by the update path and by that commit-time replay, so both grow a record exactly the same way.
   *
   * @param recordSize the {size, sizeLength} pair of the record as currently stored, as returned by
   *                   {@link MutablePage#readNumberAndSize}; {@code recordSize[1]} is updated on a successful write.
   *
   * @return true when the page could host the extra bytes and the record was written; false when the caller has to
   * spill the record out of the page (placeholder or chunk chain) - in that case nothing has been written.
   */
  private boolean growRecordInPage(final MutablePage page, final short recordCountInPage,
                                   final int recordPositionInPage, final int lastRecordPositionInPage, final long[] recordSize,
                                   final boolean isPlaceHolder, final byte[] content, final int contentOffset,
                                   final int contentSize) throws IOException {
    final int pageOccupiedInBytes = getPageOccupiedInBytes(page, lastRecordPositionInPage, recordPositionInPage, recordSize);
    final int spaceAvailableInCurrentPage = page.getMaxContentSize() - pageOccupiedInBytes;
    final int additionalSpaceNeeded = growthAdditionalSpace(recordSize, isPlaceHolder, contentSize);

    if (additionalSpaceNeeded >= spaceAvailableInCurrentPage)
      // NOT ENOUGH ROOM LEFT IN THE PAGE
      return false;

    // #9483: what follows the record moves right by exactly the bytes the record gains, so a packed page stays packed,
    // and the statistics are told the exact free tail below. Declared here rather than at the callers because both
    // halves of that promise are made here; a growth that does not fit returned above, writing nothing.
    final boolean previousPackedWrite = page.beginPackedWrite();
    try {
      // THERE IS SPACE LEFT IN THE PAGE, SHIFT ON THE RIGHT THE EXISTENT RECORDS
      if (lastRecordPositionInPage != recordPositionInPage)
        // NOT LAST RECORD IN PAGE, SHIFT NEXT RECORDS
        shiftFollowingRecordsRight(page, recordCountInPage, (int) (recordPositionInPage + recordSize[0] + recordSize[1]),
                pageOccupiedInBytes, additionalSpaceNeeded);

      recordSize[1] = page.writeNumber(recordPositionInPage, isPlaceHolder ? -1L * contentSize : contentSize);
      page.writeByteArray((int) (recordPositionInPage + recordSize[1]), content, contentOffset, contentSize);
    } finally {
      page.endPackedWrite(previousPackedWrite);
    }

    updatePageStatistics(page, spaceAvailableInCurrentPage, -additionalSpaceNeeded);
    return true;
  }

  /**
   * Bytes a record stored as {@code recordSize} gains when rewritten with {@code contentSize} bytes of content, size
   * marker included: what {@link #growRecordInPage} has to take from the page's free tail.
   */
  private static int growthAdditionalSpace(final long[] recordSize, final boolean isPlaceHolder, final int contentSize) {
    final int contentSizeLength = Binary.getNumberSpace(isPlaceHolder ? -1L * contentSize : contentSize);
    return (int) (contentSize + contentSizeLength - recordSize[0] - recordSize[1]);
  }

  /**
   * Whether {@link #growRecordInPage} would host the growth in the page's free tail as the page stands, by the very
   * same arithmetic. Reads only.
   */
  private boolean growthFitsFreeTail(final MutablePage page, final int lastRecordPositionInPage,
                                     final int recordPositionInPage, final long[] recordSize, final boolean isPlaceHolder,
                                     final int contentSize) throws IOException {
    final int pageOccupiedInBytes = getPageOccupiedInBytes(page, lastRecordPositionInPage, recordPositionInPage, recordSize);
    return growthAdditionalSpace(recordSize, isPlaceHolder, contentSize) < page.getMaxContentSize() - pageOccupiedInBytes;
  }

  /**
   * Packs the holes of a page in the middle of a transaction, so a write that needs room is judged against the page
   * the commit would leave rather than against its free tail alone (#10700). The same layout transformation
   * {@link #compressPageInternal} runs at commit - the slot-table repair, the defrag, the measured free tail handed to
   * the statistics - with one difference that matters before the commit and not at it: the slot table keeps its
   * length. Trimming the trailing freed slots would let an insert of this same transaction (the content record of a
   * spill, a continuation chunk) be handed a slot it deleted, which the allocator otherwise never does.
   * <p>
   * The caller must poison the page for the commit-time merges when this returns true, and re-derive every offset it
   * holds on it: every record past the first hole moved.
   *
   * @return true when the page had holes and they were closed; false when it had none, in which case nothing has been
   * written.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private boolean packPageHoles(final MutablePage page, final short recordCountInPage) throws IOException {
    growthHoleWalkSlots.addAndGet(recordCountInPage);
    if (packedContentEnd(page, recordCountInPage) > 0)
      // NO HOLE: THE CHEAP WALK PROVES IT WITHOUT BUILDING THE LIST
      return false;

    final List<int[]> orderedRecordContentInPage = getOrderedRecordsInPage(page, recordCountInPage, page);
    if (orderedRecordContentInPage.isEmpty())
      return false;

    final List<int[]> holes = computePageHoles(orderedRecordContentInPage);
    if (holes.isEmpty())
      return false;

    if (CHECK_FREE_SPACE_CLAIMS)
      verifyFreeSpaceClaim(page, freeTailInPage(page, orderedRecordContentInPage), recordCountInPage);

    defragPage(page, holes, recordCountInPage);
    wipeOutFreeSpace(page, recordCountInPage);

    int contentEndInPage = contentHeaderSize;
    for (final int[] record : orderedRecordContentInPage)
      contentEndInPage += record[1];
    accountCompressedPage(page, contentEndInPage);

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE, "Packed %d holes of page %s to make room for a growth (threadId=%d)",
              holes.size(), page.pageId, Thread.currentThread().threadId());
    return true;
  }

  /**
   * How many bytes the in-page shift has to claim so a slot holding {@code roomAlreadyAvailable} bytes can host a
   * chunk head of {@code roomRequired} (#6149). The single place that decision is made: the spill in
   * {@link #updateRecordInternal} asks for {@link #MINIMUM_SPACE_FOR_FIRST_CHUNK}, its commit-time replay in
   * {@link #rebaseRecordOnPage} asks for the exact size of the head chunk it has to put back, and because both go
   * through here they cannot drift apart on the margin or on the last-record rule - which is what lets the replay
   * reproduce the write's shift rather than merely resemble it.
   * <p>
   * Only the MISSING bytes are ever claimed: a head chunk's footprint is fixed for the life of the record
   * ({@code updateMultiPageRecord} rewrites only inside it), so a bigger bite would deny page space to every other
   * record on the page for good.
   *
   * @param roomRequired         bytes the chunk head needs in total, marker included.
   * @param roomAlreadyAvailable bytes the slot may already use: its own footprint, plus the page's free tail when it
   *                             is the last record.
   * @param freeTailInPage       unused bytes between the end of the page's last record and its maximum content size.
   * @param isLastRecordInPage   whether the slot is the last record of the page. Then there is nothing after it to
   *                             move, and its free tail is already counted in {@code roomAlreadyAvailable}.
   *
   * @return 0 when the slot is already big enough and no shift is needed; a positive count of bytes to shift by; or
   * -1 when the page cannot provide them, which sends the caller to the placeholder fallback (write) or to a plain
   * retry (replay). The margin is the one {@link #growRecordInPage} keeps - the shift must leave at least one spare
   * byte - so a growth and a spill judge the same page identically.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static int slotEnlargementForChunkHead(final int roomRequired, final int roomAlreadyAvailable,
                                                 final int freeTailInPage, final boolean isLastRecordInPage) {
    if (roomAlreadyAvailable >= roomRequired)
      return 0;

    final int missing = roomRequired - roomAlreadyAvailable;
    if (isLastRecordInPage || missing >= freeTailInPage)
      return -1;

    return missing;
  }

  /**
   * Moves everything stored from {@code from} onwards {@code additionalSpaceNeeded} bytes to the right and fixes the
   * slot-table offsets of the records that moved, enlarging by that much the footprint of the record that ends at
   * {@code from}. Every other slot keeps its record - and therefore its RID, which is the slot index and not the
   * offset - so this is a single-slot change as far as the disjoint-slot merge is concerned (#5279): the replay
   * re-does it on the newer committed page from that page's own slot table.
   * <p>
   * The caller must have checked the page has the bytes ({@code additionalSpaceNeeded} strictly below the free tail)
   * and must declare the write coverage: this method only moves bytes.
   *
   * @param page                  the page to re-flow.
   * @param recordCountInPage     number of slot-table entries to walk when fixing the offsets that moved.
   * @param from                  first byte to move: the end of the growing record's current footprint.
   * @param pageOccupiedInBytes   the byte at which the page's used content ends (see {@link #getPageOccupiedInBytes}).
   * @param additionalSpaceNeeded bytes to move by, which the caller has proved the page's free tail can absorb.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void shiftFollowingRecordsRight(final MutablePage page, final short recordCountInPage, final int from,
                                          final int pageOccupiedInBytes, final int additionalSpaceNeeded) throws IOException {
    page.move(from, from + additionalSpaceNeeded, pageOccupiedInBytes - from);

    // TODO: CALCULATE THE REAL SIZE TO COMPACT DELETED RECORDS/PLACEHOLDERS
    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int nextRecordPosInPage = getRecordPositionInPage(page, pos);
      if (nextRecordPosInPage != 0 &&//
              nextRecordPosInPage >= from &&//
              nextRecordPosInPage <= pageOccupiedInBytes) {
        page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + pos * INT_SERIALIZED_SIZE,
                nextRecordPosInPage + additionalSpaceNeeded);

        // The invariant this states is about the records that MOVED: each one must still start inside the page.
        // It used to sit outside this branch, where it also ran for every slot left alone - vacuously true for them
        // (their offset is below `from`, and a freed slot reads 0), so it asserted nothing while looking like it
        // did. Harmless while one method owned it; worth stating precisely now that three call sites share it.
        assert nextRecordPosInPage + additionalSpaceNeeded < page.getMaxContentSize();
      }
    }
  }

  /**
   * Releases at least {@code bytesNeeded} bytes into the free tail of {@code page} on behalf of the record in slot
   * {@code positionInPage}, which needs them to host a placeholder pointer, by having OTHER records of the page give them
   * (#10637, #10669, #10859). One donor is preferred, in this order: a plain record moved behind a pointer of its own
   * ({@link #relocateANeighbourOffPage}), the trailing content of a chunk moved into a new continuation chunk
   * ({@link #moveAChunkTailOffPage}), a placeholder's CONTENT record turned into the head of a chunk chain
   * ({@link #chunkAPlaceholderContentOffPage}). When no single record can give all the bytes, several give a part each:
   * only when the bytes every record of the page can give add up to less than what is missing is nothing written at all.
   * <p>
   * The caller must poison the page for the commit-time merges when this returns true, and must re-derive every offset
   * it holds on the page: the records after each donor moved left, possibly its own.
   *
   * @param recordSize the size and marker size of the record being made room for, unchanged by the donors.
   *
   * @return true when the free tail grew by at least {@code bytesNeeded}; false when the records of the page cannot
   * release them, in which case nothing has been written.
   */
  private boolean releaseBytesFromOtherRecords(final MutablePage page, final short recordCountInPage, final int positionInPage,
                                               final int bytesNeeded, final long[] recordSize) throws IOException {
    int recordPositionInPage = getRecordPositionInPage(page, positionInPage);
    int pageOccupiedInBytes = getPageOccupiedInBytes(page, getLastRecordPositionInPage(page, recordCountInPage),
            recordPositionInPage, recordSize);
    if (relocateANeighbourOffPage(page, recordCountInPage, recordPositionInPage, bytesNeeded, bytesNeeded,
            pageOccupiedInBytes, page.getMaxContentSize() - pageOccupiedInBytes) > 0
            || moveAChunkTailOffPage(page, recordCountInPage, recordPositionInPage, bytesNeeded, false,
            pageOccupiedInBytes, page.getMaxContentSize() - pageOccupiedInBytes) > 0
            || chunkAPlaceholderContentOffPage(page, recordCountInPage, recordPositionInPage, bytesNeeded, false,
            pageOccupiedInBytes, page.getMaxContentSize() - pageOccupiedInBytes) > 0)
      return true;

    // #10859: no record can give every byte on its own. Several can, each a part, as long as together they hold enough:
    // checked up front so that a page that cannot is refused with nothing written, as it always was.
    if (releasableBytesInPage(page, recordCountInPage, recordPositionInPage) < bytesNeeded)
      return false;

    int remaining = bytesNeeded;
    while (remaining > 0) {
      // The donors before this record moved it left: every offset is re-derived from the page itself on each round.
      recordPositionInPage = getRecordPositionInPage(page, positionInPage);
      pageOccupiedInBytes = getPageOccupiedInBytes(page, getLastRecordPositionInPage(page, recordCountInPage),
              recordPositionInPage, recordSize);
      final int freeTailInPage = page.getMaxContentSize() - pageOccupiedInBytes;

      int released = relocateANeighbourOffPage(page, recordCountInPage, recordPositionInPage, remaining, 1,
              pageOccupiedInBytes, freeTailInPage);
      if (released == 0)
        released = moveAChunkTailOffPage(page, recordCountInPage, recordPositionInPage, remaining, true,
                pageOccupiedInBytes, freeTailInPage);
      if (released == 0)
        released = chunkAPlaceholderContentOffPage(page, recordCountInPage, recordPositionInPage, remaining, true,
                pageOccupiedInBytes, freeTailInPage);
      if (released == 0)
        // Unreachable while releasableBytesInPage and the three donors agree on what each record can give: every round
        // takes at least one byte from a record that had it, and gives nothing back. Refused, rather than looping.
        throw new DatabaseOperationException(
                "Cannot release " + remaining + " more bytes on page " + page.getPageId() + " of bucket '" + componentName
                        + "' although its records were counted able to");
      remaining -= released;
    }
    return true;
  }

  /**
   * Bytes the records of {@code page} other than the one at {@code excludedRecordPositionInPage} can release into its
   * free tail between them: a plain record its footprint beyond a pointer's, a chunk all of its content but one byte,
   * a placeholder's CONTENT record its footprint beyond that of a head chunk carrying one byte. Exactly what
   * {@link #relocateANeighbourOffPage}, {@link #moveAChunkTailOffPage} and {@link #chunkAPlaceholderContentOffPage}
   * take from each, so the sum is what the three can release together, and what one of them takes from a record is
   * taken from this sum.
   */
  private int releasableBytesInPage(final MutablePage page, final short recordCountInPage,
                                    final int excludedRecordPositionInPage) throws IOException {
    int releasable = 0;
    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int candidatePositionInPage = getRecordPositionInPage(page, pos);
      if (candidatePositionInPage < contentHeaderSize || candidatePositionInPage == excludedRecordPositionInPage)
        continue;

      final long[] candidateSize = page.readNumberAndSize(candidatePositionInPage);
      if (candidateSize[0] > 0)
        releasable += Math.max(0, (int) (candidateSize[0] + candidateSize[1]) - PLACEHOLDER_POINTER_FOOTPRINT);
      else if (isChunkHead(candidateSize[0]) || candidateSize[0] == NEXT_CHUNK)
        releasable += Math.max(0, page.readInt(candidatePositionInPage + (int) candidateSize[1]) - 1);
      else if (candidateSize[0] < RECORD_PLACEHOLDER_CONTENT)
        releasable += Math.max(0, (int) (candidateSize[1] - candidateSize[0]) - PLACEHOLDER_CONTENT_HEAD_MINIMUM_FOOTPRINT);
    }
    return releasable;
  }

  /**
   * Releases bytes into the free tail of {@code page} by moving one of its plain records behind a placeholder POINTER
   * (#10637): the record's content is re-created as placeholder content on another page, its slot keeps its RID and now
   * holds the 9-byte pointer, and everything stored after it moves left by the bytes the slot no longer needs. The donor
   * is the SMALLEST plain record that can release at least {@code minimumRelease} bytes, so the fewest bytes leave the
   * page; the record at {@code excludedRecordPositionInPage} - the one the caller is making room for - is never picked,
   * and neither is a record that already lives behind a pointer, a pointer, or a chunk.
   * <p>
   * This is the shape every reader already understands: it is what an update spilling a small record writes, and the
   * reads follow the pointer. The caller must poison the page for the commit-time merges when this releases anything,
   * and must re-derive every offset it holds on the page - the records after the donor, possibly its own, have moved.
   *
   * @param page                         the page to release bytes on.
   * @param recordCountInPage            number of slot-table entries.
   * @param excludedRecordPositionInPage content offset of the record that needs the bytes.
   * @param bytesNeeded                  the bytes the free tail must gain: a donor releasing that many is preferred.
   * @param minimumRelease               the fewest bytes a donor may release: {@code bytesNeeded} for a single donor,
   *                                     1 when several share the bytes (#10859).
   * @param pageOccupiedInBytes          the byte at which the page's used content ends.
   * @param freeTailInPage               the page's free tail before the release.
   *
   * @return the bytes released, at least {@code minimumRelease}; 0 when no record of the page could release them, in
   * which case nothing has been written.
   */
  private int relocateANeighbourOffPage(final MutablePage page, final short recordCountInPage,
                                        final int excludedRecordPositionInPage, final int bytesNeeded, final int minimumRelease,
                                        final int pageOccupiedInBytes, final int freeTailInPage) throws IOException {
    int donorPositionInPage = -1;
    long[] donorSize = null;
    int donorFootprint = Integer.MAX_VALUE;
    boolean donorReleasesAll = false;
    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int candidatePositionInPage = getRecordPositionInPage(page, pos);
      if (candidatePositionInPage < contentHeaderSize || candidatePositionInPage == excludedRecordPositionInPage)
        continue;

      final long[] candidateSize = page.readNumberAndSize(candidatePositionInPage);
      if (candidateSize[0] <= 0)
        // DELETED, A POINTER, A CHUNK OR SOMEBODY ELSE'S PLACEHOLDER CONTENT: NOTHING THAT CAN MOVE BEHIND A POINTER
        continue;

      final int footprint = (int) (candidateSize[0] + candidateSize[1]);
      final int releasable = footprint - PLACEHOLDER_POINTER_FOOTPRINT;
      if (releasable < minimumRelease)
        continue;

      // The smallest record releasing every byte needed; failing that (several donors share them), the biggest part.
      final boolean releasesAll = releasable >= bytesNeeded;
      if (donorPositionInPage < 0 || (releasesAll && !donorReleasesAll)//
              || (releasesAll && footprint < donorFootprint) || (!releasesAll && !donorReleasesAll && footprint > donorFootprint)) {
        donorPositionInPage = candidatePositionInPage;
        donorSize = candidateSize;
        donorFootprint = footprint;
        donorReleasesAll = releasesAll;
      }
    }

    if (donorPositionInPage < 0)
      return 0;

    // Created BEFORE this page changes: the page has less free tail than the donor's content, so it cannot land here
    final byte[] donorContent = new byte[(int) donorSize[0]];
    page.readByteArray((int) (donorPositionInPage + donorSize[1]), donorContent, 0, donorContent.length);
    final RID contentRID = createRecordInternal(new Binary(donorContent), true);

    final int markerSize = page.writeNumber(donorPositionInPage, RECORD_PLACEHOLDER_POINTER);
    page.writeLong(donorPositionInPage + markerSize, contentRID.getPosition());

    final int released = donorFootprint - markerSize - LONG_SERIALIZED_SIZE;
    releaseBytesAfter(page, recordCountInPage, donorPositionInPage + donorFootprint, released, pageOccupiedInBytes,
            freeTailInPage);

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE,
              "Moved the record at offset %d of page %s behind a placeholder pointer to release %d bytes (threadId=%d)",
              donorPositionInPage, page, released, Thread.currentThread().threadId());
    return released;
  }

  /**
   * Releases bytes into the free tail of {@code page} by moving the trailing content of one of its chunks - a head
   * chunk, of a record or of a placeholder's content, or a continuation chunk - into a new continuation chunk spliced
   * into the chain right after it (#10669). It is the fallback of {@link #relocateANeighbourOffPage} for a page that
   * holds no plain record able to give the bytes, typically because the head chunk of a record that spilled took the
   * page's whole free tail: that very chunk is the one that gives them back.
   * <p>
   * The record the chunk belongs to keeps its RID and its content, one hop longer: the chunk keeps its slot, its marker
   * and its next-chunk pointer offset, declares fewer content bytes and points to the new chunk, which points to
   * whatever the chunk pointed to before. Every chunk keeps at least one byte of content, so the chain stays one that
   * {@code loadMultiPageRecord} and {@code check} accept. The chunk picked is the head chunk of a record of this page
   * when there is one (see the loop for why), the one with the most content among those, and the record at
   * {@code excludedRecordPositionInPage} is never picked.
   * <p>
   * As for {@link #relocateANeighbourOffPage}, the caller must poison the page for the commit-time merges when this
   * releases anything and re-derive every offset it holds on the page: the records after the chunk moved left. The
   * page the new chunk lands on is poisoned here, as every page a continuation chunk lands on is.
   *
   * @param bytesNeeded the bytes the free tail must gain; at most these are taken.
   * @param partial     false to take all of {@code bytesNeeded} from one chunk or none; true to take what the chunk
   *                    with the most content can spare, up to {@code bytesNeeded} (several donors, #10859).
   *
   * @return the bytes released; 0 when no chunk of the page can give them, in which case nothing has been written.
   */
  private int moveAChunkTailOffPage(final MutablePage page, final short recordCountInPage,
                                    final int excludedRecordPositionInPage, final int bytesNeeded, final boolean partial,
                                    final int pageOccupiedInBytes, final int freeTailInPage) throws IOException {
    int chunkPositionInPage = -1;
    int chunkSlot = -1;
    int chunkMarkerSize = 0;
    int donorChunkSize = 0;
    boolean chunkIsRecordHead = false;
    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int candidatePositionInPage = getRecordPositionInPage(page, pos);
      if (candidatePositionInPage < contentHeaderSize || candidatePositionInPage == excludedRecordPositionInPage)
        continue;

      final long candidateMarker = page.readNumber(candidatePositionInPage);
      if (!isChunkHead(candidateMarker) && candidateMarker != NEXT_CHUNK)
        continue;

      final int candidateMarkerSize = page.readNumberSize(candidatePositionInPage);
      final int candidateChunkSize = page.readInt(candidatePositionInPage + candidateMarkerSize);
      if (candidateChunkSize <= (partial ? 1 : bytesNeeded))
        // THE CHUNK MUST KEEP AT LEAST ONE BYTE OF CONTENT
        continue;

      // The head chunk of a record of THIS page first, whatever its size: its chain is covered by the poison this page
      // gets anyway. A continuation chunk, or the head of a placeholder's content, belongs to a record whose slot is on
      // another page, and an update of that record in this same transaction compares the off-page fingerprint it took
      // at save() with one taken at commit: carryOffPageFingerprints keeps that comparison about OTHER transactions
      // (#10859), but the record that already lives on this page is still the cheaper one to lengthen.
      final boolean candidateIsRecordHead = candidateMarker == FIRST_CHUNK;
      if (chunkPositionInPage < 0 || (candidateIsRecordHead && !chunkIsRecordHead)
              || (candidateIsRecordHead == chunkIsRecordHead && candidateChunkSize > donorChunkSize)) {
        chunkPositionInPage = candidatePositionInPage;
        chunkSlot = pos;
        chunkMarkerSize = candidateMarkerSize;
        donorChunkSize = candidateChunkSize;
        chunkIsRecordHead = candidateIsRecordHead;
      }
    }

    if (chunkPositionInPage < 0)
      return 0;

    final int released = Math.min(bytesNeeded, donorChunkSize - 1);
    final int chunkSizeOffset = chunkPositionInPage + chunkMarkerSize;
    final int nextChunkPointerOffset = chunkSizeOffset + INT_SERIALIZED_SIZE;
    final int contentOffset = nextChunkPointerOffset + LONG_SERIALIZED_SIZE;
    final int keptChunkSize = donorChunkSize - released;

    final byte[] movedContent = new byte[released];
    page.readByteArray(contentOffset + keptChunkSize, movedContent, 0, released);
    final long chainTail = readNextChunkLinkAsStored(page, nextChunkPointerOffset);

    final RID[] fingerprintsToCarry = offPageFingerprintsStillCurrent();

    // Written BEFORE this page changes, and kept off it: the page has far less free tail than a chunk header. The new
    // chunk is linked from this chunk's next-chunk pointer, whose offset the shift below does not move. Should the write
    // fail part way, whatever it allocated lives only in this transaction's pages and goes with its rollback. The pointer
    // is rewritten under no coverage span: the caller poisons this page, so no merge replays any write on it. The page
    // the new chunk lands on is never this one, so the offsets the caller re-derives here are not disturbed by it.
    // The donor chunk may be a continuation chunk of a record whose head is elsewhere: its own slot is what names it.
    writeContinuationChunks(new RID(fileId, recordPosition(page.getPageId().getPageNumber(), maxRecordsInPage, chunkSlot)),
            page, nextChunkPointerOffset, 0, movedContent, 0, released,
            page.getPageId().getPageNumber(), chainTail);

    page.writeInt(chunkSizeOffset, keptChunkSize);

    releaseBytesAfter(page, recordCountInPage, chunkPositionInPage + chunkFootprint(chunkMarkerSize, donorChunkSize),
            released, pageOccupiedInBytes, freeTailInPage);

    carryOffPageFingerprints(fingerprintsToCarry);

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE,
              "Moved the last %d bytes of the chunk at offset %d of page %s into a new continuation chunk (threadId=%d)",
              released, chunkPositionInPage, page, Thread.currentThread().threadId());
    return released;
  }

  /**
   * Releases bytes into the free tail of {@code page} by turning one of its placeholder CONTENT records into the head of
   * a chunk chain (#10859): the slot keeps its RID - the one the pointer on another page holds - and becomes a
   * {@link #FIRST_CHUNK_PLACEHOLDER_CONTENT} head carrying the start of the content, the rest moving into a new
   * continuation chunk on another page. That is the shape a placeholder whose content no page could host has had since
   * #6196, so every reader already follows it. A content record cannot be moved behind a pointer of its own (the pointer
   * referencing it is on another page, and nothing points back to it), which is why it was the one record a page could
   * not ask for bytes before.
   * <p>
   * The record picked is the one with the most bytes to spare; a content record too short to carry a chunk header plus
   * one byte in less room than it holds now is never picked. As for {@link #relocateANeighbourOffPage}, the caller must
   * poison the page and re-derive its offsets when this releases anything.
   *
   * @param bytesNeeded the bytes the free tail must gain; at most these are taken.
   * @param partial     as for {@link #moveAChunkTailOffPage}.
   *
   * @return the bytes released; 0 when no content record of the page can give them, in which case nothing has been
   * written.
   */
  private int chunkAPlaceholderContentOffPage(final MutablePage page, final short recordCountInPage,
                                              final int excludedRecordPositionInPage, final int bytesNeeded,
                                              final boolean partial, final int pageOccupiedInBytes, final int freeTailInPage)
          throws IOException {
    int donorPositionInPage = -1;
    int donorSlot = -1;
    long[] donorSize = null;
    int donorReleasable = 0;
    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int candidatePositionInPage = getRecordPositionInPage(page, pos);
      if (candidatePositionInPage < contentHeaderSize || candidatePositionInPage == excludedRecordPositionInPage)
        continue;

      final long[] candidateSize = page.readNumberAndSize(candidatePositionInPage);
      if (candidateSize[0] >= RECORD_PLACEHOLDER_CONTENT)
        continue;

      final int releasable = (int) (candidateSize[1] - candidateSize[0]) - PLACEHOLDER_CONTENT_HEAD_MINIMUM_FOOTPRINT;
      if (releasable >= (partial ? 1 : bytesNeeded) && releasable > donorReleasable) {
        donorPositionInPage = candidatePositionInPage;
        donorSlot = pos;
        donorSize = candidateSize;
        donorReleasable = releasable;
      }
    }

    if (donorPositionInPage < 0)
      return 0;

    final int released = Math.min(bytesNeeded, donorReleasable);
    final int contentSize = (int) -donorSize[0];
    final int footprint = (int) donorSize[1] + contentSize;
    final byte[] content = new byte[contentSize];
    page.readByteArray(donorPositionInPage + (int) donorSize[1], content, 0, contentSize);

    final int headMarkerSize = Binary.getNumberSpace(FIRST_CHUNK_PLACEHOLDER_CONTENT);
    final int keptChunkSize = footprint - released - chunkFootprint(headMarkerSize, 0);
    final int nextChunkPointerOffset = donorPositionInPage + headMarkerSize + INT_SERIALIZED_SIZE;

    final RID[] fingerprintsToCarry = offPageFingerprintsStillCurrent();

    // The content is in hand, so the pointer the continuation chunk writes over its bytes loses nothing. Kept off this
    // page, exactly as moveAChunkTailOffPage keeps the chunk it writes.
    writeContinuationChunks(new RID(fileId, recordPosition(page.getPageId().getPageNumber(), maxRecordsInPage, donorSlot)),
            page, nextChunkPointerOffset, 0, content, keptChunkSize, contentSize - keptChunkSize,
            page.getPageId().getPageNumber(), 0L);

    final int markerSize = page.writeNumber(donorPositionInPage, FIRST_CHUNK_PLACEHOLDER_CONTENT);
    assert markerSize == headMarkerSize;
    page.writeInt(donorPositionInPage + markerSize, keptChunkSize);
    page.writeByteArray(nextChunkPointerOffset + LONG_SERIALIZED_SIZE, content, 0, keptChunkSize);

    releaseBytesAfter(page, recordCountInPage, donorPositionInPage + footprint, released, pageOccupiedInBytes,
            freeTailInPage);

    carryOffPageFingerprints(fingerprintsToCarry);

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE,
              "Turned the placeholder content at offset %d of page %s into a chunk chain to release %d bytes (threadId=%d)",
              donorPositionInPage, page, released, Thread.currentThread().threadId());
    return released;
  }

  /**
   * Moves everything stored from {@code from} to the end of the page's content {@code released} bytes to the left,
   * fixes the slot-table offsets of the records that moved and hands the bytes to the free tail: the second half of
   * every donor above, whose own footprint just shrank by {@code released} bytes ending at {@code from}.
   */
  private void releaseBytesAfter(final MutablePage page, final short recordCountInPage, final int from, final int released,
                                 final int pageOccupiedInBytes, final int freeTailInPage) throws IOException {
    if (pageOccupiedInBytes > from)
      page.move(from, from - released, pageOccupiedInBytes - from);

    for (int pos = 0; pos < recordCountInPage; ++pos) {
      final int recordPositionInPage = getRecordPositionInPage(page, pos);
      if (recordPositionInPage >= from && recordPositionInPage < pageOccupiedInBytes)
        page.writeUnsignedInt(PAGE_RECORD_TABLE_OFFSET + pos * INT_SERIALIZED_SIZE, recordPositionInPage - released);
    }

    updatePageStatistics(page, freeTailInPage, released);
  }

  /**
   * The records of this bucket the current transaction took for update with an off-page fingerprint that still
   * describes them, taken right before one of this transaction's own writes changes the part of a record kept off its
   * page (#10859): shrinking a continuation chunk or a placeholder's content head, or turning a placeholder's content
   * into a chunk chain. Such a write is not a concurrent modification, but the fingerprint taken at {@code save()}
   * cannot tell: compared at commit it would refuse the update of that record - for a placeholder's content with a
   * {@link com.arcadedb.exception.ConcurrentModificationException}, which a retry meets again. A fingerprint that no
   * longer matches here was already changed by another transaction, and is left as it is so the commit still says so.
   *
   * @return the records to {@link #carryOffPageFingerprints carry}, or null when there is none.
   */
  private RID[] offPageFingerprintsStillCurrent() throws IOException {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx == null)
      return null;

    final RID[] fingerprinted = tx.getOffPageFingerprintedRecords(fileId);
    if (fingerprinted == null)
      return null;

    int current = 0;
    for (final RID rid : fingerprinted) {
      final Long captured = tx.getOffPageFingerprint(rid);
      if (captured != null && captured == offPageContentFingerprint(rid, recordPageInTransaction(rid), tx.isSlotMergeEnabled()))
        fingerprinted[current++] = rid;
    }
    return current == 0 ? null : Arrays.copyOf(fingerprinted, current);
  }

  /** Re-takes, after this transaction's own write, the fingerprints {@link #offPageFingerprintsStillCurrent} vouched for. */
  private void carryOffPageFingerprints(final RID[] rids) throws IOException {
    if (rids == null)
      return;

    final TransactionContext tx = database.getTransaction();
    for (final RID rid : rids)
      tx.setOffPageFingerprint(rid, offPageContentFingerprint(rid, recordPageInTransaction(rid), tx.isSlotMergeEnabled()));
  }

  /** The page holding {@code rid}'s slot, as the current transaction sees it, without taking it for modification. */
  private BasePage recordPageInTransaction(final RID rid) throws IOException {
    return database.getTransaction()
            .getPage(new PageId(database, fileId, (int) (rid.getPosition() / maxRecordsInPage)), pageSize);
  }

  /**
   * Highest content offset in use in {@code page}, or -1 when no slot below {@code totalRecords} holds one. A 0
   * entry in the record table is a hole left by a delete, not a record at content offset 0 (the page header lives
   * there), so it is skipped - see {@link #contentEndOffset}.
   */
  private int getLastRecordPositionInPage(final BasePage page, final int totalRecords) throws IOException {
    int lastRecordPositionInPage = -1;
    for (int i = 0; i < totalRecords; i++) {
      final int recordPositionInPage = getRecordPositionInPage(page, i);
      if (recordPositionInPage != 0 && recordPositionInPage > lastRecordPositionInPage)
        lastRecordPositionInPage = recordPositionInPage;
    }
    return lastRecordPositionInPage;
  }

  /**
   * @param multiPageRecord true for a CONTINUATION chunk of a multi-page record, which may never be given position 0 of the
   *                        bucket (slot 0 of page 0): a next-chunk pointer of 0 means "no next chunk", so a chunk there
   *                        would be linked with the end-of-chain sentinel and cut off the chain (#10701). The rule lives
   *                        here and in {@link #getFreeSpaceInPage} - under every path of {@link #findAvailableSpace} -
   *                        rather than beside any one of them.
   */
  private PageAnalysis getAvailableSpaceInPage(final int pageNumber, final int spaceNeeded, final boolean multiPageRecord)
          throws IOException {
    final PageAnalysis result = new PageAnalysis(
            database.getTransaction().getPage(new PageId(database, file.getFileId(), pageNumber), pageSize));

    result.totalRecordsInPage = result.page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
    if (result.totalRecordsInPage > 0) {
      getFreeSpaceInPage(result, multiPageRecord);

      if (!result.createNewPage && result.spaceAvailableInCurrentPage > -1) {
        if (spaceNeeded + SPARE_SPACE_FOR_GROWTH > result.spaceAvailableInCurrentPage)
          // RECORD TOO BIG FOR THIS PAGE, USE A NEW PAGE
          result.createNewPage = true;
      }
    } else if (pageNumber > 0 || !multiPageRecord) {
      // FIRST RECORD, START RIGHT AFTER THE HEADER
      result.availablePositionIndex = 0;
      // A page a commit emptied while a statement holds its first slot (#12336): every allocation reaches here, a continuation
      // chunk included, which never goes through the reservation that refuses a held slot to an ordinary insert
      if (isAppendSlotHeld(result, ((long) pageNumber) * maxRecordsInPage))
        return result;
      result.newRecordPositionInPage = contentHeaderSize;
      result.spaceAvailableInCurrentPage = result.page.getMaxContentSize() - result.newRecordPositionInPage;
    } else {
      // NEVER RETURN THE FIRST RECORD IF IT'S A MULTI-PAGE RECORD
      result.createNewPage = true;
    }
    return result;
  }

  /**
   * @param multiPageRecord true for a continuation chunk: the slot offered is then never position 0 of the bucket (#10701),
   *                        whichever way it was found - the record-table summary of #10612, the full walk, or the fallback
   *                        to a new slot at the end of the table. The summary itself keeps describing the page as it is,
   *                        hole at slot 0 included, so an ordinary record still reuses that hole.
   */
  private void getFreeSpaceInPage(final PageAnalysis pageAnalysis, final boolean multiPageRecord) throws IOException {
    if (pageAnalysis.totalRecordsInPage >= maxRecordsInPage) {
      pageAnalysis.createNewPage = true;
      return;
    }

    pageAnalysis.availablePositionIndex = -1;
    pageAnalysis.lastRecordPositionInPage = -1;
    pageAnalysis.newRecordPositionInPage = -1;

    final int totalRecords = pageAnalysis.totalRecordsInPage;
    final TransactionContext tx = database.getTransaction();
    final int bucketId = file.getFileId();
    final long firstPositionOfPage = ((long) pageAnalysis.page.getPageId().getPageNumber()) * maxRecordsInPage;

    // A page this transaction keeps inserting into, and that no write touched since its record table was last summarized (the
    // summary is also restated by every insert it describes): the highest record offset is known, and the search for a slot to
    // reuse picks up where it stopped, so the slots of the page are read once per transaction however many records it takes
    // (#10612). The slots below the one it stopped at are live, or holes this transaction deleted and may not reuse.
    final MutablePage ownPage = pageAnalysis.page instanceof MutablePage mp ? mp : null;
    if (ownPage != null && ownPage.hasSlotScan(totalRecords)) {
      final int from = ownPage.getSlotScanFirstFreeSlot();
      int slot = from;
      while (slot < totalRecords && (getRecordPositionInPage(pageAnalysis.page, slot) != 0
              || isFreeSlotKeptFromReuse(tx, bucketId, firstPositionOfPage + slot)))
        slot++;
      if (slot > from) {
        insertSlotsRead.addAndGet(Math.min(totalRecords, slot + 1) - from);
        ownPage.advanceSlotScan(slot);
      }

      pageAnalysis.availablePositionIndex = multiPageRecord ? slotForContinuationChunk(pageAnalysis, slot) : slot;
      if (isAppendSlotHeld(pageAnalysis, firstPositionOfPage))
        return;
      pageAnalysis.lastRecordPositionInPage = ownPage.getSlotScanLastPosition();
      pageAnalysis.newRecordPositionInPage = contentEndOffset(pageAnalysis.page, pageAnalysis.lastRecordPositionInPage);
      pageAnalysis.spaceAvailableInCurrentPage = pageAnalysis.page.getMaxContentSize() - pageAnalysis.newRecordPositionInPage;
      return;
    }

    int firstFreeSlot = -1;
    for (int i = 0; i < totalRecords; i++) {
      final int recordPositionInPage = getRecordPositionInPage(pageAnalysis.page, i);
      if (recordPositionInPage == 0) {
        // REUSE THE FIRST AVAILABLE POSITION FROM DELETED RECORD (from previous transactions only: a position deleted in the
        // current transaction is not reused by it, nor one a running statement holds, #12336)
        if (firstFreeSlot == -1 && !isFreeSlotKeptFromReuse(tx, bucketId, firstPositionOfPage + i))
          firstFreeSlot = i;
      } else if (recordPositionInPage > pageAnalysis.lastRecordPositionInPage)
        pageAnalysis.lastRecordPositionInPage = recordPositionInPage;
    }

    insertSlotsRead.addAndGet(totalRecords);

    // NO HOLE TO REUSE: USE NEW POSITION
    pageAnalysis.availablePositionIndex = firstFreeSlot == -1 ? totalRecords : firstFreeSlot;

    if (ownPage != null)
      ownPage.rememberSlotScan(totalRecords, pageAnalysis.lastRecordPositionInPage, pageAnalysis.availablePositionIndex,
              PAGE_RECORD_TABLE_OFFSET + totalRecords * INT_SERIALIZED_SIZE);

    // Screened AFTER the summary is written: the summary is the page's first reusable slot for every later caller, and slot 0
    // stays a perfectly good slot for anything but a continuation chunk.
    if (multiPageRecord)
      pageAnalysis.availablePositionIndex = slotForContinuationChunk(pageAnalysis, pageAnalysis.availablePositionIndex);

    if (isAppendSlotHeld(pageAnalysis, firstPositionOfPage))
      return;

    pageAnalysis.newRecordPositionInPage = contentEndOffset(pageAnalysis.page, pageAnalysis.lastRecordPositionInPage);
    pageAnalysis.spaceAvailableInCurrentPage = pageAnalysis.page.getMaxContentSize() - pageAnalysis.newRecordPositionInPage;
  }

  /**
   * Refuses the page when the slot it offers is past its record table and held (#12336): a held position past the table is
   * one a commit trimmed off the end, and appending there would give a new record the RID a running statement still answers
   * for. The page is passed over rather than its table extended past the held slot, and takes appends again once released.
   * Holes inside the table never get here: the walks skip a held one.
   */
  private boolean isAppendSlotHeld(final PageAnalysis pageAnalysis, final long firstPositionOfPage) {
    if (pageAnalysis.availablePositionIndex < pageAnalysis.totalRecordsInPage
        || !isPositionHeld(firstPositionOfPage + pageAnalysis.availablePositionIndex))
      return false;
    pageAnalysis.createNewPage = true;
    return true;
  }

  /**
   * The slot a continuation chunk takes on the analysed page, given the one any other record would take (#10701). Only
   * position 0 of the bucket is refused - it is the value a next-chunk pointer uses for "no next chunk" - and then the next
   * reusable hole is taken (a slot freed by an earlier transaction; one this transaction freed is not reused, as in the
   * walk), or a new slot at the end of the record table when there is none.
   */
  private int slotForContinuationChunk(final PageAnalysis pageAnalysis, final int slot) throws IOException {
    if (slot != 0 || pageAnalysis.page.getPageId().getPageNumber() != 0)
      return slot;

    // Rescans from slot 1 rather than resuming where the caller's search stopped: that search stopped AT slot 0, so there is
    // nothing to resume, and this runs only on page 0 with slot 0 free - once per such allocation, never per slot of a scan.
    final int totalRecords = pageAnalysis.totalRecordsInPage;
    final TransactionContext tx = database.getTransaction();
    final int bucketId = file.getFileId();
    int next = 1;
    while (next < totalRecords && (getRecordPositionInPage(pageAnalysis.page, next) != 0 || isFreeSlotKeptFromReuse(tx, bucketId,
            next)))
      next++;
    // Slots read: 1..next when the walk stopped on a free slot (next of them), 1..totalRecords-1 when it ran off the table.
    insertSlotsRead.addAndGet(Math.min(totalRecords, next + 1) - 1);
    return next;
  }

  /**
   * Find the first page with enough space for the buffer. Algorithm:
   * 1. browse all the pages and find the first page with enough space
   * 2. keep the best page as the page with space available closer to the buffer size
   * 3. if no page has enough space, use the last page
   * 4. if the last page is full, create a new page
   *
   * @param multiPageRecord true for a continuation chunk of a multi-page record: no path of this method then offers position 0
   *                        of the bucket, the next-chunk pointer's "no next chunk" value (#10701). Every path asks
   *                        {@link #getAvailableSpaceInPage}, which is where that rule is applied.
   * @param avoidPageNumber a page this allocation may NOT use, or -1 for none (#6175). Used by the continuation
   *                        chunks of a multi-page record to keep off the page holding that record's HEAD chunk when
   *                        the caller tracked that slot for the disjoint-slot merge: a continuation chunk is written
   *                        through inline record-table writes no slot image accounts for, so it poisons the page it
   *                        lands on - and that page is the one #6129 went to some trouble to keep mergeable, since a
   *                        chunked record's update is a single-slot write on it. The locality the same-page
   *                        preference buys is worth little to a chunk that is only ever reached by pointer, from a
   *                        page that is already loaded; the poisoning costs every OTHER record of that page its
   *                        merge for the whole transaction.
   */
  private PageAnalysis findAvailableSpace(final int currentPageId, final int requestedSpace, final int txPageCounter,
                                          final boolean multiPageRecord, final int avoidPageNumber)
          throws IOException {
    // No page offers more than an empty one does. A request for more is a chain of chunks - the head chunk of a record bigger
    // than a page, or what is left of one - and each chunk takes whatever room its page has, so the room asked for is what a
    // page can give, not the size of the whole chain. Searched with its full size, a chain of more than about two pages
    // matched no page at all (the retry below asks for half of it), so every one of its chunks opened a new page and the pages
    // a delete had emptied stayed empty for ever: a bucket whose big records are deleted and inserted again grew without bound.
    final int emptyPageRoom = pageSize - BasePage.PAGE_HEADER_SIZE - contentHeaderSize;
    final int spaceNeeded = requestedSpace > emptyPageRoom ? emptyPageRoom - SPARE_SPACE_FOR_GROWTH : requestedSpace;
    // The head chunk of such a record seals the page it lands on, so it only takes an empty one: the half-size retry below,
    // which lets a record that is going to be split anyway use the tail of a page that holds other records, is for the
    // chunks that follow
    final boolean headOfChain = requestedSpace > emptyPageRoom && !multiPageRecord;
    // #10547: a transaction that asked to append skips the search, which runs under the bucket-wide monitor below
    if (reuseSpaceMode.ordinal() >= REUSE_SPACE_MODE.MEDIUM.ordinal() && !database.getTransaction().isAppendOnlyInserts()) {
      synchronized (freeSpaceInPages) {
        relistQueuedPages();
        if (freeSpaceInPages.isEmpty())
          gatherPageStatistics();

        // TRY WITH THE CURRENT PAGE FIRST
        PageAnalysis bestPageAnalysis = null;

        if (currentPageId > -1 && currentPageId != avoidPageNumber) {
          // PRIORITIZE SPACE IN THE SAME PAGE
          bestPageAnalysis = getAvailableSpaceInPage(currentPageId, spaceNeeded, multiPageRecord);
          if (bestPageAnalysis.createNewPage || bestPageAnalysis.totalRecordsInPage > maxRecordsInPage)
            bestPageAnalysis = null;
        }

        if (bestPageAnalysis == null) {
          if (freeSpaceInPages.isEmpty())
            gatherPageStatistics();

          if (!freeSpaceInPages.isEmpty()) {
            bestPageAnalysis = findAvailableSpaceFromStatistics(currentPageId, spaceNeeded, multiPageRecord,
                    avoidPageNumber);
            if (bestPageAnalysis == null && !headOfChain)
              // TRY AGAIN WITH HALF SIZE, THE RECORD WILL BE SPLIT IN MULTIPLE CHUNKS
              bestPageAnalysis = findAvailableSpaceFromStatistics(currentPageId, spaceNeeded / 2, multiPageRecord,
                      avoidPageNumber);
          }

          if (bestPageAnalysis == null && (gatherTruncated || gatherPagesLeftInLap > 0 || unlistedRoomFrom >= 0)
              && freeSpaceInPages.size() < MAX_PAGES_GATHER_STATS) {
            // #8660: NOTHING THE MAP HOLDS FITS, AND THE LAST GATHER LEFT PART OF THE FILE UNVISITED (OR #10709, THE FULL MAP
            // TURNED ROOM AWAY): LOOK THERE BEFORE GROWING
            gatherPageStatistics();
            if (!freeSpaceInPages.isEmpty()) {
              bestPageAnalysis = findAvailableSpaceFromStatistics(currentPageId, spaceNeeded, multiPageRecord, avoidPageNumber);
              if (bestPageAnalysis == null && !headOfChain)
                bestPageAnalysis = findAvailableSpaceFromStatistics(currentPageId, spaceNeeded / 2, multiPageRecord, avoidPageNumber);
            }
          }
        }

        if (bestPageAnalysis != null) {
//        LogManager.instance()
//            .log(this, Level.FINEST, "Requesting %db, allocating in %d/%d (free=%db totalRecords=%d total=%d)", bufferSize,
//                bestAvailableSpace.page.pageId.getFileId(), bestAvailableSpace.page.pageId.getPageNumber(),
//                bestAvailableSpace.spaceAvailableInCurrentPage, bestAvailableSpace.totalRecordsInPage, freeSpaceInPages.size());

          return bestPageAnalysis;
        }
      }
    }

    // THE PAGE THE PREVIOUS TRANSACTION OF AN APPENDING SEQUENCE LEFT PARTLY FILLED. A page a rollback took back may not exist
    final TransactionContext tx = database.getTransaction();
    final int appendedPage = tx.getLastAppendedPage(file.getFileId());
    if (appendedPage > -1 && appendedPage < txPageCounter - 1 && appendedPage != avoidPageNumber
            && !isNewPageOfAnotherTransaction(appendedPage, tx)) {
      final PageAnalysis appendedPageAnalysis = getAvailableSpaceInPage(appendedPage, spaceNeeded, multiPageRecord);
      if (!appendedPageAnalysis.createNewPage)
        return appendedPageAnalysis;
    }

    // CHECK IF THERE IS SPACE IN THE LAST PAGE
    final PageAnalysis lastPageAnalysis = getAvailableSpaceInPage(txPageCounter - 1, spaceNeeded, multiPageRecord);
    if (txPageCounter - 1 == avoidPageNumber || isNewPageOfAnotherTransaction(txPageCounter - 1, database.getTransaction()))
      // The last page is the one page this allocation may not use (or one another transaction is still filling, #9694),
      // so a brand-new page is all that is left - and a brand-new page is one no other record is on, so poisoning it
      // costs nobody anything.
      lastPageAnalysis.createNewPage = true;
    return lastPageAnalysis;
  }

  /**
   * @param multiPageRecord true for a continuation chunk: see {@link #findAvailableSpace(int, int, int, boolean, int)}.
   * @param avoidPageNumber a page this allocation may NOT use, or -1 for none: see
   *                        {@link #findAvailableSpace(int, int, int, boolean, int)}.
   */
  private PageAnalysis findAvailableSpaceFromStatistics(final int currentPageId, final int spaceNeeded,
                                                        final boolean multiPageRecord, final int avoidPageNumber)
          throws IOException {
    // Snapshot keys/values into local arrays so we can safely mutate freeSpaceInPages
    // (put/remove) inside the loop body. The snapshot is bounded by MAX_PAGES_GATHER_STATS (100).
    //
    // The snapshot is sorted by pageId to preserve the deterministic "fill lowest pageId first" allocation behaviour
    // that the previous TreeMap-backed implementation provided implicitly via its ordered iteration. What it buys is
    // a REPRODUCIBLE choice among the candidate pages - the same bucket state allocates the same way twice - and the
    // locality of preferring the pages nearest the front of the file.
    //
    // What it does NOT buy, and used to be claimed here (#6339): that a re-insert after a bulk delete lands on the
    // RID the original insert had. It cannot, and it could not then either - which page is a candidate at all depends
    // on what the free-space statistics hold at that moment, and this ordering only decides between the pages that
    // made it into that map. RandomDeleteTest was cited as depending on it and no longer does: it compares the scan
    // against the records it inserted rather than against the order it inserted them in.
    final int snapSize = freeSpaceInPages.size();
    final int[] snapPageIds = new int[snapSize];
    final int[] snapPageStats = new int[snapSize];
    final int[] cursor = { 0 };
    freeSpaceInPages.forEach((k, v) -> {
      snapPageIds[cursor[0]] = k;
      snapPageStats[cursor[0]] = v;
      cursor[0]++;
    });
    sortByPageIdAscending(snapPageIds, snapPageStats, snapSize);

    PageAnalysis bestPageAnalysis = null;
    int[] pagesToRemove = null;
    int pagesToRemoveCount = 0;
    // Visible page horizon: the tx can see committed pages PLUS any pages it has added itself
    // (tracked via tx.getPageCounter on this file). Pages beyond this are "phantoms" reserved
    // by other concurrent transactions, not yet committed and not visible via readCache; reusing
    // them at slot 0 would collide with the reserving tx and silently corrupt that record's chain.
    final int txVisiblePageHorizon = getTotalPages();
    // #9694: the horizon alone does not keep a phantom out. Page numbers are handed out in one order and committed in
    // another, so a page another transaction is still filling can lie BELOW it - and its creator lists it here.
    final TransactionContext tx = database.getTransaction();
    for (int s = 0; s < snapSize; s++) {
      final int pageId = snapPageIds[s];
      if (pageId == currentPageId)
        // ALREADY EVALUATED
        continue;

      if (pageId == avoidPageNumber)
        // OFF LIMITS FOR THIS ALLOCATION (#6175)
        continue;

      if (pageId >= txVisiblePageHorizon || isNewPageOfAnotherTransaction(pageId, tx))
        continue;

      if (multiPageRecord && isReservedByAnotherTransaction(pageId, tx))
        // #11788: a continuation chunk keeps off a page other transactions are inserting into (see claimPageForChunks),
        // so the search goes on to a page it can have rather than ending on one it cannot
        continue;

      final int pageStats = snapPageStats[s];

      if (pageStats >= spaceNeeded) {
        // CHECK IF THE SPACE AVAILABLE IS REAL
        final PageAnalysis pageAnalysis = getAvailableSpaceInPage(pageId, spaceNeeded, multiPageRecord);

        if (pageAnalysis.totalRecordsInPage >= maxRecordsInPage) {
          if (pagesToRemove == null)
            pagesToRemove = new int[snapSize];
          pagesToRemove[pagesToRemoveCount++] = pageId;
          continue;
        }

        if (!pageAnalysis.createNewPage) {
          if (pageAnalysis.spaceAvailableInCurrentPage != pageStats) {
            // LOW COST UPDATE OF STATISTICS
            if (pageAnalysis.spaceAvailableInCurrentPage < MINIMUM_SPACE_LEFT_IN_PAGE) {
              if (pagesToRemove == null)
                pagesToRemove = new int[snapSize];
              pagesToRemove[pagesToRemoveCount++] = pageId;
            } else
              freeSpaceInPages.put(pageId, pageAnalysis.spaceAvailableInCurrentPage);
          }

          bestPageAnalysis = pageAnalysis;
          break;
        } else if (pageAnalysis.spaceAvailableInCurrentPage > -1 && pageAnalysis.spaceAvailableInCurrentPage < pageStats) {
          // #9483: the statistics promised more than the page has. A commit that only appended to a page no longer
          // re-measures it, so an entry rewritten while the appends were still private (a gather reads the committed
          // image) can outlive that commit over-stated. Correct it here, or every allocation that trusts it pays this
          // page read and slot walk again for a page that cannot take the record. Safe against concurrent writers of
          // the map: the whole scan, the probe included, runs under the freeSpaceInPages monitor every one of them
          // takes, and this branch only ever lowers an entry, to what the page holds.
          if (pageAnalysis.spaceAvailableInCurrentPage < MINIMUM_SPACE_LEFT_IN_PAGE) {
            if (pagesToRemove == null)
              pagesToRemove = new int[snapSize];
            pagesToRemove[pagesToRemoveCount++] = pageId;
          } else
            freeSpaceInPages.put(pageId, pageAnalysis.spaceAvailableInCurrentPage);
        }
      }
    }

    if (pagesToRemove != null)
      for (int i = 0; i < pagesToRemoveCount; i++)
        freeSpaceInPages.remove(pagesToRemove[i], -1);

    return bestPageAnalysis;
  }

  /** How many gather scans this bucket ran since it was opened. Package-private: for tests only. */
  long getGatherScanCountForTesting() {
    return gatherScans.get();
  }

  /** How many pages the gather scans of this bucket read since it was opened. Package-private: for tests only. */
  long getGatherPagesReadForTesting() {
    return gatherPagesRead.get();
  }

  /** How many record-table slots the inserts of this bucket read to find where to put a record since it was opened. Package-private: for tests only. */
  long getInsertSlotsReadForTesting() {
    return insertSlotsRead.get();
  }

  /**
   * How many record-table slots the growths of this bucket that did not fit walked looking for holes to pack since it was
   * opened (#10700, #11925). Package-private: for tests only.
   */
  long getGrowthHoleWalkSlotsForTesting() {
    return growthHoleWalkSlots.get();
  }

  /**
   * The slot the allocator would offer on {@code pageNumber} to a record of one byte, or -1 when it would open a new page
   * instead (#10701). {@code multiPageRecord} is what every continuation chunk passes. Must run inside a transaction. Runs the
   * allocator's real page analysis, side effects included: on a page the transaction already holds for modification it writes
   * or advances the #10612 record-table summary exactly as an allocation would. Package-private: for tests only.
   */
  int getSlotOfferedInPageForTesting(final int pageNumber, final boolean multiPageRecord) {
    try {
      final PageAnalysis analysis = getAvailableSpaceInPage(pageNumber, 1, multiPageRecord);
      return analysis.createNewPage ? -1 : analysis.availablePositionIndex;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Cannot analyze page " + pageNumber + " of bucket " + getName(), e);
    }
  }

  /** Overrides how many pages one gather scan reads at most. Package-private: for tests only. */
  void setGatherPagesPerScanForTesting(final int pages) {
    gatherPagesPerScan = pages;
  }

  /**
   * Makes the throttle between two gather scans count as over, so a test can ask whether a scan would run now without
   * sleeping {@value #MAX_TIMEOUT_GATHER_STATS} ms. A bucket that never scanned keeps its first-run state. Package-private:
   * for tests only.
   */
  void expireGatherThrottleForTesting() {
    if (timeOfLastStats != 0L)
      timeOfLastStats = 1L;
  }

  /**
   * The opposite of {@link #expireGatherThrottleForTesting()}: starts the throttle between two gather scans again, as if a scan
   * had just run, so a test does not depend on how long its own setup took (#10709). A bucket that never scanned keeps its
   * first-run state. Package-private: for tests only.
   */
  void restartGatherThrottleForTesting() {
    if (timeOfLastStats != 0L)
      timeOfLastStats = System.currentTimeMillis();
  }

  /** The lowest page whose room the full free-space map turned away, -1 for none (#10709). Package-private: for tests only. */
  int getUnlistedRoomFromForTesting() {
    return unlistedRoomFrom;
  }

  /** The page the next gather scan starts at (#8660, #10709). Package-private: for tests only. */
  int getGatherResumePageForTesting() {
    synchronized (freeSpaceInPages) {
      return gatherResumePage;
    }
  }

  /** The pages the free-space map currently lists. Package-private: for tests only. */
  int[] getListedFreeSpacePagesForTesting() {
    synchronized (freeSpaceInPages) {
      final int[] pages = new int[freeSpaceInPages.size()];
      final int[] cursor = { 0 };
      freeSpaceInPages.forEach((pageId, freeSpace) -> pages[cursor[0]++] = pageId);
      return pages;
    }
  }

  /**
   * Gather statistics about the free space in pages. Algorithm:
   * 1. browse the pages but the latest, and add in a tree map the pages with enough free space (>GATHER_STATS_MIN_SPACE_PERC)
   * 2. save in the map recordCountInPage and freeSpaceInPage
   * 3. if the tree map is full (size > MAX_PAGES_GATHER_STATS), stop
   * 4. stop anyway after {@link #GATHER_STATS_MAX_PAGES_PER_SCAN} pages (#9575): the next scan carries on from there, until a
   * whole lap of the file has been visited since the last change
   */
  public void gatherPageStatistics() {
    final boolean firstRun = timeOfLastStats == 0L;
    // #8660: a scan cut short by the entry cap left pages unvisited, so the next one is due whatever the clock and the change
    // counter say. It cannot loop on a bucket with nothing to offer: the cursor moves on, and a scan that stops without filling
    // the map (at the end of its lap, or on its page budget) goes back to being throttled.
    // #10709: so is one asked after the full map turned room away, which only a scan can list again
    final boolean resuming = gatherTruncated || unlistedRoomFrom >= 0;
    if (!firstRun && !resuming && System.currentTimeMillis() - timeOfLastStats <= MAX_TIMEOUT_GATHER_STATS)
      return;

    // #9575: a lap a previous slice left unfinished is due like a change is
    final boolean lapOpen = gatherPagesLeftInLap > 0;

    // #9575: nothing to consume is the common answer during an append-only load, asked on every allocation made while
    // the map is empty. A plain read settles it without the atomic write below.
    if (!firstRun && !resuming && !lapOpen && changesFromLastStats.get() == 0L)
      return;

    // #5063: consume the change counter atomically at the decision point. The previous
    // get() > 0 check paired with a set(0L) at the end of the scan wiped any increment landing while the
    // scan ran; getAndSet(0L) carries those increments into the next cycle instead of losing them.
    final long consumedChanges = changesFromLastStats.getAndSet(0L);
    if (consumedChanges > 0 || firstRun || resuming || lapOpen)
      try {
        int txPageCount = getTotalPages();

        synchronized (freeSpaceInPages) {
          gatherScans.incrementAndGet();
          final int pagesToScan = Math.max(0, txPageCount - 2);
          // #9575: a change can be on any page, the ones this lap has already visited included, so it asks for a whole lap
          // from wherever the cursor is. Without one, the lap that is open goes on.
          if (consumedChanges > 0 || firstRun)
            gatherPagesLeftInLap = pagesToScan;
          else if (gatherPagesLeftInLap > pagesToScan)
            gatherPagesLeftInLap = pagesToScan;
          final int pagesThisScan = Math.min(gatherPagesLeftInLap, gatherPagesPerScan);
          gatherTruncated = false;

          // #10709: the scan starts at the room the full map turned away, the room it is asked for. A lap goes round the whole
          // file wherever it starts, so it still visits every page. The cursor is moved there before anything is read: a scan
          // that fails backs off like any other (below) and the next one, once the timeout is over, still starts at that room
          final int roomFrom = unlistedRoomFrom;
          unlistedRoomFrom = -1;
          if (roomFrom >= 0 && roomFrom < pagesToScan)
            gatherResumePage = roomFrom;
          int pageId = gatherResumePage < pagesToScan ? gatherResumePage : 0;
          int scanned = 0;
          while (scanned < pagesThisScan) {
            final BasePage page = database.getTransaction().getPage(new PageId(database, file.getFileId(), pageId), pageSize);
            final short recordCountInPage = page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET);
            final List<int[]> orderedRecordContentInPage = getOrderedRecordsInPage(page, recordCountInPage);

            // #4958: measure against the usable content region (getMaxContentSize), not the physical
            // page size: the latter overstated the free space of every page by the page header size.
            final int freeSpaceInPage = freeTailInPage(page, orderedRecordContentInPage);

            final int freeSpacePerc = freeSpaceInPage * 100 / (page.getMaxContentSize() - contentHeaderSize);

            // #8660: a page whose record table is full cannot take another record whatever its free tail is, and the allocator
            // drops it from the map on first sight (findAvailableSpaceFromStatistics). Listing it only fills the map with entries
            // that drain one by one, and each refill is an unthrottled resume gather: a bulk update over small records paid a
            // full-bucket scan every ~20 allocations.
            if (freeSpacePerc > GATHER_STATS_MIN_SPACE_PERC && recordCountInPage < maxRecordsInPage) {
              if (freeSpaceInPages.size() < MAX_PAGES_GATHER_STATS || freeSpaceInPages.containsKey(pageId))
                freeSpaceInPages.put(pageId, freeSpaceInPage);
            } else
              // The scan is the authority on the pages it visits: an entry restored from persisted statistics (written
              // before a full record table was kept out of the map, or gone stale since) must not outlive a page that
              // cannot take a record, or it holds one of the MAX_PAGES_GATHER_STATS slots for nothing
              freeSpaceInPages.remove(pageId, -1);

            ++scanned;
            if (++pageId >= pagesToScan)
              pageId = 0;
            if (freeSpaceInPages.size() >= MAX_PAGES_GATHER_STATS) {
              // #8660: THE MAP IS FULL. PICK UP FROM HERE, WITHOUT WAITING FOR THE TIMEOUT, WHEN IT DRAINS
              gatherTruncated = scanned < gatherPagesLeftInLap;
              break;
            }
          }

          // #9575: WHERE THE NEXT SLICE STARTS, AND WHAT IS LEFT OF THE LAP
          gatherResumePage = pageId;
          gatherPagesLeftInLap -= scanned;
          gatherPagesRead.addAndGet(scanned);
          timeOfLastStats = System.currentTimeMillis();
        }
      } catch (Exception e) {
        // #5063: THE COUNTER WAS ALREADY CONSUMED. RESTORE THE FULL CONSUMED COUNT (NOT A
        // SINGLE INCREMENT, WHICH UNDERCOUNTED THE PENDING CHANGES) SO THE FAILED SCAN IS RETRIED AT THE
        // NEXT CYCLE; max(consumed, 1) COVERS THE firstRun CASE WHERE THE CONSUMED COUNT MAY BE ZERO
        changesFromLastStats.addAndGet(Math.max(consumedChanges, 1L));
        // #8660: BACK OFF LIKE ANY OTHER GATHER, SO A PERSISTENT ERROR IS NOT RETRIED (AND LOGGED) ON EVERY ALLOCATION
        gatherTruncated = false;
        timeOfLastStats = System.currentTimeMillis();
        LogManager.instance().log(this, Level.WARNING, "Error on gathering statistics on bucket '%s'", e, getName());
      }
  }

  /**
   * Update the in memory statistics about the free space in page.
   * <p>
   * The two arguments describe ONE quantity between them: {@code availableSpace + delta} is the free space the page
   * has once the caller's write has landed, and that is the only thing recorded. Both halves are the caller's own
   * measurement - there is no "I do not know" to pass.
   * <p>
   * #6358: there used to be one, undeclared and indistinguishable from a real answer. An {@code availableSpace} of 0
   * was read as "apply my delta to whatever you already hold" whenever an entry existed for the page, so a caller
   * reporting a page with genuinely no free tail left had its delta added to a stale number instead of to 0. Nothing
   * in the signature said so, and no caller ever wanted it: every one of them measures the page it is writing to.
   * The overload is gone rather than given a sentinel of its own, because a sentinel nobody passes is a second
   * meaning waiting for the next caller to find by accident.
   *
   * @param page           the page image this write landed on. Takes the page rather than its number so the two
   *                       cannot disagree, and so the claim of #6396 can be kept on the very object the commit
   *                       measures.
   * @param availableSpace free space the page had before this write, measured against
   *                       {@link BasePage#getMaxContentSize()} - never {@code getAvailableContentSize()}, which
   *                       still counts the page header.
   * @param delta          change this write makes to it: negative for space taken, positive for space given back,
   *                       and 0 when {@code availableSpace} is a measurement of the settled page rather than a
   *                       change to it (see {@link #accountCompressedPage}).
   */
  private void updatePageStatistics(final MutablePage page, final int availableSpace, final int delta) {
    // #9575: what arms the next gather. A write that takes space (an insert, an enlargement) does only when it pushes a
    // page out of a full map (see below): otherwise it cannot leave a page with room a scan would list. Counting those armed a scan of EVERY page of the bucket each time the throttle ran
    // out and an appended page had just filled up, so a bulk load got slower the more it had written (6 minutes of reads
    // per scan at 1.3M pages).
    //
    // A write that gives space back, or measures a page, arms it below HIGH, where the writes keep no map and the scan is
    // the only way the space is ever listed. In HIGH such a write states the page's room in the map itself, exactly, and a
    // scan would only list the same value again, so it arms one only when the map could not keep what the write said (the
    // map was full, see below). Arming on every measurement made each commit of a record larger than a page schedule a scan
    // of the whole bucket, because the commit measures the pages its chunks landed on: 20 minutes of reads per scan at
    // 209M vertices.
    if (reuseSpaceMode.ordinal() < REUSE_SPACE_MODE.HIGH.ordinal()) {
      if (delta >= 0)
        changesFromLastStats.incrementAndGet();
      return;
    }

    final int pageId = page.getPageId().getPageNumber();

    // A page cannot have less than no free space. Under -ea (surefire's default) this is the tripwire that says a
    // write path and the commit-time measurement have stopped describing the same bytes; in production the branches
    // below absorb it as they always did.
    assert availableSpace >= 0 && availableSpace + delta >= 0 :
        "page " + pageId + " of bucket '" + componentName + "' is reported with " + availableSpace + " free bytes and a delta of "
            + delta;

    // #6396: what this write says the page's free tail is, kept on the page image itself so the commit can hold it
    // against the measurement it makes on the very same object. Deliberately NOT the entry in freeSpaceInPages: that
    // map is bucket-wide (a concurrent transaction's write to the same page would be compared against ours), it is
    // thresholded and evicted (most pages carry no entry at all), and it is also written from outside by
    // setPageStatistics and gatherPageStatistics, neither of which is a claim any writer made.
    if (CHECK_FREE_SPACE_CLAIMS)
      page.claimFreeSpace(availableSpace + delta);

    synchronized (freeSpaceInPages) {
      if (availableSpace + delta == 0 || page.readShort(PAGE_RECORD_COUNT_IN_PAGE_OFFSET) >= maxRecordsInPage)
        // no room left, or no free slot in the record table (#8660: the allocator would drop such an entry on first sight)
        freeSpaceInPages.remove(pageId, -1);
      else {
        // #5067: same usable-space base as gatherPageStatistics() (#4958): measure against the usable
        // content region (physical page size minus the page header), not the physical page size, which
        // overstated the space of every page and skewed the GATHER_STATS_MIN_SPACE_PERC threshold
        final int usableSpaceInPage = getPageSize() - BasePage.PAGE_HEADER_SIZE - contentHeaderSize;

        final boolean hasEntry = freeSpaceInPages.containsKey(pageId);
        final int newSpace = availableSpace + delta;

        if (hasEntry) {
          // #8660: a page under the threshold is one gatherPageStatistics() would not list, and keeping it until the map fills
          // up leaves the map full of pages that cannot take a record, which nothing then removes
          if (newSpace <= MINIMUM_SPACE_LEFT_IN_PAGE || newSpace * 100 / usableSpaceInPage <= GATHER_STATS_MIN_SPACE_PERC)
            freeSpaceInPages.remove(pageId, -1);
          else
            freeSpaceInPages.put(pageId, newSpace);
        } else if (newSpace * 100 / usableSpaceInPage > GATHER_STATS_MIN_SPACE_PERC) {
          if (freeSpaceInPages.size() >= MAX_PAGES_GATHER_STATS) {
            // REMOVE THE SMALLEST PAGE
            final int[] lowestPageId = { -1 };
            final int[] lowestPageSpace = { -1 };

            freeSpaceInPages.forEach((k, v) -> {
              if (lowestPageId[0] < 0 || v < lowestPageSpace[0]) {
                lowestPageId[0] = k;
                lowestPageSpace[0] = v;
              }
            });

            if (lowestPageId[0] > -1 && lowestPageSpace[0] < newSpace) {
              freeSpaceInPages.remove(lowestPageId[0], -1);
              freeSpaceInPages.put(pageId, newSpace);
              roomTurnedAway(lowestPageId[0]);
            } else
              roomTurnedAway(pageId);
            // Either the evicted page or this one has room the map no longer lists: only a scan finds it again, whatever the
            // write was. Cheap while the map stays full: a gather stops at the first page then, and the slices of the lap
            // only run once the map has room for what they find (#9575)
            changesFromLastStats.incrementAndGet();
          } else
            freeSpaceInPages.put(pageId, newSpace);
        }
      }
    }
  }

  /** Notes that the full free-space map could not list the room of {@code pageNumber} (#10709). Holds the map's monitor. */
  private void roomTurnedAway(final int pageNumber) {
    if (unlistedRoomFrom < 0 || pageNumber < unlistedRoomFrom)
      unlistedRoomFrom = pageNumber;
  }

  /**
   * The free-space HINT currently held for a page, or -1 when there is none: the value
   * {@link #findAvailableSpaceFromStatistics} screens candidate pages with. Package-private and read-only, it exists
   * so what the write paths feed into the statistics can be asserted for what it is (#6154) - the allocator re-reads
   * every candidate page before using it, so a test driven through the allocator alone would pass whether or not the
   * statistics were ever told.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  int getFreeSpaceHintForPage(final int pageId) {
    synchronized (freeSpaceInPages) {
      return freeSpaceInPages.get(pageId, -1);
    }
  }

  public void setPageStatistics(final JSONArray pages) {
    // the pages the map listed and the new list does not are known to nothing else: a gather has to find them (#9575)
    changesFromLastStats.incrementAndGet();
    synchronized (freeSpaceInPages) {
      freeSpaceInPages.clear();
      for (int i = 0; i < pages.length(); i++) {
        final JSONObject page = pages.getJSONObject(i);
        freeSpaceInPages.put(page.getInt("id"), page.getInt("free"));
      }
    }
  }

  /**
   * Insertion sort on two parallel arrays, ordering by ascending {@code pageIds[i]}. Bounded to
   * MAX_PAGES_GATHER_STATS (100) entries so insertion sort is the right choice (low constant,
   * great cache behavior, in-place).
   */
  private static void sortByPageIdAscending(final int[] pageIds, final int[] pageStats, final int n) {
    for (int i = 1; i < n; i++) {
      final int kPage = pageIds[i];
      final int kStats = pageStats[i];
      int j = i - 1;
      while (j >= 0 && pageIds[j] > kPage) {
        pageIds[j + 1] = pageIds[j];
        pageStats[j + 1] = pageStats[j];
        j--;
      }
      pageIds[j + 1] = kPage;
      pageStats[j + 1] = kStats;
    }
  }

  /**
   * Compares the counter {@code count(*)} answers from against the countable slots this pass actually walked, and
   * reports a disagreement (#8040).
   * <p>
   * The pass already reads every slot of the bucket, so the authoritative number is in hand and the comparison is
   * free. Nothing did it before, which is what let the #7126 double-fold hide: the counter is persisted in
   * {@code statistics.json} and restored on open, so a node whose counter drifted reported a perfectly clean
   * {@code CHECK DATABASE} while {@code count(*)} disagreed with a full scan - and, in a cluster, disagreed with
   * its replicas, which is indistinguishable from HA state divergence until somebody scans by hand. #8040 is that
   * diagnosis being made the hard way in production.
   * <p>
   * <b>What is compared.</b> {@code count()} counts three slot shapes - a record of its own, a placeholder POINTER
   * and a {@code FIRST_CHUNK} head - which are exactly the ACTIVE, PLACEHOLDER_POINTER and MULTI_PAGE categories of
   * the walk, so their sum is what {@code count()} would return on the bucket as this pass found it.
   * <p>
   * <b>When it stays silent.</b> With a counter that was never computed (-1 - there is nothing to be wrong), with a
   * bucket the caller's transaction has pending changes on (see {@link #check}), whenever
   * {@link CheckStats#recordCountComparable} says this run's own repairs or an unreadable page moved one side of the
   * comparison without the other, and - on a read-only run - when another transaction committed into this bucket
   * while the walk was running. A false "your counters are wrong" on a database being repaired, or on a live node
   * somebody is already diagnosing, would be worse than no report at all.
   * <p>
   * <b>The repair is the invalidation {@code check(fix=true)} already makes</b>: the next {@code count()} rescans and
   * republishes. A read-only run makes it too (issue #12347): the counter is a cache of this node alone, which no replication
   * carries and a restart reloads as it was, so on a replica of a cluster, where a FIX is forwarded to the leader, a counter
   * proven wrong had no repair at all. Dropping it changes no record, and a disagreement this method lets through costs at
   * worst one recount.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private void reconcileCachedRecordCount(final CheckStats totals, final Map<String, Object> stats,
                                          final long cachedRecordCountBefore, final boolean fix, final int verboseLevel) {
    stats.put("staleRecordCounters", 0L);
    stats.put("staleRecordCountersFixed", 0L);

    if (cachedRecordCountBefore < 0 || !totals.recordCountComparable)
      return;

    final long scanned = totals.totalActiveRecords + totals.totalPlaceholderRecords + totals.totalMultiPageRecords;

    if (cachedRecordCountBefore == scanned)
      return;

    if (!fix && cachedRecordCount.get() != cachedRecordCountBefore)
      // A commit landed on this bucket while the walk was running: its fold moved the counter, so the number read
      // at the top and the slots counted since describe different moments and the disagreement proves nothing. The
      // signal is a real one rather than a guess - a commit that publishes records into this bucket ALWAYS folds
      // its delta into the counter (TransactionContext.commit2ndPhase, skipped only at -1, which this method
      // already declines to compare) - so a counter that moved says the walk was not looking at one point in time.
      // It matters because a read-only CHECK DATABASE is the one form an operator runs on a live node, which is
      // exactly how #8040 was diagnosed, and a false "your counters are wrong" there would send them looking for
      // the defect this exists to report.
      //
      // Not exact in the other direction, and deliberately so: several commits whose deltas happen to cancel leave
      // the counter reading what it read before, so a walk torn by those is still compared. Closing that would mean
      // holding the bucket against writers for the length of a full scan, which is a cost every CHECK DATABASE on
      // every healthy bucket would pay for a window this narrow; a spurious warning there costs one recount and
      // says exactly which bucket to look at.
      //
      // Under FIX the signal is unavailable - check() sets the counter to -1 before the first repair (#6320), so
      // nothing folds into it for this to observe - and it is not needed: a repair pass already assumes no
      // concurrent writers, which is what its own #5149 invalidation comment and the CHECK DATABASE documentation
      // both say.
      return;

    ++totals.totalErrors;
    stats.put("staleRecordCounters", 1L);
    // Under FIX check() dropped it already. A read-only run drops it here, only if nothing folded into it since it was read: a
    // counter that moved is the commit the guard above refuses to judge
    final boolean recomputed = fix || cachedRecordCount.compareAndSet(cachedRecordCountBefore, -1);
    if (recomputed)
      stats.put("staleRecordCountersFixed", 1L);

    final String warning = ("cached record count of bucket '%s' is %d but the bucket holds %d records: count(*) on this"
            + " bucket %s by %d%s").formatted(componentName, cachedRecordCountBefore, scanned,
            cachedRecordCountBefore > scanned ? "over-reports" : "under-reports", Math.abs(cachedRecordCountBefore - scanned),
            recomputed ? " - the counter is recomputed" : "; run CHECK DATABASE again to recompute the counter");

    totals.warnings.add(warning);
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.SEVERE, "- " + warning);
  }

  public JSONObject getStatistics() {
    final JSONObject json = new JSONObject();

    final long cachedCount = getCachedRecordCount();
    if (cachedCount > -1)
      json.put("count", cachedCount);

    final JSONArray pages = new JSONArray();
    synchronized (freeSpaceInPages) {
      freeSpaceInPages.forEach((k, v) -> pages.put(new JSONObject().put("id", k).put("free", v)));
    }
    json.put("pages", pages);

    return json;
  }
}
