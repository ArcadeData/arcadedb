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
package com.arcadedb.database;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.ImmutablePage;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MergedEdgeRegistry;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PageVersionReservations;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.TransactionManager.VertexChange;
import com.arcadedb.engine.WALFile;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ExplicitLockViolationException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeEntryLocator;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.MutableEdgeSegment;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripeDirectory;
import com.arcadedb.graph.UnidirectionalEdgeChanges;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IndexReplayConclusion;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarIndexManager;
import com.arcadedb.index.fulltext.FullTextCorpusDeltas;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.schema.CreatorScope;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.IntIntHashMap;
import com.arcadedb.utility.LockManager;
import com.arcadedb.utility.LongHashSet;
import com.arcadedb.utility.LongLongHashMap;
import com.arcadedb.utility.RidHashSet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.stream.Collectors;

/**
 * Manage the transaction context. When the transaction begins, the modifiedPages map is initialized. This allows to always delegate
 * to the transaction context, even if there is no active transaction by ignoring tx data.
 * <br>
 * At commit time, the files are locked in order (to avoid deadlocks) and to allow parallel commit on different files.
 * <br>
 * Format of WAL:
 * <br>
 * txId:long|pages:int|&lt;segmentSize:int|fileId:int|pageNumber:long|pageModifiedFrom:int|pageModifiedTo:int|&lt;prevContent&gt;&lt;newContent&gt;segmentSize:int&gt;MagicNumber:long
 */
public class TransactionContext implements Transaction {
  // Bounded internal retry budget for the snapshot-vs-lock race against compaction-induced file migration during
  // commit lock acquisition (see lockFilesInOrder). Each retry only re-resolves file ids and re-acquires locks (no
  // rollback, no page reload), so it converges in microseconds. Sized for the worst legitimate case of concurrent
  // compactions across all indexes of a multi-indexed type; exhausting it signals a real concurrency problem.
  private static final int                           MAX_LOCK_MIGRATION_RETRIES = 10;

  // #11526: how long a commit waits for a file it acquires on top of the locks it holds, out of the lock order (see
  // lockLateJoiningFilesInPlace, and tryExtendExplicitLock for #15542). The lock manager has no acquisition without a wait (a
  // timeout of 0 waits forever), so this is the shortest one: it bounds the deadlock two such acquisitions could otherwise form.
  private static final long                          LATE_JOINER_IN_PLACE_LOCK_TIMEOUT_MS = 1L;

  /** A load on one thread ends its batch when the transaction holds one part in this many of the heap budget: {@link #isBatchLarge}. */
  public static final  int                           LOAD_BUDGET_PARTS          = 8;

  // The SHAPE a slot tracked by the disjoint-slot merge has (#6129), kept per slot in SlotRebaseBuffer: the replay
  // checks the marker on the committed page against it, because the very same bytes mean a different record depending
  // on the marker that precedes them.
  /** A plain in-place record: {@code [varint size][content]}. The only shape the merge knew before #6129. */
  public static final byte SLOT_KIND_RECORD                  = 0;
  /**
   * The CONTENT record a placeholder pointer points at, on its own page: {@code [varint -size][content]}. It is a
   * single-slot write exactly like a plain record - the pointer on the owner page is not touched by an update that
   * stays on this page - it just carries a negative size marker (#6129).
   */
  public static final byte SLOT_KIND_PLACEHOLDER_CONTENT     = 1;
  /**
   * The head chunk of a multi-page record: {@code [varint FIRST_CHUNK][int chunkSize][long nextChunk][chunkSize
   * bytes]}. Its footprint on the page was fixed when the record spilled and never grows again, so an update rewrites
   * only the bytes of its own slot; the tracked images are the chunk header plus its content, from the size field on
   * (the marker itself never changes). Every other page of the chain is poisoned by its writer (#6129).
   */
  public static final byte SLOT_KIND_FIRST_CHUNK             = 2;
  /**
   * The one shape whose two images differ: the SPILL of a plain record that no longer fits its page into the head of
   * a chunk chain. The pre-image is the plain record's content, the final image is the chunk header + content, and
   * the replay checks that the committed slot still holds the plain record AND that the room the spill used (the
   * record's own footprint, plus the free tail of the page when it is the last record) is still there (#6129).
   */
  public static final byte SLOT_KIND_RECORD_SPILLED_TO_CHUNK = 3;
  /**
   * The mirror of the shape above, and the other one whose two images differ: the COLLAPSE of a chunk chain back into
   * a plain record, when the record shrank inside the region its own slot owns (#6178). The pre-image is the head
   * chunk (header + content, as {@code SLOT_KIND_FIRST_CHUNK} keeps it), the final image is the plain record's
   * content, and the replay checks that the committed slot still holds that very head chunk AND that the region it
   * re-derives from the committed page can still host the plain record. The chain behind it is freed on other pages,
   * which its writer poisons.
   */
  public static final byte SLOT_KIND_CHUNK_COLLAPSED_TO_RECORD = 4;
  /**
   * {@code SLOT_KIND_FIRST_CHUNK} for the CONTENT record of a placeholder that no page could host whole, whose head
   * chunk carries {@code LocalBucket.FIRST_CHUNK_PLACEHOLDER_CONTENT} rather than {@code FIRST_CHUNK} (#6196).
   * Everything the replay does is the same - the images are the chunk header plus its content, the footprint is fixed
   * for the life of the record, the rest of the chain is poisoned by its writer - and only the marker it expects to
   * still find on the committed page differs. That is exactly what a kind of its own is for: the same bytes behind a
   * different marker are a different record, and a slot that changed from one to the other under us is a conflict.
   */
  public static final byte SLOT_KIND_FIRST_CHUNK_PLACEHOLDER_CONTENT = 5;
  /**
   * {@code SLOT_KIND_CHUNK_COLLAPSED_TO_RECORD} for a placeholder's CONTENT record: the chain shrank back inside the
   * region its own slot owns and became the plain NEGATED-size shape a content record small enough for its page has
   * always had (#6286). The pre-image is the head chunk carrying
   * {@code LocalBucket.FIRST_CHUNK_PLACEHOLDER_CONTENT}, the final image is the content, and the only difference from
   * the collapse of a record of its own is the marker the replay expects on the committed page and the SIGN of the
   * one it writes - which is the whole point of the two being different kinds: the same bytes behind the other marker
   * are a different record, handed out by a scan as a document rather than skipped as somebody's content.
   */
  public static final byte SLOT_KIND_CHUNK_COLLAPSED_TO_PLACEHOLDER_CONTENT = 6;

  private final DatabaseInternal                     database;
  private final Map<Integer, Integer>                newPageCounters       = new ConcurrentHashMap<>();
  // Per-tx record-count delta per bucket. Single-threaded (HashMap was used, not ConcurrentHashMap),
  // so AtomicInteger was only a mutable-cell trick. IntIntHashMap.add(key, delta) covers it directly.
  private final IntIntHashMap                        bucketRecordDelta     = new IntIntHashMap();
  // #8492: the record caches, the page cache and the deleted-record set below are reused by every transaction of this
  // context, and clearing or iterating a hash table costs in proportion to its capacity, not to its size - which never
  // shrinks. Past these sizes a transaction has grown them, and reset() replaces them rather than clearing them, so a
  // single large transaction does not tax every small one that follows it.
  private static final int                           RECORDS_CACHE_CAPACITY = 1024;
  private static final int                           PAGES_CACHE_CAPACITY   = 64;
  private static final int                           DELETED_SET_CAPACITY   = 256;
  // #13005: initial capacity of the per-file maps (fileStamps, bucketFirstWriteSequences, snapshotBucketCounts). They hold one
  // entry per bucket or index file a transaction touched, a handful for almost every one, and grow on demand. The LongLongHashMap
  // default (1024 slots, sized for its aggregation use) is two 8 KB arrays per map, allocated and filled by every writing
  // transaction: 32 KB per autocommit write, more than the write itself.
  private static final int                           SMALL_PER_FILE_MAP     = 16;
  // #14558: what beginPinRecording() answers for a transaction that pins nothing
  public static final int                            NOT_RECORDING          = -1;
  // #10315: the two counters of a lightweight edge entry in lightEdgeEntryChanges
  private static final int                           REMOVED                = 0;
  private static final int                           APPENDED               = 1;
  // a record position must fit the 40 low bits of a packed (bucket id, position) target
  private static final int                           UNIDIRECTIONAL_TARGET_BUCKET_SHIFT = 40;
  private       Map<RID, Record>                     immutableRecordsCache = new HashMap<>(RECORDS_CACHE_CAPACITY);
  private       Map<RID, Record>                     modifiedRecordsCache  = new HashMap<>(RECORDS_CACHE_CAPACITY);
  // Records created in this transaction (they got an optimistically-assigned RID at creation time). On rollback that
  // RID no longer exists, so the identity is reset to provisional (null) letting the same in-memory object be cleanly
  // re-inserted in a later transaction instead of being treated as an update of a missing record (issue #4562). Held weakly
  // when read-your-writes is off, so a record the caller dropped does not survive until the commit (issue #10813).
  private final TransactionNewRecords                newRecords            = new TransactionNewRecords();
  private final TransactionIndexContext              indexChanges;
  // #7931/#7933: what an index hands over so this transaction's CONCLUSION can be applied to the non-transactional
  // state its replay touched. The replay runs inside commit1stPhase BEFORE the page versions are validated, so a
  // transaction that then loses the MVCC check has already carried out every one of its index operations -
  // harmless for an index whose replay only writes transaction-local pages, not harmless for one that also mutates
  // process-wide in-memory state. Lazily allocated: only the two vector index families register anything here, so
  // an ordinary transaction never pays for it. Keyed by index so each one keeps a single journal for the whole
  // replay rather than one per operation, and insertion-ordered so a failure logged while concluding names them in
  // a stable order. See IndexReplayConclusion.
  private       Map<IndexInternal, IndexReplayConclusion> indexReplayConclusion = null;
  private       Map<PageId, ImmutablePage>           immutablePages        = new HashMap<>(PAGES_CACHE_CAPACITY);
  // #14558: the pages this REPEATABLE_READ transaction pinned, in order, since the oldest lookup that is recording began, so that
  // lookup can release the pages IT pinned and none that an earlier statement did. Null while no lookup records, which is almost
  // always: a lookup records only for the length of one attempt, see beginPinRecording()
  private       List<PageId>                         pinJournal;
  private       int                                  pinRecorders;
  // #9070: per multi-page record this REPEATABLE_READ transaction assembled and validated, the (page, version) pairs of the
  // images it was assembled from. Pinned pages are taken one at a time, by different reads, so a chain whose pages happen
  // to all be pinned can still pair a head of one commit with tails of another: only a chain validated on exactly these
  // images is the transaction's snapshot of the record. Lazily allocated, so a READ_COMMITTED transaction never pays.
  private       Map<RID, long[]>                     snapshotChunkChains;
  // #9620: per multi-page record this REPEATABLE_READ transaction first read when no image of its chain could be assembled
  // from the pages the transaction holds (a neighbour's read pinned one of them before a concurrent rewrite), the content
  // it was served from the newest committed images. Every later read of the record in the transaction answers it. Lazily
  // allocated: only that corner ever fills it.
  private       Map<RID, byte[]>                     snapshotRecordContents;
  // #10712: per bucket, the committed record counter as this REPEATABLE_READ transaction first read it, so count(*) and
  // countType() repeat like a pinned page instead of following every later commit. Lazily allocated: a READ_COMMITTED
  // transaction, or one that never counts, never pays.
  private       LongLongHashMap                      snapshotBucketCounts;
  private       RidHashSet                            deletedRecordsInTx    = new RidHashSet(DELETED_SET_CAPACITY);
  // #10302: per (vertex, direction, edge type bucket, neighbour), how many lightweight edge entries this transaction removed
  // from that vertex's list ([REMOVED]) and appended to it ([APPENDED], #10315). A lightweight edge has no RID and its twins
  // are indistinguishable, so a removal that finds nothing is told from a stale list by counting. Lazily allocated: only a
  // lightweight edge delete, or the append of one between two vertices that both predate the transaction, fills it.
  private       Map<LightEdgeEntry, int[]>            lightEdgeEntryChanges;
  // #10315: the RIDs of newRecords, hashed the first time a lightweight edge append asks, then kept up to date by
  // registerNewRecord(). Never shrinks: a record unregistered keeps reading as created here, which only skips counting.
  private       RidHashSet                            newRecordRIDs;
  // #11498: the vertices queued for an edge-list write whose read image no longer matched the slot pinned for them. The
  // check addUpdatedRecord would have refused them with is made by the commit instead, under the lock, against the newest
  // committed image: the write is merged onto it when it changed only edge-list heads, refused otherwise.
  private       RidHashSet                            staleEdgeListWrites;
  // #12472: records written to their page at once (the asynchronous executor) rather than deferred to the commit
  private       RidHashSet                            immediateWrites;
  // #12320: the vertices whose outgoing / incoming edge-list head a traversal read off a vertex loaded from this transaction's
  // own image of its page, see trackEdgeListHeadReadFromOwnImage()
  private       RidHashSet                            outHeadsReadFromOwnImage;
  private       RidHashSet                            inHeadsReadFromOwnImage;
  // #12320: how many reads were served from this transaction's own image of a page, so a reader can tell whether its read was one
  private       long                                  ownImageReads;
  // #11498: per vertex RID, the committed image the commit merged the transaction's edge-list heads onto. It is the
  // pre-image the slot merge checks that vertex's slot against, instead of the older one the transaction pinned.
  private       Map<RID, byte[]>                     mergedEdgeListBases;
  // #11498: a statement taken back may have created segments that no longer exist, and their RIDs can be handed out again:
  // the commit then merges no edge-list head rather than reason about which chunks are still the transaction's own
  private       boolean                              edgeListHeadMergeRefused;
  private       Map<PageId, MutablePage>             modifiedPages;
  private       Map<PageId, MutablePage>             newPages;
  // GRAPH_EDGE_APPEND_MERGE (super-node write contention): appends to an edge-list chunk commute, so a
  // commit-time page-version conflict whose ONLY cause is concurrent in-chunk edge appends can be resolved by
  // re-applying THIS transaction's appends on top of the newer committed page, instead of failing the whole
  // transaction with a ConcurrentModificationException and retrying. Tracked per SEGMENT rid with the appended
  // pairs packed into primitive arrays (see EdgeAppendBuffer) so the append hot path allocates nothing per
  // edge; segment page ids are resolved lazily only on the rare commit conflict. A page stays eligible only
  // while EVERY modification this transaction made to it is a tracked append; the first non-append write to it
  // (edge removal, new-chunk allocation, bulk addAll) poisons its page so it can never be rebased.
  private       Map<RID, EdgeAppendBuffer>           edgeAppendsBySegment;
  // #11590: the reads an edge append makes for itself (the vertex's head pointer, the chunk it appends to) while it runs, see
  // beginEdgeAppend. They are recorded on their page when the outermost append ends, except a read of a chunk the append then
  // wrote in place: that one is the append's own, and the edge-append merge replays it onto whatever the chunk holds at commit.
  private       int                                  edgeAppendDepth;
  private       MutablePage[]                        deferredReadPages;
  private       int[]                                deferredReadSlots;
  private       int                                  deferredReads;
  // reads of chunks served from the objects this transaction queued for them
  private       RID[]                                deferredChunkReadRIDs;
  private       int                                  deferredChunkReads;
  // #11590: the chunks the window's appends wrote in place, a set by identity (a chunk is a record): a batch (addAll) that writes
  // thousands of chunks of one list looks each one up in constant time. Kept empty across windows so one append allocates nothing,
  // dropped instead when a batch grew it past CHUNKS_APPENDED_IN_WINDOW_KEPT, as wiping its table would cost every later window
  private       RidHashSet                           chunksAppendedInWindow;
  private static final int                           CHUNKS_APPENDED_IN_WINDOW_KEPT = 8;
  // #11590: whether the reads recorded on the pages of the appended chunks were folded into their EdgeAppendBuffer (once per commit)
  private       boolean                              appendedChunkReadsFolded;
  // Poisoned edge-list pages, keyed by a packed (fileId, pageNumber) long so poisoning and the hot-path skip
  // check allocate nothing (no PageId objects).
  private       LongHashSet                          edgeAppendPoisonedPages;
  private       boolean                              edgeAppendMerge;
  // #11234: the edge-list segments this transaction deleted, each with the segment the chain was relinked to around it (null
  // when the whole list went), see edgeSegmentDeleted()
  private       Map<RID, RID>                        deletedEdgeSegments;
  // #13490: where the removal walks of long edge lists found the entries, so the next removal from the same list does not walk it
  // again, see EdgeEntryLocator
  private       EdgeEntryLocator                     edgeEntryLocator;
  // TX_PAGE_SLOT_MERGE (#5381): the general form of the edge-append merge. Two transactions writing DIFFERENT record
  // slots on the same bucket page (logically-unrelated records that merely share a page) conflict at page
  // granularity even though their changes commute. On such a commit-time conflict we re-apply THIS transaction's
  // slot writes on top of the newer committed page instead of failing the whole transaction. Tracked per page
  // (packed fileId+pageNumber key): for each written slot we keep the final serialized body, plus - for an
  // UPDATE - the pre-image, so the rebase can tell a false page conflict (a concurrent write to another
  // slot) from a true one (a concurrent write to the SAME record). A page stays eligible only while every change
  // this transaction made to it is a tracked disjoint-slot insert or an update that stayed INSIDE the page (an
  // overwrite, or a growth the page could host by shifting the records that follow - #5279); the first
  // non-rebasable write to it (delete, multi-page/placeholder record, a record spilled out of the page) poisons it.
  private       Map<Long, SlotRebaseBuffer>          slotRebaseByPage;
  private       LongHashSet                          slotRebasePoisonedPages;
  // #6129, #6141: per updated record that keeps content OUTSIDE its own slot, the fingerprint of that content taken
  // when the record was taken for update - the chunk chain past the head chunk of a multi-page record, the content
  // record behind a placeholder pointer. Those pages are loaded fresh under the commit lock and can never fail a
  // version check, so this is the only thing that tells the commit the rest of the record is still the one it read.
  // Only records that really have such a part get an entry, so an ordinary update costs nothing but the marker read.
  private       Map<RID, Long>                       offPageFingerprints;
  private       boolean                              slotMerge;
  // #5279: the insert slots this transaction claimed on EXISTING bucket pages, so concurrent inserts into the same
  // page get different slots (hence different RIDs) and commute instead of conflicting. Held in parallel primitive
  // arrays - grown by doubling and reused across transactions - so inserting N records allocates nothing per record,
  // and released as a block when the transaction ends (see releaseInsertSlotReservations).
  // #9694: the slot recorded for a page this transaction CREATED, which the bucket keeps off-limits to the others.
  private static final int                           NEW_PAGE_RESERVATION = -1;
  private       LocalBucket[]                        insertReservationBuckets;
  private       int[]                                insertReservationPages;
  private       int[]                                insertReservationSlots;
  private       int                                  insertReservationCount;
  // #15287: the free tail the commit measured on each bucket page it packed, stated in the bucket's free-space statistics only
  // once the page is published (see deferFreeSpaceAccounting). Parallel arrays reused across transactions, like the reservations.
  private       LocalBucket[]                        measuredPageBuckets;
  private       MutablePage[]                        measuredPages;
  private       int[]                                measuredPageFreeSpace;
  private       int                                  measuredPageCount;
  // Per-transaction soft cap on the bytes retained for the slot merge and the running total: once exceeded the
  // merge is disabled for the rest of the transaction so heap stays bounded on a very large transaction.
  private       long                                 slotMergeMaxBytes;
  private       long                                 slotRebaseTrackedBytes;
  // What the transaction holds in heap until it ends, reserved from arcadedb.queryMaxHeapRAM. Charged by the writes made while the
  // transaction is open: never by a replicated apply or the recovery, which do not come through them, nor by what the commit replays
  private final TransactionHeap                      heap                  = new TransactionHeap();
  // Set while the commit completes what it is about to write, still BEGUN: it is in proportion to what was charged, and not refused
  private       boolean                              completingWrites;
  // The durability settings of the THREAD this context belongs to, set through the Transaction API: null follows the
  // database's own setting (Database.setUseWAL()/setWALFlush()/setAsyncFlush()), which in turn falls back to the
  // database's configuration (issue #8352), as it is NOW: see refreshConfiguredDurability() (issue #15265)
  private       Boolean                              useWAL;
  private       boolean                              configuredUseWAL;
  /**
   * Overrides {@link #useWAL} for THIS transaction only when set; {@code null} to follow the session's setting.
   * <p>
   * {@link #setUseWAL(boolean)} is the session's durability choice and deliberately outlives the transaction it was
   * made in - a caller that switches the WAL off for a bulk load expects every transaction of that load to run
   * without it. Engine-internal bulk work (a vector index build, a graph persist) wants the opposite: no WAL for the
   * pages IT writes, and the session left exactly as it was found. Setting the session flag for that leaked into every
   * later transaction on the thread, because this context is reused across begin()/commit() cycles (issue #8129: after
   * an {@code LSM_VECTOR} build, commits on that thread were no longer written to the WAL at all).
   * <p>
   * Cleared by {@link #reset()} with the rest of the per-transaction state, so it cannot outlive its transaction.
   */
  private       Boolean                              useWALOverride;
  /**
   * When true, the space this transaction allocates in a bucket (a new record, or the chunk a growing record spills) is
   * taken from the last page of the bucket or a new page, as {@code arcadedb.bucketReuseSpaceMode=low} does, instead of
   * from the free-space search, for THIS transaction only (issue #10547). That search runs under a bucket-wide monitor
   * and probes the pages its statistics list, which costs little to one writer and serializes several concurrent
   * writers of the same bucket: a {@code GraphBatch} that connected one bucket's edges on 8 async threads ran no faster
   * than on one. The pages such a transaction writes still update the statistics, so the room it leaves can be
   * reused by a later transaction that searches. Cleared by {@link #reset()}, so it cannot outlive its transaction.
   */
  private       boolean                              appendOnlyInserts;
  /**
   * With {@link #appendOnlyInserts}: the last page added by the transactions that share this array, as {file id, page number}, so
   * that each one fills the page the one before it left. Null when the transaction shares it with none.
   */
  private       int[]                                lastAppendedPage;
  /**
   * Milliseconds this transaction's commit waits for its file locks, overriding
   * {@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT} when set; {@code null} to use the configured value.
   * <p>
   * Exists for work whose cost profile makes the interactive default the wrong answer (issue #7361): a bulk index
   * or vector-graph persist follows a build that can cost tens of minutes and commits in chunks, so one chunk that
   * gives up after the interactive 5s throws that whole build away, while the ordinary commit it queued behind
   * would have released the file in milliseconds. It bounds only the WAIT, never how long the locks are HELD, so
   * a longer budget here cannot make any other transaction slower.
   * <p>
   * Cleared by {@link #reset()} along with the rest of the per-transaction state, so a
   * {@code TransactionContext} reused across begin()/commit() cycles does not carry one caller's budget into the
   * next caller's commit.
   */
  private       Long                                 commitLockTimeout;
  // #5064: set by the HA layer AFTER the replication quorum durably committed this transaction and BEFORE
  // the local phase-2 apply. Shifts the durability boundary for the failure regimes in commit2ndPhase's
  // finally: a local failure past this point must never roll back user-held record identities (the cluster
  // committed them - a retry would duplicate) nor fence the database (no orphaned local WAL record exists;
  // the Raft layer reconciles pages from the replicated payload).
  private       boolean                              remotelyCommitted;
  // Set by publishCommittedPages once the WAL append crossed the point of no return; drives the failure regime of
  // the 2nd phase whichever thread concludes it.
  private       boolean                              phase2WalAppended;
  // Set by publishCommittedPages right before the first page is handed to the page manager (#10768): from there a failure can
  // leave part of the transaction visible, and on disk with a synchronous flush, so the transaction must not be rolled back even
  // when no WAL record exists (txWAL=false) - see concludePhase2Internal
  private       boolean                              phase2PublicationStarted;
  // Handed to PageManager.publishPages, which runs it once its waits are over: one instance per context, not one per commit
  private final Runnable                             markPublicationStarted = () -> phase2PublicationStarted = true;
  // Group commit (arcadedb.txWalGroupCommit): raised by commit() around its 2nd phase, the only path that waits for the
  // deferred flush. The ticket is what that flush owes this transaction, 0 when nothing is owed
  private       boolean                              deferWALSync;
  // Set by publishReplicatedCommittedPages for the length of the publication: the replication log is what makes the commit
  // durable, so its WAL record is written without a flush (issue #11746)
  private       boolean                              replicatedPublication;
  private       long                                 deferredWALSyncTicket;
  private       boolean                              configuredGroupCommit;
  private       Boolean                              asyncFlush;
  private       WALFile.FlushType                    walFlush;
  private       WALFile.FlushType                    configuredWALFlush;
  // The modification count of the database's configuration the three configured* fields above were read at (issue #15265)
  private       long                                 configuredAtModification;
  // The embedded database, whose setters hold the database-wide durability settings; null only for a context not
  // backed by one
  private final LocalDatabase                        embedded;
  /**
   * Test seam: runs on the committing thread after the pages are published and before the second columnar mark, on a database
   * with a columnar mark target only, so a test can stop or crash a commit whose pages are visible but not marked again. Null
   * outside tests.
   */
  public static volatile Runnable                    afterPublishBeforeSecondMarkForTesting;
  /**
   * Test seam (final review A-C1): runs on the committing thread after the first columnar mark and before the pages are published, on
   * a database with a columnar mark target only. Null outside tests.
   */
  public static volatile Runnable                    afterFirstColumnarMarkForTesting;
  /**
   * Test seam (#11592): runs on the committing thread in phase 1, after the edge-list heads are merged and before the deferred writes
   * and the page-version checks, so a test can apply a replicated entry in between. Null outside tests.
   */
  public static volatile Runnable                    afterEdgeListHeadMergeForTesting;
  // The pages of the commit as ColumnarIndexManager.packPage keys, sorted, and the page numbers of one file at a time: reused
  // across the commits of this context, grown when a commit has more pages than any before
  private       long[]                               columnarMarkKeys      = new long[0];
  private       int[]                                columnarMarkPages     = new int[0];
  private       int                                  columnarMarkCount;
  // Task 15 of #10662: the records the commit wrote on the pages it marks by record instead of whole, as
  // ColumnarIndexManager.packRecord keys, sorted, and the positions of one file at a time; reused like the arrays above
  private       long[]                               columnarRecordKeys    = new long[0];
  private       long[]                               columnarRecordBuffer  = new long[0];
  private       int                                  columnarRecordCount;
  private       List<Integer>                        lockedFiles;
  // A MUTABLE list (lockFilesInOrder hands over the ArrayList tryLockFiles builds): tryExtendExplicitLock appends to it, and
  // takes back what it appended, in place (#15542)
  private       List<Integer>                        explicitLockedFiles   = null;
  private       long                                 txId                  = -1;
  /**
   * #7667: bumped once per SUCCESSFUL commit of THIS context object. A {@code TransactionContext} is reused across
   * begin/commit cycles ({@code LocalDatabase.begin()} only pushes a new one for a NESTED transaction), and
   * {@code txId} is -1 outside the WAL window, so neither object identity nor {@code txId} can answer "has the
   * transaction I am holding been committed out from under me". This can: a caller snapshots it, runs arbitrary
   * code, and a changed value means that code published this transaction - which is exactly what a statement that
   * commits mid-execution ({@code BatchStep}'s {@code BATCH n}, {@code TRUNCATE TYPE}, {@code REBUILD INDEX}) does.
   * <p>
   * Counts COMMITS, deliberately not begins (code review on PR #7850). A begin counter would also move for a
   * rollback followed by a fresh begin inside one statement, and the two mean opposite things to the async batch:
   * after a commit the buffered writes are durable and must be dropped silently, after a rollback they are gone and
   * their submitters must be told. Keyed on the commit, the rollback case simply does not match and keeps the
   * pre-existing reporting path - so the fix does not rest on the invariant that no statement rolls the top-level
   * transaction back and re-begins it.
   */
  private       long                                 commitCount           = 0;
  // Writes of this context's blocks that another node committed: statements a replica forwarded to the leader (issue #12635). Kept
  // apart from commitCount because the two answer different questions: both make a block unsafe to replay, but only a local commit
  // publishes the writes buffered HERE, which the async worker's shared batch must otherwise keep tracking (see getLocalCommitCount)
  private       long                                 writesCommittedByAnotherNode = 0;
  // Blocks of a SQL script nested above this context that committed writes (issue #14780). Apart from commitCount for the same
  // reason as writesCommittedByAnotherNode: the commit published the nested block's writes, not the ones buffered here
  private       long                                 nestedBlockCommits           = 0;
  // Schema changes of this context's blocks (issue #14550): a schema statement is not part of the transaction, so no rollback takes it
  // back and a block that made one is unsafe to replay. Kept apart from commitCount for the reason above: no buffered write was published
  private       long                                 schemaChanges                = 0;
  // The edges of unidirectional types this context's transactions created or deleted, for the queries that read their
  // incoming side (issue #8625). Created on the first such change; outlives the transaction, like the context.
  private       UnidirectionalEdgeChanges            unidirectionalEdgeChanges;
  // #8986: the targets of the unidirectional edges this transaction created, as (bucket id, position), checked at commit
  private       LongHashSet                          unidirectionalEdgeTargets;
  // #8986: TransactionManager.getUnidirectionalEdgeSequence() when this transaction first scanned for the edges ending in
  // a vertex it deletes, or -1 when it did not
  private       long                                 unidirectionalScanEpoch = -1L;
  // #8986: the buckets of the vertices whose incoming unidirectional edges were scanned for, to ask which of them received some since
  private       IntHashSet                           scannedBuckets;
  // #11482: MergedEdgeRegistry.getSequence() when this transaction began, and the keys of the relationships it created by a
  // match-or-create: the ones its commit checks, and the ones it marks. Primitive arrays grown on demand, null until the first
  private       long                                 mergedEdgeEpoch;
  private       long[]                               mergedEdgeChecked;
  private       int                                  mergedEdgeCheckedCount;
  private       long[]                               mergedEdgeMarked;
  private       int                                  mergedEdgeMarkedCount;
  // #11482: the keys are reserved in the registry, so they have to be marked committed or released when the transaction ends
  private       boolean                              mergedEdgesReserved;
  // #11482: nothing can refuse the commit any more, so a transaction ending without its bump publishes it all the same
  private       boolean                              mergedEdgesPastCommitPoint;
  // #12483: whether this transaction created a relationship of a type with an exact-key index, whose keys its commit marks
  // (markRelationshipsOfIndexedTypes), and the last type registerNewRecord asked about, so a load of one type asks once
  private       boolean                              createdEdgeOfIndexedType;
  private       DocumentType                         lastNewEdgeType;
  // #12483: whether this transaction created any relationship, for an index registered on its type after the begin
  private       boolean                              createdEdge;
  // #11592: TransactionManager.getVertexDeleteSequence() when this transaction began. A vertex deleted by a commit after it may be
  // one this transaction read alive, and its RID may hold a vertex created since
  private       long                                 vertexDeleteEpoch;
  // #11592: TransactionManager.getVertexPageAppliesStarted() before a leader commit's first deleted-vertex check, and whether one
  // of them passed. An apply takes no commit lock: one that starts after a check can still publish the page the commit then merges
  // or rebases onto, so a commit that a vertex-page apply overlapped is refused once phase 1 read every page it builds on
  private       long                                 vertexPageAppliesAtChecks;
  private       boolean                              vertexDeleteChecked;
  // #15007: vertices this transaction named by a RID it read and wrote a relationship to, which must still be the vertex it read at the
  // commit: a vertex deleted since the transaction began can have left its RID to another one, and the relationship would join that
  private       RidHashSet                           verticesReadByRid;
  // #15840: the vertices whose edge lists this transaction appended to, whichever way the append is committed: each must still be
  // the vertex it read. Not in the lock set of the commit, see refuseAppendsToVerticesDeletedSinceBegin
  private       RidHashSet                           edgeListOwners;
  // #10588: TransactionManager.getIndexRegistrationSequenceAtBegin() when this transaction began. An index bound to a type after it owes
  // this transaction's writes to the buckets it covers an entry each, made up at the commit
  private       long                                 indexRegistrationSequenceAtBegin;
  // #10588: the indexes an index build already queued this transaction's writes for, which the commit must not queue again
  private       Set<Long>                            indexesReconciled;
  // #10588: for each bucket this transaction has written to, the index registration sequence when it first wrote there. An index
  // bound after that write owes the write an entry; one bound before it does not. lastNotedBucket spares the lookup for a run of
  // writes into one bucket, the common case; it is reset wherever the map is (begin() and reset(), which a rollback reaches)
  private       LongLongHashMap                      bucketFirstWriteSequences;
  private       int                                  lastNotedBucket = -1;
  // #14770: whether records were validated without the lock that excludes a schema change, see validatesOutsideTheLock()
  private       boolean                              validatesOutsideTheLock;
  // #16118: the types this commit was let through for with a record its partition key does not map to, to tell them when it ends
  private       List<LocalDocumentType>              misplacedIn;
  // #8610: identifies the transaction a vertex was read in. Drawn from one JVM-wide sequence, not counted per context,
  // so that a nested transaction (a context of its own) can never share a value with the one it is nested in.
  private static final AtomicLong                    BEGIN_SEQUENCE        = new AtomicLong();
  private       long                                 beginSequence         = -1;
  // #15389: the wall-clock instant this transaction began at, the transaction clock of openCypher (datetime.transaction()): every
  // wall-clock reading of the transaction, whatever its language or function, is at or after it, as in Neo4j
  private       Instant                              beginInstant;
  // #15389: the statements begun in this transaction (beginStatement() outside another statement), so the first one can be told apart:
  // in Neo4j its statement clock is the transaction clock. Counted by nesting depth, not by savepoint: a statement run by another one
  // is not one more, whether or not savepoints are enabled
  private       int                                  statementsBegun;
  private       int                                  statementDepth;
  // ISSUE #11713: THE COMMITS PUBLISHED WHEN THIS TRANSACTION BEGAN, SEE getPublishedCommitsAtBegin(), AND HOW MANY OF THE ONES
  // PUBLISHED SINCE WERE TRANSACTIONS NESTED IN IT, SEE getNestedPublications()
  private       long                                 publishedCommitsAtBegin = -1;
  private       long                                 nestedPublications;
  /**
   * The position of the replication log the node had applied when this transaction began, or {@code -1} when none was
   * recorded (issue #8686). Stamped by the replicated database AFTER {@link #begin}, which clears it, so a transaction
   * begun by any other route reads as "unknown" and is never held to a schema it was not prepared under.
   */
  private       long                                 replicationBasePosition = -1L;
  private       boolean                              staleReadCheck;
  private       STATUS                               status                = STATUS.INACTIVE;
  // Whether the 1st phase in progress ends by replaying the queued index operations - always true for an
  // originating commit. See isIndexChangesReplayed().
  private       boolean                              indexChangesReplayed  = true;
  /**
   * Why this transaction can no longer be published, or {@code null} while it still can. Written by
   * {@link #setRollbackOnly} and read by {@link #commit1stPhase(boolean)} - the one method every commit path
   * goes through (issue #8053).
   */
  private       String                               rollbackOnlyReason    = null;
  /** Monotonic: only the difference across a statement is read, see {@link #countCompletedRecordWrite()}. */
  private       long                                 completedRecordWrites = 0L;
  /** #11394: bumped by every change of what the transaction holds that is not a write into a page it already holds and that no file owns. */
  private       long                                 structuralStamp       = 0L;
  /** #11472: the same, per file (a bucket id is its file id): what the change belongs to, so a change elsewhere is not a change of a stamp over other files. */
  private       LongLongHashMap                      fileStamps;
  /** #11394: structures derived from what the transaction holds, by owner; dropped when the transaction ends. */
  private       Map<Object, Object>                  derived;
  // #10346: the savepoint of the statement the caller is running in this transaction, null while none is: what the statement changes is
  // journaled into it, to be taken back if the statement fails. One object per context, reused by every statement
  private       StatementSavepoint                   statement;
  /**
   * The array of a page image of this transaction that the commit-time rebase has just replaced, for the copy of the committed page that
   * replaces it: nothing reads the stale image any more, and a rebase otherwise allocates a page for every one it drops. Set only for
   * the span of a rebase and taken only by the copy of the same page ({@link #spareBufferPageId}); null otherwise.
   * <p>
   * Tied to the page on purpose, not handed to whichever page the rebase copies first: the transaction no longer reads the dropped
   * image, but a scan kept across the commit can (a {@code BucketIterator} holds the page it is reading, the transaction's own image
   * included, from one batch to the next). Written with the committed copy of the SAME page, what that scan reads next is a
   * consistent image of its page; written with another page's bytes, it would read that page's slot table as its own.
   */
  private       byte[]                               spareBuffer;
  /** The page whose copy takes {@link #spareBuffer}, set and cleared with it. */
  private       PageId                               spareBufferPageId;
  private       StatementSavepoint                   pooledStatement;
  private       int                                  statementJournalLimit;
  /**
   * The write refusal ({@link LocalDatabase#refuseWrites}) in force when this transaction began, or {@code null}
   * (issue #8270). A transaction begun on a database that was still waiting to be wrapped for replication is refused
   * at commit even when the refusal has been lifted since: the handle it began on may be the plain database, whose
   * commit would never reach Raft.
   */
  private       String                               begunUnderWriteRefusal = null;
  // KEEPS TRACK OF MODIFIED RECORD IN TX. AT 1ST PHASE COMMIT TIME THE RECORD ARE SERIALIZED AND INDEXES UPDATED. THIS DEFERRING IMPROVES SPEED ESPECIALLY
  // WITH GRAPHS WHERE EDGES ARE CREATED AND CHUNKS ARE UPDATED MULTIPLE TIMES IN THE SAME TX
  // TODO: OPTIMIZE modifiedRecordsCache STRUCTURE, MAYBE JOIN IT WITH UPDATED RECORDS?
  private       Map<RID, Record>                     updatedRecords              = null;
  // Who queued the updates made by the body of a trigger, which runs as its creator: the commit writes them after the body has ended, and
  // writes them as that user. The other updates are not in it: they are written as the user who commits. See noteWhoQueuesTheUpdate()
  private       Map<RID, SecurityDatabaseUser>       updatesOfTriggerBodies      = null;
  // #4935: snapshot of the last in-transaction indexed state per RID (indexed property values only). When the
  // same record is updated more than once inside one transaction, the second+ update must diff its index change
  // against the previous in-transaction value, not the committed buffer (which stays frozen until commit because
  // serialization is deferred). Without this, every intermediate value leaks a phantom index entry.
  // Holds one small entry (indexed values only) per distinct CHANGED-index RID; entries are dropped on
  // delete and the map is released on reset(), so memory scales with updatedRecords, never beyond it.
  private       Map<RID, Document>                   updatedRecordsIndexSnapshot = null;
  // #12612: the values a save gave to READONLY properties while their check was deferred (DocumentValidator.deferReadonlyChecks, the
  // second write of a record a restore creates), per record. That write is part of creating the record, so for the rest of the
  // transaction the property may hold the value it set as well as the stored one: the commit validates a record assigned after its
  // save, and refused the record a restore completed and put back to that value. Only a restore fills it
  private       Map<RID, Map<String, Object>>        readonlyValuesOfDeferredWrites = null;
  private       Database.TRANSACTION_ISOLATION_LEVEL isolationLevel              = Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED;
  // #14899: the commit of this REPEATABLE_READ transaction reached its unique-key check, see releaseSnapshot()
  private       boolean                              snapshotReleased;
  // INVARIANT (#4941/#4959): this field is written by exactly two paths. (1) setRequester(), the explicit
  // protocol-session identity, which always wins. (2) captureRequester(), the lazy owner-thread capture,
  // called ONLY from the lock-ACQUISITION paths (lockFilesInOrder's tryLockFiles, LocalDatabase's
  // executeLockingFiles) and therefore always on the owning thread BEFORE any lock exists. Release paths
  // (reset, kill, the commit unlocks) must use the PURE getRequester() and must never write the field: a
  // capture on a non-owner thread would key later lock operations inconsistently and leak the file locks
  // forever (#4941). The check-then-set in captureRequester() is not atomic and is safe only under this
  // single-writer discipline.
  // volatile (#5060): the DEAD-owner release path gets its happens-before from
  // isAlive()==false (JLS 17.4.4), but closeInternal can roll back a LIVE owner's context, where no such
  // edge exists - a plain read could see a stale null, re-capture the closing thread and key the unlock
  // wrong, leaking the very locks #4941 fixes. The volatile read extends the guarantee to live owners
  // whose lazy capture ran at lock-acquisition time (well before the close).
  private volatile Object                             requester;
  private       List<Runnable>                       afterCommitCallbacks        = null;
  private       Set<String>                          registeredCallbackKeys      = null;
  // Issue #10687: work owed whichever way the transaction ends, by key, see addAfterCompletionCallbackIfAbsent()
  private       Map<String, Runnable>                afterCompletionCallbacks    = null;
  // The thread that carries the transaction for them: the one that registered the first, or the one they were handed to since (#12805)
  private       Thread                               afterCompletionOwner        = null;
  // Issue #11937: work that reads what the transaction is about to commit, run when the commit starts, see addBeforeCommitCallbackIfAbsent()
  private       Map<String, Runnable>                beforeCommitCallbacks       = null;
  // Read by begin() on the thread that runs the callbacks, which is the one that sets it
  private       boolean                              runningAfterCompletion      = false;
  // Issue #12251: a commit that runs the callbacks its transaction owes somewhere else than where the transaction concludes, see
  // deferCallbacks(). Written by the thread that drives the commit and by the one that concludes it, which is the same thread
  // today (the apply thread only publishes the pages), but volatile like commitPointReached all the same: the phases of one commit
  // can be driven from different threads, and a conclusion on another one must not lose the deferral or what it deferred
  private volatile boolean                           callbacksDeferred           = false;
  private volatile Runnable                          deferredCallbacks           = null;
  // True once the ordered after-commit callbacks were told the commit point was reached (issue #10249): from then on every
  // way out of the transaction owes each of them either its run or its abandonment, see reset(). Volatile because the phases of one
  // commit can be driven from different threads (the replication layer publishes the pages on its apply thread), and costs a read
  // per commit
  private volatile boolean                           commitPointReached          = false;
  private       Map<String, Object>                  attachments                 = null;
  // #15819: what the commit has to write in the linked databases, see LinkedCommit
  private       List<LinkedCommit.Change>            linkedChanges               = null;
  // #15819: the commit that writes them drives the phases of this transaction
  private       boolean                              linkedChangesCoordinated    = false;
  // #15819: this transaction writes the changes another database's one asked for
  private       boolean                              applyingLinkedChanges       = false;
  // #10040: the client opened this transaction and ends it with its own COMMIT/ROLLBACK, see setClientManaged()
  private       boolean                              clientManaged               = false;
  // #11588: a server opened this transaction around one request, as its auto-commit, see setImplicit()
  private       boolean                              implicit                    = false;
  // #13760: a server ends this transaction as one block of several statements, see setEndedAsOneBlock()
  private       boolean                              endedAsOneBlock             = false;

  // #5279: above this many tracked insert reservations the parallel arrays are dropped instead of being reused, so a
  // one-off bulk insert does not keep its (per-record) tracking arrays alive on a long-lived transaction context.
  private static final int MAX_RETAINED_INSERT_RESERVATIONS = 8192;

  public enum STATUS {INACTIVE, BEGUN, COMMIT_1ST_PHASE, COMMIT_2ND_PHASE}

  public static class TransactionPhase1 {
    public final Binary            result;
    public final List<MutablePage> modifiedPages;

    public TransactionPhase1(final Binary result, final List<MutablePage> modifiedPages) {
      this.result = result;
      this.modifiedPages = modifiedPages;
    }
  }

  public TransactionContext(final DatabaseInternal database) {
    this.database = database;
    final ContextConfiguration configuration = database.getConfiguration();
    // read before the values, as refreshConfiguredDurability() does: a write in between moves it past what is kept here
    this.configuredAtModification = configuration.getModificationCount();
    this.configuredWALFlush = WALFile.getWALFlushType(configuration);
    this.configuredUseWAL = configuration.getValueAsBoolean(GlobalConfiguration.TX_WAL);
    this.configuredGroupCommit = configuration.getValueAsBoolean(GlobalConfiguration.TX_WAL_GROUP_COMMIT);
    this.embedded = database.getEmbedded() instanceof LocalDatabase local ? local : null;
    this.indexChanges = new TransactionIndexContext(database);
  }

  @Override
  public void begin(final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel) {
    // #5064: the base context is REUSED across transactions on this thread - the regime flag must never
    // leak from a previous (Raft-committed) transaction into a fresh one, or a plain local failure would
    // silently skip the #4940 rollback. Cleared here AND in reset() (belt and braces).
    remotelyCommitted = false;
    this.isolationLevel = isolationLevel;

    if (status != STATUS.INACTIVE)
      throw new TransactionException("Transaction already begun");

    // #10712: THE COUNTERS A REPEATABLE_READ TRANSACTION PINS ARE ITS OWN, AS reset() ALSO SAYS
    snapshotBucketCounts = null;
    snapshotReleased = false;

    status = STATUS.BEGUN;
    replicationBasePosition = -1L;
    // Also in reset(): a context is reused across transactions, and whichever of the two runs first must move it on;
    // moving it twice only skips a transaction number, which nothing compares but for equality
    if (unidirectionalEdgeChanges != null)
      unidirectionalEdgeChanges.transactionEnded();
    beginSequence = BEGIN_SEQUENCE.incrementAndGet();
    beginInstant = Instant.now();
    statementsBegun = 0;
    // a statement that began this transaction from inside another (a script's BEGIN) ends past it: the statements of this one count
    statementDepth = 0;
    indexRegistrationSequenceAtBegin = database.getTransactionManager().getIndexRegistrationSequenceAtBegin();
    publishedCommitsAtBegin = database.getTransactionManager().getPublishedCommits();
    nestedPublications = 0;
    mergedEdgeEpoch = database.getTransactionManager().getMergedEdges().getSequence();
    vertexDeleteEpoch = database.getTransactionManager().getVertexDeleteSequence();
    bucketFirstWriteSequences = null;
    lastNotedBucket = -1;
    validatesOutsideTheLock = false;
    begunUnderWriteRefusal = database instanceof LocalDatabase local ? local.getWriteRefusal() : null;

    // Read once per transaction (DATABASE-scope, constant for the DB lifetime): keeps the per-append hot path
    // to a plain field read instead of a configuration lookup.
    edgeAppendMerge = database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GRAPH_EDGE_APPEND_MERGE);
    slotMerge = database.getConfiguration().getValueAsBoolean(GlobalConfiguration.TX_PAGE_SLOT_MERGE);
    staleReadCheck = database.getConfiguration().getValueAsBoolean(GlobalConfiguration.TX_STALE_READ_CHECK);
    slotMergeMaxBytes = database.getConfiguration().getValueAsLong(GlobalConfiguration.TX_PAGE_SLOT_MERGE_MAX_BYTES);
    slotRebaseTrackedBytes = 0;
    heap.begin();
    statementJournalLimit = database.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES);

    // Optimized: initial capacity 32 for typical transaction page count
    modifiedPages = new HashMap<>(32);

    if (newPages == null)
      // KEEP ORDERING IN CASE MULTIPLE PAGES FOR THE SAME FILE ARE CREATED
      // Optimized: initial capacity 16 for typical new pages per transaction
    newPages = new LinkedHashMap<>(16);
  }

  /**
   * Commits this transaction. It does not save a pending schema change: {@link LocalDatabase#commit()} does, once this
   * context has left the stack (#8635), so a commit has to go through it rather than call this directly.
   */
  @Override
  public Binary commit() {
    if (status == STATUS.INACTIVE)
      throw new TransactionException("Transaction not begun");

    if (status != STATUS.BEGUN)
      throw new TransactionException("Transaction already in commit phase");

    // The rollback-only refusal is NOT repeated here: it lives in commit1stPhase (issue #8053), which this
    // method calls next and which every other commit path reaches directly.
    final TransactionPhase1 phase1 = commit1stPhase(true);
    if (phase1 != null) {
      // Group commit: the WAL write and flush move out of the file locks, to resetAndFireCallbacks(). Only on this path, which is the
      // one that waits for it, and only with the asynchronous page flush: a synchronous one writes the pages to their data
      // files inside the 2nd phase, before any flush could have run
      refreshConfiguredDurability();
      deferWALSync = configuredGroupCommit && embedded != null && isAsyncFlush();
      try {
        commit2ndPhase(phase1);
      } finally {
        deferWALSync = false;
      }
    } else
      resetAndFireCallbacks();

    return phase1 != null ? phase1.result : null;
  }

  /** The second phase for the commit of several databases (issue #15819), with the durability configured now, as {@link #commit()} does. */
  void commit2ndPhaseAsConfigured(final TransactionPhase1 changes) {
    refreshConfiguredDurability();
    commit2ndPhase(changes);
  }

  /** The changes the commit owes to the linked databases (issue #15819), null when there is none. */
  List<LinkedCommit.Change> getLinkedChanges() {
    return linkedChanges;
  }

  void addLinkedChange(final LinkedCommit.Change change) {
    if (linkedChanges == null)
      linkedChanges = new ArrayList<>();
    linkedChanges.add(change);
  }

  int getLinkedChangesCount() {
    return linkedChanges == null ? 0 : linkedChanges.size();
  }

  /** Forgets the changes a statement that is taken back registered. */
  void truncateLinkedChanges(final int size) {
    if (size == 0)
      linkedChanges = null;
    else if (linkedChanges != null && linkedChanges.size() > size)
      linkedChanges.subList(size, linkedChanges.size()).clear();
  }

  void setLinkedChangesCoordinated(final boolean linkedChangesCoordinated) {
    this.linkedChangesCoordinated = linkedChangesCoordinated;
  }

  public boolean isApplyingLinkedChanges() {
    return applyingLinkedChanges;
  }

  void setApplyingLinkedChanges(final boolean applyingLinkedChanges) {
    this.applyingLinkedChanges = applyingLinkedChanges;
  }

  /**
   * How many transactions have been successfully COMMITTED on THIS context object, monotonically increasing for its
   * whole life (issue #7667), plus any batch boundary crossed on a nested context directly under it (issue #8188,
   * see {@link #reportBatchBoundaryOfNestedTransaction()}). Snapshot it, run code that may commit, and compare: a
   * different value means work was published under the transaction the snapshot referred to, so it is already
   * durable and must neither be replayed onto whatever transaction is open now nor reported as lost. A rollback
   * deliberately does NOT move it - see the field's own comment. Never reset by {@link #reset()}, which would make
   * a later commit hand back a value a stale snapshot could match.
   * <p>
   * It also counts the writes of the block another node committed (issue #12635, see
   * {@link #reportWriteCommittedByAnotherNode()}): those are durable too, so the block must not be replayed either. And the
   * schema changes the block made (issue #14550, see {@link #reportSchemaChange()}): the rollback does not take them back.
   * <p>
   * And the blocks of a SQL script nested above it that committed writes (issue #14780, see {@link #reportCommitOfNestedBlock()}).
   *
   * @return the number of transactions committed under this context so far, plus the writes another node or a nested script block
   * committed for it and the schema changes made under it
   */
  public long getCommitCount() {
    return commitCount + writesCommittedByAnotherNode + nestedBlockCommits + schemaChanges;
  }

  /**
   * As {@link #getCommitCount()}, without the writes another node committed: whether THIS context's own buffered writes were
   * published. The async worker asks it of its shared batch (issue #12635): a forwarded write leaves the local writes the batch
   * buffered uncommitted, so their bookkeeping must survive it, unlike a mid-statement commit's.
   *
   * @return the number of transactions committed under this context so far
   */
  public long getLocalCommitCount() {
    return commitCount;
  }

  /** How many writes of this context's blocks another node committed (issue #12635): see {@link #reportWriteCommittedByAnotherNode()}. */
  public long getWritesCommittedByAnotherNode() {
    return writesCommittedByAnotherNode;
  }

  /**
   * Records on THIS context a {@code BATCH n} boundary that a nested transaction directly under it just published
   * and was popped for (issue #8188). Called by {@code BatchStep}, and by the openCypher {@code SubqueryStep} for each batch of a
   * {@code CALL { ... } IN TRANSACTIONS} that wrote something (issue #13223), and only by them.
   * <p>
   * The witness a retry loop needs is "part of the block I am about to replay is already durable", and for a
   * nested transaction the counter carrying it dies with the context: {@code commit()} pops it and the
   * {@code begin()} straight after pushes a fresh one, so the loop's sampled context - the enclosing transaction,
   * because the block opened its own - never sees the move. That is the shape of every server path, where the
   * request already holds a transaction and a {@code BEGIN ... COMMIT RETRY} script nests inside it.
   * <p>
   * Deliberately reported HERE, from the one statement that commits inside a caller's unit, rather than carried up
   * by every pop: the engine opens and commits nested transactions of its own for housekeeping that has nothing to
   * do with the caller's block - {@code Dictionary.getIdByName} registering a new property name is the one that
   * proved it - and replaying a block over those is not only safe, it is what the retry is for. A blanket carry
   * turned each of them into a refusal to retry.
   */
  public void reportBatchBoundaryOfNestedTransaction() {
    ++commitCount;
  }

  /**
   * Records on THIS context that a {@code BEGIN ... COMMIT} block of a SQL script, nested above it, committed writes (issue #14780).
   * Called by the script's {@code COMMIT} on every transaction still stacked under the one it closed. A retry loop around the script
   * samples one of them, and the commit popped the context whose count moved, so the loop replayed the script and committed the
   * block a second time. Not counted by {@link #getLocalCommitCount()}: the writes buffered in THIS context are still uncommitted.
   */
  public void reportCommitOfNestedBlock() {
    ++nestedBlockCommits;
  }

  /**
   * Records on THIS context a write of the block that another node committed: a statement a replica forwarded to the leader,
   * which answered it (issue #12635). Called once the leader's answer is in, and only then, on every transaction stacked on the
   * thread: see {@link DatabaseContext.DatabaseContextTL#reportWriteCommittedByAnotherNode()}.
   * <p>
   * The same witness as {@link #reportBatchBoundaryOfNestedTransaction()}, for the same reason: a rollback here takes nothing back
   * on the leader, so a retry loop that replays the block writes it there a second time. The replica's HTTP handler runs every
   * request in such a loop, and a write that is not idempotent - a script creating a vertex and an edge - was executed twice by the
   * leader whenever anything after the forward raised a conflict on the replica.
   */
  public void reportWriteCommittedByAnotherNode() {
    ++writesCommittedByAnotherNode;
  }

  /**
   * Records on THIS context a schema change a statement of the block made (issue #14550): a type, a property, an index or a setting
   * created, altered or dropped. The schema is not part of the transaction, so a rollback takes none of it back, and a retry loop that
   * replays the block runs the statement a second time against the schema the first one left, which fails on it ("Type already
   * exists") and hides the failure that ended the first attempt.
   * <p>
   * The same witness as {@link #reportWriteCommittedByAnotherNode()}, for the same reason, and reported the same way (see
   * {@link DatabaseContext.DatabaseContextTL#reportSchemaChange()}). Called by the SQL schema statements, and only when the statement
   * asked for the schema to be saved: {@code CREATE ... IF NOT EXISTS} on a type that is there changes nothing, and replaying it is as
   * safe as before.
   */
  public void reportSchemaChange() {
    ++schemaChanges;
  }

  /**
   * Whether a block that ran with {@code txAtStart} open, at commit count {@code commitCountAtStart}, has already
   * published part of its work - which makes it UNSAFE TO RE-RUN (issue #7916).
   * <p>
   * The retry loops that re-execute a whole block after a conflict ({@code LocalDatabase.transaction},
   * {@code DatabaseAsyncTransaction.executeTransaction}, {@code RemoteDatabase.transaction} over HTTP and gRPC,
   * and the SQL {@code COMMIT RETRY} clause's {@code RetryStep}) roll back and start again. A rollback can only take back
   * what is still buffered, and a statement with an EXPLICIT batch boundary - {@code UPDATE}, {@code DELETE} or
   * {@code MOVE VERTEX} with {@code BATCH n} - calls {@code db.commit(); db.begin();} in the MIDDLE of the
   * caller's transaction, so everything up to the last boundary is already durable. An openCypher
   * {@code CALL { ... } IN TRANSACTIONS} does the same with each batch, and with the statement's writes before the CALL
   * (issues #13172, #13223). It also leaves a transaction
   * open behind it, so on return the database looks exactly as it did going in and neither loop can tell from
   * {@code isTransactionActive()} that anything happened. Re-running the block then applies that durable half a
   * SECOND time and reports clean success.
   * <p>
   * {@code TRUNCATE TYPE} and {@code REBUILD TYPE} batch too, but both already suppress it while a caller
   * transaction is active (issue #6220), so they join the caller's unit and a rollback really does take their
   * work back. {@code BATCH n} deliberately does not suppress it: the clause IS the caller asking for
   * intermediate commits, and honouring it is the point of writing it - which is why the answer here is to
   * refuse the REPLAY rather than to refuse the combination.
   * <p>
   * {@link #getCommitCount()} is what tells them: {@code LocalDatabase.begin()} reuses this same context object
   * for the next transaction and the counter is never reset, so a value that moved across the block means exactly
   * "a commit was published under you". A rollback deliberately does not move it, so this cannot answer true for
   * a block that only ever failed.
   * <p>
   * Asked of the SAMPLED context, never of whatever is on the thread's transaction stack now: an internal commit
   * inside a NESTED transaction pops that context and the following {@code begin()} pushes a fresh one, so "is
   * the current context still the one I started with" answers yes for a plain rollback and no for a nesting
   * change that published nothing. The counter on the sampled object answers the question actually being asked,
   * at every nesting depth, and a context is never reused once popped - nesting is covered because a batch
   * boundary crossed one level down is reported UP to the context that survives it (issue #8188, see
   * {@link #reportBatchBoundaryOfNestedTransaction()}), so a block that opens its own transaction - as a
   * {@code BEGIN ... COMMIT RETRY} script nested inside a server request's does - is still seen to have published.
   *
   * @param txAtStart          the transaction context that was open when the block started, or {@code null} if none
   * @param commitCountAtStart {@code txAtStart.getCommitCount()} sampled at that moment
   *
   * @return {@code true} when part of the block is already durable and the block must NOT be re-run
   */
  public static boolean isPartiallyCommitted(final TransactionContext txAtStart, final long commitCountAtStart) {
    return txAtStart != null && txAtStart.getCommitCount() != commitCountAtStart;
  }

  /**
   * The failure a retry loop raises when it refuses to replay a block that {@link #isPartiallyCommitted} (issue #13251).
   * <p>
   * The refusal alone is not enough: the conflict that ended the block is a {@link NeedRetryException}, and every layer above
   * the loop reads that type as "the same request can succeed as issued". The HTTP API answers it 503 with
   * {@code Retry-After: 0}, gRPC {@code ABORTED}, Bolt a transient error, and the Java remote client resends the request on
   * it, so the committed part was applied again by whoever retried next. A {@link TransactionException} is not retryable on
   * any of them, so the caller learns that the block stopped with part of its work durable and must not be run again as is.
   * <p>
   * The conflict is attached as a SUPPRESSED exception, not as the cause: the error mappings look through a
   * {@link TransactionException} to its cause and would find the retryable conflict again. A {@link DuplicatedKeyException}
   * is returned unchanged: no layer tells a client to retry it.
   * <p>
   * So is a {@link RefusedBeforePublishingException} whose commits the block made all after its watermark (issue #13437): the
   * commits that moved the counter never left this node, which discards them, so a replay elsewhere applies nothing twice.
   *
   * @param conflict           the exception the block failed with
   * @param block              what failed, for the message ("Transaction block", "COMMIT RETRY block", ...)
   * @param txAtStart          the transaction context that was open when the block started, as given to {@link #isPartiallyCommitted}
   * @param commitCountAtStart its commit count sampled at that moment
   *
   * @return the exception to raise instead of {@code conflict}
   */
  public static ArcadeDBException notReplayable(final ArcadeDBException conflict, final String block,
      final TransactionContext txAtStart, final long commitCountAtStart) {
    if (!(conflict instanceof NeedRetryException))
      return conflict;
    if (conflict instanceof RefusedBeforePublishingException refused && refused.publishedNothingSince(txAtStart, commitCountAtStart))
      return conflict;

    final TransactionException failure = new TransactionException(
        block + " committed part of its work before failing with " + conflict.getClass().getSimpleName() + " (" + conflict.getMessage()
            + "). It is not retried, because a replay would apply the already committed part a second time: check what was "
            + "applied before running it again");
    failure.addSuppressed(conflict);
    return failure;
  }

  /** True while the transaction holds the file locks a {@code LOCK TYPE} / {@code LOCK BUCKET} took, until its commit or rollback. */
  public boolean holdsExplicitLocks() {
    return explicitLockedFiles != null;
  }

  /**
   * A new explicit lock request, with no type or bucket in it. Never a cached one: this context is reused by every transaction of the
   * thread, and a request that outlived its transaction took the files of every type and bucket any earlier request on the thread had
   * named into the next one, so a {@code LOCK TYPE A} also locked what a previous script locked and the commit check that every
   * modified file is locked found a type the script never asked for covered.
   */
  public LocalTransactionExplicitLock lock() {
    return new LocalTransactionExplicitLock(this);
  }

  public Database.TRANSACTION_ISOLATION_LEVEL getIsolationLevel() {
    return isolationLevel;
  }

  /**
   * Whether reads on this context are {@code REPEATABLE_READ}: the level the transaction began with, and only while that transaction
   * runs. The context is reused by the next transaction of the thread and by the reads the thread makes outside any transaction, and it
   * keeps its level after the transaction ended (a session restarts its transaction at it), so a read outside a transaction must not
   * pin pages or snapshots as a {@code REPEATABLE_READ} transaction does: nothing would ever release them, and every later read of the
   * thread, the next transaction's included, would answer from them.
   * <p>
   * A commit ends it before the transaction does, at its unique-key check: see {@link #releaseSnapshot()}.
   */
  public boolean isRepeatableRead() {
    return isolationLevel == Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ && isActive() && !snapshotReleased;
  }

  /**
   * Ends the snapshot of a {@code REPEATABLE_READ} transaction that is committing: the pages it pinned are released and nothing is
   * pinned any more, so every read from here on answers as under {@code READ_COMMITTED}. The commit calls it before its unique-key
   * check, which asks about the state the commit is going to change, not about the one the application read (#14899): a key another
   * transaction committed into the bucket index of another bucket is only in the current pages, and this transaction writes none of
   * that index, so no page-version check would refuse it. Releasing everything, rather than the files the check is known to read,
   * covers the records it loads too (a holder of the key, in whichever bucket).
   * <p>
   * The pages the transaction wrote are not released and keep the version they were read at, so the commit still refuses a
   * concurrent change to a record it wrote. Every record is written by the time this runs: what follows writes index pages, on
   * their current version as a {@code READ_COMMITTED} commit does, and the commit-time merges replay on a newer page only the
   * record writes they can check byte for byte.
   */
  void releaseSnapshot() {
    if (status != STATUS.COMMIT_1ST_PHASE)
      return;
    // CHECKED AT EVERY ISOLATION LEVEL, SO ANY COMMIT OF A UNIQUE KEY IN THE TESTS CATCHES A WRITE MOVED PAST THIS POINT
    assert updatedRecords == null : "records must be written before the unique-key check of the commit (#14899)";
    if (!isRepeatableRead())
      return;
    // NOT clear(): reset() tells an oversized table to replace by its size, which would be 0 by then
    immutablePages = clearOrReplace(immutablePages, PAGES_CACHE_CAPACITY);
    snapshotReleased = true;
  }

  /** #5064: see the {@code remotelyCommitted} field - HA-layer only, call after quorum commit, before phase 2. */
  public void setRemotelyCommitted(final boolean remotelyCommitted) {
    this.remotelyCommitted = remotelyCommitted;
  }

  public void setRequester(final Object requester) {
    this.requester = requester;
  }

  /**
   * Returns the transaction's own WRITTEN copy of a record - a deferred update ({@code updatedRecords}) or the
   * mutable working copy ({@code modifiedRecordsCache}) - or null when this transaction has not written it.
   * Unlike {@link #getRecordFromCache(RID)} it NEVER returns a read-only cached record: callers that need to
   * re-read their own deferred writes (updates are applied to pages only at commit) use this so a stale
   * read-only copy can never masquerade as the current state and silently roll back a concurrent change.
   */
  public Record getWrittenRecord(final RID rid) {
    if (!hasWrittenRecords())
      return null;
    Record rec = updatedRecords != null ? updatedRecords.get(rid) : null;
    if (rec != null) {
      if (statement != null)
        statement.recordObtained(rid, rec, true);
      return rec;
    }
    rec = modifiedRecordsCache.get(rid);
    if (rec != null && statement != null)
      statement.recordObtained(rid, rec, false);
    return rec;
  }

  /**
   * Whether this transaction holds a written copy of any record, i.e. whether {@link #getWrittenRecord(RID)} can answer
   * anything but null. Two size reads: a read-only query asks it once per edge-list walk instead of hashing the segment's RID
   * into both maps (#11007).
   */
  public boolean hasWrittenRecords() {
    return !modifiedRecordsCache.isEmpty() || (updatedRecords != null && !updatedRecords.isEmpty());
  }

  /**
   * Whether this transaction has changed nothing so far: no record created, written at once, queued for the commit or
   * deleted, no page touched and no index entry queued. A read made in such a transaction under READ_COMMITTED answers
   * what the same read answers outside any transaction, so a read-only statement may keep what it read for its own
   * duration. A handful of size reads, meant to be asked once per batch of rows and not once per row.
   */
  public boolean hasChangedNothing() {
    return !hasWrittenRecords() && deletedRecordsInTx.isEmpty() && (immediateWrites == null || immediateWrites.isEmpty())
        && !hasChanges();
  }

  /**
   * Whether this transaction has itself written the slot of {@code rid} on its page: it created the record (an insert is written at
   * once), or wrote it at once rather than deferring the write to the commit (the asynchronous executor). Those are the only writes
   * of the transaction that can make the slot differ from an image of the record read earlier in it (issue #12472); a deferred
   * update leaves the slot alone until the commit, so a slot that differs from the image is never its doing, whatever the record
   * caches hold. Records nothing in the running statement: it answers a question and hands out no record.
   */
  public boolean isSlotWrittenInTransaction(final RID rid) {
    if (immediateWrites != null && immediateWrites.contains(rid))
      return true;
    return isCreatedInTransaction(rid);
  }

  /**
   * Remembers a record written to its page at once inside this transaction (the asynchronous executor), see
   * {@link #isSlotWrittenInTransaction(RID)}. The writes of the commit itself (the flush of the deferred updates, the merges) are
   * not remembered: they run after every delete of the transaction.
   */
  public void trackImmediateWrite(final RID rid) {
    if (status != STATUS.BEGUN)
      return;
    if (immediateWrites == null)
      immediateWrites = new RidHashSet();
    if (immediateWrites.add(rid) && statement != null)
      statement.immediateWriteAdded(rid);
  }

  /**
   * Remembers that this transaction wrote or deleted the EXTERNAL value at {@code rid}, so the value is not taken for one a
   * concurrent transaction changed when an image of the record read before is asked for it (issue #15897). Only a
   * {@code REPEATABLE_READ} transaction refuses such a read, so the others remember nothing.
   */
  public void trackExternalValueWrite(final RID rid) {
    if (isRepeatableRead())
      trackImmediateWrite(rid);
  }

  /**
   * Adds to {@code target} the identity of every record this transaction wrote or deleted and has not committed yet: once it
   * commits, a copy of one of those records read before is a version behind, and updating that copy in a later transaction is
   * refused as a concurrent modification (issue #12324). Costs one pass over the written and deleted records.
   */
  public void collectWrittenRecordIds(final RidHashSet target) {
    for (final RID rid : modifiedRecordsCache.keySet())
      target.add(rid);
    if (updatedRecords != null)
      for (final RID rid : updatedRecords.keySet())
        target.add(rid);
    deletedRecordsInTx.forEach(target::add);
  }

  /**
   * Adds to {@code target} every record that existed before this transaction and that it is about to write with a property assigned
   * (issue #16084): the instances the commit writes, whose buffers hold the committed content after it. A record queued for its
   * edge-list heads only is left out. Costs one pass over the updated records.
   */
  public void collectRecordsWithAssignedProperties(final List<Document> target) {
    if (updatedRecords != null)
      for (final Record record : updatedRecords.values())
        if (record instanceof MutableDocument document && document.arePropertiesAssigned())
          target.add(document);
  }

  /**
   * Adds to {@code target} the identity of every vertex this transaction created, has not deleted since and has not committed
   * yet, in creation order (issue #14803). Costs one pass over the records the transaction created.
   */
  public void collectCreatedVertexIds(final List<RID> target) {
    final LocalSchema schema = database.getSchema().getEmbedded();
    for (int i = 0; i < newRecords.size(); i++) {
      final RID rid = newRecords.getIdentity(i);
      if (rid == null || rid.getPosition() < 0 || isDeletedInTransaction(rid))
        continue;
      if (schema.getTypeByBucketId(rid.getBucketId()) instanceof VertexType)
        target.add(rid);
    }
  }

  /**
   * Whether this transaction keeps a copy of {@code rid} of its own, written or read, which a read of the record through it answers
   * instead of the newest committed state (issue #13396). Unlike {@link #getRecordFromCache(RID)} it records no read.
   */
  public boolean holdsRecordCopy(final RID rid) {
    return modifiedRecordsCache.containsKey(rid) || immutableRecordsCache.containsKey(rid) || (updatedRecords != null
        && updatedRecords.containsKey(rid));
  }

  public Record getRecordFromCache(final RID rid) {
    Record rec = modifiedRecordsCache.get(rid);
    if (rec != null) {
      if (statement != null)
        statement.recordObtained(rid, rec, updatedRecords != null && updatedRecords.get(rid) == rec);
      // #11590: a chunk this transaction wrote is read from the object it queued, not from a page, after the write
      if (rec instanceof EdgeSegment)
        trackReadOfWrittenChunk(rid);
      return rec;
    }
    rec = immutableRecordsCache.get(rid);
    if (rec == null && updatedRecords != null) {
      // IN CASE `READ-YOUR-WRITE` IS FALSE, THE MODIFIED RECORD IS NOT IN CACHE AND MUST BE READ FROM THE UPDATE RECORDS
      rec = updatedRecords.get(rid);
      if (rec != null && statement != null)
        statement.recordObtained(rid, rec, true);
      if (rec instanceof EdgeSegment)
        trackReadOfWrittenChunk(rid);
    }
    return rec;
  }

  /**
   * Tracks a record created in the current transaction so that, if the transaction is rolled back, its
   * optimistically-assigned identity can be reset to provisional (see {@link #rollback()}). Only records whose
   * {@code save()} decides create-vs-update on the presence of a RID (i.e. {@link MutableDocument} and its subtypes)
   * need this; internal records such as edge segments are never re-saved by user code.
   */
  public void registerNewRecord(final Record record) {
    if (record.getIdentity() != null)
      noteBucketWritten(record.getIdentity().getBucketId());
    else
      ++structuralStamp;
    // With read-your-writes on the record cache holds it anyway; off, nothing but the caller may (issue #10813). Decided per
    // record: one registered before a mid-transaction toggle keeps the mode it was registered in, and either mode resets it
    newRecords.add(record, !database.isReadYourWrites());
    if (newRecordRIDs != null)
      newRecordRIDs.add(record.getIdentity());
    // #12483: a relationship a MERGE answered by an index of its type would have found; one compare for a load of one type
    if (!createdEdgeOfIndexedType && record instanceof Edge edge) {
      createdEdge = true;
      final DocumentType type = edge.getType();
      if (type != lastNewEdgeType) {
        lastNewEdgeType = type;
        createdEdgeOfIndexedType = hasExactKeyIndex(type);
      }
    }
  }

  /**
   * Refuses this transaction's future {@link #commit()}, because something has left it in a state that must not
   * be published (issue #7467, CodeRabbit on PR #7936). The transaction stays ACTIVE and usable for reading and
   * for rolling back - a direct rollback from here would tear it down underneath a caller that owns it and may
   * be part way through its own unwinding.
   * <p>
   * The one caller is {@code LocalDatabase.undoRecordWrite}, when the physical free of a record whose indexing
   * refused it could not run: the body is then in the bucket and its index entries are gone, which is exactly
   * the three-way disagreement the undo exists to prevent. A warning would leave the caller free to commit it;
   * this makes the commit fail instead, and the caller's own error handling reach the rollback that does
   * discard the whole thing.
   * <p>
   * Read by {@link #commit1stPhase(boolean)} - every commit path reaches that method, {@link #commit()} only
   * some of them (issue #8053).
   * <p>
   * The FIRST reason wins, so the message names what went wrong rather than what noticed it last. Cleared by
   * {@link #reset()}, which every conclusion of a transaction routes through, so the context is reusable for the
   * next {@code begin()}.
   */
  public void setRollbackOnly(final String reason) {
    if (rollbackOnlyReason == null)
      rollbackOnlyReason = reason;
  }

  /**
   * Call it when an operation of several writes fails after the first one. What it wrote is in the transaction, so a caller that handles
   * the failure and commits would store half of the operation, such as an edge record that no vertex lists. The commit is refused instead,
   * as after a delete that was refused halfway. A statement is taken back to its savepoint by the layer that runs it.
   */
  public void failedHalfway(final String operation, final Throwable cause) {
    if (statement == null)
      setRollbackOnly(operation + " failed after a part of it was written (" + cause.getClass().getSimpleName() + ")");
    else
      statement.nestedStatementFailed(cause);
  }

  /** Why {@link #commit1stPhase(boolean)} will refuse this transaction, or {@code null} when it will not. */
  public String getRollbackOnlyReason() {
    return rollbackOnlyReason;
  }

  /**
   * Counts a record create, update or delete that completed in this transaction: the body written or queued, the indexes
   * updated, nothing refused. A refusal that retracts its own record (a duplicated key, a failed validation) is never counted,
   * so the difference of {@link #getCompletedRecordWrites()} across a failed statement says whether it left part of its work in
   * the transaction (issue #10194). Plain field: a transaction belongs to one thread. Written by the create, update and delete
   * paths of {@code LocalDatabase}, which cost one increment, and read only by {@link #refuseCommitIfWrittenSince}.
   */
  public void countCompletedRecordWrite() {
    ++completedRecordWrites;
  }

  public long getCompletedRecordWrites() {
    return completedRecordWrites;
  }

  /**
   * Gives back writes counted by {@link #countCompletedRecordWrite()} that no longer stand, because the statement that made them took
   * them back itself: a record it created and deleted again leaves nothing of the statement behind (issue #10379). Only for such a
   * caller: a count given back for a write that does stand lets a half-applied statement through.
   *
   * @param count the writes to give back
   * @param floor what {@link #getCompletedRecordWrites()} held when the statement started: a statement can only give back what it
   *              counted itself, so the counter never goes below it, whatever the caller got wrong about its own count
   */
  void retractCompletedRecordWrites(final long count, final long floor) {
    completedRecordWrites = Math.max(floor, completedRecordWrites - count);
  }

  /**
   * A statement that fails inside the caller's transaction after part of its records were written leaves that part behind, and
   * a caller that catches the error and commits publishes half a statement: the first rows of a multi-row INSERT, the first
   * rows of an UPDATE (issue #10194). The statement is taken back to its savepoint (issue #10346, see {@link #statementFailed}); this
   * is what is left for a statement the engine cannot take back exactly, or that has no savepoint (a Gremlin traversal, which runs
   * while its result is read): the transaction can no longer be committed, the caller's error handling reaches the rollback that
   * discards it, the same answer a half-applied delete already gets (#9305). A statement that failed before writing anything, or
   * whose only write was a record that retracted itself, completed no write and leaves the transaction usable.
   * <p>
   * The class of the failure only, not its message: a duplicated-key message carries the key values, and this text
   * resurfaces in the exception of {@link #commit()}, which can be logged or shown somewhere the original error never was.
   *
   * @param writesBefore {@link #getCompletedRecordWrites()} when the statement started
   * @param cause        what the statement failed with
   */
  public void refuseCommitIfWrittenSince(final long writesBefore, final Throwable cause) {
    refuseCommitIfWrittenSince(writesBefore, cause, null);
  }

  /**
   * @param notTakenBackBecause why the statement could not be taken back to its savepoint (see {@link StatementSavepoint}), or null
   *                            when there was no savepoint to ask
   */
  public void refuseCommitIfWrittenSince(final long writesBefore, final Throwable cause, final String notTakenBackBecause) {
    if (completedRecordWrites != writesBefore)
      refuseCommit(cause, notTakenBackBecause);
  }

  private void refuseCommit(final Throwable cause, final String notTakenBackBecause) {
    setRollbackOnly("a statement failed after part of its records were written (" + cause.getClass().getSimpleName() + "), and "
        + (notTakenBackBecause != null ?
        "could not be taken back: " + notTakenBackBecause :
        "the transaction has no savepoint to take it back to"));
  }

  /**
   * Starts the savepoint of a statement the CALLER runs inside this transaction, so the statement can be taken back on its own if it
   * fails (issue #10346). A statement that owns its transaction (an auto-transaction) never asks: it rolls back whole.
   * <p>
   * The caller pairs this with {@link #endStatement} in a {@code finally}, and on a failure asks {@link #rollbackStatement}.
   *
   * @return the savepoint, or null when the statement cannot have one: this transaction is not begun, another statement is running (a
   * statement run by the first one is taken back with it, see {@link StatementSavepoint#nestedStatementFailed}), or
   * {@link GlobalConfiguration#TX_STATEMENT_SAVEPOINT_MAX_ENTRIES} disables them
   */
  public StatementSavepoint beginStatement() {
    if (statementDepth++ == 0 && status == STATUS.BEGUN)
      ++statementsBegun;
    if (statement != null || status != STATUS.BEGUN || statementJournalLimit <= 0)
      return null;
    StatementSavepoint savepoint = pooledStatement;
    if (savepoint == null)
      pooledStatement = savepoint = new StatementSavepoint(this);
    savepoint.begin(statementJournalLimit);
    statement = savepoint;
    return savepoint;
  }

  /**
   * The wall-clock instant this transaction began at, or {@code null} before the first {@link #begin}. It is the openCypher
   * transaction clock ({@code datetime.transaction()}): fixed when the transaction begins, as in Neo4j, so every wall-clock reading
   * taken in the transaction, by any statement, language or function, is at or after it (issue #15389).
   */
  public Instant getBeginInstant() {
    return beginInstant;
  }

  /**
   * How many statements have begun in this transaction since {@link #begin}: a statement begun through {@link #beginStatement} while
   * no other runs is counted, a statement it runs is not. In Neo4j the statement clock of the first statement of a transaction is
   * the transaction clock (issue #15389).
   */
  public int getStatementsBegun() {
    return statementsBegun;
  }

  /**
   * Takes the statements a transaction nested in this one ran, when it ends: they were statements of this transaction too, so a
   * statement run after it is not the first one (issue #15389). They are moved, not copied: the nested context can be begun again
   * by its own after-commit callbacks, and the sum over the open transactions stays what it was.
   */
  void inheritStatementsBegun(final TransactionContext nested) {
    statementsBegun += nested.statementsBegun;
    nested.statementsBegun = 0;
  }

  /** The savepoint of the statement running in this transaction, or null. */
  public StatementSavepoint getActiveStatement() {
    return statement;
  }

  /**
   * Takes the failed statement back: the transaction holds again what it held when {@link #beginStatement} was called.
   *
   * @return true when it did, and also when the undo failed halfway: the transaction is then rollback-only, so the half state can
   * never be committed (issue #11033); false when the statement cannot be taken back exactly (see {@link StatementSavepoint}), in
   * which case nothing was changed and the transaction has to be refused its commit, as it was before statement savepoints existed
   */
  public boolean rollbackStatement(final StatementSavepoint savepoint) {
    if (savepoint == null || statement != savepoint)
      return false;
    // Detached first: the undo goes through the methods that journal, and must not journal itself
    statement = null;
    // #11498: the segments the statement created are taken back with it and their RIDs can be handed out again
    edgeListHeadMergeRefused = true;
    return savepoint.rollback();
  }

  /**
   * The statement is over, taken back or not: releases what its savepoint journaled. A statement run by this one that failed after
   * writing, and that this one did not fail with, left its half in the transaction: it cannot be committed.
   */
  public void endStatement(final StatementSavepoint savepoint) {
    if (statementDepth > 0)
      --statementDepth;
    if (savepoint == null)
      return;
    // A statement that concluded the transaction it ran in (a script's own COMMIT) ended its savepoint with it: what it saw of the
    // transaction is not this one's any more
    final boolean ofThisTransaction = savepoint.isActive();
    final Throwable nestedFailure = savepoint.getNestedFailure();
    final boolean takenBack = savepoint.isRolledBack();
    if (statement == savepoint)
      statement = null;
    savepoint.end();
    if (ofThisTransaction && nestedFailure != null && !takenBack && status == STATUS.BEGUN)
      setRollbackOnly("a statement run by another failed after part of its records were written ("
          + nestedFailure.getClass().getSimpleName() + "), and the transaction has no savepoint to take it back to");
  }

  /**
   * What the layer that ran a statement does when it fails inside this transaction (issue #10346), shared by every one of them so the
   * answer is the same whichever is reached first: nothing for a statement that wrote nothing; the statement run by another one is
   * left to it (see {@link StatementSavepoint#nestedStatementFailed}); the statement taken back to its savepoint, after which the
   * transaction goes on; and, when it cannot be taken back exactly, the transaction refused its commit as it was before savepoints
   * (see {@link #refuseCommitIfWrittenSince}).
   *
   * @param savepoint    what {@link #beginStatement} answered for the statement, null when it did not
   * @param writesBefore {@link #getCompletedRecordWrites()} when the statement started
   * @param cause        what the statement failed with
   */
  public void statementFailed(final StatementSavepoint savepoint, final long writesBefore, final Throwable cause) {
    if (!isActive())
      return;
    if (savepoint == null && statement != null) {
      if (completedRecordWrites != writesBefore)
        statement.nestedStatementFailed(cause);
      return;
    }
    // Taken back even when it wrote no record: it may have changed the object the transaction queued for an earlier update
    if (savepoint != null && savepoint.hasChanges() && rollbackStatement(savepoint))
      return;
    // The counter does not see a record the statement changed in place without writing it: the object an earlier statement queued
    if (completedRecordWrites != writesBefore || (savepoint != null && savepoint.isQueuedRecordNotKept()))
      refuseCommit(cause, savepoint != null ? savepoint.getUnrestorableReason() : null);
  }

  /**
   * Tells the running statement, if any, that it changed state outside the transaction that it cannot give back (issue #10346): an
   * observer that was told of the change as it happened, and keeps it. The statement is then not taken back when it fails, and the
   * transaction is refused its commit, as it was before statement savepoints.
   */
  public void markStatementUnrestorable(final String reason) {
    if (statement != null)
      statement.markUnrestorable(reason);
  }

  /** Tells the running statement, if any, that it moved the corpus counters of a full-text index, so it can move them back. */
  public void noteCorpusDelta(final FullTextCorpusDeltas deltas, final FullTextIndexMetadata metadata, final String indexName,
      final int docs, final long length) {
    if (statement != null)
      statement.corpusDelta(deltas, metadata, indexName, docs, length);
  }

  // PACKAGE-PRIVATE SUPPORT OF StatementSavepoint: the marks it takes when a statement begins, and the primitives that put the
  // transaction back

  int getNewRecordsCount() {
    return newRecords.size();
  }

  /** How many new records the context holds room for: what it keeps between transactions is bounded (issue #13479). */
  int getNewRecordsCapacity() {
    return newRecords.capacity();
  }

  /** The savepoint object the statements of this context reuse, or null when none ran yet. */
  StatementSavepoint getPooledStatement() {
    return pooledStatement;
  }

  /** The estimated heap the transaction holds until it ends, as accounted against {@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}. */
  long getHeldHeapBytes() {
    return heap.getHeldBytes();
  }

  /** The tracker of what the transaction holds, for the queries that write in it: see {@link QueryHeapTracker}. */
  public QueryHeapTracker getHeapTracker() {
    return heap.getTracker();
  }

  /**
   * Whether this transaction, which a load commits every so many records, holds enough heap to be committed now, before the count is
   * reached: the count says nothing of how large the records are, or of how many pages they are spread on.
   *
   * @param parts the load ends its batch at one part in {@code parts} of {@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}
   */
  public boolean isBatchLarge(final int parts) {
    return heap.holdsPartOfBudget(parts);
  }

  /**
   * Accounts {@code bytes} more held until the transaction ends. A refusal can come part-way through a write (the second page of a
   * record, an index entry of a record already in its page), so what was written has to be taken back: with the running statement
   * when there is one, with the whole transaction otherwise.
   *
   * @throws HeapLimitExceededException       when the transaction alone would hold more than the whole budget
   * @throws QueryHeapBudgetExceededException when the queries and the transactions running now hold too much of it, which is transient
   */
  private void chargeHeap(final long bytes) {
    if (status != STATUS.BEGUN || completingWrites || !heap.isBudgeted())
      return;
    final RuntimeException refusal = heap.charge(bytes);
    if (refusal == null)
      return;
    if (statement != null)
      statement.nestedStatementFailed(refusal);
    else
      setRollbackOnly("it was refused the heap for what it holds until its commit");
    throw refusal;
  }

  /** Accounts what {@code record} takes now, in place of what {@code previous}, the instance it replaces, was accounted for. */
  private void chargeRecord(final Record record, final Record previous, final boolean deferred) {
    if (status != STATUS.BEGUN || completingWrites || !heap.isBudgeted())
      return;
    if (previous != null && !(record instanceof MutableDocument))
      // A chunk or a directory of an edge list has the size it was created with
      return;
    final int bytes = TransactionHeap.ofRecord(record, deferred);
    chargeHeap(bytes - (long) (previous != null ? TransactionHeap.chargedOf(previous) : 0));
    TransactionHeap.setCharged(record, bytes);
  }

  int getInsertReservationCount() {
    return insertReservationCount;
  }

  /**
   * How many match-or-create relationships the transaction registered, both counts packed in one long (issue #11482). Two counts,
   * not one: a relationship matched by properties marks one more stripe than it checks, the type-only one of its pair and type.
   */
  long getMergedEdgeMark() {
    return ((long) mergedEdgeCheckedCount << 32) | (mergedEdgeMarkedCount & 0xFFFFFFFFL);
  }

  /** A failed statement takes back the match-or-create relationships it registered: they were never created. */
  void restoreMergedEdges(final long mark) {
    mergedEdgeCheckedCount = (int) (mark >>> 32);
    mergedEdgeMarkedCount = (int) mark;
  }

  /** How many callbacks a commit would run: a transaction that changed nothing can still owe some. */
  public int getAfterCommitCallbackCount() {
    return afterCommitCallbacks != null ? afterCommitCallbacks.size() : 0;
  }

  long getUnidirectionalSequence() {
    return unidirectionalEdgeChanges != null ? unidirectionalEdgeChanges.getSequence() : 0L;
  }

  long getUnidirectionalScanEpoch() {
    return unidirectionalScanEpoch;
  }

  int getScannedBucketsCount() {
    return scannedBuckets != null ? scannedBuckets.size() : 0;
  }

  /** A copy of the buckets the deletes of this transaction scanned for unidirectional edges, or null when none did. */
  IntHashSet copyOfScannedBuckets() {
    if (scannedBuckets == null)
      return null;
    final IntHashSet copy = new IntHashSet();
    scannedBuckets.forEach(copy::add);
    return copy;
  }

  /**
   * A scan a statement made for the edges ending in a vertex it deleted is a scan of a delete the transaction no longer holds once the
   * statement is taken back: the commit must not be refused for an edge another transaction published meanwhile.
   */
  void restoreUnidirectionalScan(final long epoch, final IntHashSet buckets) {
    unidirectionalScanEpoch = epoch;
    scannedBuckets = buckets;
  }

  void restoreModifiedRecord(final RID rid, final Record previous, final int chargedBefore) {
    stampRecord(rid);
    if (previous != null)
      TransactionHeap.setCharged(previous, chargedBefore);
    if (previous == null)
      modifiedRecordsCache.remove(rid);
    else
      modifiedRecordsCache.put(rid, previous);
  }

  void restoreUpdatedRecord(final RID rid, final Record previous, final int chargedBefore) {
    stampRecord(rid);
    if (previous != null)
      TransactionHeap.setCharged(previous, chargedBefore);
    if (previous == null) {
      if (updatedRecords != null)
        updatedRecords.remove(rid);
    } else {
      if (updatedRecords == null)
        updatedRecords = new HashMap<>();
      updatedRecords.put(rid, previous);
    }
  }

  void restoreLightEdgeCounter(final LightEdgeEntry entry, final int counter, final int amount) {
    final int[] counters = lightEdgeEntryChanges != null ? lightEdgeEntryChanges.get(entry) : null;
    if (counters != null)
      counters[counter] -= amount;
  }

  void restoreIndexSnapshot(final RID rid, final Document previous) {
    if (previous == null) {
      if (updatedRecordsIndexSnapshot != null)
        updatedRecordsIndexSnapshot.remove(rid);
    } else {
      if (updatedRecordsIndexSnapshot == null)
        updatedRecordsIndexSnapshot = new HashMap<>();
      updatedRecordsIndexSnapshot.put(rid, previous);
    }
  }

  void restoreUpdateUser(final RID rid, final SecurityDatabaseUser previous) {
    if (previous == null) {
      if (updatesOfTriggerBodies != null)
        updatesOfTriggerBodies.remove(rid);
    } else {
      if (updatesOfTriggerBodies == null)
        updatesOfTriggerBodies = new HashMap<>();
      updatesOfTriggerBodies.put(rid, previous);
    }
  }

  void restoreOffPageFingerprint(final RID rid, final Long previous) {
    if (previous == null) {
      if (offPageFingerprints != null)
        offPageFingerprints.remove(rid);
    } else {
      if (offPageFingerprints == null)
        offPageFingerprints = new HashMap<>();
      offPageFingerprints.put(rid, previous);
    }
  }

  /** The set has no removal: it is rebuilt without the records the statement deleted. */
  void restoreDeletedRecords(final RidHashSet toRemove) {
    ++structuralStamp;
    final RidHashSet kept = new RidHashSet(Math.max(DELETED_SET_CAPACITY, deletedRecordsInTx.size() * 2));
    deletedRecordsInTx.forEach((bucketId, offset) -> {
      if (!toRemove.contains(bucketId, offset))
        kept.add(bucketId, offset);
    });
    deletedRecordsInTx = kept;
  }

  /** The statement that named these vertices was taken back: the commit does not depend on them any more (#15840). */
  void restoreVerticesReadByRid(final RidHashSet toRemove) {
    verticesReadByRid = without(verticesReadByRid, toRemove);
  }

  /** The statement that wrote these records at once was taken back, and their pages hold again what the transaction read (#15897). */
  void restoreImmediateWrites(final RidHashSet toRemove) {
    immediateWrites = without(immediateWrites, toRemove);
  }

  /** The statement that appended to the edge lists of these vertices was taken back: see {@link #restoreVerticesReadByRid}. */
  void restoreEdgeListOwners(final RidHashSet toRemove) {
    edgeListOwners = without(edgeListOwners, toRemove);
  }

  /** The set has no removal: it is rebuilt without {@code toRemove}, or dropped when nothing is left. */
  private static RidHashSet without(final RidHashSet set, final RidHashSet toRemove) {
    if (set == null || set.size() <= toRemove.size())
      return null;
    final RidHashSet kept = new RidHashSet(16);
    set.forEach((bucketId, offset) -> {
      if (!toRemove.contains(bucketId, offset))
        kept.add(bucketId, offset);
    });
    return kept;
  }

  /** The set has no removal: it is rebuilt without the targets the statement added. */
  void restoreUnidirectionalTargets(final List<Long> toRemove) {
    if (unidirectionalEdgeTargets == null)
      return;
    final Set<Long> removed = new HashSet<>(toRemove);
    final LongHashSet kept = new LongHashSet();
    unidirectionalEdgeTargets.forEach(target -> {
      if (!removed.contains(target))
        kept.add(target);
    });
    unidirectionalEdgeTargets = kept;
  }

  void restoreAddedPage(final PageId pageId, final boolean isNew, final ImmutablePage pinned) {
    stampFile(pageId.getFileId());
    if (isNew) {
      if (newPages != null)
        newPages.remove(pageId);
    } else if (modifiedPages != null)
      modifiedPages.remove(pageId);
    if (pinned != null)
      immutablePages.put(pageId, pinned);
  }

  void restorePageCounter(final int fileId, final Integer previous) {
    if (previous == null)
      newPageCounters.remove(fileId);
    else
      newPageCounters.put(fileId, previous);
  }

  void restoreCallbackKey(final String key) {
    if (registeredCallbackKeys != null)
      registeredCallbackKeys.remove(key);
  }

  /**
   * A page the statement wrote to can no longer be rebuilt at commit from the writes this transaction tracked on it: the tracking
   * describes writes the statement took back. A conflict on the page costs a retry instead of a merge.
   */
  void poisonPageMerges(final PageId pageId) {
    poisonSlotRebasePage(pageId.getFileId(), pageId.getPageNumber());
    poisonEdgeAppendPage(pageId.getFileId(), pageId.getPageNumber());
  }

  /** Gives back what only grows: the records created, the slots reserved, the callbacks registered, the writes counted. */
  void restoreAppendOnlyState(final int newRecordsMark, final int reservationMark, final int callbackMark,
      final long completedWrites, final long unidirectionalSequence, final long heldHeapMark) {
    ++structuralStamp;
    heap.restore(heldHeapMark);
    // The records the statement created exist no more: like a rolled back transaction, their object can be inserted again
    newRecords.truncateResettingIdentity(newRecordsMark);
    // Hashed again at the next question, from the records that are left
    newRecordRIDs = null;

    releaseInsertSlotReservationsFrom(reservationMark);

    if (afterCommitCallbacks != null)
      while (afterCommitCallbacks.size() > callbackMark)
        afterCommitCallbacks.remove(afterCommitCallbacks.size() - 1);

    completedRecordWrites = completedWrites;

    // Records read after the statement wrote a page describe a page that is back to what it was
    immutableRecordsCache = new HashMap<>(RECORDS_CACHE_CAPACITY);

    // #13490: the chunks the removal walks recorded may be chunks the statement created, whose RIDs can now be handed out again
    edgeEntryLocator = null;

    if (unidirectionalEdgeChanges != null)
      unidirectionalEdgeChanges.statementRolledBack(unidirectionalSequence);
  }

  /**
   * Takes back the registration of a record whose creation is being undone, because the indexing that followed it
   * refused it (issue #7467). Without this the retracted record would still be walked by {@link #rollback()},
   * which is harmless in itself but keeps a reference to an object the transaction no longer has anything to do
   * with, for as long as the transaction lives.
   * <p>
   * Reference comparison, not {@code equals}: two brand-new documents of the same type carrying the same
   * properties compare equal, and only one of them is being retracted. Searched from the END, where the record
   * just registered is, so the case this exists for costs one comparison.
   */
  public void unregisterNewRecord(final Record record) {
    stampRecord(record.getIdentity());
    final int i = newRecords.lastIndexOf(record);
    if (i < 0)
      return;
    // A statement takes back the records it registered by their position: one registered before it left the list shifted under it
    if (statement != null && i < statement.getNewRecordsMark())
      statement.markUnrestorable("a record created by an earlier statement of the transaction was taken back");
    newRecords.remove(i);
  }

  public void updateRecordInCache(final Record record) {
    updateRecordInCache(record, false);
  }

  /** @param deferred whether the commit writes the record, rather than its write being in the pages already */
  private void updateRecordInCache(final Record record, final boolean deferred) {
    stampRecord(record.getIdentity());
    if (database.isReadYourWrites()) {
      final RID rid = record.getIdentity();
      if (rid == null)
        throw new IllegalArgumentException("Cannot update record in TX cache because it is not persistent: " + record);

      if (record instanceof RecordInternal) {
        final Record previous = modifiedRecordsCache.get(rid);
        final int chargedBefore = TransactionHeap.chargedOf(previous);
        chargeRecord(record, previous, deferred);
        modifiedRecordsCache.put(rid, record);
        if (statement != null)
          statement.modifiedCachePut(rid, previous, record, chargedBefore);
      } else
        immutableRecordsCache.put(rid, record);
    }
  }

  public void removeImmutableRecordsOfSamePage(final RID rid) {
    final int bucketId = rid.getBucketId();
    final long pos = rid.getPosition();

    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(bucketId);

    final long pageNum = pos / bucket.getMaxRecordsInPage();

    // FOR IMMUTABLE RECORDS AVOID THAT THEY ARE POINTING TO THE OLD OFFSET IN A MODIFIED PAGE
    immutableRecordsCache.values().removeIf(
        r -> r.getIdentity().getBucketId() == bucketId && r.getIdentity().getPosition() / bucket.getMaxRecordsInPage() == pageNum);
  }

  public void removeRecordFromCache(final RID rid) {
    stampRecord(rid);
    if (updatedRecords != null) {
      final Record removed = updatedRecords.remove(rid);
      if (removed != null && statement != null)
        statement.updatedRemoved(rid, removed);
    }

    if (database.isReadYourWrites()) {
      if (rid == null)
        throw new IllegalArgumentException("Cannot remove record in TX cache because it is not persistent");
      final Record removed = modifiedRecordsCache.remove(rid);
      if (removed != null && statement != null)
        statement.modifiedCacheRemoved(rid, removed);
      immutableRecordsCache.remove(rid);
    }

    removeImmutableRecordsOfSamePage(rid);
  }

  public DatabaseInternal getDatabase() {
    return database;
  }

  /**
   * Sets whether this thread's transactions are written to the WAL, from now on and until changed, whatever the
   * database-wide setting ({@link Database#setUseWAL(boolean)}) says.
   */
  @Override
  public void setUseWAL(final boolean useWAL) {
    this.useWAL = useWAL;
  }

  /**
   * @return this thread's own WAL setting, or {@code null} when it follows the database's. The value to capture to put
   * the thread back exactly as it was found through {@link #setThreadUseWAL(Boolean)}: capturing the effective value
   * instead would pin the thread to it, deaf to a later database-wide change (issue #8352).
   */
  public Boolean getThreadUseWAL() {
    return useWAL;
  }

  /**
   * Sets this thread's own WAL setting; {@code null} makes the thread follow the database's again.
   */
  public void setThreadUseWAL(final Boolean useWAL) {
    this.useWAL = useWAL;
  }

  /**
   * @return this thread's own WAL flush strategy, or {@code null} when it follows the database's. See
   * {@link #getThreadUseWAL()}; {@link #setWALFlush(WALFile.FlushType)} puts it back, {@code null} included.
   */
  public WALFile.FlushType getThreadWALFlush() {
    return walFlush;
  }

  /**
   * Overrides, for THIS transaction only, whether its commit is written to the WAL. See the {@code useWALOverride}
   * field: unlike {@link #setUseWAL(boolean)} it never outlives the transaction it was set in.
   *
   * @param useWAL {@code false} to skip the WAL, {@code true} to force it, {@code null} to go back to the session's
   *               setting
   */
  public void setUseWALForThisTransaction(final Boolean useWAL) {
    this.useWALOverride = useWAL;
  }

  /**
   * @return the per-transaction WAL override, or {@code null} when the session's setting applies
   */
  public Boolean getUseWALForThisTransaction() {
    return useWALOverride;
  }

  /**
   * Makes the space this transaction allocates in a bucket skip the free-space search and append, for THIS transaction
   * only. See the {@code appendOnlyInserts} field. Meant for engine-internal bulk writers that run several concurrent
   * transactions into one bucket: a transaction that appends never fills the room deletes left behind, so a workload
   * that sets it on ordinary updates and deletes grows its files.
   */
  public void setAppendOnlyInserts(final boolean appendOnlyInserts) {
    this.appendOnlyInserts = appendOnlyInserts;
    this.lastAppendedPage = null;
  }

  /**
   * As {@link #setAppendOnlyInserts(boolean)}, for a transaction that is one of a sequence: many small ones would each leave a page
   * almost empty.
   *
   * @param lastAppendedPage the {file id, page number} the transactions of the sequence hand to each other, -1 at the start. They
   *                         run one after the other, never two at once
   */
  public void setAppendOnlyInserts(final int[] lastAppendedPage) {
    this.appendOnlyInserts = true;
    this.lastAppendedPage = lastAppendedPage;
  }

  /** @return the last page the sequence of transactions added to the file, -1 if none: see {@link #setAppendOnlyInserts(int[])} */
  public int getLastAppendedPage(final int fileId) {
    return lastAppendedPage != null && lastAppendedPage[0] == fileId ? lastAppendedPage[1] : -1;
  }

  public void setLastAppendedPage(final int fileId, final int pageNumber) {
    if (lastAppendedPage != null) {
      lastAppendedPage[0] = fileId;
      lastAppendedPage[1] = pageNumber;
    }
  }

  /** @return whether the space this transaction allocates in a bucket is appended, see {@link #setAppendOnlyInserts(boolean)} */
  public boolean isAppendOnlyInserts() {
    return appendOnlyInserts;
  }

  /**
   * Overrides, for THIS transaction only, how long its commit waits for the file locks it needs. See the
   * {@code commitLockTimeout} field.
   *
   * @param timeoutMs milliseconds to wait, {@code 0} or less to wait indefinitely, {@code null} to go back to
   *                  {@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT}
   */
  public void setCommitLockTimeout(final Long timeoutMs) {
    this.commitLockTimeout = timeoutMs;
  }

  /**
   * @return the per-transaction commit lock budget in ms, or {@code null} when the configured one applies
   */
  public Long getCommitLockTimeout() {
    return commitLockTimeout;
  }

  /**
   * Sets the WAL flush strategy of this thread's transactions, from now on and until changed, whatever the
   * database-wide setting ({@link Database#setWALFlush(WALFile.FlushType)}) says; {@code null} makes the thread follow
   * the database's again.
   */
  @Override
  public void setWALFlush(final WALFile.FlushType flush) {
    this.walFlush = flush;
  }

  /**
   * @return whether THIS transaction's commit is written to the WAL: the per-transaction override when one is set,
   * otherwise the session's setting. To save the thread's setting and put it back later, read
   * {@link #getThreadUseWAL()} and restore it through {@link #setThreadUseWAL(Boolean)}: this value may carry a
   * one-transaction override (issue #8129), and {@link #isSessionUseWAL()} resolves the database's setting too, so
   * restoring either would pin the thread to a value it only inherited (issue #8352).
   */
  @Override
  public boolean isUseWAL() {
    final Boolean override = useWALOverride;
    return override != null ? override : isSessionUseWAL();
  }

  /**
   * @return the session's WAL setting, the one {@link #setUseWAL(boolean)} writes, ignoring any per-transaction
   * override. The value to capture when saving the setting to restore it later.
   */
  public boolean isSessionUseWAL() {
    final Boolean thread = useWAL;
    if (thread != null)
      return thread;
    final Boolean database = embedded != null ? embedded.getUseWALSetting() : null;
    if (database != null)
      return database;
    refreshConfiguredDurability();
    return configuredUseWAL;
  }

  /**
   * @return the WAL flush strategy of this transaction: the thread's own when set, otherwise the database's, otherwise
   * the configured one ({@link GlobalConfiguration#TX_WAL_FLUSH})
   */
  @Override
  public WALFile.FlushType getWALFlush() {
    final WALFile.FlushType thread = walFlush;
    if (thread != null)
      return thread;
    final WALFile.FlushType database = embedded != null ? embedded.getWALFlushSetting() : null;
    if (database != null)
      return database;
    refreshConfiguredDurability();
    return configuredWALFlush;
  }

  /**
   * Reads {@link GlobalConfiguration#TX_WAL}, {@link GlobalConfiguration#TX_WAL_FLUSH} and
   * {@link GlobalConfiguration#TX_WAL_GROUP_COMMIT} from the database's configuration again when it changed since they were
   * last read. This context lives as long as its thread works on the database, so the values read when it was built held
   * for every later commit of that thread: {@code ALTER DATABASE `arcadedb.txWalFlush` 1} was stored and read back, and the
   * commits went on without a flush until the database was reopened (issue #15265). One volatile read when nothing changed.
   * <p>
   * Called from the commit path, past the WAL point of no return included, so it never throws: a value that cannot be read
   * (the constructor refuses it, issue #12817) keeps the previous one, reported once per change of the configuration.
   */
  private void refreshConfiguredDurability() {
    final ContextConfiguration configuration = database.getConfiguration();
    final long modification = configuration.getModificationCount();
    if (modification == configuredAtModification)
      return;
    // stored first: a value that cannot be read is reported once, not at every commit until the setting is fixed
    configuredAtModification = modification;
    try {
      final WALFile.FlushType walFlush = WALFile.getWALFlushType(configuration);
      final boolean useWAL = configuration.getValueAsBoolean(GlobalConfiguration.TX_WAL);
      final boolean groupCommit = configuration.getValueAsBoolean(GlobalConfiguration.TX_WAL_GROUP_COMMIT);
      configuredWALFlush = walFlush;
      configuredUseWAL = useWAL;
      configuredGroupCommit = groupCommit;
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot read the WAL settings of database '%s' after a change of its configuration, keeping WAL=%s, flush=%s: %s",
          database.getName(), configuredUseWAL, configuredWALFlush, e.toString());
    }
  }

  /** Releases the explicit and the commit file locks this transaction holds. Idempotent. */
  private void releaseFileLocks() {
    if (explicitLockedFiles != null) {
      database.getTransactionManager().unlockFilesInOrder(explicitLockedFiles, getRequester());
      explicitLockedFiles = null;
    }

    if (lockedFiles != null) {
      database.getTransactionManager().unlockFilesInOrder(lockedFiles, getRequester());
      lockedFiles = null;
    }
  }

  /**
   * Rolls this transaction back with the interrupt flag of the thread CLEARED, and handed back afterwards (#13431), as a 2nd phase is
   * concluded ({@link #concludePhase2}, #10521). The rollback reads files (the dictionary and every modified record are reloaded) and
   * runs the after-completion callbacks, which commit work of their own, and an NIO channel that a thread with the flag set uses is
   * closed under it ({@code ClosedByInterruptException}), for every thread of the database. A thread rolls back with the flag set
   * whenever what it rolls back was cancelled: a session request that failed because it was interrupted (#12805), a terminated
   * statement.
   */
  @Override
  public void rollback() {
    final boolean interrupted = Thread.interrupted();
    try {
      rollbackInternal();
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  private void rollbackInternal() {
    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance()
          .log(this, Level.FINE, "Rollback transaction newPages=%s modifiedPages=%s (threadId=%d)", newPages, modifiedPages,
              Thread.currentThread().threadId());

    // #7931: FIRST, and only from here. The pages this transaction wrote are about to be dropped, so anything its
    // index replay published outside them has to come back with them - and the file locks that make that safe
    // against a concurrent writer of the same index are still held until reset(). Deliberately not in reset():
    // the other non-committed conclusions route through reset() precisely BECAUSE their changes are durable (a
    // failure past the WAL append, a remotely-committed apply), and undoing the index state there would drop
    // effects that recovery is going to replay. Running here is also what stops reset() - reached at the end of
    // this method - from taking the opposite branch and PUBLISHING a deferred replay buffer (#7933): this clears
    // the registrations, so the reset() below finds nothing left to conclude.
    undoIndexReplay();

    if (database.isOpen() && database.getSchema().getDictionary() != null) {
      if (modifiedPages != null) {
        final int dictionaryId = database.getSchema().getDictionary().getFileId();

        for (final PageId pageId : modifiedPages.keySet()) {
          if (dictionaryId == pageId.getFileId()) {
            // RELOAD THE DICTIONARY
            try {
              database.getSchema().getDictionary().reload();
            } catch (final IOException e) {
              // Chain the cause: the reason the dictionary could not be re-read is the only thing that tells a
              // truncated file apart from a permission problem or a closed channel (issue #7141).
              throw new SchemaException(
                  "Error on reloading the schema dictionary of database '" + database.getName() + "' while rolling back: "
                      + e.getMessage(), e);
            }
            break;
          }
        }
      }
    }
    modifiedPages = null;
    newPages = null;
    updatedRecords = null;
    updatedRecordsIndexSnapshot = null;
    updatesOfTriggerBodies = null;
    readonlyValuesOfDeferredWrites = null;

    // #11498: what the commit locks protect is gone from here on - the pages and the index replay were dropped above - so they
    // are released BEFORE the records are reloaded below. A transaction that lost a conflict used to keep every other writer of
    // its files waiting while it re-read each record it touched, a thousand for a bulk insert. The reload reads committed state,
    // as any reader does without a lock. The MERGE reservations go with them, as reset() releases them before the locks.
    endMergedEdges();
    releaseFileLocks();

    // RECORDS CREATED IN THIS TX HAVE NO COMMITTED VERSION TO RELOAD TO: PULL THEM OUT OF THE MODIFIED-RECORDS CACHE SO
    // THE RELOAD LOOP BELOW LEAVES THEIR IN-MEMORY CONTENT INTACT (reload() WOULD WIPE map/buffer), THEN RESET THEIR
    // IDENTITY TO PROVISIONAL SO THE SAME OBJECT CAN BE CLEANLY RE-INSERTED INSTEAD OF UPDATING A MISSING RECORD (#4562).
    for (int i = 0; i < newRecords.size(); i++) {
      final RID rid = newRecords.getIdentity(i);
      if (rid != null)
        modifiedRecordsCache.remove(rid);
    }

    // RELOAD PREVIOUS VERSION OF MODIFIED RECORDS
    if (database.isOpen())
      for (final Record r : modifiedRecordsCache.values())
        try {
          r.reload();
        } catch (final Exception e) {
          // IGNORE EXCEPTION (RECORD DELETED OR TYPE REMOVED)
        }

    newRecords.resetIdentities();

    // Taken before reset(), which drops them, and run once it is done: the work they do is owed whatever the outcome (#10687). Only
    // by the thread that carries the transaction, the one that registered them or the one they were handed to since
    // (transferToCurrentThread(), #12805): a sweep rolling back the transaction of a dead thread runs on a thread that is in the
    // middle of work of its own, and has no business refreshing on the dead thread's behalf
    final Map<String, Runnable> completion = afterCompletionCallbacks;
    final Thread completionOwner = afterCompletionOwner;
    afterCompletionCallbacks = null;
    afterCompletionOwner = null;

    reset();

    if (completion != null) {
      if (completionOwner == Thread.currentThread())
        // With the interrupt flag cleared by rollback() (#12805, #13431): the work owed commits a transaction of its own
        fireOrDefer(null, false, completion);
      else
        LogManager.instance().log(this, Level.INFO,
            "Dropping %d after-completion callback(s) of a transaction rolled back by another thread than the one that carries it: "
                + "the continuous aggregates they would have refreshed catch up at their next refresh",
            null, completion.size());
    }
  }

  /**
   * Registers a callback to be executed after a successful commit. Callbacks fire in registration order.
   * If the transaction is rolled back, callbacks are discarded without firing.
   * Callback exceptions are logged but do not affect the commit or other callbacks.
   */
  public void addAfterCommitCallback(final Runnable callback) {
    if (afterCommitCallbacks == null)
      afterCommitCallbacks = new ArrayList<>();
    afterCommitCallbacks.add(callback);
  }

  /**
   * Registers a post-commit callback only if no callback with the given key has been registered yet
   * in this transaction. Returns true if the callback was registered, false if skipped.
   */
  public boolean addAfterCommitCallbackIfAbsent(final String key, final Runnable callback) {
    if (registeredCallbackKeys == null)
      registeredCallbackKeys = new HashSet<>();
    if (!registeredCallbackKeys.add(key))
      return false;
    if (statement != null)
      statement.callbackKeyAdded(key);
    addAfterCommitCallback(callback);
    return true;
  }

  /**
   * State a component keeps for the life of THIS transaction only, under its own key: released by {@link #reset()},
   * so it is gone after a commit and after a rollback alike, and a retry that begins again starts without it. Pairs
   * with {@link #addAfterCommitCallback(Runnable)} for work that must be published only if the transaction commits
   * (issue #8254: the Redis RAM writes made while a transaction is active).
   *
   * @return the value attached under {@code key}, or null when nothing is
   */
  public Object getAttachment(final String key) {
    return attachments != null ? attachments.get(key) : null;
  }

  /** Attaches {@code value} to this transaction under {@code key}. See {@link #getAttachment(String)}. */
  public void setAttachment(final String key, final Object value) {
    // The statement can take back the corpus counters (see noteCorpusDelta); what else is attached it does not know how to undo
    if (statement != null && !(value instanceof FullTextCorpusDeltas))
      statement.markUnrestorable("the statement attached state to the transaction");
    if (attachments == null)
      attachments = new HashMap<>(4);
    attachments.put(key, value);
  }

  /**
   * {@link #setAttachment(String, Object)} for state that is the same whichever way the statement that attached it ends, so that
   * attaching it does not make the statement one that cannot be taken back (see {@link StatementSavepoint}): a failed statement is
   * rolled back to its savepoint and the attachment stays, which is what the next statement of the transaction has to find. The
   * Cypher transaction clock ({@code datetime.transaction()}) is the case: an instant pinned for the whole transaction (issue
   * #13852). State a statement's failure should undo does not belong here.
   */
  public void setAttachmentOutsideStatements(final String key, final Object value) {
    if (attachments == null)
      attachments = new HashMap<>(4);
    attachments.put(key, value);
  }

  /**
   * Whether the CLIENT opened this transaction - a Postgres {@code BEGIN}, an HTTP {@code /begin}, a Bolt {@code BEGIN},
   * a gRPC {@code BeginTransaction} - and so decides with its own {@code COMMIT} or {@code ROLLBACK} what becomes of every
   * statement it sends meanwhile, as opposed to a transaction a server opened around one request on the client's behalf
   * (issue #10040). An HA replica runs a write sent inside such a transaction locally, in it, instead of forwarding it
   * to the leader as a request of its own that a ROLLBACK could not undo. Released by {@link #reset()}.
   */
  public boolean isClientManaged() {
    return clientManaged;
  }

  /** Makes each write of a UNIQUE key ask the committed index for it at once: see {@link TransactionIndexContext#armEarlyUniqueCheck()}. */
  public void armEarlyUniqueCheck() {
    indexChanges.armEarlyUniqueCheck();
  }

  /** Takes {@link #armEarlyUniqueCheck()} back: see {@link TransactionIndexContext#disarmEarlyUniqueCheck()}. */
  public void disarmEarlyUniqueCheck() {
    indexChanges.disarmEarlyUniqueCheck();
  }

  /** Whether {@link #armEarlyUniqueCheck()} is in force. Released by {@link #reset()} and by {@link #disarmEarlyUniqueCheck()}. */
  public boolean isEarlyUniqueCheckArmed() {
    return indexChanges.isEarlyUniqueCheckArmed();
  }

  /** Declares this transaction opened by the client. See {@link #isClientManaged()}. */
  public void setClientManaged(final boolean clientManaged) {
    this.clientManaged = clientManaged;
  }

  /**
   * Whether a server opened this transaction around one request on the client's behalf, as its auto-commit: the HTTP
   * command handler, the gRPC auto-wrap, the MCP tools, the implicit block of a Postgres pipeline. Neo4j calls it an
   * implicit transaction. So is the auto-commit transaction the openCypher engine opens around one statement with a
   * {@code CALL { ... } IN TRANSACTIONS} when the caller has none, which that subquery commits before each of its batches
   * (issue #13172). Every other transaction belongs to its caller, an embedded {@code begin()} or
   * {@code transaction()} included, and is not one: a {@code CALL { ... } IN TRANSACTIONS} commits its batches on their
   * own and is refused there, since the caller's rollback could not undo them (issue #11588). A transaction the client
   * later declares its own ({@link #isClientManaged()}) stops being implicit. Released by {@link #reset()}.
   */
  public boolean isImplicit() {
    return implicit && !clientManaged;
  }

  /** Declares this transaction opened by a server around one request. See {@link #isImplicit()}. */
  public void setImplicit(final boolean implicit) {
    this.implicit = implicit;
  }

  /**
   * Whether the statements sent inside this transaction are committed or discarded together, as one block, by whoever ends it: a
   * transaction the client opened ({@link #isClientManaged()}), or one a server opened on the client's behalf around several
   * statements its protocol ends as a whole, the implicit block of a Postgres pipeline up to its Sync (issue #13760). An HA replica
   * runs a write sent inside such a transaction in it, instead of forwarding it to the leader as a request of its own that the
   * block's rollback could not undo. Unlike {@link #setClientManaged(boolean)}, declaring a server's block so leaves it
   * {@link #isImplicit() implicit}. Released by {@link #reset()}.
   */
  public boolean isEndedAsOneBlock() {
    return clientManaged || endedAsOneBlock;
  }

  /** Declares a transaction a server opened to end as one block of several statements. See {@link #isEndedAsOneBlock()}. */
  public void setEndedAsOneBlock(final boolean endedAsOneBlock) {
    this.endedAsOneBlock = endedAsOneBlock;
  }

  public boolean hasCallbackKey(final String key) {
    return registeredCallbackKeys != null && registeredCallbackKeys.contains(key);
  }

  /**
   * Registers, under {@code key}, work this transaction owes whether it commits or rolls back (issue #10687): the counterpart of
   * {@link #addAfterCommitCallbackIfAbsent(String, Runnable)} for a change made beside the transaction rather than in it, which a
   * rollback does not take back - a write to a TIMESERIES type commits its own transaction (#7410), and the refresh of the continuous
   * aggregates over the type is owed as unconditionally as the write. Deferred to the end rather than run at once, so that every
   * write of the transaction asks for one run.
   * <p>
   * The callback runs once the transaction has ended - after the after-commit callbacks of a commit, after the record state is
   * restored by a {@link #rollback()} - with no transaction of this context active: work that writes has to begin a transaction of
   * its own. A statement that fails inside the transaction does not take it back: what it wrote beside the transaction stays written.
   * A conclusion that is neither a commit nor a rollback (a commit that failed past its point of no return, or whose WAL flush
   * failed: both fence the database) drops it, and so does a rollback run by another thread than the one that carries the
   * transaction - the registering one, or the one it was handed to with {@link #transferToCurrentThread()} - the sweep of a dead
   * thread. The one that ends a transaction on behalf of its carrier takes it instead, to run it elsewhere
   * ({@link #rollbackTakingOwedCallbacks()}, issue #13430). A commit runs it on the thread that concludes the commit, as it runs
   * the after-commit callbacks. Exceptions are logged and do not affect the outcome of the transaction or the other callbacks; an
   * {@link Error} is not caught, as it is not by the after-commit callbacks.
   *
   * @return true if the callback was registered, false if one is registered under {@code key} already
   */
  public boolean addAfterCompletionCallbackIfAbsent(final String key, final Runnable callback) {
    if (afterCompletionCallbacks == null) {
      afterCompletionCallbacks = new LinkedHashMap<>(4);
      afterCompletionOwner = Thread.currentThread();
    }
    return afterCompletionCallbacks.putIfAbsent(key, callback) == null;
  }

  public boolean hasAfterCompletionCallbackKey(final String key) {
    return afterCompletionCallbacks != null && afterCompletionCallbacks.containsKey(key);
  }

  /**
   * Hands the after-completion callbacks registered so far to the current thread, which carries the transaction from now on: a
   * {@link #rollback()} it runs runs them, as one by the thread that registered them does (issue #12805). For a transaction that
   * moves between threads, the transaction of a protocol session whose every request runs on whichever worker is free: an HTTP
   * session's {@code /rollback} runs on another worker than the {@code INSERT} that registered the refresh of a continuous aggregate
   * as often as not. The thread calls it while it holds the session, so no other thread works on the transaction until it lets go.
   * A rollback by a thread they were not handed to, the sweep of a dead thread's transaction, still drops them.
   */
  public void transferToCurrentThread() {
    if (afterCompletionCallbacks != null)
      afterCompletionOwner = Thread.currentThread();
  }

  /** #15819: refuses a commit that would leave the other side of the edges into linked databases unwritten. */
  private void checkLinkedChangesAreCoordinated() {
    if (linkedChanges != null && !linkedChangesCoordinated)
      throw new TransactionException("The transaction changed edges into a linked database: it has to be committed through the database");
  }

  /**
   * Rolls the transaction back on behalf of the thread that carries it, and hands back the work the transaction owes whichever way
   * it ends instead of running or dropping it (issue #13430). For the one that ends a transaction no thread carries any more: the
   * transaction of a protocol session that expired, was terminated, or whose user is gone, rolled back by a timer or by the thread
   * of another request. The samples such a session wrote to a TIMESERIES type are stored (#7410), so the refresh of the continuous
   * aggregates over the type is owed as it is by any other rollback, but the calling thread is in the middle of work of its own and
   * must not run it: the caller runs what is returned somewhere else, or drops it knowingly.
   * <p>
   * The caller holds the transaction exclusively (the lock of its session), as for {@link #transferToCurrentThread()}: no other
   * thread works on it, and nothing else defers its callbacks. The sweep of a dead thread's transaction does not come here, and
   * still drops them (see {@link #rollback()}).
   *
   * @return the work owed, to run once, or {@code null} when the transaction owed none
   */
  public Runnable rollbackTakingOwedCallbacks() {
    transferToCurrentThread();
    deferCallbacks();
    final Runnable owed;
    try {
      rollback();
    } finally {
      // the deferral ends whatever happened to the rollback: the callbacks are deferred as its last step, so one that failed owes none
      owed = takeDeferredCallbacks();
    }
    return owed;
  }

  /**
   * Registers, under {@code key}, work that has to read what this transaction is about to commit (issue #11937): it runs when the
   * commit starts, on the committing thread, with the transaction still active, so a lookup answers each record as the commit will
   * write it (an after-commit callback can only read the database once other commits may have changed it again). It runs once,
   * whatever statements were taken back since it was registered, and is dropped with a transaction that rolls back. An exception it
   * throws fails the commit, which the caller then rolls back.
   *
   * @return true if the callback was registered, false if one is registered under {@code key} already
   */
  public boolean addBeforeCommitCallbackIfAbsent(final String key, final Runnable callback) {
    if (beforeCommitCallbacks == null)
      beforeCommitCallbacks = new LinkedHashMap<>(4);
    return beforeCommitCallbacks.putIfAbsent(key, callback) == null;
  }

  private void fireBeforeCommitCallbacks() {
    final Map<String, Runnable> callbacks = beforeCommitCallbacks;
    if (callbacks == null)
      return;
    beforeCommitCallbacks = null;
    for (final Runnable callback : callbacks.values())
      callback.run();
  }

  /**
   * Whether this context is running the after-completion callbacks of the transaction that just ended on it. A transaction begun
   * meanwhile must not reuse it (see {@code LocalDatabase.begin()}): the transaction ended inside a failed commit too, whose caller
   * is about to read {@link #getCommitCount()} to tell a retryable failure from a half-committed block (#7916), and a commit of the
   * callback's own counted on this context would read as the latter.
   */
  public boolean isRunningAfterCompletionCallbacks() {
    return runningAfterCompletion;
  }

  private void fireAfterCompletionCallbacks(final Map<String, Runnable> callbacks) {
    runningAfterCompletion = true;
    try {
      for (final Runnable callback : callbacks.values())
        try {
          callback.run();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING, "Error in after-completion callback: %s", e, e.getMessage());
        }
    } finally {
      runningAfterCompletion = false;
    }
  }

  private void resetAndFireCallbacks() {
    // #7667: the single point both commit paths converge on once the commit has actually concluded - commit() for a
    // transaction with nothing to write (phase1 == null), and concludePhase2(committed) for every other one,
    // including the HA path that drives commit1stPhase/commit2ndPhase itself without going through commit().
    // rollback() does not come here, which is the whole point. Bumped before reset() and before the callbacks run,
    // so anything reacting to the commit already observes it.
    ++commitCount;

    final List<Runnable> callbacks = afterCommitCallbacks;
    // They run below, so reset() has no abandonment to owe on their behalf
    afterCommitCallbacks = null;
    // ... and these after them: they are owed by the transaction ending, not by its success (#10687)
    final Map<String, Runnable> completion = afterCompletionCallbacks;
    afterCompletionCallbacks = null;
    afterCompletionOwner = null;
    final boolean commitPointWasReached = commitPointReached;
    final long walSyncTicket = deferredWALSyncTicket;
    // reset() clears the id, which the failure of the flush has to name
    final long committedTxId = txId;
    reset();
    if (walSyncTicket > 0) {
      // Group commit: the locks are released, so the commits arriving now can append while this one waits, and share its
      // flush. Before the callbacks, which are told the transaction is committed
      try {
        awaitDeferredWALSync(walSyncTicket, committedTxId);
      } catch (final RuntimeException e) {
        if (callbacks != null && commitPointWasReached)
          abandonOrderedCallbacks(callbacks, 0);
        // the after-completion callbacks are dropped with them: the failed flush fenced the database, and the work they would begin
        // could only be refused by the fence
        throw e;
      }
    }
    fireOrDefer(callbacks, commitPointWasReached, completion);
  }

  /**
   * From here until {@link #takeDeferredCallbacks()}, whatever ends this transaction, a commit or a rollback, hands back the callbacks
   * it owes instead of running them where it concludes (issue #12251). A callback is work of its own, the refresh of a continuous
   * aggregate or of a materialized view, with a transaction and a commit of its own. The replication layer concludes a commit inside
   * the locks of its commit protocol, which that work must not run under: its commit waits for a schema session in progress, and the
   * session waits for the very locks the commit it runs under holds, until the quorum timeout. The layer defers the callbacks of the
   * commit it drives, and runs them once it has released those locks.
   * <p>
   * The transaction ends exactly as it does without the deferral (its records marked clean, the commit counted, the context released
   * for its next transaction): only the run of what it owes moves. The driver ends the deferral with
   * {@link #takeDeferredCallbacks()}, whatever the outcome of the commit.
   */
  public void deferCallbacks() {
    callbacksDeferred = true;
  }

  /** Whether {@link #deferCallbacks()} is in force: the callbacks this transaction owes are kept for the one that deferred them. */
  public boolean isDeferringCallbacks() {
    return callbacksDeferred;
  }

  /**
   * Ends the deferral of {@link #deferCallbacks()} and hands back what the transaction owed meanwhile: its after-commit callbacks in
   * order, then its after-completion callbacks, as one piece of work to run once. The after-commit ones are owed by a commit only,
   * the after-completion ones by a commit and by a rollback, and an {@link Error} escaping one leaves the others to the rules of
   * {@link #fireCommitCallbacks}, as when they run where the transaction concludes.
   *
   * @return the work to run, or {@code null} when the transaction owed none
   */
  public Runnable takeDeferredCallbacks() {
    callbacksDeferred = false;
    final Runnable owed = deferredCallbacks;
    deferredCallbacks = null;
    return owed;
  }

  /** Runs what a concluded transaction owes where it concludes, or keeps it for {@link #takeDeferredCallbacks()} while deferring. */
  private void fireOrDefer(final List<Runnable> callbacks, final boolean commitPointWasReached, final Map<String, Runnable> completion) {
    if (!callbacksDeferred) {
      fireCommitCallbacks(callbacks, commitPointWasReached, completion);
      return;
    }
    if (callbacks == null && completion == null)
      return;
    // Run by the driver once it has left its locks, on a thread whose flag nothing cleared (#13431): with the flag cleared and handed
    // back, as where the transaction concludes (concludePhase2, rollback()), since the work owed commits a transaction of its own
    final Runnable owed = () -> {
      final boolean interrupted = Thread.interrupted();
      try {
        fireCommitCallbacks(callbacks, commitPointWasReached, completion);
      } finally {
        if (interrupted)
          Thread.currentThread().interrupt();
      }
    };
    final Runnable earlier = deferredCallbacks;
    if (earlier == null)
      deferredCallbacks = owed;
    else
      // a driver can end one transaction twice, a commit whose last step failed and was rolled back: both are owed, in the order they ended
      deferredCallbacks = () -> {
        try {
          earlier.run();
        } finally {
          owed.run();
        }
      };
  }

  /** Runs what a concluded commit owes: its after-commit callbacks in order, then its after-completion callbacks. */
  private void fireCommitCallbacks(final List<Runnable> callbacks, final boolean commitPointWasReached,
      final Map<String, Runnable> completion) {
    try {
      if (callbacks != null) {
        int next = 0;
        try {
          while (next < callbacks.size()) {
            final Runnable callback = callbacks.get(next++);
            try {
              callback.run();
            } catch (final Exception e) {
              LogManager.instance().log(this, Level.WARNING, "Error in post-commit callback: %s", e, e.getMessage());
            }
          }
        } finally {
          // An Error escaped a callback: the ones after it will not run, and an ordered one would hold back the others queued behind it
          if (commitPointWasReached && next < callbacks.size())
            abandonOrderedCallbacks(callbacks, next);
        }
      }
    } finally {
      // the transaction is committed and durable here: an Error escaping an after-commit callback still propagates, but does not cost
      // the work owed by the transaction ending
      if (completion != null)
        fireAfterCompletionCallbacks(completion);
    }
  }

  /**
   * Tells the ordered after-commit callbacks (issue #10249) that this transaction holds every lock it needs and can no longer
   * be refused: called right before its pages are published, so two transactions that conflict reach it one after the other.
   */
  private void reachCommitPoint() {
    final List<Runnable> callbacks = afterCommitCallbacks;
    if (callbacks == null)
      return;
    for (final Runnable callback : callbacks)
      if (callback instanceof OrderedAfterCommitCallback ordered) {
        commitPointReached = true;
        try {
          ordered.onCommitPoint();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING, "Error taking the commit order of a post-commit callback: %s", e, e.getMessage());
        }
      }
  }

  /**
   * Tells the ordered after-commit callbacks that this transaction's pages are published, while it still holds its locks (issue
   * #12720, see {@link OrderedAfterCommitCallback#onPublished()}). Only once the commit point was reached: the callbacks of a
   * transaction that never took a place have nothing to hand over before they run.
   */
  private void reachPublication() {
    final List<Runnable> callbacks = afterCommitCallbacks;
    if (callbacks == null || !commitPointReached)
      return;
    for (final Runnable callback : callbacks)
      if (callback instanceof OrderedAfterCommitCallback ordered)
        try {
          ordered.onPublished();
        } catch (final Exception e) {
          LogManager.instance()
              .log(this, Level.WARNING, "Error telling a post-commit callback its transaction is published: %s", e, e.getMessage());
        }
  }

  /**
   * Waits for the WAL flush a group commit owes this transaction. A failed flush leaves a transaction that other
   * transactions may already read but that is not durable, so the database is fenced: it must be closed and reopened, and
   * recovery replays what reached the disk.
   */
  private void awaitDeferredWALSync(final long walSyncTicket, final long committedTxId) {
    try {
      database.getTransactionManager().awaitWALDurable(walSyncTicket);
    } catch (final IOException e) {
      if (database.getEmbedded() instanceof LocalDatabase localDatabase)
        localDatabase.fenceForRecovery("the WAL flush of tx " + committedTxId + " failed after its pages were published", e);
      throw new TransactionException("Transaction " + committedTxId + " was applied but its WAL could not be flushed to disk", e);
    }
  }

  private void abandonOrderedCallbacks(final List<Runnable> callbacks, final int from) {
    for (int i = from; i < callbacks.size(); i++)
      if (callbacks.get(i) instanceof OrderedAfterCommitCallback ordered)
        try {
          ordered.onAbandoned();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING, "Error abandoning the commit order of a post-commit callback: %s", e, e.getMessage());
        }
  }

  /**
   * The commits published when this transaction began ({@link com.arcadedb.engine.TransactionManager#getPublishedCommits()}). A
   * record this transaction reached through the graph and finds gone when it reads it was deleted by a concurrent commit if a
   * commit was published since, and was already missing otherwise (issue #11713, see {@link DatabaseInternal#lookupThroughGraph}).
   */
  public long getPublishedCommitsAtBegin() {
    return publishedCommitsAtBegin;
  }

  /**
   * How many of the commits published since this transaction began were transactions nested in it, on its own thread: a name the
   * dictionary registers for a record this transaction saves is one. They are not concurrent with it, and a record it reached
   * through the graph and finds gone is not a conflict because of them (issue #11713).
   */
  public long getNestedPublications() {
    return nestedPublications;
  }

  /** Counts this commit's publication in every transaction it is nested in, see {@link #getNestedPublications()}. */
  private void countPublicationInEnclosingTransactions() {
    final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (current == null || current.transactions.size() < 2)
      return;
    for (final TransactionContext enclosing : current.transactions)
      if (enclosing != this && enclosing.isActive())
        ++enclosing.nestedPublications;
  }

  /**
   * The identity of this transaction among every transaction begun in this JVM (issue #8610), or -1 when it is not
   * active. A vertex read inside a transaction remembers it, which is what tells a read made in THIS transaction from a
   * vertex held across transactions.
   */
  public long getBeginSequence() {
    return isActive() ? beginSequence : -1;
  }

  /**
   * The position of the replication log this node had applied when the transaction began, or {@code -1} when unknown
   * (issue #8686). A transaction stages its index changes as its records are saved, against the schema this node holds
   * at that moment, so the position at begin is a lower bound of the schema the whole transaction was prepared under.
   */
  public long getReplicationBasePosition() {
    return replicationBasePosition;
  }

  public void setReplicationBasePosition(final long replicationBasePosition) {
    this.replicationBasePosition = replicationBasePosition;
  }

  public void assureIsActive() {
    if (!isActive())
      throw new TransactionException("Transaction not begun");
  }

  /**
   * Refuses, with the retryable conflict the caller already knows how to handle, an update computed from a record
   * image that is no longer the committed one (#6950).
   * <p>
   * A record's page is put under the commit-time MVCC check when the record is TAKEN for update - not when its
   * content was read. Under the default READ_COMMITTED isolation a read caches no page in the transaction (see
   * {@link #getPage(PageId, int)}), so a commit landing between the read and the pin hands the pin the NEWER
   * version: the version check then has nothing left to refuse, and the read-modify-write is applied on top of a
   * value it never saw. That is a SILENTLY lost update - no exception for either writer, so no retry loop can help -
   * and it is what handed two writers the same range in the counter-document (hi-lo / sequence emulation) pattern.
   * Comparing the image the update is diffed against with the slot the pin just loaded is what tells a stale
   * read-modify-write from a good one, at RECORD granularity, so a concurrent write to another slot of the same page
   * stays the false conflict it is.
   * <p>
   * Only for a {@link MutableDocument}: its buffer is the pre-update image by construction - properties are overlaid
   * on a map and the buffer is left alone, which is exactly what {@code LocalDatabase.getOriginalDocument} relies on
   * to diff the indexes. An edge segment, by contrast, is mutated IN PLACE before it is handed to
   * {@code updateRecord}, so its buffer is the image being WRITTEN rather than the one that was read: comparing it
   * would refuse every edge append. Concurrency on those chunks is owned by the commutative edge-append merge.
   *
   * @param recordPage the page just pinned for {@code rid}, or {@code null} when the RID could not name one.
   */
  public static void checkRecordIsStillTheOneRead(final LocalBucket bucket, final RID rid, final BasePage recordPage,
      final Record record) {
    if (recordPage == null || !(record instanceof MutableDocument document))
      return;

    // THE STORED IMAGE, NOT THE CONTENT AN AFTER-READ LISTENER RETURNED FOR THE RECORD: THE SLOT NEVER HELD THAT (#12579)
    final Binary readImage = document.getStoredBuffer();
    if (readImage != null && bucket.hasRecordChangedSinceRead(rid, recordPage, readImage))
      throw new ConcurrentModificationException("Record " + rid + " was modified by a concurrent transaction between "
          + "its read and its update. Please retry the operation");
  }

  /**
   * {@link #checkRecordIsStillTheOneRead} for an update that waits for the commit. A record that is gone from the page is refused here
   * and not at the commit: a record this transaction inserts can take its slot in between, and the commit would write the update of the
   * deleted record over it. So is one a concurrent commit created on a page this transaction already held (#12644): its copy of the page
   * has no slot to write it through, and the slot is free for an insert as soon as another commit deletes the record.
   */
  private static void checkQueuedUpdate(final LocalBucket bucket, final RID rid, final BasePage recordPage, final Record record) {
    if (recordPage != null && !bucket.holdsRecordAt(rid, recordPage))
      throw new ConcurrentModificationException("Record " + rid + " updated in transaction was " + (bucket.isRecordHiddenByOwnPageImage(rid) ?
          "created by a concurrent transaction after this one took its page" :
          "deleted by a concurrent transaction") + ". Please retry the operation");
    checkRecordIsStillTheOneRead(bucket, rid, recordPage, record);
  }

  /**
   * Queues a record for the deferred write performed by {@link #commit1stPhase()}.
   * <p>
   * A dropped write (see {@code false} below) leaves two traces, both deliberate. {@code onBeforeUpdate} has already
   * fired by the time {@code LocalDatabase.updateRecord} reaches here, so a listener sees a "before" with no matching
   * "after" - the write genuinely did not happen, and the caller is told so by the return value rather than by an
   * exception. And the record keeps its dirty flag, because only the commit clears it, over {@code
   * modifiedRecordsCache}, which the delete already emptied of this RID. Neither matters for a record that no longer
   * exists, and clearing the flag would claim a write that was never persisted.
   *
   * @return {@code false} when this same transaction has already deleted the record, so nothing was queued and the
   * caller must skip the rest of the update (index maintenance, after-update events) too; {@code true} otherwise.
   */
  public boolean addUpdatedRecord(final Record record) throws IOException {
    final RID rid = record.getIdentity();
    // #9070: the transaction's own write is what it reads from now on, never the snapshot of the chain it read before
    forgetSnapshotChunkChain(rid);

    // #7149: the delete wins. A record this transaction already deleted cannot exist at commit, so a write to it
    // can never be observed - exactly as the symmetric order already behaves, where removeRecordFromCache() drops
    // an update queued BEFORE the delete. Queueing it instead makes commit1stPhase find the record missing and
    // raise a ConcurrentModificationException blaming a concurrent transaction that never existed. That lie is
    // expensive as well as wrong: it is a NeedRetryException, so the caller re-runs the whole command
    // 'arcadedb.txRetries' times against a state that can never change, and a Bolt client is finally told
    // Neo.TransientError.Transaction.DeadlockDetected for a single-client statement. The commit-time arm stays for
    // what it was written for (#4959): a delete by a genuinely CONCURRENT transaction, which no local state shows.
    if (deletedRecordsInTx.contains(rid))
      return false;

    noteBucketWritten(rid.getBucketId());

    // #8610: modify() reloaded this record because a concurrent transaction committed a change to it after this
    // transaction read it; assigning properties now would write values computed from the older read over that change. A
    // change to a vertex edge lists only (edge creation) assigns no property and goes through.
    if (staleReadCheck && record instanceof MutableDocument document && document.isBasedOnStaleRead() && document.arePropertiesAssigned())
      throw new ConcurrentModificationException("Record " + rid + " was modified by a concurrent transaction after it was "
          + "read in this transaction. Please retry the operation");

    noteWhoQueuesTheUpdate(rid);

    if (updatedRecords == null)
      updatedRecords = new HashMap<>();

    // #10929: a vertex's edge-list heads are the transaction's, not the handle's. A copy taken before an edge was appended
    // through another handle would write back the heads it was copied with and unlink every edge appended since.
    if (record instanceof MutableVertex vertex) {
      final Record held = updatedRecords.get(rid);
      vertex.adoptEdgeListHeadsOf(held != null ? held : modifiedRecordsCache.get(rid));
    }

    // Asked before the record is accounted again: it can be the very instance that is queued already
    final Record queued = updatedRecords.get(rid);
    final int chargedBefore = TransactionHeap.chargedOf(queued);
    if (!database.isReadYourWrites())
      // With read-your-writes on it is accounted with the record cache, below
      chargeRecord(record, queued, true);

    final Record previousQueued = updatedRecords.put(rid, record);
    if (statement != null)
      statement.updatedPut(rid, previousQueued, record, chargedBefore);
    if (previousQueued == null) {
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
      final MutablePage recordPage = bucket.fetchPageInTransaction(rid);
      // #8985: BEFORE the read image is compared with what the pin loaded, so a change to the part of the record that
      // lives off the page is either seen by that comparison or by the commit's comparison with this value, never
      // by neither.
      final long fingerprint = bucket.offPageContentFingerprint(rid, recordPage, slotMerge);
      try {
        checkQueuedUpdate(bucket, rid, recordPage, record);
      } catch (final ConcurrentModificationException e) {
        if (isEdgeListOnlyWrite(record) && bucket.holdsRecordAt(rid, recordPage)) {
          // #11498: a vertex whose edge-list head this transaction moved, and nothing else: the commit merges the move onto
          // whatever the concurrent transaction committed (mergeEdgeListHeads), and refuses it there if that is not possible
          if (staleEdgeListWrites == null)
            staleEdgeListWrites = new RidHashSet();
          staleEdgeListWrites.add(rid);
        } else {
          // The transaction is doomed either way, but a caller that swallows the conflict and commits anyway must not
          // find this record still queued for a write it never got to make.
          updatedRecords.remove(rid);
          if (statement != null)
            statement.updatedRemoved(rid, record);
          throw e;
        }
      }
      // #6129, #6141: same moment, and the same reason, as the page pinned right above - it is the view of the record
      // this update is based on. The pin covers the record's own slot and nothing else, so a record that keeps content
      // on another page (the chunk chain of a multi-page record past its head, the content record behind a placeholder
      // pointer) has that part covered by nothing: the write reaches it at commit, on a page loaded fresh under the
      // lock, which no version check can ever refuse. The fingerprint is what lets the commit tell whether it is still
      // updating the record it read.
      if (fingerprint != LocalBucket.NO_OFF_PAGE_FINGERPRINT) {
        if (offPageFingerprints == null)
          offPageFingerprints = new HashMap<>();
        final Long previousFingerprint = offPageFingerprints.put(rid, fingerprint);
        if (statement != null)
          statement.offPageFingerprintChanged(rid, previousFingerprint);
      }
    }
    updateRecordInCache(record, true);
    removeImmutableRecordsOfSamePage(record.getIdentity());
    return true;
  }

  /**
   * Whether the write of {@code record} can be merged by the commit onto a concurrent change of the same vertex (issue #11498): a
   * vertex that carries no property of this transaction, so what it writes is its edge-list heads.
   */
  private boolean isEdgeListOnlyWrite(final Record record) {
    return slotMerge && !edgeListHeadMergeRefused && record instanceof MutableVertex vertex && !vertex.arePropertiesAssigned();
  }

  /**
   * An update made by the body of a trigger is checked here against the creator of the trigger, an edge list too, and is written at the
   * commit as that user, whoever commits. One the transaction had already queued stays with who queued it first, and one the
   * transaction makes again out of a body goes back to the user who commits: what that user wrote is always checked against them.
   */
  private void noteWhoQueuesTheUpdate(final RID rid) {
    if (database.getSecurity() == null)
      return;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser user = context != null ? context.getCurrentUser() : null;
    if (CreatorScope.isOfTrigger(user)) {
      database.checkPermissionsOnFile(rid.getBucketId(), SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
      if (!isUpdateQueued(rid)) {
        if (updatesOfTriggerBodies == null)
          updatesOfTriggerBodies = new HashMap<>();
        final SecurityDatabaseUser previous = updatesOfTriggerBodies.put(rid, user);
        if (statement != null)
          statement.updateUserChanged(rid, previous);
      }
    } else if (updatesOfTriggerBodies != null) {
      final SecurityDatabaseUser previous = updatesOfTriggerBodies.remove(rid);
      if (previous != null && statement != null)
        statement.updateUserChanged(rid, previous);
    }
  }

  /** Runs a step of the commit about the update queued for {@code rid} as the user {@link #noteWhoQueuesTheUpdate} noted, if any. */
  private <T> T asWhoQueuedTheUpdate(final RID rid, final Callable<T> step) throws IOException {
    final SecurityDatabaseUser user = updatesOfTriggerBodies != null ? updatesOfTriggerBodies.get(rid) : null;
    final DatabaseContext.DatabaseContextTL context = user != null ? DatabaseContext.INSTANCE.getContext(database.getDatabasePath()) : null;
    final SecurityDatabaseUser previous = user != null ? context.getCurrentUser() : null;
    if (user != null)
      context.setCurrentUser(user);
    try {
      return step.call();
    } catch (final RuntimeException | IOException e) {
      throw e;
    } catch (final Exception e) {
      throw new TransactionException("Error on writing the record " + rid, e);
    } finally {
      if (user != null)
        context.setCurrentUser(previous);
    }
  }

  private void writeQueuedUpdate(final RID queuedAs, final Record record) throws IOException {
    if (updatesOfTriggerBodies == null)
      database.updateRecordNoLock(record, false);
    else
      asWhoQueuedTheUpdate(queuedAs, () -> {
        database.updateRecordNoLock(record, false);
        return null;
      });
  }

  /**
   * Whether {@code record} is the very instance {@link #addUpdatedRecord(Record)} queued for the commit: what is set on it is what the
   * commit writes, which is not the case for a copy of the same record.
   */
  public boolean isQueuedInstance(final Record record) {
    final RID rid = record.getIdentity();
    return rid != null && updatedRecords != null && updatedRecords.get(rid) == record;
  }

  /** Whether {@link #addUpdatedRecord(Record)} has already queued a deferred write for this RID in this transaction. */
  public boolean isUpdateQueued(final RID rid) {
    return updatedRecords != null && updatedRecords.containsKey(rid);
  }

  /**
   * Returns the snapshot of the last in-transaction indexed state for the given record, or {@code null} if the
   * record has not yet been updated in this transaction. Used by {@code updateRecord} so that a second (or later)
   * update of the same record diffs its index change against the previous in-transaction value rather than the
   * committed buffer (issue #4935).
   */
  public Document getLastIndexedSnapshot(final RID rid) {
    return updatedRecordsIndexSnapshot == null ? null : updatedRecordsIndexSnapshot.get(rid);
  }

  /**
   * Remembers the value a write of {@code rid} gave to the READONLY property {@code name} while its check was deferred (issue #12612).
   */
  void setReadonlyValueOfDeferredWrite(final RID rid, final String name, final Object value) {
    if (readonlyValuesOfDeferredWrites == null)
      readonlyValuesOfDeferredWrites = new HashMap<>();
    readonlyValuesOfDeferredWrites.computeIfAbsent(rid, k -> new HashMap<>()).put(name, value);
  }

  /**
   * Whether {@code value} is the one a write of {@code rid} gave to the READONLY property {@code name} in this transaction while its
   * check was deferred (issue #12612): that write completed the creation of the record, so holding its value alters nothing.
   */
  boolean isReadonlyValueOfDeferredWrite(final RID rid, final String name, final Object value) {
    if (readonlyValuesOfDeferredWrites == null)
      return false;
    final Map<String, Object> values = readonlyValuesOfDeferredWrites.get(rid);
    return values != null && values.containsKey(name) && DocumentValidator.sameReadonlyValue(value, values.get(name));
  }

  public void setLastIndexedSnapshot(final RID rid, final Document snapshot) {
    if (updatedRecordsIndexSnapshot == null)
      updatedRecordsIndexSnapshot = new HashMap<>();
    final Document previous = updatedRecordsIndexSnapshot.put(rid, snapshot);
    if (statement != null)
      statement.indexSnapshotChanged(rid, previous);
  }

  /**
   * Used to determine if a page has been already loaded. This is important for isolation.
   */
  public boolean hasPageForRecord(final PageId pageId) {
    if (modifiedPages != null)
      if (modifiedPages.containsKey(pageId))
        return true;

    if (newPages != null)
      if (newPages.containsKey(pageId))
        return true;

    return immutablePages.containsKey(pageId);
  }

  /**
   * The page this transaction already holds for {@code pageId} (its own modified or new copy, or the immutable one
   * pinned by {@code REPEATABLE_READ}), or null when the transaction holds none. Never reaches the page manager.
   */
  public BasePage getPinnedPage(final PageId pageId) {
    return getPageHeldByTransaction(pageId);
  }

  /** Whether {@link #getPinnedPage} can answer a page at all: spares a caller the page id when the transaction holds none. */
  public boolean holdsPages() {
    return !immutablePages.isEmpty() || modifiedPages != null && !modifiedPages.isEmpty() || newPages != null && !newPages.isEmpty();
  }

  /**
   * Releases an immutable page pinned by {@code REPEATABLE_READ} so the next {@link #getPage} pins the newest committed
   * copy. Only for a page no earlier read of this transaction relied on: a multi-page record read that pinned it itself
   * and found it torn by a concurrent commit (#9070). The transaction's own modified and new pages are never released.
   */
  public void unpinPage(final PageId pageId) {
    // Only the immutable pin: a modified or new copy of the same page is what getPage answers first anyway, and stays
    immutablePages.remove(pageId);
  }

  /**
   * The (page, version) pairs a multi-page record was assembled from the last time this transaction validated it, or
   * null when it never did (#9070). See {@link #setSnapshotChunkChain}. An EMPTY array means the record was read from pages
   * not all pinned (#9620): it was read in this transaction, but there is no chain to compare a later read with, so it
   * matches none.
   */
  public long[] getSnapshotChunkChain(final RID rid) {
    return snapshotChunkChains == null ? null : snapshotChunkChains.get(rid);
  }

  /**
   * Records that the chain of the multi-page record {@code rid}, read from the pinned pages listed as (page, version)
   * pairs, was validated as one committed state, so a later read from the very same images is the transaction's
   * snapshot of the record even after a concurrent commit rewrote it (#9070).
   */
  public void setSnapshotChunkChain(final RID rid, final long[] pagesAndVersions) {
    if (snapshotChunkChains == null)
      snapshotChunkChains = new HashMap<>();
    snapshotChunkChains.put(rid, pagesAndVersions);
  }

  /**
   * The content a multi-page record was served with at its first read in this transaction, when that read could not be
   * assembled from the pages the transaction holds (#9620), or null. See {@link #setSnapshotRecordContent}.
   */
  public byte[] getSnapshotRecordContent(final RID rid) {
    return snapshotRecordContents == null ? null : snapshotRecordContents.get(rid);
  }

  /**
   * Records the content a multi-page record was served with at its first read in this transaction, assembled from the
   * newest committed images because a page of its chain was pinned by the read of another record before a concurrent
   * commit rewrote it (#9620). The pages stay as they are, so the reads that pinned them stay repeatable, and every later
   * read of this record answers this content.
   * <p>
   * The content is held until the transaction ends, like the pages it pins: a REPEATABLE_READ transaction that reads many
   * large records this way holds each of them once. Refusing the read instead, which is what bounded it before, is the
   * failure this exists to remove.
   */
  public void setSnapshotRecordContent(final RID rid, final byte[] content) {
    if (snapshotRecordContents == null)
      snapshotRecordContents = new HashMap<>();
    snapshotRecordContents.put(rid, content);
  }

  /**
   * The committed record count of bucket {@code bucketId} this transaction counts from: under {@code REPEATABLE_READ} the
   * value the first count of the bucket in the transaction read, kept until the transaction ends, so a second
   * {@code count(*)} repeats the first as a second read of a page does (#10712); under {@code READ_COMMITTED}
   * {@code committedNow} itself. The transaction's own pending delta is not part of it: the caller adds it, so the
   * transaction always counts its own writes.
   */
  public long getRepeatableCommittedCount(final int bucketId, final long committedNow) {
    // ONLY INSIDE A TRANSACTION: THE CONTEXT OUTLIVES ITS TRANSACTION AND KEEPS ITS LEVEL, AND A COUNT BETWEEN TWO
    // TRANSACTIONS MUST NOT PIN A VALUE THE NEXT ONE WOULD START FROM (#12789: THE SAME PREDICATE AS THE PAGE PINS)
    if (!isRepeatableRead())
      return committedNow;
    if (snapshotBucketCounts == null)
      snapshotBucketCounts = new LongLongHashMap(SMALL_PER_FILE_MAP);
    // Long.MIN_VALUE, NOT -1, FOR "NOT PINNED": A DRIFTED COUNTER CAN BE NEGATIVE, AND IT MUST BE PINNED LIKE ANY OTHER VALUE
    final long pinned = snapshotBucketCounts.get(bucketId, Long.MIN_VALUE);
    if (pinned != Long.MIN_VALUE)
      return pinned;
    snapshotBucketCounts.put(bucketId, committedNow);
    return committedNow;
  }

  /** Drops the snapshot of a multi-page record this transaction writes or deletes (#9070, #9620). */
  private void forgetSnapshotChunkChain(final RID rid) {
    if (rid == null)
      return;
    final long[] chain = snapshotChunkChains != null ? snapshotChunkChains.remove(rid) : null;
    final byte[] content = snapshotRecordContents != null ? snapshotRecordContents.remove(rid) : null;
    if (statement != null && (chain != null || content != null))
      statement.snapshotForgotten(rid, chain, content);
  }

  /** The statement that wrote or deleted the record was taken back: later reads answer what the earlier ones did (#15897). */
  void restoreSnapshot(final RID rid, final long[] chain, final byte[] content) {
    if (chain != null)
      setSnapshotChunkChain(rid, chain);
    if (content != null)
      setSnapshotRecordContent(rid, content);
  }

  /**
   * Looks for the page in the TX context first, then delegates to the database.
   */
  public BasePage getPage(final PageId pageId, final int size) throws IOException {
    final BasePage page = getPageHeldByTransaction(pageId);
    return page != null ? page : getPageNotHeld(pageId, size);
  }

  /**
   * {@link #getPage(PageId, int)} for a caller that has just been told by {@link #getPinnedPage(PageId)} that the transaction
   * holds no page for {@code pageId}: the page is read as {@code getPage} reads it on that miss, without asking the
   * transaction's page maps a second time. A record read asks first, once per record (#9070), so it would pay that lookup twice
   * on every record otherwise (#11007).
   */
  public BasePage getPageNotHeld(final PageId pageId, final int size) throws IOException {
    // NOT FOUND, DELEGATES TO THE DATABASE
    final BasePage page = database.getPageManager().getImmutablePage(pageId, size, false, true);

    if (page != null && isRepeatableRead()) {
      // #5976: the component's OWN page count (bumped synchronously at commit time, see
      // PaginatedComponent.updatePageCount()) is the authoritative "does this page exist" answer - unlike
      // PaginatedComponentFile.getTotalPages() (physical on-disk file size), which lags behind a committed
      // page until the async flush thread actually writes it. Using the physical size here made a just-
      // committed, not-yet-flushed page look "new", so it was never cached into immutablePages: a later
      // Record.modify() on that same record then saw hasPageForRecord() return false, forced an
      // unnecessary reload(), and re-fired AfterRecordReadListener re-entrantly on the same record.
      // getFileByIdIfExists(), NOT getFileById(): the latter throws SchemaException on an unregistered id
      // instead of returning null, which would turn the "not cacheable, don't blow up the read" fallback
      // below into a hard failure on this read path instead (code review on #6013). The cast is safe
      // because PaginatedComponent is the only direct subclass of Component in the codebase.
      final PaginatedComponent component = (PaginatedComponent) database.getSchema().getFileByIdIfExists(pageId.getFileId());
      final boolean isNewPage = component == null || pageId.getPageNumber() >= component.getReadablePageCount();
      if (!isNewPage) {
        // CACHE THE IMMUTABLE PAGE ONLY IF IT IS NOT NEW
        immutablePages.put(pageId, (ImmutablePage) page);
        if (pinJournal != null)
          pinJournal.add(pageId);
      }
    }

    return page;
  }

  /**
   * {@link #getPage(PageId, int)} for a reader that reads the page only at absolute positions ({@code readInt}, {@code readLong},
   * {@code readShort}, {@code readByte}, {@code slice()}, {@code getPageId()}), as an index lookup does (#10654). A page the
   * transaction holds is answered as {@code getPage} answers it. On a {@code READ_COMMITTED} miss the answer is the page cache's
   * shared view of the page, the one every thread reads, instead of a new {@code ImmutablePage}, {@code Binary} and buffer per
   * call: {@code getPage} keeps nothing on that path either, so the reader sees the same bytes. {@code REPEATABLE_READ} goes
   * through {@code getPage}, because the page it returns is the one the transaction keeps and hands to every later
   * {@code getPage}, whose caller may move its buffer position.
   */
  public BasePage getPageForAbsoluteReads(final PageId pageId, final int size) throws IOException {
    if (isRepeatableRead())
      return getPage(pageId, size);

    final BasePage page = getPageHeldByTransaction(pageId);
    return page != null ? page : database.getPageManager().getSharedImmutablePage(pageId, size);
  }

  /**
   * {@link #getPageForAbsoluteReads} for a reader that keeps nothing of the page, nor a view of it, past the read it is part of: a scan
   * may then use the memory of the page again (issue #16310).
   */
  public BasePage getPageForTransientReads(final PageId pageId, final int size) throws IOException {
    if (isRepeatableRead())
      return getPage(pageId, size);

    final BasePage page = getPageHeldByTransaction(pageId);
    return page != null ? page : database.getPageManager().getSharedPageForTransientReads(pageId, size);
  }

  /** {@link #getPageForTransientReads} for a page the caller knows the transaction does not hold, see {@link #getPinnedPage}. */
  public BasePage getPageNotHeldForTransientReads(final PageId pageId, final int size) throws IOException {
    return isRepeatableRead() ?
        getPageNotHeldForAbsoluteReads(pageId, size) :
        database.getPageManager().getSharedPageForTransientReads(pageId, size);
  }

  /**
   * {@link #getPageForAbsoluteReads} for a page that is NEVER pinned, whatever the isolation level: a page the transaction wrote
   * is answered as {@code getPageForAbsoluteReads} answers it, any other is the newest committed version of the page, and a
   * {@code REPEATABLE_READ} transaction keeps nothing of it (issue #13050).
   * <p>
   * It is for the one page of a component that is rewritten in place to publish a new state of pages that do not change, as the
   * header page of a compacted LSM-tree file is by every incremental compaction round: the series it names are written once,
   * and the page that names them moves on. Pinned, the page ties the transaction to the state of the first read, while the rest
   * of the index (the mutable file a compaction swaps in as a new file, never pinned) is read as of now, and the two never
   * coexisted: an entry the round moved from the mutable file into a new series is in neither. The pages the header names stay
   * pinned like any other.
   */
  public BasePage getPageForAbsoluteReadsNeverPinned(final PageId pageId, final int size) throws IOException {
    BasePage page = null;

    if (modifiedPages != null)
      page = modifiedPages.get(pageId);

    if (page == null && newPages != null)
      page = newPages.get(pageId);

    return page != null ? page : database.getPageManager().getSharedImmutablePage(pageId, size);
  }

  /**
   * {@link #getPageNotHeld(PageId, int)} for a reader that reads the page only at absolute positions, as
   * {@link #getPageForAbsoluteReads} is to {@link #getPage}: a record read that has just been told by
   * {@link #getPinnedPage(PageId)} that the transaction holds no page for {@code pageId} gets the page cache's shared view on a
   * {@code READ_COMMITTED} miss, instead of a new {@code ImmutablePage}, {@code Binary} and buffer per record (issue #10820).
   * {@code REPEATABLE_READ} reads as {@code getPageNotHeld} does, which keeps the page for the rest of the transaction.
   */
  public BasePage getPageNotHeldForAbsoluteReads(final PageId pageId, final int size) throws IOException {
    if (isRepeatableRead())
      return getPageNotHeld(pageId, size);
    return database.getPageManager().getSharedImmutablePage(pageId, size);
  }

  /**
   * The page this transaction holds for {@code pageId}, looked up in the order both {@link #getPage} and
   * {@link #getPageForAbsoluteReads} rely on: modified, new, then the immutable pages it keeps. {@code null} when it holds none.
   */
  private BasePage getPageHeldByTransaction(final PageId pageId) {
    BasePage page = null;

    if (modifiedPages != null)
      page = modifiedPages.get(pageId);

    if (page == null && newPages != null)
      page = newPages.get(pageId);

    if (page == null)
      page = immutablePages.get(pageId);

    return page;
  }

  /**
   * If the page is not already in transaction tx, loads from the database and clone it locally.
   */
  public MutablePage getPageToModify(final PageId pageId, final int pageSize, final boolean isNew) throws IOException {
    if (!isActive())
      throw new TransactionException("Transaction not active");

    MutablePage page = modifiedPages != null ? modifiedPages.get(pageId) : null;
    if (page == null) {
      if (newPages != null)
        page = newPages.get(pageId);

      if (page == null) {
        chargeHeap(pageSize);
        // IF AVAILABLE REMOVE THE PAGE FROM IMMUTABLE PAGES TO KEEP ONLY ONE PAGE IN RAM
        final ImmutablePage loadedPage = immutablePages.remove(pageId);
        if (loadedPage == null) {
          // NOT FOUND, DELEGATES TO THE DATABASE
          // only the copy of the very page the rebase dropped takes its array, see spareBuffer
          final byte[] spare;
          if (spareBuffer != null && pageId.equals(spareBufferPageId)) {
            spare = spareBuffer;
            spareBuffer = null;
            spareBufferPageId = null;
          } else
            spare = null;
          page = database.getPageManager().getMutablePage(pageId, pageSize, isNew, true, spare);
        } else
          page = loadedPage.modify();

        if (isNew)
          newPages.put(pageId, page);
        else
          modifiedPages.put(pageId, page);
        stampFile(pageId.getFileId());

        // A page the statement brings into the transaction is dropped to take the statement back; the pinned one it replaced is given back
        if (statement != null)
          statement.pageAdded(page, isNew, loadedPage);
        return page;
      }
    }
    // A page the transaction already held: the statement journals the bytes it is about to overwrite
    if (statement != null)
      statement.touchPage(page);
    return page;
  }

  /**
   * Puts the page in the TX modified pages.
   */
  public MutablePage getPageToModify(final BasePage page) throws IOException {
    if (!isActive())
      throw new TransactionException("Transaction not active");

    final PageId pageId = page.getPageId();
    final boolean isNew = newPages.containsKey(pageId);
    if (!isNew && !modifiedPages.containsKey(pageId))
      chargeHeap(page.getPhysicalSize());

    final MutablePage mutablePage = page.modify();
    final MutablePage previous = isNew ? newPages.put(pageId, mutablePage) : modifiedPages.put(pageId, mutablePage);
    stampFile(pageId.getFileId());

    final ImmutablePage pinned = immutablePages.remove(pageId);

    if (statement != null) {
      if (previous == null)
        statement.pageAdded(mutablePage, isNew, pinned);
      else if (previous == mutablePage)
        statement.touchPage(mutablePage);
      else
        statement.markUnrestorable("a page of the transaction was replaced");
    }

    return mutablePage;
  }

  public MutablePage addPage(final PageId pageId, final int pageSize) {
    assureIsActive();
    chargeHeap(pageSize);

    // CREATE A PAGE ID BASED ON NEW PAGES IN TX. IN CASE OF ROLLBACK THEY ARE SIMPLY REMOVED AND THE GLOBAL PAGE COUNT IS UNCHANGED
    final MutablePage page = new MutablePage(pageId, pageSize);
    final MutablePage replaced = newPages.put(pageId, page);
    stampFile(pageId.getFileId());

    final Integer indexCounter = newPageCounters.get(pageId.getFileId());
    if (indexCounter == null || indexCounter < pageId.getPageNumber() + 1) {
      if (statement != null)
        statement.pageCounterChanged(pageId.getFileId(), indexCounter);
      newPageCounters.put(pageId.getFileId(), pageId.getPageNumber() + 1);
    }

    if (statement != null) {
      if (replaced != null)
        statement.markUnrestorable("a page of the transaction was created again");
      else
        statement.pageAdded(page, true, null);
    }

    return page;
  }

  public Integer getPageCounter(final int indexFileId) {
    return newPageCounters.get(indexFileId);
  }

  /**
   * Allocation-light store of the in-chunk appends made to ONE edge segment in this transaction: the (edge,
   * vertex) RID pairs are packed into growable primitive arrays instead of one object per appended edge, so a
   * hot vertex receiving thousands of edges costs a handful of array growths, not thousands of allocations.
   * The RID objects are rebuilt only at rebase time (on the rare commit conflict). See {@link
   * #edgeAppendsBySegment}.
   */
  private static final class EdgeAppendBuffer {
    private int[]  edgeBucket   = new int[8];
    private long[] edgePosition = new long[8];
    private int[]  vertexBucket = new int[8];
    private long[] vertexPosition = new long[8];
    private int    size;
    // #11498: the vertex whose edge list the segment belongs to, and the direction of that list, so the commit can put the
    // appends in a new chunk of that list when a concurrent transaction filled the segment. #11591: also set for a striped
    // super-node chunk, so the commit can check the segment is still in that list before replaying onto it (the overflow
    // leaves a striped list alone: its head is a stripe directory). Null when not known (appends told apart from different
    // lists), which refuses the replay.
    private RID     owner;
    private boolean ownerOut;
    private boolean ownerUnknown;
    // #11590: the application read the chunk (a traversal, a count, a uniqueness check), not only the append: folded at commit from
    // the reads recorded on its page (see foldReadsOfAppendedChunks). The chunk the transaction holds is its own append on top of
    // the chunk as it was then: the commit takes the appends onto the committed chunk only if nobody else changed it meanwhile, and
    // does not take a head of its list moved by somebody else.
    private boolean readByApplication;

    void setOwner(final RID vertex, final boolean out) {
      if (ownerUnknown)
        return;
      if (vertex == null) {
        owner = null;
        ownerUnknown = true;
      } else if (owner == null && size == 0) {
        owner = vertex;
        ownerOut = out;
      } else if (owner == null || !owner.equals(vertex) || ownerOut != out) {
        owner = null;
        ownerUnknown = true;
      }
    }

    void add(final RID edge, final RID vertex) {
      if (size == edgeBucket.length) {
        final int n = size << 1;
        edgeBucket = Arrays.copyOf(edgeBucket, n);
        edgePosition = Arrays.copyOf(edgePosition, n);
        vertexBucket = Arrays.copyOf(vertexBucket, n);
        vertexPosition = Arrays.copyOf(vertexPosition, n);
      }
      edgeBucket[size] = edge.getBucketId();
      edgePosition[size] = edge.getPosition();
      vertexBucket[size] = vertex.getBucketId();
      vertexPosition[size] = vertex.getPosition();
      ++size;
    }
  }

  /**
   * Tells whether the commutative edge-append merge is enabled for this transaction.
   */
  public boolean isEdgeAppendMergeEnabled() {
    return edgeAppendMerge;
  }

  /**
   * Records an in-place edge append (from {@link com.arcadedb.graph.EdgeLinkedList#add}) as rebasable: if the
   * segment's page loses the commit-time version check because another transaction appended to the same head
   * chunk, the append can be replayed on top of the newer page instead of failing the whole transaction.
   * <p>
   * Hot path: keyed by SEGMENT rid (a super-node is one segment no matter how many edges land on it), the pair
   * is packed into primitive arrays, and the segment's {@link PageId} is NOT computed here - it is resolved
   * lazily only when a page actually conflicts at commit (rare). So the common no-contention append costs a
   * map lookup on an existing key, nothing allocated per edge. No-op when the feature is off.
   */
  public void trackEdgeAppend(final RID segmentRID, final RID edgeRID, final RID vertexRID) {
    trackEdgeAppend(segmentRID, edgeRID, vertexRID, null, false);
  }

  /**
   * {@link #trackEdgeAppend(RID, RID, RID)} for an append to the classic edge list of {@code owner} in direction OUT
   * ({@code out}) or IN: knowing the list lets the commit put the appends in a new chunk of it when a concurrent transaction
   * filled the segment meanwhile (issue #11498). A {@code null} owner is an append whose list is not known.
   */
  public void trackEdgeAppend(final RID segmentRID, final RID edgeRID, final RID vertexRID, final RID owner, final boolean out) {
    if (!edgeAppendMerge)
      return;

    // #11590: the read this append made of the chunk is its own, also on a poisoned page, where the slot merge replays it
    noteChunkAppendedInWindow(segmentRID);

    // Skip pages already poisoned (a brand-new chunk - e.g. a just-created source vertex's edge list - poisons
    // its own page at createRecord). Those can never be rebased, so tracking them would only waste a buffer.
    // The page key is packed arithmetic, no allocation.
    if (edgeAppendPoisonedPages != null && edgeAppendPoisonedPages.contains(edgeSegmentPageKey(segmentRID)))
      return;

    if (edgeAppendsBySegment == null)
      edgeAppendsBySegment = new HashMap<>();

    EdgeAppendBuffer buffer = edgeAppendsBySegment.get(segmentRID);
    if (buffer == null)
      edgeAppendsBySegment.put(segmentRID, buffer = new EdgeAppendBuffer());
    buffer.setOwner(owner, out);
    buffer.add(edgeRID, vertexRID);
  }

  /**
   * Marks the edge-segment page holding {@code segmentRID} as NOT rebasable: this transaction changed it in a
   * way that does not commute with a concurrent append (edge removal, new-chunk allocation, bulk load). Tracked
   * appends on that page are ignored at commit (the conflict check below excludes poisoned pages), so a rebase
   * can never silently re-derive the page from committed-state + appends. No-op when the feature is off.
   * <p>
   * Since #5596 the merge additionally requires the page to PROVE that every byte this transaction wrote there was
   * declared replayable by it (see {@link MutablePage#beginCoveredWrite(int)}), so a forgotten call here costs a retry,
   * not a lost write - but only for a page whose segments this transaction never appended to. The declaration is made
   * once per segment write, over the segment's FINAL buffer, whenever the segment has tracked appends: a buffer that
   * carries this transaction's appends AND a removal from the same segment is declared replayable as a whole, and a
   * forgotten call there loses the removal at rebase (#10375). For a segment, this call is therefore the line of
   * defence, which is why every non-append segment write goes through
   * {@code EdgeLinkedList.updateRewrittenSegment}. See {@link #poisonSlotRebasePage(int, int)} for
   * the #5608 audit of what poisoning buys over the proof elsewhere (skipped tracking work, and a clean
   * {@code mergesDeclinedByCoverage}).
   */
  public void poisonEdgeAppendPage(final RID segmentRID) {
    if (!edgeAppendMerge)
      return;

    if (edgeAppendPoisonedPages == null)
      edgeAppendPoisonedPages = new LongHashSet();
    edgeAppendPoisonedPages.add(edgeSegmentPageKey(segmentRID));
  }

  /**
   * Same as {@link #poisonEdgeAppendPage(RID)} for a caller that already knows the (fileId, pageNumber) of the page,
   * so no bucket lookup is needed. Used by the delete path: freeing a slot is not an edge append, and the edge merge
   * re-derives the page from the committed image plus the tracked appends ALONE - so a delete left on a page that
   * also received a tracked append would simply vanish at rebase time.
   */
  public void poisonEdgeAppendPage(final int fileId, final int pageNumber) {
    if (!edgeAppendMerge)
      return;

    if (edgeAppendPoisonedPages == null)
      edgeAppendPoisonedPages = new LongHashSet();
    edgeAppendPoisonedPages.add(packPageKey(fileId, pageNumber));
  }

  /**
   * Where the removal walks of this transaction found the entries of long edge lists (issue #13490), or {@code null} when none
   * recorded any and {@code create} is false.
   */
  public EdgeEntryLocator getEdgeEntryLocator(final boolean create) {
    if (edgeEntryLocator == null && create)
      edgeEntryLocator = new EdgeEntryLocator();
    return edgeEntryLocator;
  }

  /**
   * Records that this transaction deleted the edge-list segment {@code segment}, and which segment the chain now goes on
   * with in its place: the one the segment in front of it was relinked to, or {@code null} when the whole list was deleted
   * (issue #11234).
   * <p>
   * The relink is written on the transaction's copy of the segment in front, and a walk of the list that is still going
   * may hold an older one, read before the relink: an iterator reads a segment as it stood when it reached it, see
   * {@code ResettableIteratorBase.walkable}. Its pointer then names a segment that is gone, and {@link
   * #resolveDeletedEdgeSegment} takes the walk where the chain goes now.
   */
  public void edgeSegmentDeleted(final RID segment, final RID relinkedTo) {
    if (deletedEdgeSegments == null)
      deletedEdgeSegments = new HashMap<>();
    deletedEdgeSegments.put(segment, relinkedTo);
  }

  /**
   * The segment a walk of an edge list goes on with when its pointer names {@code segment}: {@code segment} itself, unless
   * this transaction deleted it from its list (see {@link #edgeSegmentDeleted}), and then the segment the chain was
   * relinked to in its place, following any it deleted after it too, or {@code null} when the list ends there. A segment
   * deleted any other way is answered as it is, so the lookup that follows reports it.
   */
  public RID resolveDeletedEdgeSegment(final RID segment) {
    if (deletedEdgeSegments == null)
      return segment;
    RID current = segment;
    // BOUNDED BY THE SEGMENTS DELETED, SO A CORRUPTED CHAIN CANNOT LOOP HERE
    for (int hops = deletedEdgeSegments.size(); current != null && hops >= 0 && deletedRecordsInTx.contains(current); --hops) {
      if (!deletedEdgeSegments.containsKey(current))
        break;
      current = deletedEdgeSegments.get(current);
    }
    return current;
  }

  /**
   * Issue #11498: replays, on the committed page, the edges this transaction appended to an edge-list chunk the slot merge tracks as
   * a rewrite, when a concurrent transaction appended to the same chunk. The edge-append merge would replay them, but it gives up
   * a page as soon as the transaction CREATED a chunk on it (the page it would re-derive does not hold the new chunk yet), and
   * then every append to another chunk of that page was a same-record conflict.
   * <p>
   * Nothing is taken on trust from what was tracked: an append puts its entry in FRONT of the chunk's entries, so the images say
   * exactly what the transaction did. It is replayed only when they show a pure append (the final image is the base image with
   * entries in front, and the same link to the previous chunk), and when the committed chunk is the one it read with entries
   * appended in front of it too (its entries end with the base image's entries, and it links to the same chunk): a chunk
   * changed any other way, or a slot that now holds another chunk, is the conflict it was. The merged chunk is the committed
   * one with this transaction's entries in front, grown when the page has room for it.
   */
  private boolean replayEdgeAppendsOnSlot(final LocalBucket bucket, final MutablePage committed, final int slot, final byte[] baseBody,
      final byte[] finalBody) {
    if (!edgeAppendMerge)
      return false;

    final int usedOffset = Binary.BYTE_SERIALIZED_SIZE;
    final int previousOffset = usedOffset + Binary.INT_SERIALIZED_SIZE;
    final int start = MutableEdgeSegment.CONTENT_START_POSITION;
    if (baseBody.length != finalBody.length || baseBody.length < start || baseBody[0] != EdgeSegment.RECORD_TYPE
        || finalBody[0] != EdgeSegment.RECORD_TYPE)
      return false;

    final int baseUsed = new Binary(baseBody).getInt(usedOffset);
    final int finalUsed = new Binary(finalBody).getInt(usedOffset);
    final int prepended = finalUsed - baseUsed;
    // an empty chunk has no entries to recognise it by on the committed page
    if (baseUsed <= start || prepended <= 0 || finalUsed > finalBody.length)
      return false;
    if (!Arrays.equals(baseBody, previousOffset, start, finalBody, previousOffset, start)
        || !Arrays.equals(baseBody, start, baseUsed, finalBody, start + prepended, finalUsed))
      return false;

    final byte[] committedBody = bucket.readPlainRecordBody(committed, slot);
    if (committedBody == null || committedBody.length < start || committedBody[0] != EdgeSegment.RECORD_TYPE)
      return false;
    final int committedUsed = new Binary(committedBody).getInt(usedOffset);
    if (committedUsed < baseUsed || committedUsed > committedBody.length
        || !Arrays.equals(baseBody, previousOffset, start, committedBody, previousOffset, start)
        || !Arrays.equals(baseBody, start, baseUsed, committedBody, committedUsed - (baseUsed - start), committedUsed))
      return false;

    final int mergedUsed = committedUsed + prepended;
    final int mergedSize = Math.max(committedBody.length, mergedUsed);
    if (mergedSize > committedBody.length && mergedSize > LocalDatabase.MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE)
      return false;

    final byte[] merged = new byte[mergedSize];
    System.arraycopy(committedBody, 0, merged, 0, start);
    System.arraycopy(finalBody, start, merged, start, prepended);
    System.arraycopy(committedBody, start, merged, start + prepended, committedUsed - start);
    new Binary(merged).putInt(usedOffset, mergedUsed);

    if (!bucket.rebaseRecordOnPage(committed, slot, merged, committedBody, SLOT_KIND_RECORD))
      return false;
    database.getPageManager().incrementEdgeAppendMerges();
    return true;
  }

  /**
   * Writes a chunk that grew while this transaction's appends were replayed onto its committed page (issue #11498), through the
   * growth primitive of the slot merge: the records that follow move inside the page, and a page without the room refuses rather
   * than spilling the chunk onto pages no version check would see.
   */
  private void growEdgeSegmentOnPage(final LocalBucket bucket, final PageId pageId, final RID segmentRID,
      final MutableEdgeSegment segment) throws IOException {
    final MutablePage page = getPageToModify(pageId, bucket.getPageSize(), false);
    final int slot = (int) (segmentRID.getPosition() % bucket.getMaxRecordsInPage());
    final byte[] committedBody = bucket.readPlainRecordBody(page, slot);
    if (committedBody == null || !bucket.rebaseRecordOnPage(page, slot, segment.getContent().toByteArray(), committedBody,
        SLOT_KIND_RECORD))
      throw new ConcurrentModificationException("Edge-append rebase not possible: chunk " + segmentRID
          + " filled up concurrently and its page has no room to grow it. Please retry the operation");
    updateRecordInCache(segment);
  }

  /** Packs the (fileId, pageNumber) of the page holding {@code segmentRID} into a long key (no allocation). */
  private long edgeSegmentPageKey(final RID segmentRID) {
    // #5608: the null-tolerant two-arg lookup, deliberately. The single-arg getBucketById raises SchemaException for an
    // unknown id (and for a component that is not a bucket) BEFORE it can return null, which made the branch below
    // dead code and silently defeated the retryable-conflict contract it states: the SchemaException that escaped
    // instead is not a NeedRetryException, so a commit reaching it failed hard where it was meant to retry. Asking for
    // the null the branch was written against makes the contract true again.
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(segmentRID.getBucketId(), false);
    if (bucket == null)
      // The edge bucket cannot vanish under the held commit lock; treat a missing one as a retryable conflict
      // rather than NPE.
      throw new ConcurrentModificationException("Edge-append: bucket " + segmentRID.getBucketId()
          + " for segment " + segmentRID + " not found. Please retry the operation");
    final int pageNumber = (int) (segmentRID.getPosition() / bucket.getMaxRecordsInPage());
    return packPageKey(segmentRID.getBucketId(), pageNumber);
  }

  private static long packPageKey(final int fileId, final int pageNumber) {
    return ((long) fileId << 32) | (pageNumber & 0xFFFFFFFFL);
  }

  /**
   * True when an in-chunk append to {@code segmentRID} was registered by {@link #trackEdgeAppend} in this
   * transaction, i.e. the commit-time edge-append merge is able to replay it. Used by the writer
   * ({@link LocalBucket}) to declare the segment's page write as covered by that merge (#5596).
   */
  public boolean isEdgeAppendTracked(final RID segmentRID) {
    return edgeAppendMerge && edgeAppendsBySegment != null && edgeAppendsBySegment.containsKey(segmentRID);
  }

  /**
   * True when an edge-append merge write to page (fileId, pageNumber) has already been poisoned in this transaction.
   */
  public boolean isEdgeAppendPagePoisoned(final int fileId, final int pageNumber) {
    return edgeAppendPoisonedPages != null && edgeAppendPoisonedPages.contains(packPageKey(fileId, pageNumber));
  }

  /**
   * True when this transaction registered at least one in-chunk append on {@code pageId} that the edge-append merge
   * could replay, ignoring whether the page can PROVE the rest of its changes are replayable too. Split out from
   * {@link #isRebasableEdgeAppendPage(MutablePage)} so the coverage verdict can be reported exactly once, at the
   * point the transaction actually fails.
   */
  private boolean hasReplayableEdgeAppends(final PageId pageId) {
    if (!edgeAppendMerge || edgeAppendsBySegment == null)
      return false;
    final long key = packPageKey(pageId.getFileId(), pageId.getPageNumber());
    if (edgeAppendPoisonedPages != null && edgeAppendPoisonedPages.contains(key))
      return false;
    // Is at least one tracked segment on this (conflicting) page? Computing the segment page keys here, on the
    // rare conflict path, is what keeps the append hot path free of allocation.
    for (final RID segmentRID : edgeAppendsBySegment.keySet())
      if (edgeSegmentPageKey(segmentRID) == key)
        return true;
    return false;
  }

  private boolean isRebasableEdgeAppendPage(final MutablePage page) {
    // #5596: the rebase drops this transaction's whole image of the page, so it is sound only when every byte this
    // transaction wrote there was declared replayable by THIS merge. A writer that forgot to poison the page (or
    // never knew the merge exists) leaves at least one undeclared byte behind and is refused here - a retry instead
    // of a silently lost write. See reportCoverageDecline for the counter and the log.
    return hasReplayableEdgeAppends(page.getPageId()) && page.isFullyCoveredBy(MutablePage.COVERAGE_EDGE_APPEND_MERGE)
        && areReadsFromOwnImageCurrent(page, false);
  }

  /**
   * Replays this transaction's tracked in-chunk appends for {@code pageId} on top of the current committed
   * version of that page, resolving a version conflict that was caused solely by concurrent appends to the
   * same edge-list chunk(s). Runs only on the leader/embedded commit, while the edge file's commit lock is
   * held (so the current version is stable), and only for pages whose every modification was a tracked append -
   * an eligibility {@link #isRebasableEdgeAppendPage(MutablePage)} verifies against the page itself rather than
   * trusting every writer to have excluded itself (#5596).
   *
   * @return the freshly rebased page, ALREADY COMPRESSED and ready to be version-checked and committed. The
   * compression is part of the contract, not the caller's job: see the note at the end of the method body (#5608).
   *
   * @throws ConcurrentModificationException if a targeted chunk filled up in the meantime (a pure in-chunk
   *                                         rebase is no longer possible): the caller falls back to a normal
   *                                         full-transaction retry.
   */
  private MutablePage rebaseEdgeAppends(final MutablePage stale) throws IOException {
    final PageId pageId = stale.getPageId();
    // Drop the stale copies so the reload observes the current committed version of the page (the commit loop already took the page this
    // transaction wrote out of modifiedPages, and hands it here as the stale one)
    modifiedPages.remove(pageId);
    immutablePages.remove(pageId);

    // The array of the dropped page is read by nothing in the transaction from here on: the copy of the same page the rebase reloads is
    // written into it, and the rest of this method and its caller use the page id only (the commit loop took the page out of its
    // lists). A statement still open could hold the dropped page (to take the statement back), so then its array is not spare. That is
    // reachable: a statement that commits its own transaction (a script's COMMIT, a batch boundary) commits while its savepoint is
    // open, and the array is then left to the garbage collector as before
    if (statement == null) {
      spareBuffer = stale.getContent().array();
      spareBufferPageId = pageId;
    }
    try {
      return rebaseEdgeAppendsOnReloadedPage(pageId);
    } finally {
      spareBuffer = null;
      spareBufferPageId = null;
    }
  }

  /** The rebase itself, on the page the caller dropped and the next copy of it reloads at its current committed version. */
  private MutablePage rebaseEdgeAppendsOnReloadedPage(final PageId pageId) throws IOException {
    final long pageKey = packPageKey(pageId.getFileId(), pageId.getPageNumber());

    // Re-apply every tracked segment that lives on this page (usually one: the hot vertex's head chunk).
    for (final Map.Entry<RID, EdgeAppendBuffer> entry : edgeAppendsBySegment.entrySet()) {
      final RID segmentRID = entry.getKey();
      if (edgeSegmentPageKey(segmentRID) != pageKey)
        continue;

      // #11592: the vertex these appends were made for can have been deleted since the transaction began, and the vertex now at
      // its RID be a new one whose first chunk reuses the RID of this one: replayed in place, the appends would give the new
      // vertex these relationships
      final RID appendsOwner = entry.getValue().owner;
      if (appendsOwner != null)
        refuseVertexChangedSinceBegin(appendsOwner, true);

      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(segmentRID.getBucketId());

      // MULTI-PAGE / INDIRECTED CHUNK: the rebase re-derives ONE page, but a record whose content continues on
      // other pages was drain-written there through page copies created only at drain time - copies that PASS
      // the version check while carrying this transaction's STALE view of the record's continuation bytes.
      // Rebasing would commit that stale slice, silently reverting concurrent appends on the continuation page
      // (issue #565: zeroed/shifted chunk tails on chunks straddling a page boundary). Only a record living
      // entirely in place on the conflicted page can be safely re-derived; anything else falls back to a full
      // retry.
      if (!bucket.isRecordStoredInSinglePage(segmentRID))
        throw new ConcurrentModificationException(
            "Edge-append rebase not possible: chunk " + segmentRID + " spans multiple pages. Please retry the operation");

      // Load the chunk fresh from the (now current) page, bypassing the tx record cache which still holds the
      // stale, already-appended instance. A chunk freed meanwhile and not reused falls back to a full retry rather than
      // aborting the tx.
      final MutableEdgeSegment segment;
      try {
        segment = new MutableEdgeSegment(database, segmentRID,
            asWhoQueuedTheUpdate(segmentRID, () -> bucket.getRecord(segmentRID)).copyOfContent());
      } catch (final RecordNotFoundException e) {
        throw new ConcurrentModificationException(
            "Edge-append rebase not possible: chunk " + segmentRID + " no longer exists. Please retry the operation");
      }

      final EdgeAppendBuffer buffer = entry.getValue();
      // #11591: the slot may hold another chunk by now. Freeing a chunk (its vertex deleted, or the chunk emptied and unlinked)
      // and reusing the slot for another list's chunk both commit before this lock is taken, and the newcomer can even hold
      // the same bytes. Replaying onto it put this transaction's edge in the list of an unrelated vertex, pointing at a
      // deleted one: only the list the chunk is linked from tells the two apart.
      if (!isInCommittedEdgeList(buffer.owner, buffer.ownerOut, segmentRID))
        throw new ConcurrentModificationException("Edge-append rebase not possible: chunk " + segmentRID
            + " is no longer in the edge list it was appended to (its vertex was deleted or the chunk removed). Please retry the operation");

      final int committedSize = segment.getRecordSize();
      for (int i = 0; i < buffer.size; ++i)
        // #11498: a chunk the concurrent appends filled grows by what this transaction's appends need, as long as its page
        // has room (below): refusing them sent the whole transaction to a retry, the second most common conflict of
        // concurrent writers creating relationships between shared vertices
        if (!segment.addGrowingUpTo(new RID(buffer.edgeBucket[i], buffer.edgePosition[i]),
            new RID(buffer.vertexBucket[i], buffer.vertexPosition[i]), LocalDatabase.MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE))
          throw new ConcurrentModificationException(
              "Edge-append rebase not possible: chunk " + segmentRID + " filled up concurrently. Please retry the operation");

      if (segment.getRecordSize() > committedSize)
        growEdgeSegmentOnPage(bucket, pageId, segmentRID, segment);
      else
        // Immediate synchronous page write: updatedRecords was already drained earlier in commit1stPhase, so the
        // deferred updateRecord path would never be flushed.
        writeQueuedUpdate(segmentRID, segment);
    }

    final MutablePage rebased = modifiedPages.get(pageId);
    if (rebased == null)
      throw new ConcurrentModificationException("Edge-append rebase produced no page for " + pageId + ". Please retry the operation");

    // #5608: MUST stay here, in the method that produces the rebased page. Re-running the compression on the page the
    // merge just re-derived is what makes compressPage's COVERAGE_ALL_MERGES declaration true rather than merely
    // plausible - a declaration that, without this call, would vouch for a defrag the rebase silently dropped.
    // Pinned by PageWriteCommitTest.
    //
    // The null-tolerant two-arg lookup, where rebaseSlots below simply reuses the bucket it already resolved, is not an
    // accident: THAT method needs its bucket to replay the slots at all, so it is non-null long before it compresses,
    // while here the bucket is wanted only for the defrag. This preserves the tolerance the commit loop had before the
    // call moved in - a file the schema does not map to a bucket costs the page its defrag, rather than replacing a
    // retryable conflict with a schema error on the way out of a merge that already succeeded.
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(pageId.getFileId(), false);
    if (bucket != null)
      bucket.compressPage(rebased, false);

    // Counted AFTER the compression, so an IOException there leaves the merge uncounted: the commit fails anyway, and
    // a counter this PR is about to put in front of operators should report merges that actually happened. Deliberate
    // - before the move the increment ran first and a failed compress still counted.
    database.getPageManager().incrementEdgeAppendMerges();
    return rebased;
  }

  /**
   * Issue #11591: whether the committed edge list of {@code owner}, in direction OUT ({@code out}) or IN, still links the chunk
   * {@code segmentRID}. Once this commit holds the lock of the chunk's file the answer cannot change before it publishes:
   * freeing the chunk writes that file.
   * <p>
   * Every chunk this transaction appended to was a head of the list when it did, and a concurrent transaction only puts chunks
   * in front of it, so the walk goes from the head(s) one hop at a time: a classic list from its head, a striped one from the
   * head of every chain of its directory, one hop per chain in turn. A chunk still in the list is met within a few hops; only one
   * that left it walks the whole list, on the way to a retry.
   */
  private boolean isInCommittedEdgeList(final RID owner, final boolean out, final RID segmentRID) {
    if (owner == null)
      return false;
    final Binary ownerContent = committedRecord(owner);
    if (ownerContent == null || ownerContent.size() < VERTEX_HEADS_END || ownerContent.getByte(0) != Vertex.RECORD_TYPE)
      return false;
    final RID head = edgeListHeadAt(ownerContent, out ? VERTEX_OUT_HEAD_OFFSET : VERTEX_IN_HEAD_OFFSET);
    if (head == null)
      return false;
    if (head.equals(segmentRID))
      return true;

    final List<RID> chains = new ArrayList<>();
    final Binary headContent = committedRecord(head);
    if (headContent != null && headContent.size() > 0 && headContent.getByte(0) == StripeDirectory.RECORD_TYPE) {
      final StripeDirectory directory = new StripeDirectory(database, head, headContent.copyOfContent());
      for (int generation = 0; generation < directory.getGenerationCount(); generation++)
        for (int slot = 0; slot < directory.getStripes(generation); slot++) {
          final RID stripeHead = directory.getHead(generation, slot);
          if (stripeHead != null)
            chains.add(stripeHead);
        }
    } else
      chains.add(head);

    // a chunk met twice is a cycle: its chain ends there
    final RidHashSet visited = new RidHashSet();
    while (!chains.isEmpty())
      for (int i = chains.size() - 1; i >= 0; i--) {
        final RID current = chains.get(i);
        if (current.equals(segmentRID))
          return true;
        final Binary content = visited.add(current) ? committedRecord(current) : null;
        final RID previous = content != null && content.size() >= MutableEdgeSegment.CONTENT_START_POSITION
            && content.getByte(0) == EdgeSegment.RECORD_TYPE ?
            new MutableEdgeSegment(database, current, content.copyOfContent()).getPreviousRID() :
            null;
        if (previous != null)
          chains.set(i, previous);
        else {
          // the last one was walked this round already
          chains.set(i, chains.getLast());
          chains.removeLast();
        }
      }
    return false;
  }

  /** The record at {@code rid} on the committed pages, ignoring this transaction's own images, or null when none is there. */
  private Binary committedRecord(final RID rid) {
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(rid.getBucketId(), false);
    return bucket != null ? bucket.getRecordFromCommittedPage(rid) : null;
  }

  /**
   * Per-page record-slot writes this transaction made, retained for the disjoint-slot merge (#5381). Arrays indexed
   * by the in-page slot, which is a small dense number: no boxed key, no map entry per write (#10661). Only populated
   * on pages that receive at least one rebasable write, and only while the feature is on. Released on
   * {@link #reset()}.
   */
  private static final class SlotRebaseBuffer {
    // the slot has an entry: its final image is in finalBody, or on the transaction's own page (FROM_PAGE)
    private static final byte TRACKED   = 1;
    // the slot holds a brand-new record (an INSERT): kept explicit so an insert that is later updated in the same
    // transaction stays an insert (no base image) rather than being mistaken for an in-place update
    private static final byte INSERTED  = 2;
    // the final image is the one the slot holds on the page this transaction wrote, read back only if the page has to
    // be replayed (#10661). Set by an insert: the page holds exactly the bytes a copy would have kept, and every later
    // write to the slot either tracks an image of its own (an update, a delete) or poisons the page
    private static final byte FROM_PAGE = 4;

    // per slot, a combination of the flags above; 0 = not tracked
    private byte[]   state = new byte[16];
    // slot -> this transaction's FINAL serialized record body (no size prefix); the latest write wins. A TRACKED slot
    // with a null image and no FROM_PAGE flag is the third kind (#5569): the slot was DELETED by this transaction, so
    // the replay frees it instead of writing a body.
    private byte[][] finalBody;
    // slot -> the record body this transaction started from (UPDATES and DELETES only; absent for inserts). Allocated
    // with the first update or delete: a page that only received inserts never needs it.
    private byte[][] baseBody;
    // slot -> what SHAPE the two images above describe (#6129). Only allocated for the shapes that are not a plain
    // in-place record: the replay has to check the committed marker against it, because the very same bytes mean a
    // different record depending on the marker that precedes them. 0 = SLOT_KIND_RECORD, which is why this array is
    // allocated only if a page ever holds a shape that is not that: on everything but a bucket of outgrown records, it
    // never is.
    private byte[]   kinds;

    private void ensureSlot(final int slot) {
      if (slot < state.length)
        return;
      final int newSize = Math.max(slot + 1, state.length * 2);
      state = Arrays.copyOf(state, newSize);
      if (finalBody != null)
        finalBody = Arrays.copyOf(finalBody, newSize);
      if (baseBody != null)
        baseBody = Arrays.copyOf(baseBody, newSize);
      if (kinds != null)
        kinds = Arrays.copyOf(kinds, newSize);
    }

    private boolean isTracked(final int slot) {
      return slot < state.length && (state[slot] & TRACKED) != 0;
    }

    private boolean isInserted(final int slot) {
      return slot < state.length && (state[slot] & INSERTED) != 0;
    }

    private boolean isFinalImageOnPage(final int slot) {
      return slot < state.length && (state[slot] & FROM_PAGE) != 0;
    }

    /** True when the slot is tracked as a DELETE: no image of its own and none on the page. */
    private boolean isDeleted(final int slot) {
      return isTracked(slot) && !isFinalImageOnPage(slot) && finalBodyOf(slot) == null;
    }

    private byte[] finalBodyOf(final int slot) {
      return finalBody == null || slot >= finalBody.length ? null : finalBody[slot];
    }

    private byte[] baseBodyOf(final int slot) {
      return baseBody == null || slot >= baseBody.length ? null : baseBody[slot];
    }

    /** Tracks the slot as an INSERT whose final image is read back from the page. Returns the image it released. */
    private byte[] trackInsert(final int slot) {
      ensureSlot(slot);
      final byte[] prev = finalBodyOf(slot);
      if (prev != null)
        finalBody[slot] = null;
      state[slot] |= TRACKED | INSERTED | FROM_PAGE;
      return prev;
    }

    /** Sets the final image of the slot ({@code null} for a delete). Returns the image it replaced. */
    private byte[] trackFinal(final int slot, final byte[] body) {
      ensureSlot(slot);
      if (finalBody == null) {
        if (body == null) {
          state[slot] = (byte) ((state[slot] | TRACKED) & ~FROM_PAGE);
          return null;
        }
        finalBody = new byte[state.length][];
      }
      final byte[] prev = finalBody[slot];
      finalBody[slot] = body;
      state[slot] = (byte) ((state[slot] | TRACKED) & ~FROM_PAGE);
      return prev;
    }

    /** First-touch base wins. Returns true when {@code body} was stored, false when the slot already had a base. */
    private boolean trackBaseIfAbsent(final int slot, final byte[] body) {
      ensureSlot(slot);
      if (baseBody == null)
        baseBody = new byte[state.length][];
      else if (baseBody[slot] != null)
        return false;
      baseBody[slot] = body;
      return true;
    }

    private byte kindOf(final int slot) {
      if (kinds == null || slot >= kinds.length)
        return SLOT_KIND_RECORD;
      return kinds[slot];
    }

    private void trackKind(final int slot, final byte kind) {
      if (kind == SLOT_KIND_RECORD)
        // The default: recording it would allocate the array for every page the merge tracks, to say nothing.
        return;
      ensureSlot(slot);
      if (kinds == null)
        kinds = new byte[state.length];
      kinds[slot] = kind;
    }
  }

  /**
   * Tells whether the disjoint-slot page merge is enabled for this transaction.
   */
  public boolean isSlotMergeEnabled() {
    return slotMerge;
  }

  /**
   * The fingerprint of the content record {@code rid} kept OUTSIDE its own slot when this transaction took it for
   * update, or {@code null} when there was none to take - either because the record had no such part, or because this
   * update never went through {@link #addUpdatedRecord(Record)} (the commit-time rebase paths, which re-write a
   * record the transaction did not take for update).
   *
   * @see LocalBucket#offPageContentFingerprint(RID, com.arcadedb.engine.BasePage, boolean)
   */
  public Long getOffPageFingerprint(final RID rid) {
    return offPageFingerprints == null ? null : offPageFingerprints.get(rid);
  }

  /**
   * The records of bucket {@code bucketId} this transaction holds an off-page fingerprint for, or {@code null} when it
   * holds none: what {@link LocalBucket} re-takes across a write of its own to the off-page part of a record (#10859).
   * A fresh array the caller may overwrite.
   */
  public RID[] getOffPageFingerprintedRecords(final int bucketId) {
    if (offPageFingerprints == null || offPageFingerprints.isEmpty())
      return null;

    RID[] result = null;
    int count = 0;
    for (final RID rid : offPageFingerprints.keySet())
      if (rid.getBucketId() == bucketId) {
        if (result == null)
          result = new RID[offPageFingerprints.size()];
        result[count++] = rid;
      }
    return result == null ? null : Arrays.copyOf(result, count);
  }

  /**
   * Replaces the off-page fingerprint of {@code rid} with the one its off-page part has after a write of THIS
   * transaction to it (#10859), which the commit must not mistake for a concurrent modification. Only for a record
   * whose fingerprint was taken at {@link #addUpdatedRecord(Record)} and still described it right before that write.
   */
  public void setOffPageFingerprint(final RID rid, final long fingerprint) {
    if (offPageFingerprints != null && offPageFingerprints.containsKey(rid))
      offPageFingerprints.put(rid, fingerprint);
  }

  /**
   * Tells whether the chunk chain of {@code rid} still holds, past its head chunk, exactly what it held when this
   * transaction took the record for update (#6129). The head chunk is the only part of a multi-page record that lives
   * on the page the slot merge would replay, so it is the only part the pre-image check can see; this is what closes
   * the rest of the record. A {@code false} keeps the page on the ordinary retry path, which is what used to happen
   * unconditionally.
   *
   * @param current the fingerprint of the chain as it is NOW, computed by the caller with the same function used at
   *                {@link #addUpdatedRecord(Record)} time.
   */
  public boolean isChunkChainTailUnchanged(final RID rid, final long current) {
    final Long captured = getOffPageFingerprint(rid);
    // Absent means either that this update never went through addUpdatedRecord (no "before" to compare with) or that
    // the record had nothing off its page then, and {@code current} is NO_OFF_PAGE_FINGERPRINT when the walk could not
    // complete: none of those may vouch for the tail.
    return captured != null && captured == current;
  }

  /**
   * Registers an insert slot {@link LocalBucket} handed to this transaction on an existing page, so it is given
   * back when the transaction ends - whatever the outcome (issue #5279). Called once per created record
   * that lands on a reused page; a record on a brand-new page needs no slot reservation, because the whole page is
   * already this transaction's (see {@link #trackNewPageReservation}).
   */
  public void trackInsertSlotReservation(final LocalBucket bucket, final int pageNumber, final int slot) {
    // A negative slot would be read back as NEW_PAGE_RESERVATION and release the wrong thing (#9694)
    if (slot < 0)
      throw new IllegalArgumentException("Invalid insert slot " + slot + " on page " + pageNumber);
    trackReservation(bucket, pageNumber, slot);
  }

  /**
   * Registers a page {@link LocalBucket} created for this transaction, so the bucket keeps every other transaction's
   * allocator off it until this one ends (issue #9694). Held in the same arrays as the insert slots, under
   * {@link #NEW_PAGE_RESERVATION} in place of a slot.
   */
  public void trackNewPageReservation(final LocalBucket bucket, final int pageNumber) {
    trackReservation(bucket, pageNumber, NEW_PAGE_RESERVATION);
  }

  private void trackReservation(final LocalBucket bucket, final int pageNumber, final int slot) {
    if (insertReservationBuckets == null) {
      insertReservationBuckets = new LocalBucket[16];
      insertReservationPages = new int[16];
      insertReservationSlots = new int[16];
    } else if (insertReservationCount == insertReservationBuckets.length) {
      final int newSize = insertReservationCount * 2;
      insertReservationBuckets = Arrays.copyOf(insertReservationBuckets, newSize);
      insertReservationPages = Arrays.copyOf(insertReservationPages, newSize);
      insertReservationSlots = Arrays.copyOf(insertReservationSlots, newSize);
    }

    insertReservationBuckets[insertReservationCount] = bucket;
    insertReservationPages[insertReservationCount] = pageNumber;
    insertReservationSlots[insertReservationCount] = slot;
    ++insertReservationCount;
  }

  /**
   * Gives every insert slot this transaction claimed back to its bucket. Must run on EVERY transaction teardown path
   * (commit, rollback and kill): a leaked reservation would keep a slot of a live page permanently unusable.
   */
  private void releaseInsertSlotReservations() {
    releaseInsertSlotReservationsFrom(0);

    if (insertReservationBuckets != null && insertReservationBuckets.length > MAX_RETAINED_INSERT_RESERVATIONS) {
      // A HUGE BULK INSERT MUST NOT LEAVE ITS ARRAYS BEHIND ON A THREAD-LOCAL, REUSED TRANSACTION CONTEXT
      insertReservationBuckets = null;
      insertReservationPages = null;
      insertReservationSlots = null;
    }
  }

  /** Gives back the reservations made since {@code mark}: the ones of a statement taken back (issue #10346). */
  private void releaseInsertSlotReservationsFrom(final int mark) {
    for (int i = mark; i < insertReservationCount; i++) {
      final LocalBucket bucket = insertReservationBuckets[i];
      insertReservationBuckets[i] = null;
      try {
        if (insertReservationSlots[i] == NEW_PAGE_RESERVATION)
          bucket.releaseNewPage(insertReservationPages[i], this);
        else
          bucket.releaseInsertSlot(insertReservationPages[i], insertReservationSlots[i]);
      } catch (final Exception e) {
        // A RELEASE FAILURE (E.G. THE BUCKET WAS DROPPED MEANWHILE) MUST NEVER ABORT THE TRANSACTION TEARDOWN
        LogManager.instance()
            .log(this, Level.FINE, "Error on releasing the insert slot reservation of page %d", e, insertReservationPages[i]);
      }
    }
    insertReservationCount = Math.min(mark, insertReservationCount);
  }

  /**
   * Keeps the free tail the commit measured on a bucket page it packed, for the bucket's free-space statistics to be told once
   * the page is published (#15287), or answers false when this transaction is not in its first commit phase and the bucket
   * states the measurement right away. Until the publication every other transaction reads the page as it was before this
   * commit: room advertised in that window was taken for an over-statement by the first allocation that probed the page,
   * and dropped for good. See {@link LocalBucket#accountPublishedPage}.
   */
  public boolean deferFreeSpaceAccounting(final LocalBucket bucket, final MutablePage page, final int freeSpace) {
    if (status != STATUS.COMMIT_1ST_PHASE)
      return false;

    if (measuredPageBuckets == null) {
      measuredPageBuckets = new LocalBucket[16];
      measuredPages = new MutablePage[16];
      measuredPageFreeSpace = new int[16];
    } else if (measuredPageCount == measuredPageBuckets.length) {
      final int newSize = measuredPageCount * 2;
      measuredPageBuckets = Arrays.copyOf(measuredPageBuckets, newSize);
      measuredPages = Arrays.copyOf(measuredPages, newSize);
      measuredPageFreeSpace = Arrays.copyOf(measuredPageFreeSpace, newSize);
    }
    measuredPageBuckets[measuredPageCount] = bucket;
    measuredPages[measuredPageCount] = page;
    measuredPageFreeSpace[measuredPageCount] = freeSpace;
    ++measuredPageCount;
    return true;
  }

  /**
   * States the measurements {@link #deferFreeSpaceAccounting} kept, in the order they were taken (a page the commit-time merge
   * rebuilt is measured again after the image it replaced, and the last measurement wins). Runs once the pages are published,
   * while the file locks are still held, so no other commit has changed them since. Past the point of no return: a failure is
   * only logged, the statistics are a hint the next gather rebuilds.
   *
   * @param publishedElsewhere true when the pages were not published by this context but by the replication layer, from the
   *                           entry's WAL bytes: a measurement is then stated only when the newest committed version of its page
   *                           is the one this commit wrote (the WAL carries the image's version plus one). Not applied yet (the
   *                           wait for the local apply timed out), or already replaced by a later entry, the page does not hold
   *                           what was measured, and stating it would advertise room readers cannot see.
   */
  private void accountFreeSpaceOfPublishedPages(final boolean publishedElsewhere) {
    final PageManager pageManager = publishedElsewhere ? database.getPageManager() : null;
    for (int i = 0; i < measuredPageCount; i++)
      try {
        final MutablePage page = measuredPages[i];
        if (pageManager == null
            || pageManager.getMostRecentVersionOfPage(page.getPageId(), page.getPhysicalSize()) == page.getVersion() + 1)
          measuredPageBuckets[i].accountPublishedPage(page, measuredPageFreeSpace[i]);
      } catch (final Exception e) {
        LogManager.instance()
            .log(this, Level.FINE, "Error on stating the free space of page %s after its publication", e, measuredPages[i].getPageId());
      }
    releaseMeasuredPages();
  }

  /**
   * Adds a page a commit-time merge rebuilt to the pages of the commit, unless the replay changed nothing on it, as for a record
   * this transaction both created and deleted (issue #15843). Such a page leaves the commit, as a page that was never modified
   * does: the WAL record carries the modified ranges of a page and this one has none, so publishing it would advance its version on
   * this node only, and the followers would refuse the next commit to the page as a WAL version gap.
   */
  private void addRebasedPage(final MutablePage rebased, final List<MutablePage> pages) throws IOException {
    if (rebased.getModifiedRangeCount() == 0) {
      // the rebase loaded it through getPageToModify, which registered it again
      modifiedPages.remove(rebased.getPageId());
      accountFreeSpaceOfUnchangedPage(rebased);
      return;
    }
    database.getPageManager().checkPageVersion(rebased, false);
    pages.add(rebased);
  }

  /**
   * Settles the measurements {@link #deferFreeSpaceAccounting} kept for a page the commit does not publish because its rebase changed
   * nothing (issue #15843). The one taken on the image the rebase replaced describes a page nobody will read, and is forgotten. The
   * one taken on {@code page} describes the committed page, so it is stated now: it takes back what the inserts of this transaction
   * claimed on the page.
   */
  private void accountFreeSpaceOfUnchangedPage(final MutablePage page) {
    int kept = 0;
    for (int i = 0; i < measuredPageCount; i++) {
      if (measuredPages[i] == page)
        measuredPageBuckets[i].accountPublishedPage(page, measuredPageFreeSpace[i]);
      else if (!measuredPages[i].getPageId().equals(page.getPageId())) {
        measuredPageBuckets[kept] = measuredPageBuckets[i];
        measuredPages[kept] = measuredPages[i];
        measuredPageFreeSpace[kept++] = measuredPageFreeSpace[i];
      }
    }
    for (int i = kept; i < measuredPageCount; i++) {
      measuredPageBuckets[i] = null;
      measuredPages[i] = null;
    }
    measuredPageCount = kept;
  }

  private static boolean everyPageHasChanges(final List<MutablePage> pages) {
    for (final MutablePage page : pages)
      if (page.getModifiedRangeCount() == 0)
        return false;
    return true;
  }

  /** Forgets the measurements of {@link #deferFreeSpaceAccounting}, stated or not: on every transaction teardown path. */
  private void releaseMeasuredPages() {
    if (measuredPageBuckets == null)
      return;
    if (measuredPageBuckets.length > MAX_RETAINED_INSERT_RESERVATIONS) {
      measuredPageBuckets = null;
      measuredPages = null;
      measuredPageFreeSpace = null;
    } else {
      Arrays.fill(measuredPageBuckets, 0, measuredPageCount, null);
      Arrays.fill(measuredPages, 0, measuredPageCount, null);
    }
    measuredPageCount = 0;
  }

  /**
   * Records a brand-new record inserted into a FREE slot of an EXISTING page as rebasable: at commit, a
   * page-version conflict caused only by concurrent writes to OTHER slots of that page can be resolved by
   * replaying this insert on the newer committed page. No-op when the feature is off or the page is poisoned.
   * The caller ({@link LocalBucket}) passes the already-computed page/slot so no schema lookup happens per write.
   * <p>
   * No image of the record is passed or kept (#10661): the replay reads the bytes the slot holds on the page this
   * transaction wrote, which is also the right image for an insert this transaction overwrote in place afterwards.
   */
  public void trackRebasableInsert(final int fileId, final int pageNumber, final int slot) {
    if (!slotMerge)
      return;
    final long key = packPageKey(fileId, pageNumber);
    if (slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(key))
      return;
    if (slotRebaseByPage == null)
      slotRebaseByPage = new HashMap<>();
    final SlotRebaseBuffer buffer = slotRebaseByPage.computeIfAbsent(key, k -> new SlotRebaseBuffer());
    if (buffer.kindOf(slot) != SLOT_KIND_RECORD) {
      // An insert replays as a plain record write into a free slot, so it cannot follow a write of another shape on
      // the same slot (which would have left a pre-image the insert does not check). Cannot happen today - the
      // writers of those shapes poison the page - and poisoning here keeps it that way.
      poisonSlotRebasePage(fileId, pageNumber);
      return;
    }
    if (buffer.isDeleted(slot) && !buffer.isInserted(slot)) {
      // DELETE followed by an INSERT on the SAME slot within one transaction. LocalBucket.getFreeSpaceInPage never
      // hands back a slot this transaction has just freed (guarded by
      // ConcurrentRecordWriteTest.ConcurrentInsert.deletedSlotsAreRecycledByTheNextInsert), so this cannot happen today - but
      // replaying it as a plain insert would skip the pre-image check the delete relies on, so if that allocation
      // policy ever changes the page must fall back to a normal retry instead of silently mis-merging.
      poisonSlotRebasePage(fileId, pageNumber);
      return;
    }
    // #10661: no copy of the record is kept. The page this transaction wrote holds the very bytes, and the replay reads
    // them back from it only when the page really conflicts, so an insert retains nothing until commit. Account the NET
    // change in retained bytes: an image an earlier write kept for the slot is released, so it leaves the total.
    final byte[] prev = buffer.trackInsert(slot);
    if (prev != null)
      accountTrackedBytes(-prev.length);
  }

  /**
   * Records that a slot this transaction INSERTED (and tracked as such) now holds the HEAD chunk of a record that outgrew
   * the page, its chain written on other pages (issue #11788: insert a row, then set its large property, in one
   * transaction). The slot stays an insert, with no committed pre-image to check: the replay writes the head chunk,
   * read back from the page this transaction wrote, into the same free slot of the newer committed page.
   * <p>
   * Anything but a slot tracked as a plain insert poisons the page, and so does every later write that gives the slot
   * another shape (a collapse back to a plain record, a delete): {@link #trackRebasableUpdate} and
   * {@link #trackRebasableDelete} refuse a kind that differs from the one recorded here.
   */
  public void trackRebasableInsertSpilledToChunk(final int fileId, final int pageNumber, final int slot) {
    if (!slotMerge)
      return;
    final long key = packPageKey(fileId, pageNumber);
    if (slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(key))
      return;
    final SlotRebaseBuffer buffer = slotRebaseByPage != null ? slotRebaseByPage.get(key) : null;
    if (buffer == null || !buffer.isInserted(slot) || buffer.isDeleted(slot) || buffer.kindOf(slot) != SLOT_KIND_RECORD) {
      poisonSlotRebasePage(fileId, pageNumber);
      return;
    }
    final byte[] prev = buffer.trackInsert(slot);
    if (prev != null)
      accountTrackedBytes(-prev.length);
    buffer.trackKind(slot, SLOT_KIND_FIRST_CHUNK);
  }

  /**
   * Records a record update that stayed INSIDE its page - an overwrite of the same size or smaller, or a growth the
   * page could host by shifting the records that follow (#5279) - as rebasable, keeping {@code baseBody} (the
   * pre-image) so the rebase can distinguish a false page conflict (a concurrent write to another slot) from a
   * true one (a concurrent write to THIS record). No-op when the feature is off or the page is poisoned. The caller
   * passes the already-computed page/slot so no schema lookup happens per write.
   *
   * @param kind which slot shape the two images describe (see {@code SLOT_KIND_*}): the replay checks
   *             the committed marker against it, so a slot whose shape changed under us is a conflict, not a merge.
   */
  public void trackRebasableUpdate(final int fileId, final int pageNumber, final int slot, final byte[] baseBody,
      final byte[] finalBody, final byte kind) {
    if (!slotMerge)
      return;
    final long key = packPageKey(fileId, pageNumber);
    if (slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(key))
      return;
    if (slotRebaseByPage == null)
      slotRebaseByPage = new HashMap<>();
    final SlotRebaseBuffer buffer = slotRebaseByPage.computeIfAbsent(key, k -> new SlotRebaseBuffer());
    if (buffer.isTracked(slot) && buffer.kindOf(slot) != kind) {
      // The slot CHANGED SHAPE inside this transaction (a record that spilled into a chunk chain, a placeholder
      // rebuilt as a plain record): the pre-image kept for the first write no longer describes what the second one
      // started from, so the two writes cannot be replayed as one. The writers of those transitions poison the page
      // themselves - this is the belt that keeps a future one from silently mis-merging.
      poisonSlotRebasePage(fileId, pageNumber);
      return;
    }
    buffer.trackKind(slot, kind);
    final byte[] prevFinal = buffer.trackFinal(slot, finalBody);
    long delta = finalBody.length - (prevFinal != null ? prevFinal.length : 0);
    // First-touch base wins: a second in-tx update must still diff against the COMMITTED pre-image, not the
    // intermediate one. An insert-then-update keeps insert semantics (no base recorded). Only the FIRST base
    // capture for a slot adds to the retained-byte total.
    if (!buffer.isInserted(slot)) {
      // #11498: a vertex whose edge-list heads the commit merged onto a concurrent change starts from that change, not from
      // the image this transaction pinned before it
      final byte[] base = mergedEdgeListBases != null ? mergedEdgeListBaseOf(fileId, pageNumber, slot, baseBody) : baseBody;
      if (buffer.trackBaseIfAbsent(slot, base))
        delta += base.length;
    }
    accountTrackedBytes(delta);
  }

  private byte[] mergedEdgeListBaseOf(final int fileId, final int pageNumber, final int slot, final byte[] pinnedBase) {
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(fileId, false);
    if (bucket == null)
      return pinnedBase;
    final byte[] merged = mergedEdgeListBases.get(new RID(fileId, (long) pageNumber * bucket.getMaxRecordsInPage() + slot));
    return merged != null ? merged : pinnedBase;
  }

  /**
   * Records the DELETE of a plain in-place record - a single-slot change (zero the slot-table entry, optionally wipe
   * the content) that commutes with writes to every other slot of the page, exactly like the insert and the in-page
   * update above (#5569). {@code baseBody} is the pre-image captured BEFORE the optional content wipe-out, so the
   * replay can still tell a false page conflict from a concurrent write to THIS record. No-op when the feature is off
   * or the page is poisoned; the caller ({@link com.arcadedb.engine.LocalBucket}) keeps every other delete shape
   * (placeholder pointer or content, chunk chain, corrupted slot) poisoning the page.
   */
  public void trackRebasableDelete(final int fileId, final int pageNumber, final int slot, final byte[] baseBody) {
    if (!slotMerge)
      return;
    final long key = packPageKey(fileId, pageNumber);
    if (slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(key))
      return;
    if (slotRebaseByPage == null)
      slotRebaseByPage = new HashMap<>();
    final SlotRebaseBuffer buffer = slotRebaseByPage.computeIfAbsent(key, k -> new SlotRebaseBuffer());
    if (buffer.kindOf(slot) != SLOT_KIND_RECORD) {
      // Only the delete of a PLAIN in-place record is replayable (#5569): the caller keeps every other shape
      // poisoning its page, so reaching here after this transaction tracked the slot as a placeholder content or a
      // chunk head means the two writes no longer describe one replayable change.
      poisonSlotRebasePage(fileId, pageNumber);
      return;
    }
    // A null final image marks the slot as deleted. The image the slot held so far (if any) is released.
    final byte[] prevFinal = buffer.trackFinal(slot, null);
    long delta = -(prevFinal != null ? prevFinal.length : 0);
    // First-touch base wins, as for an update: a record this transaction already updated must still be diffed
    // against the COMMITTED pre-image, not against the intermediate image it wrote itself. A slot this transaction
    // INSERTED has no committed pre-image at all: it stays an insert-and-delete, replayed as nothing.
    if (!buffer.isInserted(slot) && buffer.trackBaseIfAbsent(slot, baseBody))
      delta += baseBody.length;
    accountTrackedBytes(delta);
  }

  /**
   * Marks the bucket page (fileId, pageNumber) as NOT rebasable via the slot merge: this transaction changed it in
   * a way that is not a single-slot insert, in-page update or plain-record delete (a placeholder or multi-page
   * record, a record that had to spill out of the page). Any tracked slots on it are dropped so a rebase can never
   * silently re-derive the page from committed-state + our slot writes. No-op when the feature is off.
   * <p>
   * As on the edge-append side, since #5596 this is the fast, precise opt-OUT and not the only line of defence:
   * {@link #isRebasableSlotPage(MutablePage)} also requires the page to prove that every byte this transaction
   * wrote there was declared replayable by this merge (see {@link MutablePage#beginCoveredWrite(int)}).
   * <p>
   * #5608 audited every call site to decide whether the ones the coverage proof now subsumes - most clearly the
   * multi-page writers', whose inline record-table writes are undeclared anyway - should be dropped. They stay,
   * all of them, because poisoning is not only a duplicate of the proof. It runs BEFORE the page is read and is
   * O(1); it makes {@link #isSlotRebasePagePoisoned(int, int)} true, which is what lets the write path skip the
   * pre-image/final-image record copies for every later write to the page (they would be allocated and then
   * discarded); and, since {@code reportCoverageDecline} deliberately ignores poisoned pages, it is what keeps a
   * DELIBERATE exclusion out of {@code mergesDeclinedByCoverage} - the statistic that exists to expose an
   * ACCIDENTAL one. Removing a redundant call would therefore cost allocations and blunt that signal, to save
   * nothing. Keep poisoning any page whose writes this merge cannot replay, even when the proof would catch it.
   */
  public void poisonSlotRebasePage(final int fileId, final int pageNumber) {
    if (!slotMerge)
      return;
    final long key = packPageKey(fileId, pageNumber);
    if (slotRebasePoisonedPages == null)
      slotRebasePoisonedPages = new LongHashSet();
    slotRebasePoisonedPages.add(key);
    if (slotRebaseByPage != null)
      slotRebaseByPage.remove(key);
  }

  /**
   * Bounds the heap the slot merge may retain within one transaction: once the running total of tracked images
   * exceeds {@link GlobalConfiguration#TX_PAGE_SLOT_MERGE_MAX_BYTES}, the merge is disabled for the remainder of the
   * transaction. Already-tracked pages are dropped (freeing their images) so a conflict on any of them now falls
   * back to a normal retry - a huge transaction degrades to plain MVCC instead of holding ~2x its touched records.
   * Only image bytes count: the per-page slot arrays of {@code SlotRebaseBuffer} are bounded by the page's slot count.
   */
  private void accountTrackedBytes(final long added) {
    slotRebaseTrackedBytes += added;
    if (slotRebaseTrackedBytes > slotMergeMaxBytes) {
      slotMerge = false;
      if (slotRebaseByPage != null)
        slotRebaseByPage.clear();
      // NOTE: slotRebasePoisonedPages is intentionally NOT cleared. Once slotMerge is off, isRebasableSlotPage
      // short-circuits so the set is not consulted anyway; keeping it costs nothing and avoids any assumption
      // that a poisoned page could become rebasable again after the feature disables mid-transaction.
    }
  }

  /** Whether this transaction already tracked a write to {@code slot} of page (fileId, pageNumber) for the slot merge. */
  private boolean isSlotTracked(final int fileId, final int pageNumber, final int slot) {
    if (slotRebaseByPage == null)
      return false;
    final SlotRebaseBuffer buffer = slotRebaseByPage.get(packPageKey(fileId, pageNumber));
    return buffer != null && buffer.isTracked(slot);
  }

  /**
   * True when {@code slot} of page (fileId, pageNumber) holds a record this transaction CREATED and is tracked as a
   * rebasable insert. Lets the update path recognise a write to a record of its own making: it has no committed
   * pre-image, so it must keep insert semantics (#5279) - and, for the record kinds normally left to the
   * edge-append merge, it is the ONLY mechanism that can replay it, since the edge merge cannot rebase a chunk the
   * committed page does not contain yet.
   */
  public boolean isSlotTrackedAsInsert(final int fileId, final int pageNumber, final int slot) {
    if (!slotMerge || slotRebaseByPage == null)
      return false;
    final SlotRebaseBuffer buffer = slotRebaseByPage.get(packPageKey(fileId, pageNumber));
    return buffer != null && buffer.isInserted(slot);
  }

  /**
   * True when a slot-merge write to page (fileId, pageNumber) has already been poisoned this transaction, so the
   * caller can skip building the (allocation-heavy) record-image copy for a page that can no longer be rebased.
   */
  public boolean isSlotRebasePagePoisoned(final int fileId, final int pageNumber) {
    return slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(packPageKey(fileId, pageNumber));
  }

  /**
   * True when this transaction registered at least one slot write on {@code pageId} that the disjoint-slot merge
   * could replay, ignoring whether the page can PROVE the rest of its changes are replayable too. See
   * {@link #hasReplayableEdgeAppends(PageId)}.
   */
  private boolean hasReplayableSlotWrites(final PageId pageId) {
    if (!slotMerge || slotRebaseByPage == null)
      return false;
    final long key = packPageKey(pageId.getFileId(), pageId.getPageNumber());
    if (slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(key))
      return false;
    return slotRebaseByPage.containsKey(key);
  }

  private boolean isRebasableSlotPage(final MutablePage page) {
    // #5596: same coverage proof as the edge-append merge - the page is re-derived from the tracked slot writes
    // alone, so any byte written outside a slot-merge declaration disqualifies it.
    return hasReplayableSlotWrites(page.getPageId()) && page.isFullyCoveredBy(MutablePage.COVERAGE_SLOT_MERGE)
        && areReadsFromOwnImageCurrent(page, true);
  }

  /**
   * Whether every read this transaction served from its own image of {@code page} still holds on the committed page (#11590).
   * Under {@code READ_COMMITTED} that image was taken at the transaction's first write to the page and misses what others
   * committed there since, while the merges replay the transaction's writes onto the newer page and check only the slots it
   * wrote: a decision taken on a slot of the image that changed meanwhile, or on the image as a whole, would be committed too.
   * A slot the merge replays is not compared (the slot merge checks the pre-image of a slot it replays, the edge-append merge
   * re-applies appends that commute); every other slot read must hold the same record on both pages, or none on either. Runs on
   * the conflict path only, under the commit lock.
   *
   * @param bySlotMerge true for the slot merge, whose replayed slots are the ones it tracked, false for the edge-append merge,
   *                    whose replayed slots are the edge-list segments this transaction appended to
   */
  private boolean areReadsFromOwnImageCurrent(final MutablePage page, final boolean bySlotMerge) {
    // #13572: every read of the page was made before anybody else committed to it, so each one read the committed page plus this
    // transaction's own writes; what was committed since is a phantom READ_COMMITTED allows, and the merges may replay over it
    if (!page.isStaleReadRecorded())
      return true;
    final boolean wholePage = page.isWholePageRead();
    if (!wholePage && page.nextSlotRead(0) < 0 && (bySlotMerge || !hasAppendedChunkReadOn(page.getPageId())))
      return true;

    final PageId pageId = page.getPageId();
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(pageId.getFileId(), false);
    if (bucket == null)
      return false;
    final SlotRebaseBuffer buffer = bySlotMerge ? slotRebaseByPage.get(packPageKey(pageId.getFileId(), pageId.getPageNumber())) : null;
    try {
      final ImmutablePage committed = committedPage(pageId, bucket.getPageSize());
      if (committed == null)
        return false;
      // a scan of the page read every slot of it, the ones it did not find included
      final int scanned = wholePage ? Math.max(bucket.getSlotCountInPage(page), bucket.getSlotCountInPage(committed)) : 0;
      for (int slot = 0; slot < scanned; slot++) {
        if (!page.isUnusedSlotsRead() && !page.isSlotRead(slot) && bucket.isSlotUnused(page, slot))
          // #15892: a scan read this slot from the committed page, so a record there is one it returned, or one committed after it: the
          // phantom READ_COMMITTED allows, as when the image was not stale yet (#13572)
          continue;
        if (!isReplayedSlot(bucket, pageId, buffer, slot) && !isReadSlotCurrent(bucket, page, committed, slot))
          return false;
      }
      for (int slot = page.nextSlotRead(scanned); slot >= 0; slot = page.nextSlotRead(slot + 1))
        if (!isReplayedSlot(bucket, pageId, buffer, slot) && !isReadSlotCurrent(bucket, page, committed, slot))
          return false;
      return bySlotMerge || areAppendedChunksReadCurrent(bucket, page, committed);
    } catch (final IOException e) {
      // a page that cannot be read cannot vouch for the reads: the conflict stands and the transaction retries
      return false;
    }
  }

  /** Whether the merge replays {@code slot}: tracked by {@code buffer} for the slot merge, an appended segment otherwise. */
  private boolean isReplayedSlot(final LocalBucket bucket, final PageId pageId, final SlotRebaseBuffer buffer, final int slot) {
    if (buffer != null)
      return buffer.isTracked(slot);
    return edgeAppendsBySegment != null && edgeAppendsBySegment.containsKey(recordAt(bucket, pageId, slot));
  }

  private static RID recordAt(final LocalBucket bucket, final PageId pageId, final int slot) {
    return new RID(pageId.getFileId(), (long) pageId.getPageNumber() * bucket.getMaxRecordsInPage() + slot);
  }

  /** Whether the application read a chunk on {@code pageId} that this transaction appended to (#11590). */
  private boolean hasAppendedChunkReadOn(final PageId pageId) {
    if (edgeAppendsBySegment == null)
      return false;
    foldReadsOfAppendedChunks();
    final long pageKey = packPageKey(pageId.getFileId(), pageId.getPageNumber());
    for (final Map.Entry<RID, EdgeAppendBuffer> entry : edgeAppendsBySegment.entrySet())
      if (entry.getValue().readByApplication && edgeSegmentPageKey(entry.getKey()) == pageKey)
        return true;
    return false;
  }

  /**
   * Whether every chunk on {@code image} that this transaction appended to, and the application read, holds on {@code committed}
   * what it held when this transaction read it (#11590): the chunk this transaction holds is its appends on top of the chunk as it
   * read it, so replaying the same appends onto the committed chunk gives it back byte for byte only when nobody else changed the
   * chunk meanwhile. The edge-append merge would take any other change, and the read missed it.
   */
  private boolean areAppendedChunksReadCurrent(final LocalBucket bucket, final MutablePage image, final ImmutablePage committed) {
    final PageId pageId = image.getPageId();
    final long pageKey = packPageKey(pageId.getFileId(), pageId.getPageNumber());
    for (final Map.Entry<RID, EdgeAppendBuffer> entry : edgeAppendsBySegment.entrySet()) {
      final EdgeAppendBuffer appends = entry.getValue();
      final RID chunk = entry.getKey();
      if (!appends.readByApplication || edgeSegmentPageKey(chunk) != pageKey)
        continue;
      final int slot = (int) (chunk.getPosition() % bucket.getMaxRecordsInPage());
      final byte[] read = bucket.readPlainRecordBody(image, slot);
      final byte[] current = bucket.readPlainRecordBody(committed, slot);
      if (read == null || current == null || read.length != current.length)
        return false;
      final MutableEdgeSegment replayed = new MutableEdgeSegment(database, chunk, new Binary(current));
      for (int i = 0; i < appends.size; ++i)
        if (!replayed.add(new RID(appends.edgeBucket[i], appends.edgePosition[i]),
            new RID(appends.vertexBucket[i], appends.vertexPosition[i])))
          return false;
      if (!Arrays.equals(replayed.getContent().toByteArray(), read))
        return false;
    }
    return true;
  }

  /**
   * Folds the reads recorded on the pages of the chunks this transaction appended to into their {@link EdgeAppendBuffer} (#11590),
   * once per commit and before any merge drops a page: such a read was the application's, an append records none of its own
   * there (see {@link #beginEdgeAppend()}), and the merges of the chunk's page and of its vertex's page both need to know it.
   */
  private void foldReadsOfAppendedChunks() {
    if (appendedChunkReadsFolded || edgeAppendsBySegment == null || modifiedPages == null)
      return;
    appendedChunkReadsFolded = true;
    for (final Map.Entry<RID, EdgeAppendBuffer> entry : edgeAppendsBySegment.entrySet()) {
      final EdgeAppendBuffer appends = entry.getValue();
      if (appends.readByApplication)
        continue;
      final RID chunk = entry.getKey();
      final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(chunk.getBucketId(), false);
      if (bucket == null)
        continue;
      final int maxRecordsInPage = bucket.getMaxRecordsInPage();
      final MutablePage image = modifiedPages.get(new PageId(database, chunk.getBucketId(), (int) (chunk.getPosition() / maxRecordsInPage)));
      if (image != null && (image.isWholePageRead() || image.isSlotRead((int) (chunk.getPosition() % maxRecordsInPage))))
        appends.readByApplication = true;
    }
  }

  /**
   * Whether {@code slot} holds on {@code committed} the record this transaction read from {@code image} (#11590): the same plain
   * record, or no record on either page. A record that is not plain on one of them is taken as changed. A vertex that changed
   * only in the heads of its edge lists is still the one read when this transaction appended to each list whose head moved: the
   * edge-append merge and the edge-list head merge (#11498) reconcile a head moved under such appends. A moved head of a list
   * whose chunk the application read is a stale read of that list: a walk of that list started from the head it read, and missed
   * the chunk the other transaction put in front of it.
   * <p>
   * A moved head of a list it did not append to is a stale read only when a traversal read that head off the vertex, which
   * {@link #trackEdgeListHeadReadFromOwnImage} records (#12320). A vertex read for what it is - its type, its properties, the
   * vertex a {@code MATCH (a {uuid: ..})} binds before a relationship is created from it - read neither list: a concurrent
   * transaction that gave it its first relationship in the other direction, or a new chunk in front of a full one, changed
   * nothing that read decided on. Refusing it threw away most commits of concurrent relationship loads on shared vertices
   * (issue #12642).
   */
  private boolean isReadSlotCurrent(final LocalBucket bucket, final MutablePage image, final ImmutablePage committed,
      final int slot) {
    final byte[] read = bucket.readPlainRecordBody(image, slot);
    final byte[] current = bucket.readPlainRecordBody(committed, slot);
    if (read == null || current == null)
      return read == null && current == null && bucket.isSlotFree(image, slot) && bucket.isSlotFree(committed, slot);
    if (Arrays.equals(read, current))
      return true;

    if (read.length != current.length || read.length < VERTEX_HEADS_END
        || read[0] != Vertex.RECORD_TYPE || current[0] != Vertex.RECORD_TYPE
        || !Arrays.equals(read, VERTEX_HEADS_END, read.length, current, VERTEX_HEADS_END, current.length))
      return false;

    final boolean outMoved = !Arrays.equals(read, VERTEX_OUT_HEAD_OFFSET, VERTEX_IN_HEAD_OFFSET, current, VERTEX_OUT_HEAD_OFFSET,
        VERTEX_IN_HEAD_OFFSET);
    final boolean inMoved = !Arrays.equals(read, VERTEX_IN_HEAD_OFFSET, VERTEX_HEADS_END, current, VERTEX_IN_HEAD_OFFSET,
        VERTEX_HEADS_END);
    final RID vertex = recordAt(bucket, image.getPageId(), slot);
    boolean outAppended = false;
    boolean inAppended = false;
    boolean outRead = false;
    boolean inRead = false;
    if (edgeAppendsBySegment != null) {
      foldReadsOfAppendedChunks();
      for (final EdgeAppendBuffer appends : edgeAppendsBySegment.values())
        if (vertex.equals(appends.owner)) {
          if (appends.ownerOut) {
            outAppended = true;
            outRead |= appends.readByApplication;
          } else {
            inAppended = true;
            inRead |= appends.readByApplication;
          }
        }
    }
    return (!outMoved || (outAppended ? !outRead : !isHeadReadFromOwnImage(vertex, true)))
        && (!inMoved || (inAppended ? !inRead : !isHeadReadFromOwnImage(vertex, false)));
  }

  /** Whether a traversal read the outgoing ({@code out}) or incoming head of {@code vertex} off this transaction's own image. */
  private boolean isHeadReadFromOwnImage(final RID vertex, final boolean out) {
    final RidHashSet read = out ? outHeadsReadFromOwnImage : inHeadsReadFromOwnImage;
    return read != null && read.contains(vertex);
  }

  /**
   * Records that a record read was served from {@code page} at slot {@code slot}, so a commit-time merge of the page can tell a
   * decision taken on the transaction's own image of it (#11590). Under {@code READ_COMMITTED} a page this transaction holds
   * modified is that image, taken at its first write: it misses what others committed to the page since, and the merges must
   * not replay this transaction's writes onto the newer page when they may rest on such a read. Only a page the transaction
   * holds modified is recorded, while it runs: nothing is allocated for any other read.
   */
  public void trackReadFromPage(final BasePage page, final int slot) {
    if (page instanceof MutablePage mutable && isTrackingReadsFromOwnImage()) {
      ++ownImageReads;
      if (edgeAppendDepth > 0)
        deferRead(mutable, slot);
      else
        recordReadOf(mutable, slot);
    }
  }

  /** @param slot the slot read, {@link #WHOLE_PAGE} or {@link #ALL_RECORDS} */
  private void recordReadOf(final MutablePage image, final int slot) {
    if (slot == ALL_RECORDS)
      image.markAllRecordsRead();
    else if (slot == WHOLE_PAGE)
      image.markWholePageRead();
    else
      image.markSlotRead(slot);
    noteReadStaleness(image);
  }

  /**
   * Notes on {@code image} whether the read just recorded on it was made when the image was already stale (#13572): another
   * transaction had committed to the page after this transaction's first write to it, which is what the image misses. A read made
   * before that saw the committed page plus this transaction's own writes, a valid {@code READ_COMMITTED} read: a commit landing on
   * the page after it is an ordinary phantom, and must not refuse the merge of the page, as it does not refuse the merge of a
   * transaction that did not read. One page-version lookup per read until the page is found stale, and none after. An image this
   * transaction did not take from a committed page (one it created, or one that is no longer the image it holds) is taken as stale.
   */
  private void noteReadStaleness(final MutablePage image) {
    if (image.isStaleReadRecorded())
      return;
    if (modifiedPages == null || modifiedPages.get(image.getPageId()) != image || isCommittedPageNewer(image))
      image.markStaleReadRecorded();
  }

  /** Whether a transaction committed to the page of {@code image} after the image was taken (#13572), as the commit checks it. */
  private boolean isCommittedPageNewer(final MutablePage image) {
    final PageId pageId = image.getPageId();
    try {
      int committed = database.getPageManager().getMostRecentVersionOfPage(pageId, image.getPhysicalSize());
      // #6965: a version the replication log already assigned to the page is the most recent one, as for the commit's own check
      if (database.getEmbedded() instanceof LocalDatabase localDatabase) {
        final PageVersionReservations reservations = localDatabase.getPageVersionReservations();
        if (reservations != null)
          committed = Math.max(committed, reservations.reservedVersion(pageId));
      }
      return committed != image.getVersion();
    } catch (final IOException e) {
      // a page that cannot be read cannot vouch for the read
      return true;
    }
  }

  /**
   * How many record reads this transaction served from its own image of a page so far (#12320): a reader compares the value
   * before and after a read to tell whether the record it built rests on that image, which misses what others committed to the
   * page after this transaction's first write to it.
   */
  public long getOwnImageReads() {
    return ownImageReads;
  }

  /**
   * Records that a traversal read the head of the outgoing ({@code out}) or incoming edge list of {@code vertex} off a vertex
   * loaded from this transaction's own image of its page (#12320). The head is the one of that image: when the transaction then
   * writes the vertex and a concurrent transaction moved that head meanwhile, the edge-list head merge refuses the commit, as it
   * does for a head read off the vertex the transaction queued ({@code MutableVertex.isEdgeListHeadRead}). Nothing is recorded
   * where no read is served from the transaction's own image, or by an edge append.
   */
  public void trackEdgeListHeadReadFromOwnImage(final RID vertex, final boolean out) {
    if (vertex == null || edgeAppendDepth > 0 || !isTrackingReadsFromOwnImage())
      return;
    if (out) {
      if (outHeadsReadFromOwnImage == null)
        outHeadsReadFromOwnImage = new RidHashSet();
      outHeadsReadFromOwnImage.add(vertex);
    } else {
      if (inHeadsReadFromOwnImage == null)
        inHeadsReadFromOwnImage = new RidHashSet();
      inHeadsReadFromOwnImage.add(vertex);
    }
  }

  /**
   * Whether a head of {@code vertex} that a traversal read off this transaction's own image of its page (#12320) differs from
   * the head on {@code committedImage}: a commit must not write the vertex from that image under a decision taken on the head
   * it replaced. A read image that is no plain vertex record answers true, which keeps the conflict.
   */
  private boolean isOwnImageHeadReadStale(final LocalBucket bucket, final RID vertex, final byte[] committedImage) {
    final boolean outRead = isHeadReadFromOwnImage(vertex, true);
    final boolean inRead = isHeadReadFromOwnImage(vertex, false);
    if (!outRead && !inRead)
      return false;
    final MutablePage image = ownPageImageOf(bucket, vertex);
    final byte[] read = image != null ? bucket.readPlainRecordBody(image, (int) (vertex.getPosition() % bucket.getMaxRecordsInPage())) : null;
    if (read == null || read.length < VERTEX_HEADS_END || read[0] != Vertex.RECORD_TYPE)
      return true;
    return (outRead && !Objects.equals(edgeListHeadAt(read, VERTEX_OUT_HEAD_OFFSET), edgeListHeadAt(committedImage, VERTEX_OUT_HEAD_OFFSET)))
        || (inRead && !Objects.equals(edgeListHeadAt(read, VERTEX_IN_HEAD_OFFSET), edgeListHeadAt(committedImage, VERTEX_IN_HEAD_OFFSET)));
  }

  /** Whether a traversal read a head of {@code vertex} off a vertex loaded from this transaction's own image of its page. */
  private boolean isEdgeListHeadRead(final MutableVertex vertex, final boolean out) {
    return vertex.isEdgeListHeadRead(out) || isHeadReadFromOwnImage(vertex.getIdentity(), out);
  }

  /**
   * {@link #trackReadFromPage(BasePage, int)} for a scan of the page (#11590), which reads the slots the image has no record in from the
   * committed page (#15892): the caller asked {@code LocalBucket.committedPageHiddenByImage} for it, BEFORE this call. In that order a
   * commit landing between the two is noted as a stale read of the records of the image; in the other one the scan could return a record
   * of that commit next to the records it replaced, and nothing would tell the commit of this transaction.
   */
  public boolean trackScanOfPage(final BasePage page) {
    final long ownImageReadsBefore = ownImageReads;
    trackReadFromPage(page, ALL_RECORDS);
    // #12320: whether the scan reads the page from the transaction's own image, which the records built from it carry
    return ownImageReads != ownImageReadsBefore;
  }

  /**
   * Records on {@code image} the reads of a scan that goes on with a page it took before the transaction wrote it (#11590): a slot with
   * no record is read from that page too, not from the committed one.
   */
  public void trackScanOfKeptPage(final MutablePage image) {
    trackReadFromPage(image, WHOLE_PAGE);
  }

  /**
   * The transaction's own image of {@code pageId} when it holds one and records the reads of it (#11590), null otherwise. For a
   * reader that keeps a page across calls, a bucket scan between two batches: the transaction may have written the page meanwhile,
   * and what the reader reads on is then as stale as that image.
   */
  public MutablePage getOwnImageForTracking(final PageId pageId) {
    return modifiedPages != null && isTrackingReadsFromOwnImage() ? modifiedPages.get(pageId) : null;
  }

  /**
   * Opens the window of an edge append (#11590), closed by {@link #endEdgeAppend()} in a {@code finally}; nested windows count. The
   * append reads the vertex's head pointer and the chunk it appends to, and those reads are not decisions of the application: the
   * edge-append merge replays the append onto whatever the chunk holds at commit. They are kept apart while the append runs, and
   * when the outermost window closes every one is recorded except a read of a chunk an append of this window then wrote in place,
   * so a read recorded on an appended chunk is always the application's. Only those: a listener the append's own loads fire that
   * reads another chunk, one this transaction appended to earlier, is recorded as the application's read it is.
   */
  public void beginEdgeAppend() {
    ++edgeAppendDepth;
  }

  /**
   * Suspends the edge-append window while a record listener runs (#11590), returning the depth to hand back to
   * {@link #resumeEdgeAppend(int)} in a {@code finally}. A listener the append's own loads and saves fire is the application: what it
   * reads, the chunk being appended to included, is recorded as a read of the application, as it is outside any append. An append
   * the listener makes opens a window of its own and, closing it, records the reads the suspended window deferred so far: that only
   * gives up the edge-append merge, never a read.
   */
  public int suspendEdgeAppend() {
    final int depth = edgeAppendDepth;
    edgeAppendDepth = 0;
    return depth;
  }

  /** Gives back the window {@link #suspendEdgeAppend()} suspended (#11590). */
  public void resumeEdgeAppend(final int depth) {
    edgeAppendDepth = depth;
  }

  /** Closes the window {@link #beginEdgeAppend()} opened (#11590). */
  public void endEdgeAppend() {
    if (--edgeAppendDepth > 0)
      return;
    edgeAppendDepth = 0;
    for (int i = 0; i < deferredReads; ++i) {
      final MutablePage page = deferredReadPages[i];
      final int slot = deferredReadSlots[i];
      deferredReadPages[i] = null;
      if (slot < 0 || !isChunkAppendedInWindow(page.getPageId(), slot))
        recordReadOf(page, slot);
    }
    deferredReads = 0;
    for (int i = 0; i < deferredChunkReads; ++i) {
      final RID chunk = deferredChunkReadRIDs[i];
      deferredChunkReadRIDs[i] = null;
      if (!isAppendedInWindow(chunk))
        markChunkRead(chunk);
    }
    deferredChunkReads = 0;
    if (chunksAppendedInWindow != null && chunksAppendedInWindow.size() > CHUNKS_APPENDED_IN_WINDOW_KEPT)
      chunksAppendedInWindow = null;
    else if (chunksAppendedInWindow != null)
      chunksAppendedInWindow.clear();
  }

  private void resetEdgeAppendReads() {
    edgeAppendDepth = 0;
    deferredReadPages = null;
    deferredReadSlots = null;
    deferredReads = 0;
    deferredChunkReadRIDs = null;
    deferredChunkReads = 0;
    chunksAppendedInWindow = null;
    appendedChunkReadsFolded = false;
  }

  /**
   * Records, while an edge-append window is open, that an append of it wrote {@code chunk} in place (#11590): the window's read of
   * that chunk was the append's own. Called for each append tracked for the edge-append merge, and by a batch of appends that writes
   * its chunks as rewrites, which the slot merge replays the same way.
   */
  public void noteChunkAppendedInWindow(final RID chunk) {
    if (edgeAppendDepth == 0)
      return;
    if (chunksAppendedInWindow == null)
      chunksAppendedInWindow = new RidHashSet(16);
    chunksAppendedInWindow.add(chunk);
  }

  private boolean isAppendedInWindow(final RID chunk) {
    return chunksAppendedInWindow != null && chunksAppendedInWindow.contains(chunk);
  }

  private boolean isChunkAppendedInWindow(final PageId pageId, final int slot) {
    if (chunksAppendedInWindow == null || chunksAppendedInWindow.isEmpty())
      return false;
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(pageId.getFileId(), false);
    return bucket != null && isAppendedInWindow(recordAt(bucket, pageId, slot));
  }

  private void deferRead(final MutablePage page, final int slot) {
    if (deferredReadPages == null) {
      deferredReadPages = new MutablePage[8];
      deferredReadSlots = new int[8];
    } else if (deferredReads == deferredReadPages.length) {
      deferredReadPages = Arrays.copyOf(deferredReadPages, deferredReads << 1);
      deferredReadSlots = Arrays.copyOf(deferredReadSlots, deferredReads << 1);
    }
    deferredReadPages[deferredReads] = page;
    deferredReadSlots[deferredReads++] = slot;
  }

  /**
   * Records a read of edge-list chunk {@code rid} that a reader served from {@link #getWrittenRecord(RID)}, the object this
   * transaction queued for it, as {@link #getRecordFromCache(RID)} records one (#11590, #11769): an adjacency scan of the list.
   */
  public void trackReadOfWrittenEdgeSegment(final RID rid) {
    trackReadOfWrittenChunk(rid);
  }

  /**
   * Records a read of edge-list chunk {@code rid} served from the object this transaction queued for it (#11590): the chunk it
   * holds is its own writes on top of the chunk as it read it, and the commit-time merges replay those writes onto the committed
   * chunk. Recorded on the chunk's slot of the page the transaction holds, as a read from that page is; deferred inside an
   * edge-append window like the window's page reads.
   */
  private void trackReadOfWrittenChunk(final RID rid) {
    if (!isTrackingReadsFromOwnImage())
      return;
    if (edgeAppendDepth == 0) {
      markChunkRead(rid);
      return;
    }
    if (deferredChunkReadRIDs == null)
      deferredChunkReadRIDs = new RID[4];
    else if (deferredChunkReads == deferredChunkReadRIDs.length)
      deferredChunkReadRIDs = Arrays.copyOf(deferredChunkReadRIDs, deferredChunkReads << 1);
    deferredChunkReadRIDs[deferredChunkReads++] = rid;
  }

  private void markChunkRead(final RID rid) {
    // #11769: on a page this transaction created too, where it puts the first chunk of a list, or a chunk in front of a full one:
    // the edge-list head merge asks whether the application read such a chunk
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(rid.getBucketId(), false);
    final MutablePage image = bucket != null ? ownPageImageOf(bucket, rid) : null;
    if (image != null) {
      image.markSlotRead((int) (rid.getPosition() % bucket.getMaxRecordsInPage()));
      noteReadStaleness(image);
    }
  }

  private boolean isTrackingReadsFromOwnImage() {
    // REPEATABLE_READ reads every page as it stood at the transaction's first access, which its own image is. The commit's own
    // reads (COMMIT_1ST_PHASE) run under the commit lock and decide nothing a merge could replay.
    return status == STATUS.BEGUN && isolationLevel == Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED && (slotMerge
        || edgeAppendMerge);
  }

  /**
   * Reports, ONCE per page and only when the transaction is really about to fail, that a merge which had tracked
   * writes on {@code page} was refused solely because the page could not prove the rest of its changes replayable
   * (#5596). Counting inside the {@code isRebasable*} predicates instead would double-count a page both merges
   * looked at, and could even count a decline for a page the other merge went on to rebase - which would make the
   * one statistic meant to expose a forgotten declaration untrustworthy.
   * <p>
   * #5608: TOTAL IN PRODUCTION by construction. It runs inside the {@code catch (ConcurrentModificationException)} of
   * the commit loop, one statement before {@code throw e}, so anything thrown here would REPLACE the conflict the
   * caller is propagating with a different one - {@link #hasReplayableEdgeAppends(PageId)} alone reaches
   * {@link #edgeSegmentPageKey(RID)}, which raises on a bucket it cannot resolve. Swallowing here, rather than making
   * that one call non-throwing, is deliberate: it also covers whatever a future diagnostic adds to this method.
   * <p>
   * "In production" is the precise claim, and the assertion in the catch block is exactly where it stops holding: an
   * {@code AssertionError} is not a {@code RuntimeException}, so under {@code -ea} (surefire's default) a genuine bug
   * on this path DOES escape and replace the caller's conflict. That is the point - a defect in the diagnostic must
   * fail a test loudly rather than hide behind the guarantee - and it costs nothing where the guarantee matters,
   * since assertions are off in a production JVM and the swallow is then unconditional.
   * <p>
   * Auditing that path is what exposed the bug fixed alongside this guard: the lookup used to raise
   * {@code SchemaException}, which is NOT a {@link NeedRetryException}, so the commit's generic
   * {@code catch (Exception)} would have wrapped it into a plain {@code TransactionException} - a hard failure where
   * a retry was intended. That is fixed at the source now (see {@code edgeSegmentPageKey}), and this guard remains
   * the reason a diagnostic cannot rewrite the caller's verdict whatever it starts throwing next.
   */
  private void reportCoverageDecline(final MutablePage page) {
    try {
      final PageId pageId = page.getPageId();
      final boolean edgeDeclined = hasReplayableEdgeAppends(pageId)//
          && !page.isFullyCoveredBy(MutablePage.COVERAGE_EDGE_APPEND_MERGE);
      final boolean slotDeclined = hasReplayableSlotWrites(pageId)//
          && !page.isFullyCoveredBy(MutablePage.COVERAGE_SLOT_MERGE);
      if (!edgeDeclined && !slotDeclined)
        // An ordinary conflict on a page no merge ever tracked: nothing to do with coverage.
        return;

      database.getPageManager().incrementMergesDeclinedByCoverage();
      LogManager.instance().log(this, Level.FINE,
          "%s merge declined page %s: it carries changes no tracked write accounts for",
          edgeDeclined && slotDeclined ? "Edge-append and slot" : edgeDeclined ? "Edge-append" : "Slot", pageId);
    } catch (final RuntimeException diagnosticError) {
      // The conflict the caller is about to rethrow is the truth; losing one counter increment is not worth
      // corrupting it. Logged at FINE so the swallowed cause is still recoverable when debugging this path.
      //
      // FINE, and not WARNING, because a bug here would fire on EVERY declined merge of a contended page: a louder
      // level would turn one defect into a log flood on the very path that is already under pressure. The cost is
      // that a programming error introduced into this method later (an NPE, a bad index) would be swallowed as
      // quietly as the engine exception this catch exists for - so the assertion below draws the line between the
      // two. It fails fast under -ea (surefire's default) at zero production cost, exactly like the leaked-coverage
      // check in MutablePage.beginCoveredWrite; every exception this method can legitimately meet is an
      // ArcadeDBException (SchemaException from the bucket lookup, ConcurrentModificationException from its
      // sibling branch), so anything else is a defect in the diagnostic itself and not a state it must tolerate.
      assert diagnosticError instanceof ArcadeDBException :
          "reportCoverageDecline is a diagnostic and must not fail on its own: " + diagnosticError;

      LogManager.instance().log(this, Level.FINE, "Unable to report the coverage decline of page %s", diagnosticError,
          page.getPageId());
    }
  }

  /**
   * Replays this transaction's tracked slot writes for {@code pageId} on top of the current committed version of
   * that page, resolving a version conflict caused solely by concurrent writes to OTHER slots on the same page.
   * Runs only on the leader/embedded commit, while the bucket file's commit lock is held (so the current version
   * is stable), and only for a page whose every modification this transaction made was a tracked disjoint-slot
   * insert or an update that stayed inside the page.
   *
   * @param ownPage the page as this transaction wrote it: the final images of the slots it INSERTED are read from it
   *                (#10661), everything else comes from the images tracked at write time.
   *
   * @return the freshly rebased page, ALREADY COMPRESSED and ready to be version-checked and committed. The
   * compression is part of the contract, not the caller's job: see the note at the end of the method body (#5608).
   *
   * @throws ConcurrentModificationException if a slot was taken/changed by a concurrent commit (a true conflict)
   *                                         or the page can no longer host a record: the caller falls back to a
   *                                         normal full-transaction retry.
   */
  private MutablePage rebaseSlots(final MutablePage ownPage) throws IOException {
    final PageId pageId = ownPage.getPageId();
    final long key = packPageKey(pageId.getFileId(), pageId.getPageNumber());
    final SlotRebaseBuffer buffer = slotRebaseByPage.get(key);

    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(pageId.getFileId());

    // The images of the slots this transaction inserted are read from the page it wrote (#10661) BEFORE that page is dropped: the array
    // of the dropped page then becomes the copy of the committed page (spareBuffer), and no byte of it is read after that
    final byte[][] ownImages = new byte[buffer.state.length][];
    for (int slot = 0; slot < buffer.state.length; slot++) {
      if (!buffer.isTracked(slot) || !buffer.isFinalImageOnPage(slot))
        continue;
      // #11788: an insert that outgrew the page left a chunk head in its slot
      ownImages[slot] = buffer.kindOf(slot) == SLOT_KIND_FIRST_CHUNK ?
          bucket.readHeadChunkImage(ownPage, slot) :
          bucket.readPlainRecordBody(ownPage, slot);
      if (ownImages[slot] == null)
        // Cannot happen while every later write to the slot either tracks an image of its own or poisons the page.
        // Refusing the merge is the safe answer if it ever does: the retry re-runs the whole transaction.
        throw new ConcurrentModificationException("Slot rebase not possible on page " + pageId + " slot " + slot
            + " (the inserted record is no longer a plain record on the transaction's page). Please retry the operation");
    }

    // Drop the stale copies so the reload observes the current committed version of the page.
    modifiedPages.remove(pageId);
    immutablePages.remove(pageId);

    final MutablePage committed;
    // A statement still open could hold the dropped page (to take the statement back), so then its array is not spare. After this the
    // method reads only the metadata of the dropped page (isWholePageRead, isSlotRead: a flag and a bit set), never its bytes
    if (statement == null) {
      spareBuffer = ownPage.getContent().array();
      spareBufferPageId = pageId;
    }
    try {
      committed = getPageToModify(pageId, bucket.getPageSize(), false);
    } finally {
      spareBuffer = null;
      spareBufferPageId = null;
    }

    // ascending slot order; entries past the last slot written are simply untracked (state 0)
    for (int slot = 0; slot < buffer.state.length; slot++) {
      if (!buffer.isTracked(slot))
        continue;
      final boolean insertedHere = buffer.isInserted(slot);
      final byte[] finalBody = buffer.isFinalImageOnPage(slot) ? ownImages[slot] : buffer.finalBodyOf(slot);

      if (finalBody == null) {
        // DELETE (#5569). A slot this transaction both CREATED and deleted never existed on the committed page: its
        // net effect there is nothing, so it must be skipped entirely - looking for a pre-image that cannot be there
        // would turn a perfectly mergeable transaction into a conflict.
        if (insertedHere)
          continue;
        if (!bucket.rebaseRecordDeleteOnPage(committed, slot, buffer.baseBodyOf(slot)))
          throw new ConcurrentModificationException("Slot rebase not possible on page " + pageId + " slot " + slot
              + " (concurrent change to the record being deleted). Please retry the operation");
        continue;
      }

      final byte[] baseBody = insertedHere ? null : buffer.baseBodyOf(slot);
      // #11590: appends replayed onto a chunk somebody else appended to meanwhile, only when the application did not read the chunk
      // this transaction holds, which misses those entries
      if (!bucket.rebaseRecordOnPage(committed, slot, finalBody, baseBody, buffer.kindOf(slot))//
          && (insertedHere || buffer.kindOf(slot) != SLOT_KIND_RECORD
          || ownPage.isStaleReadRecorded() && (ownPage.isWholePageRead() || ownPage.isSlotRead(slot))
          || !replayEdgeAppendsOnSlot(bucket, committed, slot, baseBody, finalBody)))
        throw new ConcurrentModificationException(
            "Slot rebase not possible on page " + pageId + " slot " + slot + " (concurrent change to the same record). Please retry the operation");
    }

    // #5608: MUST stay here, in the method that produces the rebased page. A shrinking update or a delete replayed
    // above leaves a hole exactly as the original write did, and re-running the compression is what makes
    // compressPage's COVERAGE_ALL_MERGES declaration true rather than merely plausible (a declaration that, without
    // this call, would vouch for a defrag the rebase silently dropped). Pinned by PageWriteCommitTest.
    bucket.compressPage(committed, false);

    // Counted AFTER the compression, for the reason given at the end of rebaseEdgeAppends: only a merge that really
    // produced a committable page belongs in the statistic operators watch.
    database.getPageManager().incrementTxPageSlotMerges();
    return committed;
  }

  @Override
  public boolean isActive() {
    return status != STATUS.INACTIVE;
  }

  public Map<String, Object> getStats() {
    final LinkedHashMap<String, Object> map = new LinkedHashMap<>();

    final Set<Integer> involvedFiles = new LinkedHashSet<>();
    if (modifiedPages != null)
      for (final PageId pid : modifiedPages.keySet())
        involvedFiles.add(pid.getFileId());
    if (newPages != null)
      for (final PageId pid : newPages.keySet())
        involvedFiles.add(pid.getFileId());
    involvedFiles.addAll(newPageCounters.keySet());

    map.put("status", status.name());
    map.put("involvedFiles", involvedFiles);
    map.put("modifiedPages", modifiedPages != null ? modifiedPages.size() : 0);
    map.put("newPages", newPages != null ? newPages.size() : 0);
    map.put("updatedRecords", updatedRecords != null ? updatedRecords.size() : 0);
    map.put("newPageCounters", newPageCounters);
    map.put("indexChanges", indexChanges != null ? indexChanges.getTotalEntries() : 0);
    return map;
  }

  public boolean hasChanges() {
    // modifiedPages is null outside begin()..commit/rollback, like newPages
    final int totalImpactedPages = (modifiedPages != null ? modifiedPages.size() : 0) + (newPages != null ? newPages.size() : 0);
    return totalImpactedPages > 0 || !indexChanges.isEmpty();
  }

  /**
   * Whether this transaction has written to any of the given files: a page of one of them modified or created, or a
   * deferred record update queued for a record in one of them (issue #10450). The deferred update already pins its own
   * page when it is queued ({@link #addUpdatedRecord}), so the last test only keeps the answer independent of that.
   * Costs one pass over the pages and the queued updates, so it is meant for DDL-time decisions, not for a hot path.
   */
  public boolean hasChangesInFiles(final IntHashSet fileIds) {
    if (fileIds.isEmpty())
      return false;
    if (modifiedPages != null)
      for (final PageId pageId : modifiedPages.keySet())
        if (fileIds.contains(pageId.getFileId()))
          return true;
    if (newPages != null)
      for (final PageId pageId : newPages.keySet())
        if (fileIds.contains(pageId.getFileId()))
          return true;
    if (updatedRecords != null)
      for (final RID rid : updatedRecords.keySet())
        if (fileIds.contains(rid.getBucketId()))
          return true;
    return false;
  }

  /**
   * What this transaction holds in the given files, as a value that differs after any change of it (issue #11394): a page of those files
   * written, restored, added or dropped, a record created, queued for update or deleted, a statement taken back. Two equal stamps of one
   * transaction mean a read through it gives the same answer, which is what lets a structure derived from that read be reused. Costs
   * one pass over the transaction's pages, like {@link #hasChangesInFiles}, never a read of a record.
   */
  public ChangeStamp changeStamp(final IntHashSet fileIds) {
    long pageWrites = 0L;
    int pages = 0;
    if (modifiedPages != null)
      for (final Map.Entry<PageId, MutablePage> entry : modifiedPages.entrySet())
        if (fileIds.contains(entry.getKey().getFileId())) {
          pageWrites += entry.getValue().getWriteStamp();
          ++pages;
        }
    if (newPages != null)
      for (final Map.Entry<PageId, MutablePage> entry : newPages.entrySet())
        if (fileIds.contains(entry.getKey().getFileId())) {
          pageWrites += entry.getValue().getWriteStamp();
          ++pages;
        }
    long structural = structuralStamp;
    if (fileStamps != null && !fileIds.isEmpty()) {
      // the files this transaction changed outside a page it holds, which are few: the watched set is only asked about them
      final long[] sum = { 0L };
      fileStamps.forEach((fileId, stamp) -> {
        if (fileIds.contains((int) fileId))
          sum[0] += stamp;
      });
      structural += sum[0];
    }
    return new ChangeStamp(structural, pageWrites, pages);
  }

  /** Counts a change of {@code fileId} that is not a write into a page the transaction already holds (issue #11472). */
  private void stampFile(final int fileId) {
    if (fileStamps == null)
      fileStamps = new LongLongHashMap(SMALL_PER_FILE_MAP);
    fileStamps.increment(fileId);
  }

  /** As {@link #stampFile} for the file of a record; a record with no identity yet belongs to no file, so it counts for all. */
  private void stampRecord(final RID rid) {
    if (rid == null)
      ++structuralStamp;
    else
      stampFile(rid.getBucketId());
  }

  /** See {@link #changeStamp}. Page counters only grow while the structural one does, so equality is the whole test. */
  public record ChangeStamp(long structural, long pageWrites, int pages) {
  }

  /** A structure the owner derived from this transaction's state, or null; dropped when the transaction ends (issue #11394). */
  public Object getDerived(final Object owner) {
    return derived != null ? derived.get(owner) : null;
  }

  /**
   * Keeps {@code value} for {@code owner} until the transaction ends, replacing (and closing) the one it had. A value that is
   * {@link AutoCloseable} is closed when it leaves: it may hold something that must be given back (issue #11472).
   */
  public void putDerived(final Object owner, final Object value) {
    if (derived == null)
      derived = new IdentityHashMap<>();
    final Object replaced = derived.put(owner, value);
    if (replaced != null && replaced != value)
      closeQuietly(replaced);
  }

  /** Drops what {@code owner} kept, closing it as {@link #putDerived} does. */
  public void dropDerived(final Object owner) {
    if (derived != null)
      closeQuietly(derived.remove(owner));
  }

  private void closeDerived() {
    final Map<Object, Object> dropped = derived;
    derived = null;
    if (dropped != null)
      for (final Object value : dropped.values())
        closeQuietly(value);
  }

  private static void closeQuietly(final Object value) {
    if (value instanceof AutoCloseable closeable)
      try {
        closeable.close();
      } catch (final Exception e) {
        LogManager.instance().log(TransactionContext.class, Level.WARNING, "Error closing a structure derived from a transaction", e);
      }
  }

  /**
   * The identities, in the given buckets, of the records this transaction created, updated or deleted and has not yet
   * committed (issue #10490): the set a build that joins this transaction has to reconcile with the committed state it indexed
   * on its own, because the committed scan cannot see a pending create, update or delete. A record is listed once however
   * many of those happened to it, and whether it still exists is for the caller to read: a record created and then deleted
   * is listed too.
   * <p>
   * Costs one pass over the queued writes, so it is meant for DDL-time decisions, not for a hot path.
   */
  public List<RID> getWrittenRecordIdsIn(final IntHashSet bucketIds) {
    final Set<RID> result = new LinkedHashSet<>();
    for (int i = 0; i < newRecords.size(); i++) {
      final RID rid = newRecords.getIdentity(i);
      if (rid != null && bucketIds.contains(rid.getBucketId()))
        result.add(rid);
    }
    if (updatedRecords != null)
      for (final RID rid : updatedRecords.keySet())
        if (bucketIds.contains(rid.getBucketId()))
          result.add(rid);
    deletedRecordsInTx.forEach((bucketId, offset) -> {
      if (bucketIds.contains(bucketId))
        result.add(new RID(bucketId, offset));
    });
    return new ArrayList<>(result);
  }

  public int getModifiedPages() {
    int result = 0;
    if (modifiedPages != null)
      result += modifiedPages.size();
    if (newPages != null)
      result += newPages.size();
    return result;
  }

  /**
   * Test only API.
   */
  public void kill() {
    if (explicitLockedFiles != null) {
      database.getTransactionManager().unlockFilesInOrder(explicitLockedFiles, getRequester());
      explicitLockedFiles = null;
    }
    // #5067: SAME RELEASE SYMMETRY AS reset(). NULLING THE FIELD WITHOUT UNLOCKING LEAKED THE LockManager
    // ENTRIES OF A TRANSACTION KILLED IN COMMIT_1ST_PHASE (WHERE lockFilesInOrder POPULATED lockedFiles)
    // UNTIL TransactionManager.kill() CLOSED THE WHOLE LOCK MANAGER
    if (lockedFiles != null) {
      database.getTransactionManager().unlockFilesInOrder(lockedFiles, getRequester());
      lockedFiles = null;
    }
    releaseInsertSlotReservations();
    // #7933: dropped, neither undone nor published. A kill abandons this transaction's pages without a rollback, so
    // its index replay has no conclusion to apply either - and leaving the registration behind would have the next
    // reset() of this REUSED context publish a buffer belonging to a transaction that was killed.
    //
    // #7934 review: the asymmetry with rollback() - which undoes - is deliberate, not an oversight. The only caller
    // is LocalDatabase.kill(), a CRASH SIMULATION, and a crash reverses nothing in memory: it takes the process with
    // it. What makes that faithful here rather than merely cheap is that the simulation discards the schema and with
    // it every index instance, so an eagerly-published replay (LSMVectorIndex's) dies with the object that holds it
    // and is re-read from disk on the reopen. This context is the one thing that DOES outlive the kill, which is
    // exactly what the drop is for.
    indexReplayConclusion = null;
    modifiedPages = null;
    newPages = null;
    edgeAppendsBySegment = null;
    resetEdgeAppendReads();
    edgeAppendPoisonedPages = null;
    deletedEdgeSegments = null;
    edgeEntryLocator = null;
    slotRebaseByPage = null;
    slotRebasePoisonedPages = null;
    slotRebaseTrackedBytes = 0;
    heap.release();
    offPageFingerprints = null;
    updatedRecords = null;
    updatedRecordsIndexSnapshot = null;
    updatesOfTriggerBodies = null;
    readonlyValuesOfDeferredWrites = null;
    newPageCounters.clear();
    immutablePages.clear();
    snapshotChunkChains = null;
    snapshotRecordContents = null;
    commitLockTimeout = null;
    useWALOverride = null;
    appendOnlyInserts = false;
    lastAppendedPage = null;
  }

  /**
   * Captures (lazily) and returns the identity file locks are keyed by for this transaction: the explicit
   * requester (e.g. a server-side session) when one was set via {@link #setRequester(Object)} (#4959),
   * otherwise the OWNING thread, captured at first call - which is always lock-acquisition time on the
   * owner (#4941). MUST be called only from the lock-acquisition paths on the owning thread; see the
   * INVARIANT note on the {@code requester} field. Release paths use the pure {@link #getRequester()}.
   * Package-private on purpose: only same-package acquisition code (this class and LocalDatabase's
   * executeLockingFiles) may capture.
   */
  Object captureRequester() {
    Object captured = requester;
    if (captured == null) {
      captured = Thread.currentThread();
      requester = captured;
    }
    return captured;
  }

  /**
   * PURE read of the identity file locks are keyed by for this transaction (no capture, safe to call from
   * any thread): the explicit requester when one was set via {@link #setRequester(Object)} (#4959),
   * otherwise the owning thread captured by {@link #captureRequester()} at lock-acquisition time (#4941).
   * Re-resolving Thread.currentThread() per call returned the WRONG requester when the locks were released
   * by another thread (database close rolling back foreign contexts, or the dead-thread sweep rolling back
   * an abandoned transaction): the unlock failed with LockException and the file locks leaked forever. The
   * LockManager explicitly supports acquire-on-one-thread/release-on-another as long as the requester
   * object is identical. The current-thread fallback is harmless: a null requester at release time means
   * this transaction never acquired a file lock, so there is nothing keyed by it to release.
   */
  public Object getRequester() {
    final Object captured = requester;
    return captured != null ? captured : Thread.currentThread();
  }

  public Map<Integer, Integer> getBucketRecordDelta() {
    final Map<Integer, Integer> map = new HashMap<>(bucketRecordDelta.size());
    bucketRecordDelta.forEach((k, v) -> map.put(k, v));
    return map;
  }

  /**
   * Returns the delta of records considering the pending changes in transaction.
   */
  public long getBucketRecordDelta(final int bucketId) {
    return bucketRecordDelta.get(bucketId, 0);
  }

  /**
   * Updates the record counter for buckets. At transaction commit, the delta is updated into the schema.
   */
  public void updateBucketRecordDelta(final int bucketId, final int delta) {
    bucketRecordDelta.add(bucketId, delta);
    if (statement != null)
      statement.bucketDelta(bucketId, delta);
  }

  /**
   * Executes 1st phase from a replica.
   */
  public void commitFromReplica(final WALFile.WALTransaction buffer,
      final Map<String, TreeMap<TransactionIndexContext.ComparableKey, Map<TransactionIndexContext.IndexKey, TransactionIndexContext.IndexKey>>> keysTx,
      final Map<Integer, Integer> bucketRecordDelta) throws TransactionException {

    for (Map.Entry<Integer, Integer> entry : bucketRecordDelta.entrySet())
      this.bucketRecordDelta.put(entry.getKey(), entry.getValue());

    final int totalImpactedPages = buffer.pages.length;
    if (totalImpactedPages == 0 && keysTx.isEmpty()) {
      // EMPTY TRANSACTION = NO CHANGES
      modifiedPages = null;
      return;
    }

    try {
      // LOCK FILES (IN ORDER, SO TO AVOID DEADLOCK).
      // IntHashSet (zero-boxing) is used because this set is built on every commit
      // and the small Integer boxing churn shows up in young-gen GC pressure under
      // high transaction throughput.
      final IntHashSet modifiedFiles = new IntHashSet(buffer.pages.length + 4);

      for (final WALFile.WALPage p : buffer.pages)
        modifiedFiles.add(p.fileId);

      indexChanges.setKeys(keysTx);
      indexChanges.addFilesToLock(modifiedFiles);

      final int dictionaryFileId = database.getSchema().getDictionary().getFileId();
      boolean dictionaryModified = false;

      // #5976's fix at getPage() (above, ~line 613) applies here too: file.getTotalPages() is the PHYSICAL,
      // on-disk page count, which lags a page that is committed but not yet reached by the async flush thread.
      // The component's OWN count (PaginatedComponent.getTotalPages(), bumped synchronously at commit) is the
      // authoritative "does this page exist" answer. Misclassifying a committed page as "new" here files it
      // into newPages instead of modifiedPages, and rollback() only replays the dictionary repair for pages in
      // modifiedPages - so a dictionary page misfiled this way would skip that repair on a rolled-back apply
      // (issue #6399).
      //
      // Snapshotted ONCE per file here, rather than calling component.getTotalPages() fresh on every page below:
      // that method prefers THIS transaction's own newPageCounters entry once one exists, and the loop below is
      // what populates it - so re-querying it mid-loop would let one file's own earlier iterations contaminate
      // its later ones. The comment a few lines down already establishes that a file's WAL pages arrive in no
      // particular order; with a live re-query, two genuinely-new pages of the same file processed HIGH NUMBER
      // FIRST would see the counter this loop itself just bumped and misclassify the lower one as "modified".
      // A snapshot taken before this file's own pages are touched is immune to that. IntIntHashMap (zero-boxing),
      // for the same reason modifiedFiles above uses IntHashSet: this map is built fresh on every call here.
      final IntIntHashMap componentPageCountAtStart = new IntIntHashMap();

      for (final WALFile.WALPage p : buffer.pages) {
        final PaginatedComponentFile file = (PaginatedComponentFile) database.getFileManager().getFile(p.fileId);
        final int pageSize = file.getPageSize();

        final PageId pageId = new PageId(database, p.fileId, p.pageNumber);

        final PaginatedComponent component = (PaginatedComponent) database.getSchema().getFileByIdIfExists(p.fileId);
        final boolean isNew;
        if (component == null)
          isNew = true;
        else {
          int pageCountAtStart = componentPageCountAtStart.get(p.fileId, -1);
          if (pageCountAtStart < 0) {
            pageCountAtStart = component.getTotalPages();
            componentPageCountAtStart.put(p.fileId, pageCountAtStart);
          }
          isNew = p.pageNumber >= pageCountAtStart;
        }

        final MutablePage page = getPageToModify(pageId, pageSize, isNew);

        // APPLY THE CHANGE TO THE PAGE
        p.writeTo(page);
        page.setContentSize(p.currentPageSize);

        if (isNew) {
          newPages.put(pageId, page);
          // Same max-semantics as addPage: the WAL pages of one file arrive in no particular order, so a plain put
          // could leave the counter BELOW the highest new page of this file, and getTotalPages() (which prefers
          // this counter) would then under-report the size of the file for the rest of the transaction.
          final Integer indexCounter = newPageCounters.get(pageId.getFileId());
          if (indexCounter == null || indexCounter < pageId.getPageNumber() + 1)
            newPageCounters.put(pageId.getFileId(), pageId.getPageNumber() + 1);
        } else
          modifiedPages.put(pageId, page);

        if (!dictionaryModified && dictionaryFileId == pageId.getFileId())
          dictionaryModified = true;
      }

      database.commit();

      if (dictionaryModified)
        database.getSchema().getDictionary().reload();

    } catch (final ConcurrentModificationException e) {
      rollback();
      throw e;
    } catch (final Exception e) {
      rollback();
      throw new TransactionException("Transaction error on commit", e);
    }
  }

  /** What the commit still adds to the transaction while it is BEGUN, before it takes its locks. */
  private void completeWritesBeforeCommit(final boolean isLeader) {
    // Issue #15582: before the before-commit callbacks, which read the changes a view's capture holds
    reconcileMaterializedViewsRegisteredSinceBegin();

    // Issue #11937: still BEGUN, so a callback reads the records as the commit is about to write them
    fireBeforeCommitCallbacks();
    // A CALLBACK CAN HAVE CHANGED THE FIRST ONE
    checkLinkedChangesAreCoordinated();

    // Issue #16118: before any entry is queued for a transaction it refuses
    refuseRecordsMisplacedByAPartitioningChange();

    // Issue #14770: here for the same reason
    refuseRecordsViolatingADeclaration();

    // Issue #10588: while the transaction is still BEGUN, the one state an index queues an entry instead of writing it
    reconcileIndexesRegisteredSinceBegin(isLeader);

    // Issue #11751: the same state, for what was assigned to a record after the save() that queued it, since the flush below writes the
    // record as it is now and does not index. After the reconciliation, which brings the new indexes to the pending values of the records.
    // Issue #12612: such a record is validated first, since the save that validated it saw other values
    indexPropertiesAssignedAfterTheirSave();

    // Issue #12483: the values of the relationships this transaction created are final now, the SET that followed a CREATE included
    markRelationshipsOfIndexedTypes();
  }

  /**
   * Locks the files in order, then checks all the pre-conditions.
   * <p>
   * <b>Where the rollback-only refusal lives (issue #8053).</b> This method, not {@link #commit()}: it is the
   * one every commit path converges on, and it is already the method that decides whether there is anything to
   * publish. {@code commit()} used to hold the only copy, and {@code commit()} is not what an HA node calls -
   * {@code RaftReplicatedDatabase.commit()} drives phase 1 and phase 2 itself so it can put the WAL bytes on
   * the wire between them, and so committed the very transaction the marker exists to refuse, on the
   * deployment where it does not merely land locally but is applied on every follower. Checked BEFORE the
   * status moves to {@code COMMIT_1ST_PHASE}, so the transaction is still rollback-able by the caller's own
   * error handling, which is what {@link #setRollbackOnly} expects of it.
   *
   * @param isLeader whether this node is the current Raft leader - no longer consulted for index replay (#6964,
   *                 always replayed below), still consulted further down to gate the edge-append/slot-merge
   *                 conflict-rebase, which stays leader-only.
   */
  public TransactionPhase1 commit1stPhase(final boolean isLeader) {
    if (status == STATUS.INACTIVE)
      throw new TransactionException("Transaction not started");

    if (status != STATUS.BEGUN)
      throw new TransactionException("Transaction in phase " + status);

    if (rollbackOnlyReason != null)
      throw new TransactionException("Transaction cannot be committed: " + rollbackOnlyReason
          + ". Roll it back and retry");

    // #16036: a commit asked for from inside a statement (a function, a script) that holds the half of an operation that failed.
    // endStatement() would refuse it only once it is published. Not marked rollback-only: the statement can still be taken back
    if (statement != null && statement.getNestedFailure() != null)
      throw new TransactionException("Transaction cannot be committed: an operation of the running statement failed after a part of it "
          + "was written (" + statement.getNestedFailure().getClass().getSimpleName() + "). Roll it back and retry");
    checkLinkedChangesAreCoordinated();

    // Issue #9680: a statement terminated on request does not publish what it wrote, even when it reached its commit
    // without passing a check on the way. Same placement as the refusal above and for the same reason: the status has
    // not moved yet, so the caller's error handling rolls the transaction back.
    final RunningQuery runningQuery = RunningQuery.current();
    if (runningQuery != null)
      runningQuery.checkNotTerminated("the commit");

    // Issue #8270: a database opened by an HA server before it is wrapped for replication refuses anything that
    // would change it, and so does a transaction that BEGAN while it did, whatever has happened since. Same
    // placement as the rollback-only refusal above and for the same reason: the status has not moved yet, so the
    // caller's error handling can still roll the transaction back. A read-only transaction commits as usual. A restore
    // replacing the database refuses the same way (issue #10689), so a transaction begun before it cannot commit into it.
    if (database instanceof LocalDatabase local && (begunUnderWriteRefusal != null || local.getWriteRefusal() != null)
        && (updatedRecords != null || hasChanges())) {
      local.checkWritesAccepted();
      throw new NeedRetryException("Database '" + local.getName() + "' did not accept writes when this transaction "
          + "began (" + begunUnderWriteRefusal + "). Retry it");
    }

    // Before any lock is taken: the pages could not be published until the read this commit was asked from is over. A before-commit
    // callback may write too
    if ((updatedRecords != null || beforeCommitCallbacks != null || hasChanges()) && database.getPageManager().isHoldingPublications())
      throw new TransactionException("Transaction cannot be committed from inside a read that keeps the commits out until it is over");

    completingWrites = true;
    try {
      completeWritesBeforeCommit(isLeader);
    } finally {
      completingWrites = false;
    }

    // Acquire file locks BEFORE processing updatedRecords so that updateRecordNoLock
    // (which loads pages and follows multi-page record chunk chains) is serialized.
    // Without this, concurrent updateRecordNoLock calls could both load the same page
    // at the same version, bypassing MVCC version checks.
    status = STATUS.COMMIT_1ST_PHASE;
    // The queued index operations are always replayed below, regardless of isLeader: this method runs only for a
    // transaction ORIGINATING its own commit - on the leader directly, or on a replica shipping its own WAL bytes
    // through Raft (#5503) - never for a node passively applying someone else's already-decided changes (that goes
    // through TransactionManager.applyChangesInternal, which never touches TransactionContext/indexChanges at all).
    // A replica-originated commit that skipped this replay (#6964) would ship WAL bytes with no index pages in
    // them, so the index entry would be missing everywhere, forever - not just on the replica. isLeader still
    // gates conflict-rebase below: replaying an index queue is a pure local recomputation, but rebasing a page
    // against a newer local version is unsafe once the result has to survive an extra hop through Raft ordering.
    this.indexChangesReplayed = true;

    try {
      // #4937: explicit-lock mode captured before checkExplicitLocks nulls explicitLockedFiles, so the
      // late-joiner block below can still tell an explicit-lock transaction from an auto-locked one.
      // Determine files to lock — must include files from updatedRecords
      if (updatedRecords != null)
        for (final Record rec : updatedRecords.values()) {
          final RID rid = rec.getIdentity();
          ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).fetchPageInTransaction(rid);
        }

      // #5503: replicas lock the modified files too. The page-version validation below is a
      // check-then-act, and the lock is what makes it atomic against other local committers. A replica
      // used to skip it, so two concurrent transactions validated against the same base version and both
      // shipped a delta stamped with the same next version; the state machine applied the first and then
      // re-applied the second onto it through the equal-version repair path (#4926), splicing two partial
      // page images together and dropping the records the first delta carried.
      final IntHashSet modifiedFiles = lockFilesFromChanges();

      // checkExplicitLocks nulls explicitLockedFiles on success, so remember the mode now for the
      // late-joiner check further down (#4937): otherwise that check always sees null and would
      // silently expand an explicit-lock transaction's lock set, defeating the explicit-locking contract.
      final boolean explicitLockMode = explicitLockedFiles != null;

      if (explicitLockedFiles != null)
        checkExplicitLocks(modifiedFiles);
      else
        // LOCK FILES IN ORDER (TO AVOID DEADLOCK)
        lockedFiles = lockFilesInOrder(modifiedFiles);

      checkUnidirectionalEdgesAgainstConcurrentDeletes();

      // #11498: BEFORE the deferred writes below, so a vertex whose edge-list head a concurrent transaction moved is written as
      // the merge of the two, and a write that cannot be merged fails here rather than after the work that follows
      vertexPageAppliesAtChecks = database.getTransactionManager().getVertexPageAppliesStarted();
      if (verticesReadByRid != null)
        verticesReadByRid.forEach((bucketId, position) -> refuseVertexChangedSinceBegin(new RID(bucketId, position), isLeader));
      refuseAppendsToVerticesDeletedSinceBegin(isLeader);
      if (updatedRecords != null) {
        overflowFilledEdgeChunks(isLeader);
        mergeEdgeListHeads(isLeader);
        final Runnable afterMerge = afterEdgeListHeadMergeForTesting;
        if (afterMerge != null)
          afterMerge.run();
      }

      // Process updatedRecords AFTER acquiring locks
      if (updatedRecords != null) {
        for (final Record rec : updatedRecords.values())
          try {
            writeQueuedUpdate(rec.getIdentity(), rec);
          } catch (final RecordNotFoundException e) {
            // #4959: the record vanished between the in-tx update and the commit (deleted by a concurrent
            // transaction whose effect this tx's page was loaded after, so the MVCC page-version check cannot
            // see the conflict; an in-tx delete removes the entry from updatedRecords and never gets here).
            // Silently skipping would commit the rest of the transaction without this update (a silent
            // partial commit): fail the whole transaction with a retryable conflict instead.
            throw new ConcurrentModificationException(
                "Record " + rec.getIdentity() + " updated in transaction was deleted by a concurrent transaction");
          }
        updatedRecords = null;
        // The indexed-state snapshots (#4935) share updatedRecords' lifecycle: no further updateRecord can
        // happen for this tx past the 1st phase, so release them here instead of waiting for reset() and
        // free the memory one phase earlier for large batches.
        updatedRecordsIndexSnapshot = null;
      }

      if (!hasChanges()) {
        // #7934 review: returning without reset() does NOT strand an index replay conclusion registered earlier in
        // this phase (the deferred UPDATE no longer indexes here since #8983: save() queued its index changes, and what was assigned
        // after the save was queued by indexPropertiesAssignedAfterTheirSave before the status left BEGUN, #11751).
        // Every caller of this method concludes the transaction on the null it gets back: commit() through
        // resetAndFireCallbacks(), and the Raft path through concludeCommitWithoutPublishing() on its own read-only
        // arm. Both reach reset(), which publishes. Publishing is also the right answer rather than a tolerated one:
        // a replay that indexed anything dirtied the record's own page, so "a buffer exists" and "nothing changed"
        // cannot both be true, and an empty buffer publishes nothing.
        if (lockedFiles != null) {
          database.getTransactionManager().unlockFilesInOrder(lockedFiles, getRequester());
          lockedFiles = null;
        }
        status = STATUS.INACTIVE;
        return null;
      }

      // #4937: the steps above (the deferred updates in updateRecordNoLock above all) can add pages of files that were NOT in the
      // lock set computed at lock time. Their pages would pass the version checks below WITHOUT their file lock held, which is what
      // made a phase-2 failure after the WAL append reachable (#4936: an aborted transaction partially replayed by recovery).
      // Verify coverage; on a late joiner, release and re-acquire the UNION in order (lock-ordering discipline forbids waiting for
      // extra locks in place). The version checks below run after this, so a page that changed while unlocked fails validation
      // with the standard retriable ConcurrentModificationException.
      //
      // #11526: BEFORE the unique-key check in indexChanges.commit(), never after it. A key checked under the locks this releases
      // can be committed by a concurrent transaction into another bucket's sub-index in the window, and the two transactions write
      // different index files, so no version check sees it: both committed the key. lockFilesFromChanges names the files the
      // deferred updates write (the EXTERNAL-property buckets), so this re-lock is the exception; the one check made before it that
      // no version check backs is repeated under the new set.
      if (relockForLateJoiningFiles(explicitLockMode)) {
        checkUnidirectionalEdgesAgainstConcurrentDeletes();
        // #15840: a vertex can have been deleted while no lock was held
        refuseAppendsToVerticesDeletedSinceBegin(isLeader);
      }

      // COMMIT INDEX CHANGES: always, on whichever node originates this commit (#6964) - see the note on
      // indexChangesReplayed above.
      indexChanges.commit(this);

      // #11526: the index replay writes only the files addFilesToLock named, so what this finds is a file an enclosing frame of this
      // requester already holds (tryLockFiles leaves those out of lockedFiles: a sparse vector index flushing its own transaction
      // under its file lock), or one an index writes without reporting it. The unique-key check has passed under the locks held now,
      // so they are kept and the file is taken in place.
      lockLateJoiningFilesInPlace(explicitLockMode);

      reserveMergedEdges();

      // #11921: every file lock of this commit is held from here on and no page version has been read yet, which is where an
      // ordering authority (the Raft leader's page-version ledger) that must see the checks below and the publication as one
      // step takes its own lock. One volatile read on a standalone database, nothing on a replica.
      if (isLeader && database.getEmbedded() instanceof LocalDatabase localDatabase) {
        final PageVersionReservations reservations = localDatabase.getPageVersionReservations();
        if (reservations != null)
          reservations.beforeVersionChecks();
      }

      // CHECK THE VERSIONS FIRST
      final List<MutablePage> pages = new ArrayList<>();
      final PageManager pageManager = database.getPageManager();

      // COMPRESS PAGES BEFORE SAVING THEM
      final LocalSchema localSchema = database.getSchema().getEmbedded();

      for (MutablePage page : modifiedPages.values()) {
        final LocalBucket bucket = localSchema.getBucketById(page.getPageId().getFileId(), false);
        if (bucket != null)
          bucket.compressPageAtCommit(page);
      }
      for (MutablePage page : newPages.values()) {
        final LocalBucket bucket = localSchema.getBucketById(page.getPageId().getFileId(), false);
        if (bucket != null)
          bucket.compressPageAtCommit(page);
      }

      List<MutablePage> pagesToRebase = null;
      // the page itself, not only its id: it leaves modifiedPages here, and the replay reads the inserted slots back from it (#10661)
      List<MutablePage> slotPagesToRebase = null;
      for (final Iterator<MutablePage> it = modifiedPages.values().iterator(); it.hasNext(); ) {
        final MutablePage p = it.next();

        final int[] range = p.getModifiedRange();
        if (range[1] <= 0) {
          // PAGE NOT MODIFIED, REMOVE IT
          it.remove();
          continue;
        }

        if (p.isReadAtAnOlderVersion())
          // #11590: a scan kept this page from before a commit that this transaction's image of it holds, see BucketIterator
          throw new ConcurrentModificationException("A scan of page " + p.getPageId()
              + " read it as it was before a concurrent commit to it that this transaction then wrote on top of. Please retry the operation");

        try {
          pageManager.checkPageVersion(p, false);
          pages.add(p);
        } catch (final ConcurrentModificationException e) {
          // Commutative edge-append merge: when the ONLY change this (leader/embedded) transaction made to the
          // conflicting page was appending edges to their chunk(s), the appends can be replayed on the newer
          // committed version instead of failing the whole transaction. The edge file's commit lock is held
          // here, so the current version stays stable across the rebase performed after the loop (rebasing here
          // would structurally modify modifiedPages while iterating it).
          if (isLeader && isRebasableEdgeAppendPage(p)) {
            if (pagesToRebase == null)
              pagesToRebase = new ArrayList<>();
            pagesToRebase.add(p);
            it.remove();
          } else if (isLeader && isRebasableSlotPage(p)) {
            // Disjoint-slot merge (#5381): the conflict is only because a concurrent commit touched OTHER slots
            // of this page; replay this transaction's slot writes on the newer committed page (after the loop).
            if (slotPagesToRebase == null)
              slotPagesToRebase = new ArrayList<>();
            slotPagesToRebase.add(p);
            it.remove();
          } else {
            if (isLeader)
              // #5596 diagnostics: exactly one report, for a page a merge would have taken but for its coverage.
              reportCoverageDecline(p);
            throw e;
          }
        }
      }

      // #5608: the rebased page is ALREADY compressed - rebaseEdgeAppends/rebaseSlots re-run compressPage themselves,
      // because that re-run is what makes compressPage's COVERAGE_ALL_MERGES declaration true. Do not lift it back up
      // here: see the note on those two methods.
      if (pagesToRebase != null)
        for (final MutablePage ownPage : pagesToRebase)
          addRebasedPage(rebaseEdgeAppends(ownPage), pages);

      if (slotPagesToRebase != null)
        for (final MutablePage ownPage : slotPagesToRebase)
          addRebasedPage(rebaseSlots(ownPage), pages);

      if (newPages != null)
        for (final MutablePage p : newPages.values()) {
          final int[] range = p.getModifiedRange();
          if (range[1] > 0) {
            pageManager.checkPageVersion(p, true);
            pages.add(p);
          }
        }

      // #11592: after every read of a committed page above. An apply marks its pages, then counts itself, then publishes: one whose
      // page a merge or rebase above started from either was marked when the vertex was checked, or moved the count since
      refuseVertexPageApplyDuringChecks();

      Binary result = null;

      if (isUseWAL()) {
        txId = database.getTransactionManager().getNextTransactionId();
        //LogManager.instance().log(this, Level.FINE, "Creating buffer for TX %d (threadId=%d)", txId, Thread.currentThread().threadId());
        result = database.getTransactionManager().createTransactionBuffer(txId, pages);
      } else {
        // A commit that is not logged still takes an id, and the id is simply not written anywhere (txId stays -1, so phase 2 and
        // the fence reason are untouched). The counter is the freshness certificate of a Graph Analytical View's persisted CSR, and
        // a counter that stood still across such a commit lets a file that does not hold its records be reused as current after
        // the next reopen. Skipped ids cost nothing: recovery only raises the counter past the highest id the WAL holds. A commit
        // applied from the replication log (TransactionManager.applyChanges) does not pass here either way, and is covered by
        // GraphAnalyticalView.isBehindReplicatedCommits().
        database.getTransactionManager().getNextTransactionId();
      }

      return new TransactionPhase1(result, pages);

    } catch (final DuplicatedKeyException | ExplicitLockViolationException e) {
      // Read before the rollback clears it
      final boolean ofANewIndex = !isLeader && indexesReconciled != null
          && (!(e instanceof DuplicatedKeyException duplicate) || isIndexReconciled(duplicate.getIndexName()));
      rollback();
      if (ofANewIndex)
        throw refusedByAnIndexOfTheLeader(e);
      throw e;
    } catch (final NeedRetryException e) {
      // NeedRetryException covers ConcurrentModificationException AND every other retryable conflict, notably
      // LockTimeoutException from the commit file-lock acquisition: wrapping those in the generic
      // TransactionException below silently made a retryable contention error NON-retryable, so under heavy
      // commit-lock pressure (e.g. concurrent super-node writes, #5156) transactions failed to the caller
      // instead of retrying.
      rollback();
      throw e;
    } catch (final TransactionException e) {
      // Already a first-class transaction error (e.g. the explicit-lock contract violation): rethrow as-is
      // instead of double-wrapping it in a generic "Transaction error on commit" (#5053).
      rollback();
      throw e;
    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.FINE, "Unknown exception during commit (threadId=%d)", e, Thread.currentThread().threadId());
      rollback();
      throw new TransactionException("Transaction error on commit", e);
    }
  }

  public void commit2ndPhase(final TransactionPhase1 changes) {
    if (changes == null) {
      // Nothing to apply: release resources without touching user-held record state (the pre-#4940 behavior for
      // this no-op call; entering the try would route it to the rollback() branch below).
      reset();
      return;
    }

    boolean committed = false;
    Throwable commitFailureCause = null;
    try {
      publishCommittedPages(changes);
      finishCommitBookkeeping();
      committed = true;
    } catch (final ConcurrentModificationException e) {
      commitFailureCause = e;
      throw e;
    } catch (final TransactionException e) {
      // Already a first-class transaction error (e.g. the recovery fence): rethrow as-is instead of
      // double-wrapping it in a generic "Transaction error on commit" (#5053 review, same as phase 1).
      commitFailureCause = e;
      throw e;
    } catch (final Exception e) {
      commitFailureCause = e;
      // #6505: kept at FINE - most callers land here through an ordinary, retryable failure - but the finally
      // below logs this SAME cause at SEVERE alongside fenceForRecovery when it also crossed the WAL point of
      // no return, so the one commit failure serious enough to fence the whole database is never invisible.
      LogManager.instance()
          .log(this, Level.FINE, "Unknown exception during commit (threadId=%d)", e, Thread.currentThread().threadId());
      throw new TransactionException("Transaction error on commit", e);
    } finally {
      try {
        concludePhase2(committed, commitFailureCause);
      } finally {
        restoreInterruptIfCause(commitFailureCause);
      }
    }
  }

  /**
   * Hands back the cancellation an {@link InterruptedException} carried, once a failed 2nd phase has been concluded
   * (#10416). Raising it as a {@link TransactionException} consumed the flag, and the caller is the one that has to see it.
   * <p>
   * Restored HERE, after {@link #concludePhase2}, and not where the exception is caught: concluding the failure reads and
   * writes files (the rollback reloads the records, the fence is logged), and an NIO channel that a thread with the flag
   * set uses is closed under it ({@code ClosedByInterruptException}), which would turn one cancelled commit into a closed
   * file for every thread of the database. A flag that is already SET when the failure is concluded is the business of
   * {@link #concludePhase2} itself, which clears it for the whole conclusion and hands it back (#10521).
   * <p>
   * Only the DIRECT cause is looked at, on purpose: phase 2 raises an interrupt in exactly one shape, the
   * {@link TransactionException} of {@code publishCommittedPagesInternal}. One found deeper in a chain was already handled
   * by whoever wrapped it.
   */
  private static void restoreInterruptIfCause(final Throwable failure) {
    if (failure != null && failure.getCause() instanceof InterruptedException)
      Thread.currentThread().interrupt();
  }

  /**
   * First half of the 2nd phase: validates and bumps the page versions, appends the transaction to the WAL (the point
   * of no return), publishes the pages and folds the page and record counters. The transaction is left in
   * {@link STATUS#COMMIT_2ND_PHASE}, with its file locks held and its user-held record state untouched, so that
   * {@link #completeCommit()} can finish it later, on any thread. That split is what lets the replication layer
   * publish the pages on the Raft apply thread, at the entry's position in the log (issue #6965), and let the
   * committing thread finish once the entry is acknowledged. {@link #commit2ndPhase} runs both halves back to back.
   * <p>
   * On failure the transaction is NOT reset here: the caller owns the failure regime through
   * {@link #completeCommit()} / {@link #concludeFailedPhase2(Throwable)}. A failure past the WAL append does fence the
   * database right away, on the thread that observed it, so no other transaction can commit on top of the orphaned
   * record before the locks are released.
   * <p>
   * An interrupt is raised as a {@link TransactionException} caused by the {@link InterruptedException}, with the flag
   * NOT restored: the conclusion of the failure still does file I/O, so the flag goes back once that is done, by the
   * caller ({@link #commit2ndPhase} does, see {@link #restoreInterruptIfCause}) - #10416.
   */
  public void publishCommittedPages(final TransactionPhase1 changes) {
    // The pages become visible before the delta reaches the BM25 counters: a scan that overlaps that window reads documents the
    // counters do not hold yet, and must not call its result exact (see FullTextIndexMetadata#commitApplyStarted)
    final FullTextCorpusDeltas corpusDeltas = FullTextCorpusDeltas.peek(this);
    if (corpusDeltas != null)
      corpusDeltas.commitApplyStarted();
    try {
      publishCommittedPagesInternal(changes);
    } finally {
      // The modification count moves here, once the pages can be read, on every path that publishes them (issue #13524). The
      // callers move it themselves, but some do it before the publication (the commit of a replicated database), and what is
      // remembered across statements about the records of a type would then outlive the commit that changed them. It also
      // moves when the publication failed halfway, because some of the pages may already be readable.
      if (embedded != null)
        embedded.markModified();
      if (corpusDeltas != null)
        corpusDeltas.commitApplyFinished();
    }
  }

  /**
   * Publishes the pages of a commit the replication log has already made durable, on the node that originated it (the HA leader
   * applying its own entry, issue #11746). The WAL record is written as {@link #publishCommittedPages} writes it, but never
   * flushed, whatever {@code arcadedb.txWalFlush} says: the entry is in the Raft log a majority flushed before it committed, a
   * restart replays every entry past the last snapshot marker from that log (with the same page deltas and the same page-version
   * rule this WAL's recovery would apply), and the snapshot that moves the marker forces the data files first. That is how every
   * other node applies the same entry, with no WAL record at all. Forcing it here added nothing to that, and put one flush per
   * commit on the single thread that applies the entries of every database of the node, which halved the commit rate of a
   * cluster with {@code txWalFlush} 1 against the same cluster with 0.
   */
  public void publishReplicatedCommittedPages(final TransactionPhase1 changes) {
    replicatedPublication = true;
    try {
      publishCommittedPages(changes);
    } finally {
      replicatedPublication = false;
    }
  }

  private void publishCommittedPagesInternal(final TransactionPhase1 changes) {
    try {
      if (database.getMode() == ComponentFile.MODE.READ_ONLY)
        throw new TransactionException("Cannot commit changes because the database is open in read-only mode");

      if (status != STATUS.COMMIT_1ST_PHASE)
        throw new TransactionException("Cannot execute 2nd phase commit without having started the 1st phase");

      status = STATUS.COMMIT_2ND_PHASE;

      // #4936: validate the page versions and bump them BEFORE the WAL append, making the append the point
      // of no return: a WAL record must only ever exist for a transaction that can no longer fail
      // validation. Previously the order was WAL-then-validate, so a phase-2 ConcurrentModificationException
      // (reachable through the late-joining-files hole, #4937) aborted the transaction while its record
      // stayed in the WAL with no abort marker - crash recovery then replayed the aborted transaction's
      // other pages (version == disk+1), a partial application: torn records, index entries pointing at
      // data never committed. The bump below mutates only this transaction's private MutablePage instances,
      // so a WAL-append failure still aborts cleanly with nothing observable. The in-between window is safe
      // because every modified file's lock is held (#4937 guarantees coverage) until reset().
      // #5053: refuse to commit on a fenced database, before doing any work. The file locks this
      // transaction acquired in phase 1 give the happens-before edge: for any transaction sharing a page
      // with the failed one, the fence write (made before the failed commit's reset() released those locks)
      // is visible here - it cannot append a WAL record targeting the same page version the orphaned record
      // already claims.
      if (database.isFencedForRecovery())
        throw new TransactionException(
            "Cannot commit: the database is fenced after a failure past the WAL commit point, close and reopen it to run recovery");

      final List<MutablePage> pagesToPublish = database.getPageManager().validateAndBumpVersions(newPages, modifiedPages);
      assert everyPageHasChanges(pagesToPublish) : "the commit publishes a page without changes, which its WAL record does not carry";

      // Spec 6.2: one volatile read for a database with no COLUMNAR index and no watched file, which then skips every step below
      final ColumnarIndexManager columnar = columnarMarkTarget();
      final boolean columnarProjected = columnar != null && groupColumnarMarks(columnar, pagesToPublish, changes.result != null);

      if (changes.result != null) {
        FailPoints.hit(FailPoints.COMMIT_BEFORE_WAL);
        // WRITE TO THE WAL: THE POINT OF NO RETURN
        final WALFile.FlushType walFlush = replicatedPublication ? WALFile.FlushType.NO : getWALFlush();
        final boolean walQueued = deferWALSync && walFlush != WALFile.FlushType.NO;
        if (walQueued)
          // the record is queued: its write and flush are owed, and paid outside the file locks before the commit returns
          // (see resetAndFireCallbacks)
          deferredWALSyncTicket = database.getTransactionManager()
              .queueTransactionToWAL(changes.modifiedPages, walFlush, txId, changes.result);
        else
          database.getTransactionManager().writeTransactionToWAL(changes.modifiedPages, walFlush, txId, changes.result);
        // Only a REAL append crosses the WAL point of no return (#5053/#4940): with useWAL=false (bulk loads)
        // changes.result is null, nothing is durable and there is no WAL record for recovery to replay. A failure
        // before the publication below starts is then an ordinary pre-durability failure (full rollback of user-held
        // record state, no fence); one after it is not, see phase2PublicationStarted (#10768).
        phase2WalAppended = true;
        // a queued record is written after the publication below, so only a record written here has reached the WAL at this point
        if (!walQueued)
          FailPoints.hit(FailPoints.COMMIT_AFTER_WAL);
      } else if (embedded != null && !pagesToPublish.isEmpty()) {
        // a no-WAL commit (final review B-I3): a columnar rebuild of this session must then not publish as if its pages were on disk.
        // One volatile read once recorded; nothing more on a database without a COLUMNAR index
        final ColumnarIndexManager manager = embedded.getColumnarIndexManager();
        if (manager != null)
          manager.noWalCommitted();
      }

      // Every file lock is held and nothing can refuse this commit any more: this is the order the callbacks that mirror it run in
      reachCommitPoint();
      mergedEdgesPastCommitPoint = true;

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
            .log(this, Level.FINE, "TX committing pages newPages=%s modifiedPages=%s (threadId=%d)", newPages, modifiedPages,
                Thread.currentThread().threadId());

      // From here the transaction is durable in the WAL: a failure below is repaired by recovery replay,
      // never by aborting.
      // #8492: nothing writes these images again - the transaction drops them at reset() - so the read cache can
      // share their arrays instead of copying every page
      // The WAL rule under group commit: no page reaches its data file before the WAL writes it may carry are durable. Its own
      // write when it deferred the flush, and in any case every deferred write appended before now: a transaction that did not
      // defer (txWalFlush 0, a synchronous page flush) may still have read, and so carries, another's unflushed changes
      final long pageWALSyncTicket = Math.max(deferredWALSyncTicket, database.getTransactionManager().getPendingWALSyncTicket());
      for (final MutablePage page : pagesToPublish) {
        page.markPublished();
        page.setDescribedByWAL(changes.result != null);
        if (pageWALSyncTicket > 0)
          page.setWALSyncTicket(pageWALSyncTicket);
      }
      // THE SECOND POINT OF NO RETURN, THE ONE THAT HOLDS WITHOUT A WAL (#10768): the pages reach the read cache one by one, and
      // with a synchronous flush the file one by one, so a failure from there can leave some of them visible and the rest not.
      // Rolling back over that told the caller nothing happened and reset the identities of records that did land, so a retry
      // inserted them twice. Raised by the page manager once its waits for flush capacity are over, right before the first page
      // is handed over: a wait that fails or is interrupted has published nothing, and is still rolled back. Both publication
      // paths below pass it: the columnar one writes its first mark before, so a refused NOWAL marker is still rolled back
      // #11713: AROUND THE PUBLICATION, SO A READER CAN TELL A RECORD THIS COMMIT DELETED FROM ONE THAT WAS ALREADY MISSING
      database.getTransactionManager().commitPublishing();
      try {
        if (columnar == null) {
          database.getPageManager().publishPages(pagesToPublish, newPages, isAsyncFlush(), markPublicationStarted);
          raisePageCounts();
        } else
          publishPagesWithColumnarMarks(columnar, columnarProjected, changes, pagesToPublish);
      } finally {
        database.getTransactionManager().commitPublished();
        countPublicationInEnclosingTransactions();
      }
      // #15287: the room the packed pages give back is listed now that every other transaction reads them as this commit left them
      accountFreeSpaceOfPublishedPages(false);
      FailPoints.hit(FailPoints.COMMIT_AFTER_PUBLISH);

      // #8986: AFTER the edges are published and while their targets' files are still locked, so a delete that did not
      // see them has either taken its epoch before this bump, and fails at its commit, or after it, and saw them
      if (unidirectionalEdgeTargets != null) {
        final IntHashSet targetBuckets = new IntHashSet();
        unidirectionalEdgeTargets.forEach(target -> targetBuckets.add((int) (target >>> UNIDIRECTIONAL_TARGET_BUCKET_SHIFT)));
        database.getTransactionManager().unidirectionalEdgesCommitted(targetBuckets);
      }

      // #11482: AFTER the relationships are published, so a transaction that began before this bump is refused at its commit and one
      // that began after it reads them
      if (mergedEdgesReserved) {
        mergedEdgesReserved = false;
        database.getTransactionManager().getMergedEdges().committed(mergedEdgeMarked, mergedEdgeMarkedCount);
      }

      // #11592: AFTER the deletes are published and while the vertices' files are still locked, so a transaction that began before
      // this bump and writes one of them is refused by mergeEdgeListHeads, and one that began after it cannot have read them alive
      if (!deletedRecordsInTx.isEmpty())
        database.getTransactionManager().recordsDeleted(deletedRecordsInTx);

      // UPDATE RECORD COUNT
      // #10618: this runs after publishPages and outside the lock a page snapshot takes, so for a moment a reader
      // can scan a committed record that countType() does not count yet. The cached count catches up here; it is
      // not a bound that matches the published pages, and a test comparing the two must allow the commits in flight
      bucketRecordDelta.forEach((bucketId, delta) -> {
        // THE BUCKET/FILE COULD HAVE BEEN REMOVED IN THE CURRENT TRANSACTION
        final LocalBucket bucket = (LocalBucket) database.getSchema().getFileByIdIfExists(bucketId);
        if (bucket != null && bucket.getCachedRecordCount() > -1)
          // UPDATE THE CACHE COUNTER ONLY IF ALREADY COMPUTED
          bucket.setCachedRecordCount(bucket.getCachedRecordCount() + delta);
      });

      // THE BM25 CORPUS COUNTERS OF THE FULL-TEXT INDEXES THIS TRANSACTION WROTE MOVE WITH ITS PAGES, LIKE THE RECORD COUNT ABOVE:
      // A ROLLBACK NEVER REACHES THIS POINT (#10018)
      final FullTextCorpusDeltas corpusDeltas = FullTextCorpusDeltas.peek(this);
      if (corpusDeltas != null)
        corpusDeltas.applyCommitted();

      // #12720: EVERYTHING THE COMMIT PUBLISHES IS VISIBLE, AND WHILE ITS LOCKS ARE HELD NO OTHER TRANSACTION CAN HAVE COMMITTED ON TOP
      // OF IT: WHAT AN ORDERED CALLBACK HANDS OVER HERE IS STILL THE NEWEST STATE OF THE RECORDS THIS TRANSACTION WROTE
      reachPublication();
    } catch (final IOException | InterruptedException e) {
      // AN InterruptedException IS CARRIED AS THE CAUSE, ITS FLAG RESTORED BY WHOEVER CONCLUDES THE FAILED PHASE, ONCE THE
      // FILES IT TOUCHES ARE DONE WITH: commit2ndPhase, SEE restoreInterruptIfCause (#10416)
      fenceIfPastPointOfNoReturn(e);
      LogManager.instance()
          .log(this, Level.FINE, "Unknown exception during commit (threadId=%d)", e, Thread.currentThread().threadId());
      throw new TransactionException("Transaction error on commit", e);
    } catch (final RuntimeException | Error e) {
      fenceIfPastPointOfNoReturn(e);
      throw e;
    }
  }

  /** Raises the page count of every file this transaction allocated pages in; after the publication of the pages, never before. */
  private void raisePageCounts() {
    for (final Map.Entry<Integer, Integer> entry : newPageCounters.entrySet())
      ((PaginatedComponent) database.getSchema().getFileById(entry.getKey())).updatePageCount(entry.getValue());
  }

  /** The columnar manager of the database when a mark can reach a projection or a watched file, null otherwise. */
  private ColumnarIndexManager columnarMarkTarget() {
    if (embedded == null)
      return null;
    final ColumnarIndexManager columnar = embedded.getColumnarIndexManager();
    return columnar != null && columnar.hasMarkTargets() ? columnar : null;
  }

  /**
   * Fills {@link #columnarMarkKeys} with the pages of the commit grouped by file, and {@link #columnarRecordKeys} with the records of
   * the pages it marks by record instead (Task 15 of #10662, {@link #addColumnarRecordMarks}), reusing the arrays. Records are marked
   * only for a commit with WAL: one without marks through {@link ColumnarIndexManager#markPagesWithoutWAL}, page granular.
   *
   * @return true when one of the pages is on a projected file
   */
  private boolean groupColumnarMarks(final ColumnarIndexManager columnar, final List<MutablePage> pages, final boolean withWAL) {
    final int count = pages.size();
    if (columnarMarkKeys.length < count) {
      columnarMarkKeys = new long[count];
      columnarMarkPages = new int[count];
    }
    final boolean byRecord = withWAL && slotMerge && slotRebaseByPage != null && !slotRebaseByPage.isEmpty();
    int pageCount = 0;
    columnarRecordCount = 0;
    for (int i = 0; i < count; i++) {
      final MutablePage page = pages.get(i);
      final PageId pageId = page.getPageId();
      if (!byRecord || !addColumnarRecordMarks(columnar, page, pageId))
        columnarMarkKeys[pageCount++] = ColumnarIndexManager.packPage(pageId.getFileId(), pageId.getPageNumber());
    }
    Arrays.sort(columnarMarkKeys, 0, pageCount);
    columnarMarkCount = pageCount;
    if (columnarRecordCount > 0) {
      Arrays.sort(columnarRecordKeys, 0, columnarRecordCount);
      if (columnarRecordBuffer.length < columnarRecordCount)
        columnarRecordBuffer = new long[columnarRecordKeys.length];
      // only primary projected buckets take record marks
      return true;
    }
    return columnar.projectsAnyPackedPage(columnarMarkKeys, pageCount);
  }

  /**
   * Adds to {@link #columnarRecordKeys} the records the commit wrote on the page, when they are all it changed there: the page is a
   * primary projected bucket page that existed before the transaction, not poisoned for the slot merge, every byte the transaction
   * wrote on it was declared replayable by the slot merge (the coverage proof of #5596), so the slots the merge tracks (inserts,
   * updates in place and plain-record deletes) are every record that changed, all of them plain records, and at most
   * {@link ColumnarIndexManager#MAX_SLOT_MARKS_PER_PAGE} of them. A write to a record the transaction did not write (a neighbour moved
   * off the page, a chunk tail moved, a placeholder content chunked, the page's holes packed) poisons the page, and so does any shape
   * other than a plain record: those pages are marked whole. Allocates nothing per record: one boxed page key per page looked up.
   *
   * @return false when the page is to be marked whole
   */
  private boolean addColumnarRecordMarks(final ColumnarIndexManager columnar, final MutablePage page, final PageId pageId) {
    final int fileId = pageId.getFileId();
    if (!columnar.acceptsRecordMarks(fileId) || newPages != null && newPages.containsKey(pageId)
        || !page.isFullyCoveredBy(MutablePage.COVERAGE_SLOT_MERGE))
      return false;
    final long key = packPageKey(fileId, pageId.getPageNumber());
    if (slotRebasePoisonedPages != null && slotRebasePoisonedPages.contains(key))
      return false;
    final SlotRebaseBuffer buffer = slotRebaseByPage.get(key);
    if (buffer == null)
      return false;
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(fileId, false);
    if (bucket == null)
      return false;
    final long base = (long) pageId.getPageNumber() * bucket.getMaxRecordsInPage();
    if (ColumnarIndexManager.packRecord(fileId, base + bucket.getMaxRecordsInPage() - 1) < 0)
      return false;
    final int limit = ColumnarIndexManager.MAX_SLOT_MARKS_PER_PAGE;
    if (columnarRecordKeys.length < columnarRecordCount + limit)
      columnarRecordKeys = Arrays.copyOf(columnarRecordKeys, Math.max(columnarRecordKeys.length * 2, columnarRecordCount + limit));
    // one pass: the keys written for a page that turns out to be marked whole are taken back
    final int start = columnarRecordCount;
    for (int slot = 0; slot < buffer.state.length; slot++)
      if (buffer.isTracked(slot)) {
        if (buffer.kindOf(slot) != SLOT_KIND_RECORD || columnarRecordCount - start == limit) {
          columnarRecordCount = start;
          return false;
        }
        columnarRecordKeys[columnarRecordCount++] = ColumnarIndexManager.packRecord(fileId, base + slot);
      }
    return columnarRecordCount > start;
  }

  /**
   * Publishes the pages between the two columnar marks of spec 6.2. The first one, before the publication, covers the window in which
   * the flush thread writes a page and its WAL file becomes droppable before the second mark ran; the second one, once the pages are
   * visible, is the ordering-protocol mark: an apply pass that drains it reads the committed images. A commit that wrote no WAL marks
   * through {@link ColumnarIndexManager#markPagesWithoutWAL}. The WAL file of a commit touching a projected bucket counts it until the
   * second mark ran ({@link WALFile#columnarMarksStarted()}), because the first one may have been drained from the previous images. The
   * page counts are raised between the publication and the second mark, so a pass draining the second mark sees every page of the
   * commit.
   */
  private void publishPagesWithColumnarMarks(final ColumnarIndexManager columnar, final boolean projected, final TransactionPhase1 changes,
      final List<MutablePage> pagesToPublish) throws IOException, InterruptedException {
    final boolean withoutWAL = changes.result == null;
    final WALFile marksWAL = projected && !withoutWAL && !changes.modifiedPages.isEmpty() ? changes.modifiedPages.getFirst().getWALFile() : null;
    // a group commit's record is still queued (#10509): no file holds it yet, the transaction manager counts it instead
    final TransactionManager marksQueue = projected && !withoutWAL && marksWAL == null && deferredWALSyncTicket > 0 ?
        database.getTransactionManager() : null;
    long queuedEpoch = 0;
    if (marksWAL != null)
      marksWAL.columnarMarksStarted();
    else if (marksQueue != null)
      queuedEpoch = marksQueue.queuedColumnarMarksStarted();
    try {
      // a failure to write the NOWAL marker refuses the no-WAL commit here, before anything is visible
      columnar.markPackedPages(columnarMarkKeys, columnarMarkCount, columnarMarkPages, columnarRecordKeys, columnarRecordCount,
          columnarRecordBuffer, withoutWAL);
      final Runnable firstMarkSeam = afterFirstColumnarMarkForTesting;
      if (firstMarkSeam != null)
        firstMarkSeam.run();
      database.getPageManager().publishPages(pagesToPublish, newPages, isAsyncFlush(), markPublicationStarted);
      // before the second mark (final review A-C1): an apply pass draining it must find every page of the commit inside the counts
      raisePageCounts();
      final Runnable seam = afterPublishBeforeSecondMarkForTesting;
      if (seam != null)
        seam.run();
      try {
        columnar.markPackedPages(columnarMarkKeys, columnarMarkCount, columnarMarkPages, columnarRecordKeys, columnarRecordCount,
            columnarRecordBuffer, withoutWAL);
      } catch (final UncheckedIOException e) {
        // the pages are visible, the commit cannot be refused any more: the projection whose marker failed was marked unusable and is
        // rebuilt, the other files were marked
        LogManager.instance().log(this, Level.SEVERE, "Columnar NOWAL marker not written after the publication of a no-WAL commit", e);
      }
    } finally {
      if (marksWAL != null)
        marksWAL.columnarMarksEnded();
      else if (marksQueue != null)
        marksQueue.queuedColumnarMarksEnded(queuedEpoch);
    }
  }

  /**
   * Second half of the 2nd phase, after {@link #publishCommittedPages}: marks the records clean, lets the modified
   * components react to the commit and releases the transaction, firing the after-commit callbacks. A failure here
   * follows the same regime as in {@link #commit2ndPhase}: the pages are durable, so the database is fenced for
   * recovery and the transaction is reset without touching user-held record identities.
   */
  public void completeCommit() {
    if (status != STATUS.COMMIT_2ND_PHASE)
      throw new TransactionException("Cannot complete a commit whose pages have not been published");

    boolean committed = false;
    Throwable commitFailureCause = null;
    try {
      finishCommitBookkeeping();
      committed = true;
    } catch (final ConcurrentModificationException | TransactionException e) {
      // Same arms as commit2ndPhase: a retryable conflict and a first-class transaction error travel unwrapped.
      commitFailureCause = e;
      throw e;
    } catch (final Exception e) {
      commitFailureCause = e;
      LogManager.instance()
          .log(this, Level.FINE, "Unknown exception during commit (threadId=%d)", e, Thread.currentThread().threadId());
      throw new TransactionException("Transaction error on commit", e);
    } finally {
      concludePhase2(committed, commitFailureCause);
    }
  }

  /**
   * Releases a transaction whose {@link #publishCommittedPages} failed on another thread, applying the failure regime
   * {@link #commit2ndPhase} would have applied had the failure happened inline: fence past the WAL append, reset
   * without touching user-held record identities when the cluster already committed the transaction, rollback
   * otherwise.
   */
  public void concludeFailedPhase2(final Throwable cause) {
    concludePhase2(false, cause);
  }

  /**
   * Concludes, as COMMITTED, a transaction whose pages this thread does not publish: either it had nothing to publish
   * (phase 1 found no changes), or the replication layer publishes them on another thread, from the entry's WAL bytes
   * (issue #8784). The transaction ends the way {@link #commit()} and {@link #completeCommit()} end one - its records
   * marked clean, the commit counted, the after-commit callbacks fired - rather than the way a bare {@link #reset()}
   * ends it, which drops the callbacks and leaves the commit counter where it was, so a retry loop reads a commit that
   * happened as one that did not.
   * <p>
   * The components' {@code onAfterCommit()} hooks are NOT run: they react to pages this context published, and here it
   * published none.
   * <p>
   * For the replication layer only, and exactly once, right after {@link #commit1stPhase(boolean)}, in place of phase 2.
   * It does not refuse a second call: a transaction that has already ended - concluded here, or by {@link #commit()} /
   * {@link #completeCommit()} - is {@code INACTIVE} just like one whose phase 1 found nothing to write, so no status check
   * can tell them apart, and a second call would count the commit twice.
   */
  public void concludeCommitWithoutPublishing() {
    // #15287: the pages are published by the replication layer, from the same images, so what phase 1 measured on a page is what
    // it holds once this entry is applied locally: stated for the pages whose newest version is this commit's, before the reset
    // releases the file locks, as the publication on this thread does
    accountFreeSpaceOfPublishedPages(true);
    markModifiedRecordsClean();
    resetAndFireCallbacks();
  }

  private void markModifiedRecordsClean() {
    for (final Record r : modifiedRecordsCache.values())
      ((RecordInternal) r).unsetDirty();
  }

  private void finishCommitBookkeeping() {
    markModifiedRecordsClean();

    for (final int fileId : lockedFiles) {
      final PaginatedComponent file = (PaginatedComponent) database.getSchema().getFileByIdIfExists(fileId);
      if (file != null)
        // THE FILE COULD BE NULL IN CASE OF INDEX COMPACTION
        file.onAfterCommit();
    }
  }

  private void fenceIfPastPointOfNoReturn(final Throwable cause) {
    if ((phase2WalAppended || phase2PublicationStarted) && database.getEmbedded() instanceof LocalDatabase localDatabase)
      localDatabase.fenceForRecovery(fenceReason(), cause);
  }

  /**
   * Why a failed 2nd phase fences the database: past the WAL append the reopen replays the transaction; past the start of a
   * publication that has no WAL record (txWAL=false) nothing can, and the files may keep part of it (#10768).
   */
  private String fenceReason() {
    return phase2WalAppended ?
        "commit of tx " + txId + " failed after its WAL append" :
        "commit of tx " + txId + " failed after its pages started to be published, with no WAL record to replay it "
            + "(txWAL=false): the database may hold part of the transaction, check it with CHECK DATABASE after reopening it";
  }

  /**
   * The single way a 2nd phase ends, for {@link #commit2ndPhase}, {@link #completeCommit()} and
   * {@link #concludeFailedPhase2(Throwable)}: with the interrupt flag of the thread CLEARED, and handed back afterwards (#10521).
   * <p>
   * The conclusion reads and writes files (the rollback reloads the dictionary and the records, the fence is logged, the
   * callbacks run), and an NIO channel that a thread with the flag set uses is closed under it
   * ({@code ClosedByInterruptException}), for every thread of the database. A failed 2nd phase can reach this point with the flag
   * up: the WAL write sets it itself before it raises its {@link TransactionException}. Owning the clear here, rather than
   * restoring a flag an {@link InterruptedException} consumed at the call sites, leaves no caller able to opt out and no future
   * producer able to reintroduce the problem.
   */
  private void concludePhase2(final boolean committed, final Throwable commitFailureCause) {
    final boolean interrupted = Thread.interrupted();
    try {
      concludePhase2Internal(committed, commitFailureCause);
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  private void concludePhase2Internal(final boolean committed, final Throwable commitFailureCause) {
    assert !Thread.currentThread().isInterrupted() : "a 2nd phase must be concluded with the interrupt flag cleared (#10521)";

    if (committed)
      resetAndFireCallbacks();
    else if (phase2WalAppended) {
      // #5053: the transaction IS durable (its WAL record survives and recovery will replay it) but its
      // pages may not all be published - the live state and the WAL may diverge. Fence BEFORE reset()
      // releases the file locks: the volatile write is then visible to any transaction that was blocked
      // on these locks, so no conflicting WAL record for the same page versions can follow. The orphaned
      // record's pages were never flush-acked, so the ack-gated close (#4928) preserves the WAL and the
      // lock file, and reopening the database replays it.
      //
      // DELIBERATELY WIDE (covers every failure from the append to the end of the try, not just
      // publishPages): a mid-publish failure can leave SOME pages visible and others not - a partial
      // publication no boolean flag can distinguish from a complete one - and post-publish failures
      // (page counters, onAfterCommit) leave component metadata that recovery replay also repairs.
      // Under-fencing risks exactly the divergence this exists to prevent; the cost (a restart after an
      // exceptional post-append failure) is the acceptable side.
      if (database.getEmbedded() instanceof LocalDatabase localDatabase)
        localDatabase.fenceForRecovery(fenceReason(), commitFailureCause);
      // The RIDs optimistically assigned to records created in this transaction remain valid (the replay
      // makes them real): release resources WITHOUT touching user-held record state.
      reset();
    } else if (phase2PublicationStarted) {
      // #10768: NO WAL RECORD (txWAL=false), BUT THE PUBLICATION STARTED, SO PART OF THE TRANSACTION MAY BE VISIBLE, AND ON DISK.
      // Not "nothing happened": a rollback() here reset the identities of records that did land, and the caller's retry
      // inserted them a second time. Concluded as the appended case is - fenced, so nothing commits on top of the half
      // published state, and released without touching user-held record state - minus the replay, which nothing can make
      if (database.getEmbedded() instanceof LocalDatabase localDatabase)
        localDatabase.fenceForRecovery(fenceReason(), commitFailureCause);
      reset();
    } else if (remotelyCommitted)
      // #5064: the replication QUORUM already durably committed this transaction cluster-wide; only the
      // LOCAL apply failed, before anything local was durable. The records the user holds carry the
      // identities the cluster committed, so rollback()'s identity reset would invite an application
      // retry to INSERT DUPLICATES of already-committed records - release resources WITHOUT touching
      // user-held record state. No fence in THIS branch because it is only reachable pre-append (no
      // orphaned local WAL record to diverge from; the Raft layer reconciles the pages from the
      // replicated payload). A failure AFTER the local append takes the walAppended branch above and
      // still fences, INTENTIONALLY: an orphaned local WAL record exists there regardless of the remote
      // commit, and that branch also preserves identities via reset(). Unlike the #4940 rollback below,
      // modified records are intentionally NOT reloaded: their in-memory content is exactly what the
      // cluster committed, so there is nothing to restore.
      reset();
    else if (database.isFencedForRecovery()) {
      // A fence-REFUSED commit (this tx appended nothing; the fence came from an earlier failure) cannot
      // roll back its record state: rollback()'s record reload would hit the fence choke point itself and
      // replace the fence error with a confusing secondary failure. Release resources only - the database
      // is unusable until close/reopen anyway, so user-held record state is moot.
      //
      // #7934 review: the INDEX replay is the one thing that does have to come back, and the reason is in the
      // first line of this comment - this transaction appended nothing, so unlike every other branch that
      // reaches reset(), its changes are not durable and must not be published. This is the only piece of
      // rollback() that is safe to run here: it is index-scoped, it never touches the dictionary or reloads a
      // record, so it cannot reach the fence choke point that makes the rest of rollback() unusable. Running it
      // is also what stops the reset() below from taking the publish branch.
      undoIndexReplay();
      reset();
    }
    else
      // #4940: the failure happened BEFORE anything durable exists. Restore user-held records exactly like
      // a phase-1 failure does: reload the modified records to their committed content and reset the
      // identity of records created in this transaction to provisional, so a retry re-inserts them instead
      // of updating a record that was never persisted (#4562).
      try {
        rollback();
      } catch (final Throwable rollbackError) {
        // #5061: the cleanup must never SUPPRESS the primary commit exception - e.g. a failed
        // dictionary reload here would surface a retryable ConcurrentModificationException as a
        // non-retryable SchemaException, breaking the caller's retry loop. Log the secondary failure and
        // degrade to reset() so locks and status are still released (reset() is safe after a partial
        // rollback: it null-guards the lock lists and only releases what is still held).
        LogManager.instance().log(this, Level.WARNING,
            "Error during phase-2 failure rollback (the primary commit error is propagated)", rollbackError);
        // The #4940 core must survive the degraded path too: rollback() can only throw at the dictionary
        // reload, which runs BEFORE its identity reset - without this, records created in the failed tx
        // would keep their dangling RID, the exact defect #4940 fixes. The loop is cheap and cannot throw.
        // Documented asymmetry vs the happy rollback(): user-held MODIFIED records are NOT reloaded here
        // (that loop also never ran) and keep their uncommitted in-memory content - the safest available
        // degradation, since reloading is exactly what just failed.
        newRecords.resetIdentities();
        reset();
      }
  }

  /**
   * The journal {@code index} already registered for this transaction's index replay, or null if it has not
   * registered one yet. See {@link IndexReplayConclusion}.
   */
  public IndexReplayConclusion getIndexReplayConclusion(final IndexInternal index) {
    return indexReplayConclusion != null ? indexReplayConclusion.get(index) : null;
  }

  /**
   * Registers what this transaction's conclusion has to do to the non-transactional state of {@code index}'s
   * replay - undo it on a rollback, publish it on anything else. One per index per transaction: the index
   * accumulates into the journal it gets back from {@link #getIndexReplayConclusion(IndexInternal)} for the rest
   * of the replay.
   */
  public void addIndexReplayConclusion(final IndexInternal index, final IndexReplayConclusion conclusion) {
    if (indexReplayConclusion == null)
      indexReplayConclusion = new LinkedHashMap<>(4);
    indexReplayConclusion.put(index, conclusion);
  }

  /**
   * Reverses the non-transactional side effects of the index replay, while the transaction still holds its file
   * locks - {@link #reset()} is what releases those, and it runs after this.
   * <p>
   * Order is registration order and carries no meaning: each journal covers one index, and an index's state is
   * independent of every other one's.
   * <p>
   * A failure here must never replace the exception that caused the rollback (the same rule
   * {@link #concludePhase2} applies to rollback failures), so each journal is isolated: one that throws is logged
   * and the rest still run.
   * <p>
   * {@code Throwable}, not {@code Exception}, and for a sharper reason than breadth: a compensation guards its
   * invariants with {@code assert}, whose {@code AssertionError} is an {@link Error}. Assertions are on under
   * Surefire, so an invariant that broke would escape this loop, escape {@code rollback()} - which is called from
   * bare {@code finally} blocks that do not catch it - and skip {@link #reset()}, the only thing that releases
   * this transaction's file locks. A tripwire must not be able to wedge the database it is guarding.
   */
  private void undoIndexReplay() {
    final Map<IndexInternal, IndexReplayConclusion> conclusions = indexReplayConclusion;
    if (conclusions == null)
      return;

    // Cleared BEFORE the loop, not after: an undo is allowed to reach code that reads this map back, and a second
    // conclusion of the same journal - by the reset() at the end of rollback(), say - must find nothing.
    indexReplayConclusion = null;

    for (final Map.Entry<IndexInternal, IndexReplayConclusion> entry : conclusions.entrySet())
      try {
        entry.getValue().undoIndexReplay();
      } catch (final Throwable e) {
        LogManager.instance().log(this, Level.WARNING,
            "Error while compensating the replay of index '%s' of the rolled back tx %d (the primary error is "
                + "propagated)", e, entry.getKey().getName(), txId);
      }
  }

  /**
   * The other half of {@link #undoIndexReplay()}: this transaction's changes STAND, so whatever its index replay
   * deferred has to be published now (issue #7933).
   * <p>
   * Called from {@link #reset()}, which is the single point every non-rolled-back conclusion reaches - the commit,
   * and the failure regimes {@link #concludePhase2} routes through {@code reset()} precisely because their changes
   * are durable regardless: a failure past the WAL append that recovery will replay, and a local apply that failed
   * after the cluster had already committed. {@code rollback()} cannot reach it: it runs
   * {@link #undoIndexReplay()} first, which clears the registrations before its own {@code reset()} gets here.
   * <p>
   * The fence-REFUSED branch of {@code concludePhase2} is the one arm that reaches {@code reset()} without durable
   * changes - it appended nothing - and it therefore runs {@link #undoIndexReplay()} itself before getting here.
   * Durability, not the route taken, is what decides which of the two conclusions applies.
   * <p>
   * Runs BEFORE {@code reset()} releases the file locks, which is deliberately the SAME lock state the eager
   * replay it replaces ran in: a deferred publication must not be able to reach a lock ordering the eager one
   * could not, and the index it publishes into is free to take whatever internal lock it already took at replay
   * time, no more.
   * <p>
   * A failure is degraded to a warning for the same reason the undo degrades one: this runs after the commit has
   * already been decided, and nothing here can un-decide it. {@code Throwable} rather than {@code Exception}
   * because an escaping {@link AssertionError} - assertions ARE enabled under Surefire - would skip the rest of
   * {@code reset()}, and the rest of {@code reset()} is what releases this transaction's file locks.
   */
  private void publishIndexReplay() {
    final Map<IndexInternal, IndexReplayConclusion> conclusions = indexReplayConclusion;
    if (conclusions == null)
      return;

    indexReplayConclusion = null;

    for (final Map.Entry<IndexInternal, IndexReplayConclusion> entry : conclusions.entrySet())
      try {
        entry.getValue().publishIndexReplay();
      } catch (final Throwable e) {
        LogManager.instance().log(this, Level.WARNING,
            "Error while publishing the deferred replay of index '%s' of the committed tx %d", e,
            entry.getKey().getName(), txId);
      }
  }

  public void addIndexOperation(final IndexInternal index, final TransactionIndexContext.IndexKey.IndexKeyOperation operation,
      final Object[] keys, final RID rid) {
    if (indexChanges.addIndexKeyLock(index, operation, keys, rid))
      chargeHeap(TransactionHeap.ofIndexEntry(keys));
  }

  /**
   * @return whether this transaction's pages are flushed by the background thread: the thread's own setting when set,
   * otherwise the database's
   */
  @Override
  public boolean isAsyncFlush() {
    final Boolean thread = asyncFlush;
    if (thread != null)
      return thread;
    return embedded == null || embedded.isAsyncFlushSetting();
  }

  /**
   * Sets whether this thread's transactions flush their pages in the background, from now on and until changed,
   * whatever the database-wide setting ({@link Database#setAsyncFlush(boolean)}) says.
   */
  @Override
  public void setAsyncFlush(final boolean value) {
    this.asyncFlush = value;
  }

  /**
   * Remembers the target of a unidirectional edge this transaction created. The target record is not written, so no page
   * version tells the commit that a concurrent transaction deleted it (#8986): the commit asks it directly.
   */
  public void addUnidirectionalEdgeTarget(final RID target) {
    if (unidirectionalEdgeTargets == null)
      unidirectionalEdgeTargets = new LongHashSet();
    final long packed = ((long) target.getBucketId() << UNIDIRECTIONAL_TARGET_BUCKET_SHIFT) | target.getPosition();
    if (unidirectionalEdgeTargets.add(packed) && statement != null)
      statement.unidirectionalTargetAdded(packed);
  }

  /**
   * A delete of this transaction is about to scan for the unidirectional edges ending in its vertex. An edge another
   * transaction publishes after this point is one the scan cannot find, so the commit refuses to go on (#8986).
   */
  public void noteUnidirectionalEdgeScan(final int vertexBucketId) {
    // The epoch of the FIRST scan: the delete lookup shares one snapshot per transaction, so a later vertex is covered by it too.
    // REPEATABLE_READ does not weaken it: the scan reads committed edges at the time of the snapshot, and an edge committed
    // before the epoch was taken is visible to it
    if (unidirectionalScanEpoch < 0L)
      unidirectionalScanEpoch = database.getTransactionManager().getUnidirectionalEdgeSequence();
    if (scannedBuckets == null)
      scannedBuckets = new IntHashSet();
    scannedBuckets.add(vertexBucketId);
  }

  /** The unidirectional edge changes of this context, created on the first call. */
  public UnidirectionalEdgeChanges getUnidirectionalEdgeChanges() {
    if (unidirectionalEdgeChanges == null)
      unidirectionalEdgeChanges = new UnidirectionalEdgeChanges();
    return unidirectionalEdgeChanges;
  }

  /** The unidirectional edge changes of this context, or null when it never made one. */
  public UnidirectionalEdgeChanges getUnidirectionalEdgeChangesIfAny() {
    return unidirectionalEdgeChanges;
  }

  public void reset() {
    // The statement ends with the transaction it runs in (a script's own COMMIT, a batch boundary): nothing is left to take back
    if (statement != null) {
      final StatementSavepoint ended = statement;
      statement = null;
      ended.end();
    }
    linkedChanges = null;
    linkedChangesCoordinated = false;
    applyingLinkedChanges = false;
    unidirectionalEdgeTargets = null;
    unidirectionalScanEpoch = -1L;
    scannedBuckets = null;
    endMergedEdges();
    indexesReconciled = null;
    closeDerived();
    fileStamps = null;
    bucketFirstWriteSequences = null;
    lastNotedBucket = -1;
    if (unidirectionalEdgeChanges != null)
      unidirectionalEdgeChanges.transactionEnded();
    // #7933: FIRST, while the file locks below are still held. This is the point every conclusion that is NOT a
    // rollback passes through - the commit, and each durable-but-locally-failed regime concludePhase2 routes here -
    // so it is where a replay that deferred its non-transactional writes gets to make them. A rollback never
    // reaches it with anything registered: undoIndexReplay() ran first and cleared the map.
    publishIndexReplay();

    remotelyCommitted = false;
    phase2WalAppended = false;
    phase2PublicationStarted = false;
    deferredWALSyncTicket = 0;
    status = STATUS.INACTIVE;
    // The refusal belonged to the transaction that is ending here, not to the context, which begin() reuses.
    rollbackOnlyReason = null;
    begunUnderWriteRefusal = null;

    releaseFileLocks();

    indexChanges.reset();
    releaseInsertSlotReservations();
    // #15287: what a commit that never published measured is dropped: the room it describes is not on any page
    releaseMeasuredPages();

    modifiedPages = null;
    newPages = null;
    edgeAppendsBySegment = null;
    resetEdgeAppendReads();
    edgeAppendPoisonedPages = null;
    deletedEdgeSegments = null;
    edgeEntryLocator = null;
    slotRebaseByPage = null;
    slotRebasePoisonedPages = null;
    slotRebaseTrackedBytes = 0;
    heap.release();
    offPageFingerprints = null;
    updatedRecords = null;
    updatedRecordsIndexSnapshot = null;
    updatesOfTriggerBodies = null;
    readonlyValuesOfDeferredWrites = null;
    newPageCounters.clear();
    modifiedRecordsCache = clearOrReplace(modifiedRecordsCache, RECORDS_CACHE_CAPACITY);
    immutableRecordsCache = clearOrReplace(immutableRecordsCache, RECORDS_CACHE_CAPACITY);
    immutablePages = clearOrReplace(immutablePages, PAGES_CACHE_CAPACITY);
    pinJournal = null;
    pinRecorders = 0;
    snapshotChunkChains = null;
    snapshotRecordContents = null;
    snapshotBucketCounts = null;
    snapshotReleased = false;
    bucketRecordDelta.clear();
    if (deletedRecordsInTx.size() > DELETED_SET_CAPACITY * 3 / 4)
      deletedRecordsInTx = new RidHashSet(DELETED_SET_CAPACITY);
    else
      deletedRecordsInTx.clear();
    lightEdgeEntryChanges = null;
    newRecordRIDs = null;
    staleEdgeListWrites = null;
    immediateWrites = null;
    outHeadsReadFromOwnImage = null;
    inHeadsReadFromOwnImage = null;
    mergedEdgeListBases = null;
    verticesReadByRid = null;
    edgeListOwners = null;
    vertexDeleteChecked = false;
    edgeListHeadMergeRefused = false;
    newRecords.clear();
    // Reached only with callbacks left when the transaction ends without running them (a failed commit, a rollback past the
    // commit point): a commit that runs them takes them out first, see resetAndFireCallbacks()
    if (commitPointReached) {
      commitPointReached = false;
      if (afterCommitCallbacks != null)
        abandonOrderedCallbacks(afterCommitCallbacks, 0);
    }
    afterCommitCallbacks = null;
    registeredCallbackKeys = null;
    // Reached with some only when the transaction ends neither by a commit nor by a rollback, which take them out first and run them
    afterCompletionCallbacks = null;
    afterCompletionOwner = null;
    beforeCommitCallbacks = null;
    attachments = null;
    clientManaged = false;
    implicit = false;
    endedAsOneBlock = false;
    commitLockTimeout = null;
    useWALOverride = null;
    appendOnlyInserts = false;
    lastAppendedPage = null;
    txId = -1;
    // The records are published, or never will be: a repartition of their types that waited for them can scan (#16118)
    if (misplacedIn != null) {
      for (final LocalDocumentType type : misplacedIn)
        type.misplacedCommitEnded();
      misplacedIn = null;
    }
  }

  /**
   * Empties a map reused across transactions, replacing it with a fresh one of its initial capacity when this
   * transaction outgrew that capacity (issue #8492): {@link HashMap#clear()} and every iteration of the map walk its
   * whole table, which only ever grows.
   */
  private static <K, V> Map<K, V> clearOrReplace(final Map<K, V> map, final int initialCapacity) {
    if (map.size() > initialCapacity * 3 / 4)
      return new HashMap<>(initialCapacity);
    map.clear();
    return map;
  }

  /**
   * Starts recording the pages this transaction pins, for a lookup that may find its read torn by a commit and has to release what
   * it pinned to read again (#14558). Pages are pinned the first time they are read, so a lookup that read an index page before a
   * commit and the record page after it holds two states that never coexisted (#9369); the fix is to read both again against one
   * state, but only the pages the lookup pinned itself belong to the torn pair. The pages an earlier statement of the transaction
   * pinned are the snapshot it was promised, and releasing them makes a second read of the same record answer another value, and a
   * read-modify-write that read the old one commit over the newer.
   * <p>
   * Every call must be paired with {@link #endPinRecording(int)} in a {@code finally}. Recordings nest: a lookup that reads through
   * another one gives its mark to its own {@link #releasePinsSince(int)} and leaves the outer one's pages in the journal.
   *
   * @return the mark to give to {@link #releasePinsSince(int)} and {@link #endPinRecording(int)}, or {@link #NOT_RECORDING} when
   * the transaction is not {@code REPEATABLE_READ} and so pins nothing: both then do nothing
   */
  public int beginPinRecording() {
    if (!isRepeatableRead())
      return NOT_RECORDING;
    if (pinJournal == null)
      pinJournal = new ArrayList<>();
    ++pinRecorders;
    return pinJournal.size();
  }

  /**
   * Releases the pages pinned since {@code mark} was taken by {@link #beginPinRecording()}, so the next read of them is served from
   * the committed state again, and forgets them. The pages pinned before the mark and the pages this transaction modified are kept.
   *
   * @return the number of pages released
   */
  public int releasePinsSince(final int mark) {
    if (mark < 0 || pinJournal == null || mark > pinJournal.size())
      return 0;
    final int size = pinJournal.size();
    if (mark < size)
      LogManager.instance().log(this, Level.FINE, "Releasing the %d pages pinned by a read that a commit overlapped", null, size - mark);
    for (int i = size - 1; i >= mark; i--)
      immutablePages.remove(pinJournal.get(i));
    pinJournal.subList(mark, size).clear();
    return size - mark;
  }

  /** Ends the recording {@link #beginPinRecording()} started; the journal is dropped with the last one. */
  public void endPinRecording(final int mark) {
    if (mark < 0 || pinRecorders == 0)
      return;
    if (--pinRecorders == 0)
      pinJournal = null;
  }

  /**
   * Drops the page of the record {@code bucketId:position} this {@code REPEATABLE_READ} transaction pinned, so the next read of the
   * record is served from the committed state. For a caller that was told by the page itself that it is stale: an index entry names
   * a record the pinned page does not hold, because the record was created after the page was pinned (#13159). It deliberately weakens
   * the snapshot of that ONE page, and only a caller that detected a torn read may use it.
   */
  public void unpinPageOf(final int bucketId, final long position) {
    if (database.getSchema().getBucketByIdIfExists(bucketId) instanceof LocalBucket bucket)
      immutablePages.remove(new PageId(database, bucketId, (int) (position / bucket.getMaxRecordsInPage())));
  }

  /**
   * Drops the pages {@code REPEATABLE_READ} pinned for these index files, so the next read of them is served from the committed state
   * again. The pages this transaction modified are kept. For a caller that has caught an index that disagrees with the records read
   * through it, or with itself (a RID list that changed hands): the index is read again against the state the records are in. Index
   * files only: the pages of a bucket hold the records the transaction read earlier, which a caller must never release wholesale
   * (#14558), see {@link #unpinPageOf(int, long)} and {@link #releasePinsSince(int)}. {@code immutableRecordsCache} is not touched: it
   * holds the immutable records this transaction wrote, never one read through a pinned page, and a page of an index has no record.
   */
  public void unpinIndexFiles(final Collection<Integer> fileIds) {
    LogManager.instance().log(this, Level.FINE, "Releasing the pinned pages of index files %s: a read of this transaction found them torn", null, fileIds);
    final Set<Integer> files = new HashSet<>(fileIds);
    immutablePages.values().removeIf(page -> files.contains(page.getPageId().getFileId()));
  }

  public void removeFile(final int fileId) {
    if (statement != null)
      statement.markUnrestorable("the statement dropped a file");
    if (newPages != null)
      newPages.values().removeIf(mutablePage -> fileId == mutablePage.getPageId().getFileId());

    newPageCounters.remove(fileId);

    if (modifiedPages != null)
      modifiedPages.values().removeIf(mutablePage -> fileId == mutablePage.getPageId().getFileId());

    immutablePages.values().removeIf(page -> fileId == page.getPageId().getFileId());

    // IMMUTABLE RECORD, AVOID IT'S POINTING TO THE OLD OFFSET IN A MODIFIED PAGE
    // SAME PAGE, REMOVE IT
    immutableRecordsCache.values().removeIf(r -> r.getIdentity().getBucketId() == fileId);

    if (lockedFiles != null)
      lockedFiles.remove(Integer.valueOf(fileId));

    if (updatedRecords != null)
      // FILE DELETED: REMOVE ALL PENDING UPDATED OBJECTS
      updatedRecords.entrySet().removeIf(entry -> entry.getKey().bucketId == fileId);

    final PaginatedComponent component = (PaginatedComponent) database.getSchema().getFileByIdIfExists(fileId);
    if (component instanceof LSMTreeIndexAbstract)
      indexChanges.removeIndex(component.getName());
  }

  public TransactionIndexContext getIndexChanges() {
    return indexChanges;
  }

  public STATUS getStatus() {
    return status;
  }

  /**
   * Whether the index operations queued on this transaction are replayed at the end of the 1st commit phase. Always
   * true: {@link TransactionContext#commit1stPhase} runs only for a transaction originating its own commit - the
   * leader's, or a replica's own (#5503) - and every such commit replays the queue (#6964). A node passively
   * applying someone else's already-decided changes never reaches this class at all (see
   * {@code TransactionManager#applyChangesInternal}). An index consulted during {@link STATUS#COMMIT_1ST_PHASE} -
   * the phase that re-runs {@code DocumentIndexer.updateDocument} while serializing the records updated in this
   * transaction - uses this to tell whether it can leave the work to the replay instead of applying it a second
   * time (issue #5516).
   */
  public boolean isIndexChangesReplayed() {
    return indexChangesReplayed;
  }

  public void setStatus(final STATUS status) {
    this.status = status;
  }

  protected void explicitLock(final IntHashSet filesToLock) {
    if (explicitLockedFiles != null)
      throw new TransactionException("Explicit lock already acquired");

    if (!indexChanges.isEmpty() || !immutablePages.isEmpty() || //
        (modifiedPages != null && !modifiedPages.isEmpty()) || //
        (newPages != null && !newPages.isEmpty()) //
    )
      throw new TransactionException("Explicit lock must be acquired before any modification");

    // An explicit lock is held across the requests of its transaction, so a request waiting for one must not hold a query
    // admission slot meanwhile (issue #9518): the lock holder's next request would queue for a slot the lock waiters
    // hold, and every waiter would time out on the lock first. The slot goes back before the wait, as before a forward to
    // the leader; the rest of this request runs without one, and the transaction's next requests are admitted as usual
    QueryAdmissionGate.getInstance().releaseCurrentSlot();

    // EXPLICIT_LOCK_TIMEOUT, not COMMIT_LOCK_TIMEOUT: an explicit `LOCK` is taken up front, before any work, and an
    // application that asks for one is telling the engine how long it is prepared to wait for a busy resource. The
    // setting existed and documented exactly that, but nothing read it and every explicit lock silently used the
    // commit-time budget instead (issue #7121).
    explicitLockedFiles = lockFilesInOrder(filesToLock, GlobalConfiguration.EXPLICIT_LOCK_TIMEOUT);
  }

  /** Whether the explicit lock of this transaction ({@code LOCK TYPE} / {@code LOCK BUCKET}) holds {@code fileId}. */
  public boolean holdsExplicitLockOn(final int fileId) {
    final List<Integer> locked = explicitLockedFiles;
    return locked != null && containsFileId(locked, fileId);
  }

  /**
   * Takes files that did not exist, or were not known as part of what the application locked, when the explicit lock was
   * acquired into it, so the commit finds them covered (issue #15542: the super-node stripe pool a promotion inside the
   * transaction creates, or finds created since, for a type the application locked). They are acquired out of the lock order,
   * on top of the locks held, so none is waited for beyond {@link #LATE_JOINER_IN_PLACE_LOCK_TIMEOUT_MS}, as for the late
   * joiners of the commit: a file another transaction holds answers false, with every file this call took released again, and
   * the caller does without the work that needed them. A file an enclosing frame of the same requester holds answers false too:
   * only that frame may release it.
   *
   * @return whether every file is now covered by the explicit lock; false as well when the transaction holds no explicit lock
   */
  public boolean tryExtendExplicitLock(final int[] fileIds) {
    final List<Integer> locked = explicitLockedFiles;
    if (locked == null)
      return false;

    final TransactionManager manager = database.getTransactionManager();
    final Object requester = captureRequester();
    final int heldBefore = locked.size();
    for (final int fileId : fileIds) {
      if (containsFileId(locked, fileId))
        continue;
      if (manager.tryLockFile(fileId, LATE_JOINER_IN_PLACE_LOCK_TIMEOUT_MS, requester) != LockManager.LOCK_STATUS.YES) {
        final List<Integer> taken = locked.subList(heldBefore, locked.size());
        manager.unlockFilesInOrder(new ArrayList<>(taken), requester);
        taken.clear();
        return false;
      }
      locked.add(fileId);
    }
    return true;
  }

  /**
   * Whether this transaction's commit holds the lock of {@code fileId} right now: between the lock acquisition of the 1st
   * phase and the release at the end of the commit, explicit locks included. A component that writes during the commit
   * replay asks it to tell a file the commit locked up front from one it would only join late (issue #11239).
   */
  public boolean isFileLockedByCommit(final int fileId) {
    final List<Integer> locked = lockedFiles;
    return locked != null && containsFileId(locked, fileId);
  }

  /**
   * Allocation-free containment scan for the late-joiner fast path (lockedFiles is small, typically < 10):
   * get(i) == fileId unboxes the stored Integer but allocates nothing new. Assumes a RandomAccess list -
   * lockFilesInOrder and checkExplicitLocks both produce ArrayLists; revisit the loop if that ever changes.
   */
  private static boolean containsFileId(final List<Integer> lockedFiles, final int fileId) {
    for (int i = 0; i < lockedFiles.size(); i++)
      if (lockedFiles.get(i) == fileId)
        return true;
    return false;
  }

  /**
   * Whether a page this transaction modified or created belongs to a file it does not hold the lock of (#4937). In the
   * overwhelmingly common case every touched file is already locked, and this is one of the hottest paths in the engine: a plain
   * scan, no allocation, no boxing.
   */
  private boolean hasLateJoiningFiles() {
    for (final PageId pid : modifiedPages.keySet())
      if (!containsFileId(lockedFiles, pid.getFileId()))
        return true;
    if (newPages != null)
      for (final PageId pid : newPages.keySet())
        if (!containsFileId(lockedFiles, pid.getFileId()))
          return true;
    return false;
  }

  /** The locked files plus the file of every page this transaction modified or created, built only when a late joiner exists. */
  private IntHashSet lockedAndTouchedFiles() {
    final IntHashSet union = new IntHashSet(lockedFiles.size() + modifiedPages.size());
    for (final int fileId : lockedFiles)
      union.add(fileId);
    for (final PageId pid : modifiedPages.keySet())
      union.add(pid.getFileId());
    if (newPages != null)
      for (final PageId pid : newPages.keySet())
        union.add(pid.getFileId());
    return union;
  }

  /**
   * #4937: covers the files the steps after the lock acquisition added to the page set, by releasing every lock and re-acquiring
   * the union in order. An explicit-lock transaction is refused instead: re-locking on the user's behalf would defeat the
   * explicit-locking contract, so it surfaces as the "not all the modified resources were locked" violation (explicitLockedFiles
   * was already nulled by checkExplicitLocks, hence the captured mode).
   *
   * @return whether the locks were released and re-acquired, which voids every check made under them that no page-version check
   * backs: the caller repeats those
   */
  private boolean relockForLateJoiningFiles(final boolean explicitLockMode) {
    if (lockedFiles == null || !hasLateJoiningFiles())
      return false;

    final IntHashSet union = lockedAndTouchedFiles();
    if (explicitLockMode) {
      checkExplicitLocksForUnion(union);
      return false;
    }

    final List<Integer> released = lockedFiles;
    // Nothing is held between the release and the re-acquisition: a re-acquisition that fails (a lock timeout) must not leave
    // reset() releasing locks another transaction may own by then
    lockedFiles = null;
    database.getTransactionManager().unlockFilesInOrder(released, getRequester());
    lockedFiles = lockFilesInOrder(union);
    return true;
  }

  /**
   * #11526: covers a file the index replay wrote without having named it in {@link TransactionIndexContext#addFilesToLock}. The
   * unique-key check has passed under the locks held now, and releasing them would let a concurrent transaction commit one of
   * those keys into another bucket's sub-index unseen, so they are kept and the missing file is acquired on top of them. That is
   * out of the lock order, so the acquisition must not wait: two transactions each holding the file the other wants would
   * deadlock. A file another transaction holds fails the commit with a retriable {@link ConcurrentModificationException}, and
   * what this acquired so far stays in {@code lockedFiles} for reset() to release.
   */
  private void lockLateJoiningFilesInPlace(final boolean explicitLockMode) {
    if (lockedFiles == null || !hasLateJoiningFiles())
      return;

    final IntHashSet union = lockedAndTouchedFiles();
    if (explicitLockMode) {
      checkExplicitLocksForUnion(union);
      return;
    }

    final TransactionManager manager = database.getTransactionManager();
    final Object requester = captureRequester();
    final List<Integer> extended = new ArrayList<>(union.size());
    extended.addAll(lockedFiles);
    lockedFiles = extended;
    for (final int fileId : union.toArray()) {
      if (containsFileId(extended, fileId))
        continue;
      final LockManager.LOCK_STATUS status = manager.tryLockFile(fileId, LATE_JOINER_IN_PLACE_LOCK_TIMEOUT_MS, requester);
      if (status == LockManager.LOCK_STATUS.NO)
        throw new ConcurrentModificationException("Error on commit transaction: the file '" + fileId
            + "' written by the index changes is locked by a concurrent transaction. Please retry the operation");
      if (status == LockManager.LOCK_STATUS.YES)
        extended.add(fileId);
      // ALREADY_ACQUIRED: an enclosing frame of the same requester holds it (a component flushing its own transaction under its
      // file lock), so it is covered, and only that frame may release it: like tryLockFiles, it stays out of lockedFiles
    }
  }

  /**
   * Under the commit locks, refuses a transaction whose unidirectional edges and vertex deletes were each prepared
   * without the other transaction's (#8986). The target of such an edge is never written, so the page versions cannot
   * tell: a delete finds the edges ending in a vertex by scanning for the ones it can see, and an edge another
   * transaction creates meanwhile is not among them.
   * <ul>
   * <li>An edge whose target was deleted and committed since is refused, as the same sequence on a bidirectional type
   * is, because that edge also writes the target's incoming list.</li>
   * <li>A delete whose scan started before another transaction published unidirectional edges ending in a bucket it
   * deletes from is refused, so the retry scans again and finds them. Per bucket rather than per vertex: the scan is a
   * snapshot of whole types.</li>
   * </ul>
   * The first holds because the files of the targets are locked by {@link #lockFilesFromChanges()} until the edges are
   * published, the second because the sequence is bumped by {@link #publishCommittedPages} before that lock is released.
   * <p>
   * Known limits: with an explicit lock list the first check runs without the target-file lock, so a delete can still
   * commit between the check and the publish; and the first check asks whether a record sits at the target RID, so a
   * new record that reused the freed slot passes it.
   */
  private void checkUnidirectionalEdgesAgainstConcurrentDeletes() {
    if (unidirectionalScanEpoch >= 0L && scannedBuckets != null) {
      final TransactionManager manager = database.getTransactionManager();
      final boolean[] moved = new boolean[1];
      scannedBuckets.forEach(bucketId -> moved[0] |= manager.hasUnidirectionalEdgesCommittedSince(bucketId, unidirectionalScanEpoch));
      if (moved[0])
        throw new ConcurrentModificationException("A unidirectional edge ending in a vertex deleted by this transaction was "
            + "committed by a concurrent transaction after the edges to delete were looked up. Please retry the operation");
    }

    if (unidirectionalEdgeTargets == null)
      return;

    final LocalSchema schema = database.getSchema().getEmbedded();
    final RidHashSet[] createdHere = new RidHashSet[1];
    unidirectionalEdgeTargets.forEach(packed -> {
      final int bucketId = (int) (packed >>> UNIDIRECTIONAL_TARGET_BUCKET_SHIFT);
      final RID target = new RID(bucketId, packed & ((1L << UNIDIRECTIONAL_TARGET_BUCKET_SHIFT) - 1));
      if (deletedRecordsInTx.contains(target))
        // THIS TRANSACTION DELETES IT: THE EDGE IS ITS OWN BUSINESS
        return;

      final LocalBucket bucket = schema.getBucketById(bucketId, false);
      if (bucket == null || bucket.existsRecordInCommittedPage(target))
        return;

      // ONLY A TARGET THE COMMITTED PAGES DO NOT HOLD GETS HERE: HASHED ONCE, SO A BULK LOAD OF VERTICES AND EDGES STAYS LINEAR
      if (createdHere[0] == null) {
        createdHere[0] = new RidHashSet(Math.max(DELETED_SET_CAPACITY, newRecords.size()));
        for (int i = 0; i < newRecords.size(); i++)
          createdHere[0].add(newRecords.getIdentity(i));
      }
      if (createdHere[0].contains(target))
        return;

      throw new ConcurrentModificationException("Vertex " + target + ", the target of a unidirectional edge created by this "
          + "transaction, was deleted by a concurrent transaction. Please retry the operation");
    });
  }

  /** Placeholder far end of the keys {@link #addMergedEdgeBetweenExistingNodes} marks and a far-end-creating MERGE checks (issue #11660). */
  public static final RID MERGED_EDGE_EXISTING_END = new RID(-2, -3);

  /**
   * Remembers a relationship this transaction created because a match-or-create did not find it (issue #11482): a Cypher
   * {@code MERGE}, {@code merge.relationship}, SQL {@code CREATE EDGE ... IF NOT EXISTS}. Nothing a page version sees protects the
   * read that did not find it, because the same relationship created by a concurrent transaction is an append to the same edge list,
   * and two appends commute at commit. The commit therefore asks the {@link MergedEdgeRegistry} whether a relationship with the same
   * key was committed since this transaction began, and refuses with a retryable conflict when one was: the retry finds it.
   *
   * @param from       the vertex the relationship goes out of
   * @param to         the vertex it goes into
   * @param type       its type
   * @param matchedBy  the properties the statement looked for it by, null or empty when it matched by type alone
   */
  public void addMergedEdge(final RID from, final RID to, final String type, final Map<String, ?> matchedBy) {
    // Outside a transaction the read was not covered by the epoch its begin takes, and nothing would commit the relationship anyway
    if (from == null || to == null || !isActive())
      return;
    final long own = MergedEdgeRegistry.keyOf(from, to, type, matchedBy);
    mergedEdgeChecked = append(mergedEdgeChecked, mergedEdgeCheckedCount++, own);
    mergedEdgeMarked = append(mergedEdgeMarked, mergedEdgeMarkedCount++, own);
    if (matchedBy != null && !matchedBy.isEmpty())
      // Found by a statement that matches the pair and type alone, whatever this one matched it by: see MergedEdgeRegistry
      mergedEdgeMarked = append(mergedEdgeMarked, mergedEdgeMarkedCount++, MergedEdgeRegistry.keyOf(from, to, type, null));
  }

  /**
   * A key of the {@link MergedEdgeRegistry} the commit of this transaction checks without marking it (issue #11660): a relationship
   * this transaction created that a concurrent one may have committed under a coarser key, see {@link #markMergedEdge}. Only together
   * with {@link #addMergedEdge}, which makes the commit consult the registry at all.
   */
  public void checkMergedEdge(final RID from, final RID to, final String type) {
    if (from == null || to == null || !isActive())
      return;
    mergedEdgeChecked = append(mergedEdgeChecked, mergedEdgeCheckedCount++, MergedEdgeRegistry.keyOf(from, to, type, null));
  }

  /**
   * A key of the {@link MergedEdgeRegistry} the commit of this transaction marks without checking it (issue #11660): another
   * statement's relationship would also find what this transaction created, and checks this key, while two transactions marking it
   * do not refuse each other. Only together with {@link #addMergedEdge}, which makes the commit consult the registry at all.
   */
  public void markMergedEdge(final RID from, final RID to, final String type) {
    if (from == null || to == null || !isActive())
      return;
    mergedEdgeMarked = append(mergedEdgeMarked, mergedEdgeMarkedCount++, MergedEdgeRegistry.keyOf(from, to, type, null));
  }

  /**
   * Remembers a relationship a match-or-create created between two vertices that both existed (issue #11660): {@link #addMergedEdge}
   * plus the keys of each end that a concurrent MERGE creating its far node checks ({@link #checkMergedEdge} against
   * {@link #MERGED_EDGE_EXISTING_END}), so every statement that does this marks the same four keys.
   */
  public void addMergedEdgeBetweenExistingNodes(final RID from, final RID to, final String type, final Map<String, ?> matchedBy) {
    if (from == null || to == null || !isActive())
      return;
    addMergedEdge(from, to, type, matchedBy);
    markMergedEdge(from, MERGED_EDGE_EXISTING_END, type + ">");
    markMergedEdge(from, MERGED_EDGE_EXISTING_END, type + "-");
    markMergedEdge(to, MERGED_EDGE_EXISTING_END, type + "<");
    markMergedEdge(to, MERGED_EDGE_EXISTING_END, type + "-");
  }

  /**
   * The key a MERGE that found no relationship through {@code index} checks (issue #12483): a MERGE between two bound nodes answers
   * its existence check from an exact-key index of the relationship's type instead of a walk of an edge list, so no head read
   * refuses its commit when a concurrent transaction gives either node a relationship, which a bulk load of relationships between
   * shared vertices did about twice per committed batch. What that refusal protected, the same relationship created concurrently
   * by any statement, is kept by the {@link MergedEdgeRegistry}: the commit of every relationship of a type with such an index
   * marks the key of each index ({@link #markRelationshipsOfIndexedTypes}), which this one checks.
   * <p>
   * The values are read from {@code created}, the relationship the MERGE wrote, as stored: the same form the mark reads them in,
   * whatever form the statement evaluated them to (a LONG parameter for an INTEGER property, a temporal). The MERGE answers from
   * the index only when it holds a non-null value for every property of it, and writes each of them, so {@code created} holds them.
   */
  public void checkMergedEdgeByIndex(final RID from, final RID to, final TypeIndex index, final Document created) {
    if (from == null || to == null || !isActive())
      return;
    final Map<String, Object> key = indexKeyOf(index, created);
    if (key != null)
      mergedEdgeChecked = append(mergedEdgeChecked, mergedEdgeCheckedCount++, mergedEdgeKeyOf(from, to, index, key));
  }

  /**
   * Issue #12483: marks the keys a MERGE answered by an index checks ({@link #checkMergedEdgeByIndex}) for every relationship this
   * transaction created of a type with an exact-key index, whatever statement created it: per index, the pair, the index and the
   * values the relationship holds for its properties. Read at the commit, when the values are final: a relationship created by a
   * {@code CREATE} and given its key by a {@code SET} that follows is marked with the key it is committed with.
   * <p>
   * Costs nothing to a transaction that created no relationship of such a type: one flag. Otherwise one pass over the records it
   * created, a hash per index per relationship, and the registry's monitor at the commit to publish them.
   * <p>
   * Not marked: the relationships {@code GraphBatch} writes through its bulk path, which bypasses the registration of new records. Such
   * a load reads nothing, so a MERGE it races is serializable before it, as with a plain CREATE that commits after the MERGE.
   */
  private void markRelationshipsOfIndexedTypes() {
    // An index registered on a type since this transaction began makes a relationship it created before then one a MERGE finds
    // through that index (the reconciliation of #10588 indexes it at this commit): the types are asked again, at the commit
    if (!createdEdgeOfIndexedType && !(createdEdge
        && database.getTransactionManager().getIndexRegistrationSequence() != indexRegistrationSequenceAtBegin))
      return;
    IndexMaintenanceReads.runWithoutPermissions(database, this::markCreatedRelationships);
  }

  private void markCreatedRelationships() {
    final LocalSchema schema = database.getSchema().getEmbedded();
    DocumentType lastType = null;
    TypeIndex[] lastIndexes = null;
    // the keys marked already, the MERGE's own ones included: a relationship a MERGE created by the properties of an index is marked
    // under that key by the MERGE, and marking it twice would only fill the registry's table of committed keys faster
    final LongHashSet marked = new LongHashSet(Math.max(16, mergedEdgeMarkedCount * 2));
    for (int i = 0; i < mergedEdgeMarkedCount; i++)
      marked.add(mergedEdgeMarked[i]);
    for (int i = 0; i < newRecords.size(); i++) {
      final RID rid = newRecords.getIdentity(i);
      if (rid == null || rid.getPosition() < 0 || isDeletedInTransaction(rid))
        continue;
      final DocumentType type = schema.getTypeByBucketId(rid.getBucketId());
      if (!(type instanceof EdgeType))
        continue;
      if (type != lastType) {
        lastType = type;
        lastIndexes = exactKeyIndexes(type);
      }
      if (lastIndexes.length == 0)
        continue;

      Edge edge = currentEdge(i, rid, type);
      if (edge == null)
        continue;
      final RID from = edge.getOut();
      final RID to = edge.getIn();
      if (from == null || to == null)
        continue;
      for (final TypeIndex index : lastIndexes) {
        Map<String, Object> key = indexKeyOf(index, edge);
        if (key != null && edge instanceof MutableDocument && !isQueued(rid, edge) && holdsContainer(key)) {
          // a list or a map of the object can have been changed in place after the save, which assigns nothing and is not written:
          // the key is the one the save wrote to the page
          edge = writtenEdge(rid, type);
          if (edge == null)
            break;
          key = indexKeyOf(index, edge);
        }
        // a relationship with a null in the key is one no MERGE finds through this index: a MERGE cannot match a null
        if (key != null) {
          final long mergedEdgeKey = mergedEdgeKeyOf(from, to, index, key);
          if (marked.add(mergedEdgeKey))
            mergedEdgeMarked = append(mergedEdgeMarked, mergedEdgeMarkedCount++, mergedEdgeKey);
        }
      }
    }
  }

  /**
   * The relationship created at {@code index} of the new records as the commit writes it: the queued update, whose values assigned
   * after its save the commit writes and indexes ({@link #indexPropertiesAssignedAfterTheirSave}), or else the record as its last save
   * wrote it to the transaction's page. An object of a created record changed after its save and never saved again is not what the
   * commit writes, so its key is not the one to mark.
   */
  private Edge currentEdge(final int index, final RID rid, final DocumentType type) {
    if (updatedRecords != null && updatedRecords.get(rid) instanceof Edge queued)
      return queued;

    Record record = modifiedRecordsCache.get(rid);
    if (record == null)
      record = newRecords.get(index);
    if (record instanceof Edge edge && !(record instanceof MutableDocument document && document.isAssignedAfterSave()))
      return edge;

    // read-your-writes off and nobody holds it, or changed after its save: what the transaction wrote to its page
    return writtenEdge(rid, type);
  }

  private boolean isQueued(final RID rid, final Edge edge) {
    return updatedRecords != null && updatedRecords.get(rid) == edge;
  }

  /** Whether a value of {@code key}, which {@link #indexKeyOf} builds with no null in it, is a list, a map or an array. */
  private static boolean holdsContainer(final Map<String, Object> key) {
    for (final Object value : key.values())
      if (value instanceof Collection || value instanceof Map || value.getClass().isArray())
        return true;
    return false;
  }

  /**
   * The relationship at {@code rid} as the transaction wrote it to its page, or null when it is not there. Only its key is used, so no
   * permission is asked: who commits may not read what the body of a trigger created.
   */
  private Edge writtenEdge(final RID rid, final DocumentType type) {
    try {
      final Binary written = ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getRecordWithoutEvents(rid);
      return written != null && database.getRecordFactory().newImmutableRecord(database, type, rid, written, null) instanceof Edge edge ?
          edge :
          null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * The key of a relationship between {@code from} and {@code to} holding {@code key} for the properties of {@code index}: the key
   * #11482 gives a relationship of the type that declares the index matched by those properties, the one a MERGE of
   * {@code (a)-[:T {uuid: $u}]->(b)} marks for what it creates. Every relationship of a subtype is marked under it too, which a
   * MERGE of the declaring type finds through the index.
   */
  private static long mergedEdgeKeyOf(final RID from, final RID to, final TypeIndex index, final Map<String, Object> key) {
    return MergedEdgeRegistry.keyOf(from, to, index.getTypeName(), key);
  }

  /** The values {@code record} holds for the properties of {@code index}, or null when one of them is null. */
  private static Map<String, Object> indexKeyOf(final TypeIndex index, final Document record) {
    final List<String> properties = index.getPropertyNames();
    final Map<String, Object> key = new HashMap<>(properties.size() * 2);
    for (int i = 0; i < properties.size(); i++) {
      final String property = properties.get(i);
      final Object value = record.get(property);
      if (value == null)
        return null;
      key.put(property, value);
    }
    return key;
  }

  /** Whether {@code type} has an index a MERGE can answer an existence check from (issue #12483). */
  private static boolean hasExactKeyIndex(final DocumentType type) {
    for (final TypeIndex index : type.getAllIndexes(true))
      if (index.getPropertyNamesIfExactKeyLookup() != null)
        return true;
    return false;
  }

  private static TypeIndex[] exactKeyIndexes(final DocumentType type) {
    final Collection<TypeIndex> all = type.getAllIndexes(true);
    final List<TypeIndex> exact = new ArrayList<>(all.size());
    for (final TypeIndex index : all)
      if (index.getPropertyNamesIfExactKeyLookup() != null)
        exact.add(index);
    return exact.toArray(new TypeIndex[0]);
  }

  private static long[] append(long[] array, final int index, final long value) {
    if (array == null)
      array = new long[4];
    else if (index == array.length)
      array = Arrays.copyOf(array, index * 2);
    array[index] = value;
    return array;
  }

  /**
   * Under the commit locks, before the page versions are validated: refuses a transaction whose match-or-create created a
   * relationship that another transaction committed after this one began, or is committing now (issue #11482).
   */
  private void reserveMergedEdges() {
    // #12483: a transaction that only marks keys (it created relationships of a type a MERGE looks up by an index) publishes them
    if (mergedEdgeCheckedCount == 0 && mergedEdgeMarkedCount == 0)
      return;
    if (!database.getTransactionManager().getMergedEdges()
        .reserve(mergedEdgeChecked, mergedEdgeCheckedCount, mergedEdgeMarked, mergedEdgeMarkedCount, mergedEdgeEpoch))
      throw new ConcurrentModificationException("A relationship this transaction created because a MERGE (or CREATE EDGE ... IF "
          + "NOT EXISTS) did not find it was created by a concurrent transaction in the meantime. Please retry the operation");
    mergedEdgesReserved = true;
  }

  /**
   * Issue #11498: merges the edge-list heads this transaction moved onto the concurrent changes of the same vertices. Runs under the
   * commit lock (every vertex queued here has its file locked), before the deferred writes.
   * <p>
   * Creating a relationship rewrites a vertex only to point an edge list at a new head chunk: the vertex's first chunk, or a newer
   * one in front of a chunk that is full, which links back to it. Two transactions that do that to the same vertex wrote the
   * same record, and the second one was refused, retried and refused again: with a few writers loading relationships between
   * shared vertices most attempts were thrown away, and eight writers inserted three times slower than one. The two moves commute,
   * though: the chunks this transaction put in front of the list are re-linked behind the head the other one committed, and the
   * vertex is written as the committed image with this transaction's head, so the list holds the chunks of both.
   * <p>
   * Merged only when that is all this transaction changed: no property assigned (the vertex is written from the committed image,
   * so a concurrent property change is kept), and for each direction whose head both moved, a chain of chunks this transaction
   * created that ends on the head it read. Anything else (a property, a super-node directory, a relink by an edge removal) keeps
   * the conflict, and is refused here, before the work that follows, rather than after it.
   * <p>
   * The vertex's slot is then replayed by the slot merge from the committed image the merge started from
   * ({@link #mergedEdgeListBases}): no other transaction can change it, the lock is held.
   */
  private void mergeEdgeListHeads(final boolean isLeader) throws IOException {
    final boolean mergeAllowed = isLeader && slotMerge && !edgeListHeadMergeRefused;
    final PageManager pageManager = database.getPageManager();

    for (final Record record : updatedRecords.values()) {
      if (!(record instanceof MutableVertex vertex))
        continue;

      final RID rid = vertex.getIdentity();
      if (mergedEdgeListBases != null && mergedEdgeListBases.containsKey(rid))
        // queued by overflowFilledEdgeChunks from the committed image itself
        continue;

      final boolean staleRead = staleEdgeListWrites != null && staleEdgeListWrites.contains(rid);
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
      final int maxRecordsInPage = bucket.getMaxRecordsInPage();
      final int pageNumber = (int) (rid.getPosition() / maxRecordsInPage);
      final int slot = (int) (rid.getPosition() % maxRecordsInPage);
      final PageId pageId = new PageId(database, bucket.getFileId(), pageNumber);

      // #11592: the vertex was deleted by a commit after this transaction began, and a vertex created since can hold its RID. No
      // image tells the two apart (a vertex created with the same properties has the same bytes), so neither the heads of the
      // one this transaction read nor its write go onto the vertex there now: refused, as with the slot merge off. Before the
      // version check: a transaction that pins the page only after the new vertex was committed finds the version it pinned
      // current, and a read of identical bytes is not marked stale. Two volatile reads when no vertex was ever deleted. A vertex
      // this transaction created on a RID freed since it began is its own and keeps its relationships
      refuseVertexChangedSinceBegin(rid, isLeader);

      final MutablePage pinned = modifiedPages.get(pageId);
      if (!staleRead && (pinned == null || pageManager.getMostRecentVersionOfPage(pageId, bucket.getPageSize()) == pinned.getVersion()))
        // the common case: nobody committed the page since this transaction pinned it. Answered from the version alone
        continue;

      final ImmutablePage committedPage = committedPage(pageId, bucket.getPageSize());
      if (!staleRead && isSlotTracked(pageId.getFileId(), pageNumber, slot))
        // the transaction wrote the slot already, so the pinned page does not hold what it started from: the slot merge decides
        continue;

      // What the write is based on: the image the transaction READ, when that is older than the pinned one
      final byte[] base;
      if (staleRead) {
        final Binary readImage = vertex.getBuffer();
        base = readImage != null ? readImage.toByteArray() : null;
      } else
        base = bucket.readPlainRecordBody(pinned, slot);
      final byte[] committed = committedPage != null ? bucket.readPlainRecordBody(committedPage, slot) : null;

      if (base != null && committed != null && Arrays.equals(base, committed))
        continue;

      if (!staleRead && (base == null || committed == null))
        // not a plain record on one of the two pages: the version check and the slot merge judge it as before
        continue;

      if (!mergeAllowed || vertex.arePropertiesAssigned() || base == null || committed == null)
        throw new ConcurrentModificationException(
            "Record " + rid + " was modified by a concurrent transaction. Please retry the operation");

      final byte[] merged = asWhoQueuedTheUpdate(rid, () -> mergedEdgeListImage(vertex, base, committed));
      // Not dirty: the vertex is written as the merged image, byte for byte, its properties untouched
      ((MutableDocument) vertex).restoreContent(new Binary(merged), false, false);

      if (mergedEdgeListBases == null)
        mergedEdgeListBases = new HashMap<>();
      mergedEdgeListBases.put(rid, committed);
      database.getPageManager().incrementEdgeListHeadMerges();
    }
  }

  /**
   * #11592: refuses the commit when the vertex at {@code rid} may have been deleted, and its RID taken by a new vertex, since this
   * transaction began, unless the vertex there is one this transaction created. A leader commit notes that a check passed, for
   * {@link #refuseVertexPageApplyDuringChecks}: a follower's commit cannot rebase onto a page an apply moved, its version check
   * refuses it.
   */
  private void refuseVertexChangedSinceBegin(final RID rid, final boolean isLeader) {
    final VertexChange change = database.getTransactionManager().vertexChangeSince(rid, vertexDeleteEpoch);
    if (change != VertexChange.NONE) {
      if (!isCreatedInTransaction(rid))
        throw new ConcurrentModificationException(vertexChangedSinceBeginMessage(rid, change));
    } else if (isLeader)
      vertexDeleteChecked = true;
  }

  /**
   * #15840: refuses the commit when a vertex this transaction appended a relationship to was deleted since it began. The slot of the
   * chunk can by then hold the first chunk of another vertex, and neither the version check (the append came after the delete) nor
   * the slot merge (the two chunks can hold the same bytes) tells them apart.
   * <p>
   * Needs no lock on the vertex's bucket, which would serialize the writers of a hub: the append wrote the chunk or the stripe
   * directory, whose file this commit holds, and the delete frees both and records itself before it releases that same file.
   */
  private void refuseAppendsToVerticesDeletedSinceBegin(final boolean isLeader) {
    if (edgeListOwners != null)
      edgeListOwners.forEach((bucketId, position) -> refuseVertexChangedSinceBegin(new RID(bucketId, position), isLeader));
  }

  /**
   * The refusal of {@link #refuseVertexChangedSinceBegin}, worded for its cause (#12123): a follower whose peers only updated the
   * vertex is refused because a replicated apply wrote its page, and telling it the vertex "was deleted" points at a delete that
   * never happened. The exception and its retry are the same for every cause.
   */
  static String vertexChangedSinceBeginMessage(final RID rid, final VertexChange change) {
    return switch (change) {
      case DELETED -> "Record " + rid + " was deleted by a concurrent transaction. Please retry the operation";
      case BUCKET_DROPPED -> "The bucket of record " + rid + " was dropped after this transaction began. Please retry the operation";
      case PAGE_REPLICATED -> "The page of record " + rid
          + " was written by a replicated transaction after this transaction began. Please retry the operation";
      case NONE -> throw new IllegalArgumentException("Record " + rid + " did not change since this transaction began");
    };
  }

  /**
   * #11592: refuses a leader commit whose deleted-vertex checks a replicated apply reaching a vertex bucket started after: the apply
   * can have published a page the merge or a rebase started from after the check of a vertex on it. One volatile read; applies run
   * on a leader only while it catches up after a promotion and on the reconcile path of a failed publication.
   */
  private void refuseVertexPageApplyDuringChecks() {
    if (vertexDeleteChecked && database.getTransactionManager().getVertexPageAppliesStarted() != vertexPageAppliesAtChecks)
      throw new ConcurrentModificationException(
          "A replicated transaction wrote vertex pages while this transaction was committing. Please retry the operation");
  }

  /**
   * Issue #11498: puts the edges this transaction appended to a chunk that a concurrent transaction filled meanwhile in a new chunk
   * at the head of the same edge list, under the commit lock and before the deferred writes. The edge-append merge replays such
   * appends onto the committed chunk, growing it inside its page when the page has room ({@link #growEdgeSegmentOnPage}); a
   * full page used to refuse them, and the whole transaction went to a retry. This is what a serial execution would have done:
   * found the chunk full and moved the head of the list to a new one.
   * <p>
   * Only for appends this transaction made to a classic edge list it knows the vertex of (EdgeLinkedList.add), with nothing else
   * changed in the chunk (its final image is its pinned image with entries in front), when the vertex's file is locked already.
   * The chunk is then not written at all, and the vertex is written with the new head: the instance this transaction holds when
   * it writes it anyway, merged by {@link #mergeEdgeListHeads} like any head this transaction moved; the committed image
   * otherwise, so nothing of a concurrent change is lost.
   */
  private void overflowFilledEdgeChunks(final boolean isLeader) throws IOException {
    if (!isLeader || !edgeAppendMerge || !slotMerge || edgeListHeadMergeRefused || edgeAppendsBySegment == null)
      return;

    final PageManager pageManager = database.getPageManager();
    final int usedOffset = Binary.BYTE_SERIALIZED_SIZE;
    final int previousOffset = usedOffset + Binary.INT_SERIALIZED_SIZE;
    final int start = MutableEdgeSegment.CONTENT_START_POSITION;

    for (final Iterator<Map.Entry<RID, EdgeAppendBuffer>> it = edgeAppendsBySegment.entrySet().iterator(); it.hasNext(); ) {
      final Map.Entry<RID, EdgeAppendBuffer> entry = it.next();
      final EdgeAppendBuffer appends = entry.getValue();
      final RID segmentRID = entry.getKey();
      if (appends.owner == null || appends.size == 0 || !(updatedRecords.get(segmentRID) instanceof MutableEdgeSegment queued))
        continue;
      // #11590: the application read this chunk, which missed the appends that filled it: the conflict stands
      foldReadsOfAppendedChunks();
      if (appends.readByApplication)
        continue;

      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(segmentRID.getBucketId());
      final int maxRecordsInPage = bucket.getMaxRecordsInPage();
      final int pageNumber = (int) (segmentRID.getPosition() / maxRecordsInPage);
      final int slot = (int) (segmentRID.getPosition() % maxRecordsInPage);
      if (isEdgeAppendPagePoisoned(bucket.getFileId(), pageNumber))
        continue;

      final PageId pageId = new PageId(database, bucket.getFileId(), pageNumber);
      final MutablePage pinned = modifiedPages.get(pageId);
      if (pinned == null || pageManager.getMostRecentVersionOfPage(pageId, bucket.getPageSize()) == pinned.getVersion())
        continue;
      final ImmutablePage committedPage = committedPage(pageId, bucket.getPageSize());
      if (committedPage == null)
        continue;

      final byte[] base = bucket.readPlainRecordBody(pinned, slot);
      final byte[] committed = bucket.readPlainRecordBody(committedPage, slot);
      final byte[] own = queued.getContent().toByteArray();
      if (base == null || committed == null || base.length != own.length || base.length < start || committed.length < start)
        continue;

      final int baseUsed = new Binary(base).getInt(usedOffset);
      final int ownUsed = new Binary(own).getInt(usedOffset);
      final int committedUsed = new Binary(committed).getInt(usedOffset);
      final int prepended = ownUsed - baseUsed;
      if (baseUsed < start || prepended <= 0 || ownUsed > own.length || committedUsed < start || committedUsed > committed.length)
        continue;
      if (committedUsed + prepended <= committed.length)
        // the committed chunk takes them: the edge-append merge replays them in place
        continue;
      final int growth = committedUsed + prepended - committed.length;
      if (committedUsed + prepended <= LocalDatabase.MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE
          && growth + Binary.LONG_SERIALIZED_SIZE <= bucket.getFreeTailInPage(committedPage))
        // the chunk can grow inside its page: the edge-append merge does that
        continue;
      // a pure append, and to the chunk this transaction read
      if (!Arrays.equals(base, 0, usedOffset, own, 0, usedOffset) || !Arrays.equals(base, previousOffset, start, own, previousOffset, start)
          || !Arrays.equals(base, start, baseUsed, own, start + prepended, ownUsed))
        continue;

      final RID owner = appends.owner;
      final LocalBucket ownerBucket = database.getSchema().getEmbedded().getBucketById(owner.getBucketId(), false);
      if (ownerBucket == null || lockedFiles == null || !containsFileId(lockedFiles, ownerBucket.getFileId()))
        // the vertex is not among the files this commit locked: the conflict stands
        continue;

      final int headOffset = appends.ownerOut ? VERTEX_OUT_HEAD_OFFSET : VERTEX_IN_HEAD_OFFSET;
      final Record ownerQueued = updatedRecords.get(owner);
      final RID previousHead;
      byte[] ownerImage = null;
      VertexType ownerType = null;
      if (ownerQueued instanceof MutableVertex queuedVertex) {
        if (queuedVertex.arePropertiesAssigned())
          continue;
        previousHead = appends.ownerOut ? queuedVertex.peekOutEdgesHeadChunk() : queuedVertex.peekInEdgesHeadChunk();
      } else if (ownerQueued == null) {
        // not written by this transaction: written from its committed image, which the lock keeps as it is
        // #11592: the vertex the transaction appended for can have been deleted since it began, and the vertex at its RID now be
        // a new one, with a chunk of its own at the RID of the one appended to. Written from that image, the new head would give
        // the new vertex these relationships; mergeEdgeListHeads skips an owner queued here, so it is refused here
        refuseVertexChangedSinceBegin(owner, isLeader);
        final int ownerMaxRecords = ownerBucket.getMaxRecordsInPage();
        final PageId ownerPageId = new PageId(database, ownerBucket.getFileId(), (int) (owner.getPosition() / ownerMaxRecords));
        final ImmutablePage ownerPage = committedPage(ownerPageId, ownerBucket.getPageSize());
        ownerImage = ownerPage != null ? ownerBucket.readPlainRecordBody(ownerPage, (int) (owner.getPosition() % ownerMaxRecords)) : null;
        if (ownerImage == null || ownerImage.length < VERTEX_HEADS_END || ownerImage[0] != Vertex.RECORD_TYPE
            || !(database.getSchema().getTypeByBucketId(owner.getBucketId()) instanceof VertexType type))
          continue;
        ownerType = type;
        // #12320: a head of the vertex a traversal read off this transaction's own image of its page, moved on the committed
        // image: the vertex is written from that image here and skipped by mergeEdgeListHeads, so the read is checked now
        if (isOwnImageHeadReadStale(ownerBucket, owner, ownerImage))
          continue;
        previousHead = edgeListHeadAt(ownerImage, headOffset);
      } else
        continue;

      if (previousHead != null && !isClassicEdgeListHead(previousHead))
        // the list was promoted to the striped layout (by a concurrent transaction, or by this one): a classic chunk cannot be put
        // in front of a stripe directory, the conflict stands
        continue;

      // THE NEW HEAD: this transaction's entries, in the order they were appended, in front of the list
      final MutableEdgeSegment overflow = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(committed.length));
      for (int i = 0; i < appends.size; ++i)
        if (!overflow.add(new RID(appends.edgeBucket[i], appends.edgePosition[i]),
            new RID(appends.vertexBucket[i], appends.vertexPosition[i])))
          throw new ConcurrentModificationException(
              "Edge-append rebase not possible: chunk " + segmentRID + " filled up concurrently. Please retry the operation");
      overflow.setPrevious(previousHead != null ? previousHead : NO_PREVIOUS_SEGMENT);
      asWhoQueuedTheUpdate(segmentRID, () -> {
        database.createRecord(overflow, bucket.getName());
        return null;
      });

      // The chunk keeps what it has on the committed page: this transaction no longer writes it
      updatedRecords.remove(segmentRID);
      modifiedRecordsCache.remove(segmentRID);
      it.remove();

      if (ownerQueued instanceof MutableVertex queuedVertex) {
        // the head this transaction moved, merged by mergeEdgeListHeads with a concurrent move like any other
        if (appends.ownerOut)
          queuedVertex.setOutEdgesHeadChunk(overflow.getIdentity());
        else
          queuedVertex.setInEdgesHeadChunk(overflow.getIdentity());
      } else {
        final byte[] mergedImage = ownerImage.clone();
        writeEdgeListHeadAt(mergedImage, headOffset, overflow.getIdentity());
        final MutableVertex ownerVertex = new MutableVertex(database, ownerType, owner, new Binary(mergedImage));
        ownerBucket.fetchPageInTransaction(owner);
        // the slot is replayed from the committed image the vertex is built from, whatever version of its page this
        // transaction pinned for another record of it; mergeEdgeListHeads leaves it alone
        if (mergedEdgeListBases == null)
          mergedEdgeListBases = new HashMap<>();
        mergedEdgeListBases.put(owner, ownerImage);
        updatedRecords.put(owner, ownerVertex);
        if (updatesOfTriggerBodies != null && updatesOfTriggerBodies.get(segmentRID) instanceof SecurityDatabaseUser queuer)
          updatesOfTriggerBodies.put(owner, queuer);
        updateRecordInCache(ownerVertex);
      }

      pageManager.incrementEdgeAppendMerges();
    }
  }

  /**
   * The newest committed version of the page, or {@code null} when none is committed yet (a page this transaction created):
   * {@code PageManager.getImmutablePage} refuses a page that does not exist rather than answering null.
   */
  private ImmutablePage committedPage(final PageId pageId, final int pageSize) throws IOException {
    final PageManager pageManager = database.getPageManager();
    if (pageManager.getMostRecentVersionOfPage(pageId, pageSize) == 0)
      // not committed yet
      return null;
    return pageManager.getImmutablePage(pageId, pageSize, false, false);
  }

  // What trackReadFromPage records instead of one slot: the page as a whole, or the records of the image only (#15892)
  private static final int WHOLE_PAGE  = -1;
  private static final int ALL_RECORDS = -2;

  private static final int VERTEX_OUT_HEAD_OFFSET = Binary.BYTE_SERIALIZED_SIZE;
  private static final int VERTEX_IN_HEAD_OFFSET  = VERTEX_OUT_HEAD_OFFSET + Binary.INT_SERIALIZED_SIZE + Binary.LONG_SERIALIZED_SIZE;
  private static final int VERTEX_HEADS_END       = VERTEX_IN_HEAD_OFFSET + Binary.INT_SERIALIZED_SIZE + Binary.LONG_SERIALIZED_SIZE;

  /**
   * The committed image of {@code vertex} with the edge-list heads this transaction moved, re-linking the chunks it put in front of
   * a list whose head a concurrent transaction moved too (see {@link #mergeEdgeListHeads}).
   *
   * @throws ConcurrentModificationException when a head both moved cannot be merged
   */
  private byte[] mergedEdgeListImage(final MutableVertex vertex, final byte[] base, final byte[] committed) throws IOException {
    if (base.length < VERTEX_HEADS_END || committed.length < VERTEX_HEADS_END || base[0] != Vertex.RECORD_TYPE
        || committed[0] != Vertex.RECORD_TYPE)
      throw new ConcurrentModificationException(
          "Record " + vertex.getIdentity() + " was modified by a concurrent transaction. Please retry the operation");

    final byte[] merged = committed.clone();
    mergeEdgeListHead(vertex, vertex.peekOutEdgesHeadChunk(), base, committed, merged, VERTEX_OUT_HEAD_OFFSET);
    mergeEdgeListHead(vertex, vertex.peekInEdgesHeadChunk(), base, committed, merged, VERTEX_IN_HEAD_OFFSET);
    return merged;
  }

  private void mergeEdgeListHead(final MutableVertex vertex, final RID ownHead, final byte[] base, final byte[] committed,
      final byte[] merged, final int offset) throws IOException {
    final RID readHead = edgeListHeadAt(base, offset);
    final RID committedHead = edgeListHeadAt(committed, offset);
    // #12320: a traversal of the list read the head this transaction queued the vertex with, and a concurrent transaction moved it
    // since: the walk missed what it put in front (a DELETE of every relationship, an existence check, a count), whether or not
    // this transaction moved the head too. What it decided on that read must not be committed with the committed head kept
    if (!Objects.equals(committedHead, readHead) && isEdgeListHeadRead(vertex, offset == VERTEX_OUT_HEAD_OFFSET))
      throw new ConcurrentModificationException("Edge list of vertex " + vertex.getIdentity()
          + " was read by this transaction before a concurrent transaction changed it. Please retry the operation");

    if (Objects.equals(ownHead, readHead))
      // this transaction did not move this head: the committed one stays
      return;

    if (!Objects.equals(committedHead, readHead)) {
      // BOTH MOVED IT: the chunks this transaction put in front of the list go behind the committed head
      final MutableEdgeSegment firstPutInFront = firstChunkPutInFront(ownHead, readHead);
      if (firstPutInFront == null || (committedHead != null && !isClassicEdgeSegment(committedHead)))
        throw new ConcurrentModificationException(
            "Edge list head of vertex " + vertex.getIdentity() + " changed by a concurrent transaction. Please retry the operation");
      // #11769: a walk of the list as this transaction holds it starts on the chunks it put in front, and stops on the head it read:
      // the application that read one of them missed the chunks the other transaction put in front, and what it decided on that
      // read (a DELETE of every relationship, a count) must not be committed with them re-linked behind
      if (isChunkPutInFrontRead(ownHead, firstPutInFront))
        throw new ConcurrentModificationException("Edge list of vertex " + vertex.getIdentity()
            + " was read by this transaction before a concurrent transaction changed it. Please retry the operation");

      firstPutInFront.setPrevious(committedHead != null ? committedHead : NO_PREVIOUS_SEGMENT);
      final RID segmentRID = firstPutInFront.getIdentity();
      if (updatedRecords.get(segmentRID) != firstPutInFront)
        // not queued (the instance the transaction holds is written by the loop that follows): written now
        writeQueuedUpdate(vertex.getIdentity(), firstPutInFront);
    }

    writeEdgeListHeadAt(merged, offset, ownHead);
  }

  private static final RID NO_PREVIOUS_SEGMENT = new RID(-1, -1L);

  /**
   * The chunk at the end of the chain of chunks this transaction created that starts at {@code ownHead} and links back to
   * {@code readHead}, or {@code null} when the list does not start that way.
   */
  private MutableEdgeSegment firstChunkPutInFront(final RID ownHead, final RID readHead) {
    RID current = ownHead;
    // a chunk met twice is a cycle, never the chain a prepend builds
    final RidHashSet visited = new RidHashSet();
    while (current != null) {
      if (!visited.add(current) || !isCreatedInThisTransaction(current))
        return null;
      final MutableEdgeSegment segment = ownEdgeSegment(current);
      if (segment == null)
        return null;
      final RID previous = segment.getPreviousRID();
      if (Objects.equals(previous, readHead))
        return segment;
      current = previous;
    }
    return null;
  }

  /**
   * Whether the application read one of the chunks this transaction put in front of an edge list, from {@code ownHead} down to
   * {@code last} included (#11769): the chain {@link #firstChunkPutInFront} validated. The reads are the ones recorded on the
   * chunks' slots of the pages this transaction holds (#11590), an edge append's own reads of a chunk it wrote excluded.
   */
  private boolean isChunkPutInFrontRead(final RID ownHead, final MutableEdgeSegment last) {
    RID current = ownHead;
    while (current != null) {
      if (isRecordReadFromOwnImage(current))
        return true;
      if (current.equals(last.getIdentity()))
        return false;
      final MutableEdgeSegment segment = ownEdgeSegment(current);
      if (segment == null)
        return true;
      current = segment.getPreviousRID();
    }
    return true;
  }

  /** Whether a read of record {@code rid} was recorded on the page this transaction holds for it, modified or created (#11590). */
  private boolean isRecordReadFromOwnImage(final RID rid) {
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(rid.getBucketId(), false);
    final MutablePage image = bucket != null ? ownPageImageOf(bucket, rid) : null;
    return image != null && (image.isWholePageRead() || image.isSlotRead((int) (rid.getPosition() % bucket.getMaxRecordsInPage())));
  }

  /** The page this transaction holds for record {@code rid} of {@code bucket}, modified or created, null when it holds none. */
  private MutablePage ownPageImageOf(final LocalBucket bucket, final RID rid) {
    if (rid.getPosition() < 0)
      return null;
    final PageId pageId = new PageId(database, rid.getBucketId(), (int) (rid.getPosition() / bucket.getMaxRecordsInPage()));
    final MutablePage image = modifiedPages != null ? modifiedPages.get(pageId) : null;
    if (image != null)
      return image;
    return newPages != null ? newPages.get(pageId) : null;
  }

  /**
   * Whether this transaction created the record {@code rid}: it lies on a page the transaction created, or in a slot of an existing
   * page the slot merge tracks as its insert. A record whose insert is not tracked (the page excluded from the slot merge) reads
   * as not created here, which refuses a merge rather than invent one.
   */
  private boolean isCreatedInThisTransaction(final RID rid) {
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(rid.getBucketId(), false);
    if (bucket == null || rid.getPosition() < 0)
      return false;
    final int maxRecordsInPage = bucket.getMaxRecordsInPage();
    final int pageNumber = (int) (rid.getPosition() / maxRecordsInPage);
    if (newPages != null && newPages.containsKey(new PageId(database, bucket.getFileId(), pageNumber)))
      return true;
    return isSlotTrackedAsInsert(bucket.getFileId(), pageNumber, (int) (rid.getPosition() % maxRecordsInPage));
  }

  /** The segment this transaction created, as it holds it: the queued instance, or what its own page holds. */
  private MutableEdgeSegment ownEdgeSegment(final RID rid) {
    final Record queued = updatedRecords.get(rid);
    if (queued != null)
      return queued instanceof MutableEdgeSegment segment ? segment : null;
    try {
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
      final Binary content = bucket.getRecord(rid);
      return content.getByte(0) == EdgeSegment.RECORD_TYPE ? new MutableEdgeSegment(database, rid, content.copyOfContent()) : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * Whether the head {@code rid} of an edge list, as this transaction holds the list, is a classic chunk: one this transaction
   * created, or a committed one.
   */
  private boolean isClassicEdgeListHead(final RID rid) throws IOException {
    return isCreatedInThisTransaction(rid) ? ownEdgeSegment(rid) != null : isClassicEdgeSegment(rid);
  }

  /** Whether the committed record {@code rid} is a classic edge-list chunk, the only kind a chunk can link back to. */
  private boolean isClassicEdgeSegment(final RID rid) throws IOException {
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(rid.getBucketId(), false);
    if (bucket == null || rid.getPosition() < 0)
      return false;
    final int maxRecordsInPage = bucket.getMaxRecordsInPage();
    final ImmutablePage page = committedPage(new PageId(database, bucket.getFileId(), (int) (rid.getPosition() / maxRecordsInPage)),
        bucket.getPageSize());
    if (page == null)
      return false;
    final byte[] body = bucket.readPlainRecordBody(page, (int) (rid.getPosition() % maxRecordsInPage));
    return body != null && body.length > 0 && body[0] == EdgeSegment.RECORD_TYPE;
  }

  /** The head the vertex image holds at {@code offset}, read as {@code MutableVertex} parses it. */
  private static RID edgeListHeadAt(final byte[] image, final int offset) {
    return edgeListHeadAt(new Binary(image), offset);
  }

  /** The head at {@code offset} of the record in {@code content}, read in place: the record is not copied for 12 bytes of it. */
  private static RID edgeListHeadAt(final Binary content, final int offset) {
    final int bucketId = content.getInt(offset);
    return bucketId == -1 ? null : new RID(bucketId, content.getLong(offset + Binary.INT_SERIALIZED_SIZE));
  }

  /** Writes {@code head} at {@code offset}, as {@code BinarySerializer.serializeVertex} does. */
  private static void writeEdgeListHeadAt(final byte[] image, final int offset, final RID head) {
    final Binary content = new Binary(image);
    content.putInt(offset, head != null ? head.getBucketId() : -1);
    content.putLong(offset + Binary.INT_SERIALIZED_SIZE, head != null ? head.getPosition() : -1L);
  }

  /**
   * The transaction ends: stripes still reserved belong to a commit that failed before publishing, and are released, or to one
   * that failed past its commit point, whose relationships may be visible already and are published as committed.
   */
  private void endMergedEdges() {
    if (mergedEdgesReserved) {
      mergedEdgesReserved = false;
      final MergedEdgeRegistry registry = database.getTransactionManager().getMergedEdges();
      if (mergedEdgesPastCommitPoint)
        registry.committed(mergedEdgeMarked, mergedEdgeMarkedCount);
      else
        registry.release(mergedEdgeMarked, mergedEdgeMarkedCount);
    }
    mergedEdgesPastCommitPoint = false;
    createdEdgeOfIndexedType = false;
    createdEdge = false;
    lastNewEdgeType = null;
    mergedEdgeChecked = null;
    mergedEdgeCheckedCount = 0;
    mergedEdgeMarked = null;
    mergedEdgeMarkedCount = 0;
  }

  /**
   * Records that the entries of the index for what this transaction wrote were queued on it by an index build that joined the
   * transaction (issue #10588), so its commit does not queue them a second time: the pass is one read of the committed and the
   * pending version of every record written to the bucket.
   * <p>
   * The index is known by the sequence its registration took, not by its name: a rename (the compaction of a vector index makes one)
   * keeps the sequence.
   */
  public void indexReconciled(final long registrationSequence) {
    if (indexesReconciled == null)
      indexesReconciled = new HashSet<>();
    indexesReconciled.add(registrationSequence);
  }

  /**
   * Remembers, the first time this transaction writes to a bucket, the index registration sequence of that moment (issue #10588).
   * Called by every write to a bucket: a create, an update and a delete. The common case, one more write into the bucket the
   * previous one went to, costs one compare.
   */
  private void noteBucketWritten(final int bucketId) {
    // every create, queued update and delete of a record passes here, even for the bucket noted last (#11394)
    stampFile(bucketId);
    if (bucketId == lastNotedBucket)
      return;
    lastNotedBucket = bucketId;
    if (bucketFirstWriteSequences == null)
      bucketFirstWriteSequences = new LongLongHashMap(SMALL_PER_FILE_MAP);
    if (bucketFirstWriteSequences.get(bucketId, -1L) < 0L)
      bucketFirstWriteSequences.put(bucketId, database.getTransactionManager().getIndexRegistrationSequence());
  }

  /**
   * Whether this transaction wrote to the bucket before the index bound at {@code registrationSequence} was bound to its type: what
   * it wrote then has no entry in that index, and is owed one (issue #10588). A bucket first written after the registration has its
   * entries queued as they are written.
   */
  public boolean wroteToBucketBefore(final int bucketId, final long registrationSequence) {
    if (bucketFirstWriteSequences == null)
      return false;
    final long sequenceAtFirstWrite = bucketFirstWriteSequences.get(bucketId, -1L);
    return sequenceAtFirstWrite >= 0L && sequenceAtFirstWrite < registrationSequence;
  }

  /** Whether {@link #indexReconciled} was called for the index bound at {@code registrationSequence} since this transaction began. */
  public boolean isIndexReconciled(final long registrationSequence) {
    return indexesReconciled != null && indexesReconciled.contains(registrationSequence);
  }

  /**
   * Whether an index can be hidden from this transaction (issue #14689): it wrote to a bucket, and an index was bound to a type since
   * it began. False for nearly every transaction, at the cost of one volatile read, so it is asked before {@link #isIndexHidden}.
   */
  public boolean mayHideIndexes() {
    return bucketFirstWriteSequences != null
        && database.getTransactionManager().getIndexRegistrationSequence() != indexRegistrationSequenceAtBegin;
  }

  /**
   * Whether the bucket index misses what this transaction wrote (issue #14689): it was bound to its type after the transaction first
   * wrote to its bucket, and the entries the transaction owes it are queued by the commit only. A read of this transaction through it
   * would answer by the committed values, so it must not be used until then.
   */
  public boolean isIndexHidden(final IndexInternal index) {
    if (!mayHideIndexes())
      return false;
    final long registeredAt = database.getTransactionManager().getIndexRegisteredAt(index.getName());
    return wroteToBucketBefore(index.getAssociatedBucketId(), registeredAt) && !isIndexReconciled(registeredAt);
  }

  /**
   * Whether any index is hidden from this transaction, see {@link #isIndexHidden}: its plans are then its own, neither taken from the
   * plan caches of the database, whose plans can read the index, nor left there, where they would keep the others from reading it.
   */
  public boolean hidesAnyIndex() {
    return mayHideIndexes() && database.getSchema().getEmbedded().isAnyIndexHiddenFrom(this, indexRegistrationSequenceAtBegin);
  }

  /**
   * Whether this transaction has queued an entry for the index with the given component files: it wrote to the bucket after the
   * index was bound to its type (issue #10588). Costs one pass over the indexes the transaction queued entries for, so it is meant
   * for the commit of a transaction an index was created under, not for a hot path.
   */
  public boolean hasQueuedIndexEntriesIn(final List<Integer> indexFileIds) {
    return !indexChanges.isEmpty() && indexChanges.hasEntriesInFiles(indexFileIds);
  }

  /**
   * Queues the entries this transaction owes the indexes bound to their type after it began (issue #10588).
   * <p>
   * An index build scans the committed state, so the records this transaction wrote and has not committed are invisible to it
   * whoever holds the transaction - another session, or an outer frame of the builder's own stack - and the transaction queued no
   * entry for the index when it saved them, because there was no index to queue it for. Left alone, the commit publishes records
   * the index does not know: they are invisible to every index-backed query, and a UNIQUE index accepts a duplicate of their key.
   * <p>
   * Asked here, by the thread that owns the transaction, because nothing else may read its pages, and while the database read lock
   * is held, which a schema change excludes: the set of indexes cannot change under the question. Costs one volatile read for a
   * transaction no index was bound under, which is nearly all of them.
   * <p>
   * Runs while the status is still {@code BEGUN}: an index queues an entry on the transaction only in that state, and writes it at
   * once in any other. A failure rolls the transaction back, as one in the commit itself does.
   */
  private void reconcileIndexesRegisteredSinceBegin(final boolean isLeader) {
    if (database.getTransactionManager().getIndexRegistrationSequence() == indexRegistrationSequenceAtBegin)
      return;

    try {
      // The entries are queued on the transaction on top of the thread's stack, through the indexer, so the schema refuses (and does
      // not skip) a transaction that owes some and is committing underneath another one: queueing them for it from underneath
      // would put them in the wrong transaction, and skipping them would publish records the new index does not know
      database.getSchema().getEmbedded().reconcileIndexesRegisteredSince(this, indexRegistrationSequenceAtBegin);
    } catch (final NeedRetryException e) {
      rollback();
      throw e;
    } catch (final Exception e) {
      rollback();
      if (!isLeader)
        throw refusedByAnIndexOfTheLeader(e);
      if (e instanceof DuplicatedKeyException || e instanceof TransactionException)
        throw (ArcadeDBException) e;
      throw new TransactionException("Transaction error on commit", e);
    }
  }

  /**
   * The answer of a replica to a transaction that an index its leader created meanwhile refuses, a duplicate of a UNIQUE one in the first
   * place (issue #16289). The leader refuses the transaction whatever it holds, retryably, because it was prepared before the schema
   * change (issue #8686). The failure of the entries made up here must not turn that into a final one: the retry runs under the new
   * schema, and can find the record that holds the key instead of creating another.
   * <p>
   * Whatever the failure is: the retry begins after the registration of the index, so it makes up no entry for it and does not come back
   * here. What is wrong with the records themselves is then refused for good. A duplicate in an index that was there before is refused for
   * good at once.
   */
  private static ConcurrentModificationException refusedByAnIndexOfTheLeader(final Exception cause) {
    return new ConcurrentModificationException("An index was created on a type while this transaction was writing to it, and refuses "
        + "what the transaction wrote (" + cause.getMessage() + "). Please retry the transaction", cause);
  }

  /**
   * Whether the commit made up entries for the index of that name, of a bucket or of a type. A type index counts when they were for one of
   * its bucket indexes only: a duplicate names the type index, and not the bucket index it was found for.
   */
  private boolean isIndexReconciled(final String indexName) {
    // An index reconciled while the schema load was still publishing it has got its number since, whatever its name is by now
    final boolean whilePublished = isIndexReconciled(Long.MAX_VALUE);
    return database.getSchema().getEmbedded().isIndexRegisteredSince(indexName, indexRegistrationSequenceAtBegin,
        registration -> whilePublished || isIndexReconciled(registration));
  }

  /**
   * Refuses, retryably, a transaction that created a record in a bucket its partition key does not map to any more, because the
   * partitioning of the type changed after the record was placed (issue #16118).
   * <p>
   * The change raises {@code needsRepartition} when it finds records of the type, and could not find the ones of this transaction,
   * which only its own thread can read. Committed as they are, the lookups by key would be pruned to the bucket the key maps to and
   * miss them, and the UNIQUE index would admit the key again. The retry places them by the partitioning the type has now. With the
   * flag raised nothing is pruned, and the transaction commits, unless a rebuild that is going to lower it runs: its scan can have
   * passed the bucket already.
   * <p>
   * Asked while the database read lock is held, which a schema change excludes: a commit that passes is published before the next
   * change looks for records. Costs one volatile read more than {@link #reconcileIndexesRegisteredSinceBegin} to a transaction an
   * index was created under, and nothing to the others.
   */
  private void refuseRecordsMisplacedByAPartitioningChange() {
    final TransactionManager transactionManager = database.getTransactionManager();
    if (newRecords.isEmpty() || transactionManager.getIndexRegistrationSequence() == indexRegistrationSequenceAtBegin
        || transactionManager.getLastPartitioningChange() <= indexRegistrationSequenceAtBegin)
      return;

    try {
      final LocalSchema schema = database.getSchema().getEmbedded();
      for (int i = 0; i < newRecords.size(); i++) {
        final RID rid = newRecords.getIdentity(i);
        if (rid == null || rid.getPosition() < 0 || isDeletedInTransaction(rid))
          continue;

        final DocumentType owner = schema.getTypeByBucketId(rid.getBucketId());
        // A bucket detached from its type has no owner: the record knows the type it was created in
        final DocumentType type = owner != null ? owner : newRecords.get(i) instanceof Document document ? document.getType() : null;
        if (!(type instanceof LocalDocumentType localType)
            || !wroteToBucketBefore(rid.getBucketId(), localType.getPartitioningChangeSequence())
            || misplacedIn != null && misplacedIn.contains(localType))
          continue;

        // From underneath another transaction the pages of this one cannot be read, and the record is taken as misplaced
        final Document queued = updatedRecords != null && updatedRecords.get(rid) instanceof Document document ? document : null;
        if ((queued != null || database.getTransactionIfExists() == this) && localType.isInItsBucket(rid, queued))
          continue;

        // A bucket that left the type takes its records with it: no rebuild of the type finds them
        if (owner == null || !localType.admitMisplacedCommit())
          throw new ConcurrentModificationException("The partitioning of type '" + localType.getName()
              + "' was changed while this transaction was creating records in it. Please retry the transaction");
        if (misplacedIn == null)
          misplacedIn = new ArrayList<>(1);
        misplacedIn.add(localType);
      }
    } catch (final NeedRetryException | TransactionException e) {
      rollback();
      throw e;
    } catch (final Exception e) {
      rollback();
      throw new TransactionException("Transaction error on commit", e);
    }
  }

  /**
   * Refuses a transaction that wrote a record violating a property, or a constraint of one, declared after the record was saved (issue
   * #14770). The statement that declared it checked the committed records and could not find the ones of this transaction, whose saves had
   * validated them against the schema as it was. Committed as they are, they could take no later update, and the planners trust MANDATORY and
   * NOTNULL to mean that an index holds every record. Not retryable: the same records would violate it again.
   * <p>
   * Asked while the database read lock is held, which a schema change excludes: a commit that passes is published before the next
   * declaration checks the records. Costs one volatile read to a transaction no property was declared under.
   */
  private void refuseRecordsViolatingADeclaration() {
    if (database.getTransactionManager().getLastConstraintDeclaration() <= indexRegistrationSequenceAtBegin)
      return;

    try {
      deriveAgainWhatWasAssignedAfterItsSave();
      new PendingRecordsCheck(database, this, indexRegistrationSequenceAtBegin).requireDeclarations(newRecords, updatedRecords,
          immediateWrites);
    } catch (final ArcadeDBException e) {
      rollback();
      throw e;
    } catch (final Exception e) {
      rollback();
      throw new TransactionException("Transaction error on commit", e);
    }
  }

  /**
   * The derived properties of a record assigned after its save are the ones of the values the save found, and the commit writes the ones of
   * the values the record holds now (see {@link #indexPropertiesAssignedAfterTheirSave}, which computes them after it validated the record).
   * Computed here already, so that the check of the declarations, and that validation, read what is written. The check itself cannot
   * wait for that step: the entries owed to an index created since are queued before it, from values the declaration can refuse.
   */
  private void deriveAgainWhatWasAssignedAfterItsSave() {
    if (updatedRecords == null)
      return;

    for (final Record rec : updatedRecords.values())
      if (rec instanceof MutableDocument document && document.isAssignedAfterSave() && document.isDirty())
        try {
          ((LocalDocumentType) document.getType()).applyDerivedProperties(document);
        } catch (final RuntimeException e) {
          // Computed from values nothing validated yet: what is wrong with them comes first, as it does in a save
          document.validate();
          throw e;
        }
  }

  /**
   * Called by a writer that validates its records without the database read lock (the asynchronous executor): a property can be declared
   * between the validation and the write, so its commit checks every record it wrote against what was declared since it began.
   */
  public void validatesOutsideTheLock() {
    validatesOutsideTheLock = true;
  }

  /**
   * The declaration sequence every record of this transaction in the bucket was validated at, or after (issue #14770). The begin of the
   * transaction once a reload of the schema declared something: a reload does not wait for the writes in progress, so a save can have
   * taken the type as it was and be written after it.
   */
  long getValidatedSince(final int bucketId) {
    if (database.getTransactionManager().getLastReloadedDeclaration() > indexRegistrationSequenceAtBegin)
      return indexRegistrationSequenceAtBegin;
    final long firstWrite =
        validatesOutsideTheLock || bucketFirstWriteSequences == null ? -1L : bucketFirstWriteSequences.get(bucketId, -1L);
    return firstWrite >= 0L ? firstWrite : indexRegistrationSequenceAtBegin;
  }

  /**
   * Hands the materialized views whose listeners were registered on a source type after this transaction wrote to it the pass that
   * reads what it wrote (issue #15582).
   * <p>
   * A REFRESH INCREMENTAL view hears of a change through its listeners, which fire when the record is saved. A record saved before
   * a {@code CREATE} or an {@code ALTER ... REFRESH INCREMENTAL} registered them was captured by no listener, and the full pass of
   * that statement scanned the committed state, without it. Left alone, the commit published a change no view pass ever read, and
   * the view said VALID without it.
   * <p>
   * Asked while the database read lock is held, which the statement's schema frame excludes: a registration is either seen here,
   * or made after this commit is published, when its full pass reads it. Costs nothing to a transaction that wrote nothing, and one
   * volatile read to the others when no index or view was registered since it began, which is nearly all of them.
   */
  private void reconcileMaterializedViewsRegisteredSinceBegin() {
    if (bucketFirstWriteSequences == null
        || database.getTransactionManager().getIndexRegistrationSequence() == indexRegistrationSequenceAtBegin)
      return;
    database.getSchema().getEmbedded().reconcileMaterializedViewsRegisteredSince(this, indexRegistrationSequenceAtBegin);
  }

  /**
   * Queues the index changes of what was assigned to a record after the {@code save()} that queued it for this commit (issue #11751).
   * <p>
   * A save in a transaction queues the record and diffs the indexes against the values it holds then, and the write itself is deferred
   * to the flush of {@link #commit1stPhase}, which serializes the very instance it queued, as it is by then. Whatever was assigned in
   * between is therefore persisted with the record and unknown to the indexes: {@code WHERE k = 1} found a row whose k is 2, {@code WHERE
   * k = 2} found nothing, and a UNIQUE index never saw the key the record ended with. The flush cannot index it, it writes in
   * {@code COMMIT_1ST_PHASE} and an index queues only while {@code BEGUN} (#8983), so it is done here, like {@link
   * #reconcileIndexesRegisteredSinceBegin} does, with the same code as the save: the diff is empty for a record whose assignment put back
   * what the save left, and a UNIQUE key another record holds is refused by the replay of the queue like any other.
   * <p>
   * Costs a flag read per updated record: only a record a property was assigned to since its save is diffed (see {@link
   * MutableDocument#isAssignedAfterSave}), so the common update, set and save, pays nothing. A container changed in place and not
   * assigned is not seen, as everywhere else: it has to be saved. One whose save was refused is seen (issue #13169): the refused save
   * marks the record.
   * <p>
   * The same records are validated against their schema first (issue #12612): the save validated the values the record held then, and
   * the commit writes the ones it holds now, so a value over a MAX, a mandatory property removed or a READONLY one changed after the save
   * was stored with no check at all. The save's contract is applied again, a record whose content could not be fully decoded included
   * ({@link MutableDocument#checkContentIsComplete}), and a refusal rolls the whole transaction back with the exception the save would have
   * thrown. Only a record that is dirty is validated: one that is not, after a {@code reload()}, is written from the buffer it was read
   * with, so the commit stores nothing the page does not already hold. The before-update listeners are not fired again: they ran at the
   * save, when the caller could still handle their refusal.
   */
  private void indexPropertiesAssignedAfterTheirSave() {
    if (updatedRecords == null)
      return;

    try {
      DocumentIndexer indexer = null;
      for (final Record rec : updatedRecords.values())
        if (rec instanceof MutableDocument document && document.isAssignedAfterSave()) {
          // what was assigned after the save of the body of a trigger is not the body's: checked against the user who commits
          if (updatesOfTriggerBodies != null)
            updatesOfTriggerBodies.remove(rec.getIdentity());
          if (document.isDirty()) {
            // validate() loads the properties of a record whose content is not decoded yet, which tells whether it is complete
            document.validate();
            document.checkContentIsComplete();
            // computed from the values the save found, they are the ones of what the commit writes from here on (issue #12592)
            ((LocalDocumentType) document.getType()).applyDerivedProperties(document);
          }

          if (indexer == null) {
            // The entries are queued on the transaction on top of the calling thread's stack, through the indexer: from underneath another
            // transaction they would land in the wrong one
            if (database.getTransactionIfExists() != this)
              throw new TransactionException("Cannot commit a transaction that updated a record after saving it while another transaction "
                  + "is open on top of it: commit or roll back the innermost one first");
            indexer = database.getIndexer();
          }
          indexer.updateDocumentAssignedAfterSave(this, document);
        }
    } catch (final ArcadeDBException e) {
      // a UNIQUE key another record holds (DuplicatedKeyException), a retryable conflict, a refusal of the index
      rollback();
      throw e;
    } catch (final Exception e) {
      rollback();
      throw new TransactionException("Transaction error on commit", e);
    }
  }

  private IntHashSet lockFilesFromChanges() {
    final IntHashSet modifiedFiles = new IntHashSet(modifiedPages.size() + 16);

    for (final PageId p : modifiedPages.keySet())
      modifiedFiles.add(p.getFileId());
    if (newPages != null)
      for (final PageId p : newPages.keySet())
        modifiedFiles.add(p.getFileId());

    if (updatedRecords != null)
      addExternalBucketsOfDeferredUpdates(modifiedFiles);

    indexChanges.addFilesToLock(modifiedFiles);

    // #8986: the commit checks the targets of its unidirectional edges against the committed state, and the check only
    // holds while no other transaction can commit a delete of one of them. An explicit lock list is the user's contract
    // and is not widened: the check still runs, without the lock.
    if (unidirectionalEdgeTargets != null && explicitLockedFiles == null)
      unidirectionalEdgeTargets.forEach(target -> modifiedFiles.add((int) (target >>> UNIDIRECTIONAL_TARGET_BUCKET_SHIFT)));

    // #15359: the same holds for the vertices this transaction named by a RID it read (#15007). A delete is published before the
    // deleting commit records it (TransactionManager.recordsDeleted), while it holds the lock of the vertex's bucket: without that
    // lock the check could run in between, find nothing recorded, and commit a relationship to the RID of a vertex that is gone
    if (verticesReadByRid != null && explicitLockedFiles == null)
      verticesReadByRid.forEach((bucketId, position) -> modifiedFiles.add(bucketId));

    for (final Integer fid : newPageCounters.keySet())
      modifiedFiles.add(fid);

    return modifiedFiles;
  }

  /**
   * Issue #11526: a deferred update is written in the 1st phase, after the locks are taken, and it writes the values of the
   * record's EXTERNAL properties into the bucket paired with the record's own (or frees the ones it drops there). Only the record's
   * own page is pinned when it is taken for update, so that file has to be named here: found later, it is a late joiner the
   * commit can only take by releasing every lock it holds. A type that never had EXTERNAL properties has no paired bucket and
   * adds nothing. The bucket of consecutive records is mostly the same, so the lookup is skipped when it did not change.
   */
  private void addExternalBucketsOfDeferredUpdates(final IntHashSet modifiedFiles) {
    final LocalSchema schema = database.getSchema().getEmbedded();
    int lastBucketId = -1;
    for (final Record rec : updatedRecords.values()) {
      final int bucketId = rec.getIdentity().getBucketId();
      if (bucketId == lastBucketId)
        continue;
      lastBucketId = bucketId;
      if (schema.getTypeByBucketId(bucketId) instanceof LocalDocumentType type) {
        final Integer externalBucketId = type.getExternalBucketIdFor(bucketId);
        if (externalBucketId != null)
          modifiedFiles.add(externalBucketId);
      }
    }
  }

  private List<Integer> lockFilesInOrder(final IntHashSet files) {
    return lockFilesInOrder(files,
        commitLockTimeout != null ? commitLockTimeout : database.getConfiguration()
            .getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT));
  }

  /**
   * @param timeoutSetting which budget bounds the wait: {@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT} for the
   *                       implicit locking commit does on the caller's behalf,
   *                       {@link GlobalConfiguration#EXPLICIT_LOCK_TIMEOUT} for a lock the application asked for.
   */
  private List<Integer> lockFilesInOrder(final IntHashSet files, final GlobalConfiguration timeoutSetting) {
    return lockFilesInOrder(files, database.getConfiguration().getValueAsLong(timeoutSetting));
  }

  /**
   * @param timeout milliseconds to wait for each file lock; {@code 0} or less waits indefinitely
   */
  private List<Integer> lockFilesInOrder(final IntHashSet files, final long timeout) {
    final LocalSchema schema = database.getSchema().getEmbedded();

    // Work on a private copy so the caller's set is never mutated by the migration re-resolution below
    // (the explicit-lock path passes its own filesToLock set).
    IntHashSet filesToLock = new IntHashSet(files.size() + 4);
    files.forEach(filesToLock::add);

    // Bounded internal retry for the snapshot-vs-lock race against a background index compaction.
    // A compaction can migrate an index file (registerFile + setMigratedFileId, old file removed) between the
    // moment the file id is resolved (lockFilesFromChanges/addFilesToLock or an explicit-lock collection) and the
    // moment we acquire and verify the lock here. When that happens the old file id no longer exists. Re-resolving
    // the migrated id and retrying converges transparently without surfacing a ConcurrentModificationException to
    // the caller: at this point no transaction modification has been applied yet (record updates and index entries
    // are written later in commit1stPhase, after this method returns), so re-locking is side-effect free. The new
    // file id is authoritative because the buffered index entries are resolved by index name at commit time and
    // therefore land in the current (migrated) file regardless of which id we lock here.
    for (int attempt = 0; ; ++attempt) {
      // ACQUISITION PATH: CAPTURES THE REQUESTER ON THE OWNER THREAD (SEE THE INVARIANT ON THE FIELD)
      final List<Integer> locked = database.getTransactionManager().tryLockFiles(filesToLock.toArray(), timeout, captureRequester());

      // CHECK IF ALL THE LOCKED FILES STILL EXIST. FILE MISSING CAN HAPPEN IN CASE OF INDEX COMPACTION OR DROP OF A BUCKET OR AN INDEX.
      // A file a compaction migrated counts as missing even while it is still on disk (issue #11240): an HA leader keeps the
      // replaced file until the compaction is published, and a commit that resolved its id before the swap would otherwise
      // hold the old file's lock only, and write the index entries into the new file without its lock. A migrated id is
      // never handed out again, so the mapping alone says the file is retired
      int missingFile = -1;
      for (final Integer f : locked)
        if (!database.getFileManager().existsFile(f) || schema.getMigratedFileId(f) != null) {
          missingFile = f;
          break;
        }

      if (missingFile == -1)
        return locked;

      // FOUND A MISSING FILE: RELEASE EVERY LOCK ACQUIRED IN THIS ATTEMPT BEFORE DECIDING WHAT TO DO.
      database.getTransactionManager().unlockFilesInOrder(locked, getRequester());

      final Integer migrated = schema.getMigratedFileId(missingFile);
      if (migrated == null)
        throw new ConcurrentModificationException("File with id '" + missingFile + "' has been removed");

      if (attempt >= MAX_LOCK_MIGRATION_RETRIES)
        throw new ConcurrentModificationException(
            "Error on commit transaction: file '" + missingFile + "' has been migrated to '" + migrated
                + "' (likely by an index compaction). Please retry the operation.");

      LogManager.instance().log(this, Level.FINE,
          "Retrying lock acquisition after compaction migrated file '%d' to '%d' (attempt %d/%d, threadId=%d)", missingFile, migrated,
          attempt + 1, MAX_LOCK_MIGRATION_RETRIES, Thread.currentThread().threadId());

      // RE-RESOLVE THE MIGRATED FILE ID AND RETRY TRANSPARENTLY. IntHashSet has no remove(), so rebuild the set
      // replacing the migrated id (rare path: only taken when a compaction raced this commit).
      final int removed = missingFile;
      final IntHashSet next = new IntHashSet(filesToLock.size() + 1);
      filesToLock.forEach(id -> {
        if (id != removed)
          next.add(id);
      });
      next.add(migrated);
      filesToLock = next;
    }
  }

  /**
   * #4937: late-joiner coverage check for an EXPLICIT-lock transaction. By this point the earlier
   * {@link #checkExplicitLocks} has moved the user's explicit lock set into {@code lockedFiles} (and nulled
   * {@code explicitLockedFiles}), so a file in the transaction's page set that is NOT in {@code lockedFiles}
   * is one the user did not lock. Surface it as the same contract violation a direct modification of an
   * unlocked file raises, rather than silently expanding their lock set.
   * <p>
   * Unlike {@link #checkExplicitLocks}, no migrated-file (index compaction) translation is needed here: that
   * race lives in the window between snapshotting the file ids and acquiring the locks, and by this point
   * the locks have been held continuously since the user's {@code lock()} call. Compaction's splitIndex must
   * {@code tryLockFile} the file it migrates, so no file in {@code lockedFiles} can have been migrated while
   * this transaction runs - a missing file here is genuinely unlocked, never a stale id of a locked one.
   */
  private void checkExplicitLocksForUnion(final IntHashSet union) {
    final Set<Integer> locked = new HashSet<>(lockedFiles);
    final HashSet<Integer> left = new HashSet<>();
    union.forEach(fid -> {
      if (!locked.contains(fid))
        left.add(fid);
    });
    if (!left.isEmpty()) {
      if (allUncoveredAreLockedIndexSiblings(left, locked))
        throw new ConcurrentModificationException(
            "Error on commit transaction: an index component was migrated by a concurrent compaction, please retry the operation");

      // TreeSet: deterministic name ordering, so a multi-file violation always reads the same.
      final Set<String> resourceNames = left.stream().map(fileId -> database.getSchema().getFileById(fileId).getName())
          .collect(Collectors.toCollection(TreeSet::new));
      throw new ExplicitLockViolationException(
          "Cannot commit transaction because not all the modified resources were locked: " + resourceNames);
    }
  }

  private void checkExplicitLocks(final IntHashSet modifiedFiles) {
    // CHECK THE LOCKED FILES ARE ALL LOCKED ALREADY: every modified file must already be in explicitLockedFiles.
    final boolean[] missing = { false };
    modifiedFiles.forEach(fid -> {
      if (!missing[0] && !explicitLockedFiles.contains(fid))
        missing[0] = true;
    });
    if (missing[0]) {
      boolean anyMigration = false;
      // CHECK FOR ANY MIGRATED FILES (INDEX COMPACTION)
      final List<Integer> migratedFileIds = new ArrayList<>(explicitLockedFiles.size());
      for (Integer f : explicitLockedFiles) {
        migratedFileIds.add(f);

        final Integer newFileId = ((LocalSchema) database.getSchema()).getMigratedFileId(f);
        if (newFileId != null) {
          migratedFileIds.add(newFileId);
          LogManager.instance().log(this, Level.FINE, "Found upgraded file '%d' to '%d' during transaction lock", f, newFileId);
          anyMigration = true;
        }
      }

      if (anyMigration) {
        // Check if EVERY modifiedFiles entry is in migratedFileIds
        final HashSet<Integer> migratedSet = new HashSet<>(migratedFileIds);
        final boolean[] allMigrated = { true };
        modifiedFiles.forEach(fid -> {
          if (allMigrated[0] && !migratedSet.contains(fid))
            allMigrated[0] = false;
        });
        if (allMigrated[0])
          // FOUND MIGRATED FILE(S), FORCE THE CLIENT TO RETRY THE OPERATION
          throw new ConcurrentModificationException(
              "Error on commit transaction: some files have been migrated, please retry the operation");
      }

      // ERROR: NOT ALL THE MODIFIED FILES ARE LOCKED
      final HashSet<Integer> left = new HashSet<>(modifiedFiles.size());
      modifiedFiles.forEach(left::add);
      left.removeAll(explicitLockedFiles);

      if (allUncoveredAreLockedIndexSiblings(left, new HashSet<>(explicitLockedFiles)))
        throw new ConcurrentModificationException(
            "Error on commit transaction: an index component was migrated by a concurrent compaction, please retry the operation");

      final Set<String> resourceNames = left.stream().map(fileId -> database.getSchema().getFileById(fileId).getName())
          .collect(Collectors.toSet());

      throw new ExplicitLockViolationException(
          "Cannot commit transaction because not all the modified resources were locked: " + resourceNames);
    }

    lockedFiles = explicitLockedFiles;
    explicitLockedFiles = null;
  }

  /**
   * Distinguishes a benign compaction race from a genuine explicit-lock contract violation. A modified file
   * left uncovered by the explicit locks is a retryable conflict - not a user error - when it is a current
   * component of an index whose OTHER component this transaction already holds locked. A background
   * compaction that migrated an index's mutable between the LOCK snapshot and the lock acquisition also
   * creates a fresh compacted sub-index whose file id the snapshot could not have known; the mutable lock is
   * held, so re-running the LOCK block (COMMIT RETRY) re-resolves the now-stable component set and commits.
   * A file belonging to an index with NO locked component is a real "modified an unlocked resource"
   * violation and stays a hard error.
   */
  private boolean allUncoveredAreLockedIndexSiblings(final Set<Integer> left, final Set<Integer> lockedFiles) {
    for (final Integer uncovered : left)
      if (!isLockedIndexSibling(uncovered, lockedFiles))
        return false;
    return true;
  }

  private boolean isLockedIndexSibling(final int fileId, final Set<Integer> lockedFiles) {
    for (final Index typeIndex : database.getSchema().getIndexes()) {
      if (!(typeIndex instanceof final TypeIndex ti))
        continue;
      for (final IndexInternal bucketIndex : ti.getIndexesOnBuckets()) {
        final List<Integer> components = bucketIndex.getFileIds();
        if (components.contains(fileId))
          for (final Integer c : components)
            if (c != fileId && lockedFiles.contains(c))
              return true;
      }
    }
    return false;
  }

  /**
   * Marks a RID as deleted in the current transaction to prevent its reuse before commit.
   *
   * @param rid The RID that was deleted
   */
  public void addDeletedRecord(final RID rid) {
    noteBucketWritten(rid.getBucketId());
    if (deletedRecordsInTx.add(rid) && statement != null)
      statement.deletedAdded(rid);
    forgetSnapshotChunkChain(rid);
    // A record deleted after an in-tx update no longer needs its indexed-state snapshot (#4935): the delete
    // removes the index entries through its own path, so drop the retained memory right away.
    if (updatedRecordsIndexSnapshot != null) {
      final Document removed = updatedRecordsIndexSnapshot.remove(rid);
      if (removed != null && statement != null)
        statement.indexSnapshotChanged(rid, removed);
    }
  }

  /**
   * Checks if a RID was deleted in the current transaction.
   *
   * @param rid The RID to check
   * @return true if the RID was deleted in this transaction, false otherwise
   */
  public boolean isDeletedInTransaction(final RID rid) {
    return deletedRecordsInTx.contains(rid);
  }

  /**
   * {@link #isDeletedInTransaction(RID)} for a record given by its bucket and position, which spares the RID a caller probing
   * every hole of a page would allocate for each (issue #10612).
   */
  public boolean isDeletedInTransaction(final int bucketId, final long position) {
    return deletedRecordsInTx.contains(bucketId, position);
  }

  /**
   * One lightweight edge entry of the edge list of {@code vertex} in direction OUT ({@code out}) or IN: the entries of
   * one lightweight edge and of all its twins share it (#10302).
   */
  public record LightEdgeEntry(RID vertex, boolean out, int edgeTypeBucketId, RID neighbour) {
  }

  /** Counts {@code removed} lightweight edge entries removed by this transaction from the edge list {@code entry} names (#10302). */
  public void lightEdgeEntriesRemoved(final LightEdgeEntry entry, final int removed) {
    lightEdgeEntryCounters(entry)[REMOVED] += removed;
    if (statement != null)
      statement.lightEdgeChanged(entry, REMOVED, removed);
  }

  /** How many lightweight edge entries this transaction removed from the edge list {@code entry} names (#10302). */
  public int getLightEdgeEntriesRemoved(final LightEdgeEntry entry) {
    return lightEdgeEntryCounter(entry, REMOVED);
  }

  /**
   * Counts one lightweight edge entry appended by this transaction to the edge list {@code entry} names (#10315): a twin
   * this transaction created and then removed was never in the committed list, so its removal is netted out by its
   * append. The caller skips an entry with an endpoint created by this transaction, see {@link #isCreatedInTransaction}.
   */
  public void lightEdgeEntryAppended(final LightEdgeEntry entry) {
    ++lightEdgeEntryCounters(entry)[APPENDED];
    if (statement != null)
      statement.lightEdgeChanged(entry, APPENDED, 1);
  }

  /** How many lightweight edge entries this transaction appended to the edge list {@code entry} names (#10315). */
  public int getLightEdgeEntriesAppended(final LightEdgeEntry entry) {
    return lightEdgeEntryCounter(entry, APPENDED);
  }

  /**
   * #15007: the commit is refused, with a retryable {@link ConcurrentModificationException}, when the vertex at {@code rid} was
   * deleted by a commit after this transaction began, unless this transaction created the vertex there. For a write that names a
   * vertex by a RID it read (the other end of a relationship it re-creates): once that vertex is deleted, its RID can be taken by a
   * vertex created since, and the commit would join the relationship to it. Checked under the commit lock, with the deletes
   * {@code mergeEdgeListHeads} checks, so a delete committed between the read and the commit is seen too. The commit locks the
   * bucket of the vertex for the check (#15359), so a delete that is published but not yet recorded is waited for.
   * <p>
   * A vertex of a linked database (#15819) is not checked, its bucket is not a file of this one: its delete also removes the relationship
   * here, from pages the caller holds.
   */
  public void requireVertexNotDeletedSinceBegin(final RID rid) {
    if (RID.linkOf(rid.getBucketId()) != 0)
      return;
    if (verticesReadByRid == null)
      verticesReadByRid = new RidHashSet(16);
    if (verticesReadByRid.add(rid) && statement != null)
      statement.vertexReadByRidAdded(rid);
  }

  /**
   * #15840: called for every append to an edge list of {@code owner}, so the commit is refused when that vertex was deleted since
   * this transaction began (see {@link #refuseAppendsToVerticesDeletedSinceBegin}). One probe of a primitive set per append.
   */
  public void noteEdgeListOwner(final RID owner) {
    if (edgeListOwners == null)
      edgeListOwners = new RidHashSet(16);
    if (edgeListOwners.add(owner) && statement != null)
      statement.edgeListOwnerAdded(owner);
  }

  /**
   * Whether {@code rid} is a document this transaction created (#10315). Hashes the records created so far on the first
   * call, then keeps the set current as records are created, so a bulk load asking once per edge stays linear.
   */
  public boolean isCreatedInTransaction(final RID rid) {
    if (newRecordRIDs == null) {
      newRecordRIDs = new RidHashSet(Math.max(DELETED_SET_CAPACITY, newRecords.size() * 2));
      for (int i = 0; i < newRecords.size(); i++)
        newRecordRIDs.add(newRecords.getIdentity(i));
    }
    return newRecordRIDs.contains(rid);
  }

  private int[] lightEdgeEntryCounters(final LightEdgeEntry entry) {
    if (lightEdgeEntryChanges == null)
      lightEdgeEntryChanges = new HashMap<>();
    return lightEdgeEntryChanges.computeIfAbsent(entry, k -> new int[2]);
  }

  private int lightEdgeEntryCounter(final LightEdgeEntry entry, final int counter) {
    if (lightEdgeEntryChanges == null)
      return 0;
    final int[] counters = lightEdgeEntryChanges.get(entry);
    return counters == null ? 0 : counters[counter];
  }
}
