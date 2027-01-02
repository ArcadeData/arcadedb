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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.TrackableBinary;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Mutable page that accepts updates. It keeps track of the modified bytes.
 * <br>
 * NOTE: This class is not thread safe and must be not used by multiple threads at the same time.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class MutablePage extends BasePage implements TrackableContent {
  /**
   * Commit-time page-replay mechanism: the commutative edge-append merge
   * ({@code TransactionContext.rebaseEdgeAppends}).
   */
  public static final  int     COVERAGE_EDGE_APPEND_MERGE = 1;
  /**
   * Commit-time page-replay mechanism: the disjoint-slot merge ({@code TransactionContext.rebaseSlots}).
   */
  public static final  int     COVERAGE_SLOT_MERGE        = 1 << 1;
  /**
   * Every commit-time page-replay mechanism at once: used by writers whose changes are re-applied by ALL of them
   * (e.g. {@code LocalBucket.compressPage}, which the commit path re-runs on the rebased page).
   */
  public static final  int     COVERAGE_ALL_MERGES        = COVERAGE_EDGE_APPEND_MERGE | COVERAGE_SLOT_MERGE;
  /**
   * Maximum number of disjoint modified intervals tracked per page. Page layouts write at both ends (an LSM index
   * page grows its sorted pointer array up from the header and its key/value content down from the tail; a bucket
   * page does the same with its record pointer table), so two or three intervals cover the real cases. The extra
   * slots absorb the occasional in-place update far from either end; past this budget the two closest intervals are
   * merged, which only makes the tracking coarser (never wrong) and degrades at worst to the single-hull behavior
   * this class had before issue #5470.
   */
  private static final int     MAX_MODIFIED_RANGES        = 8;
  /**
   * No write has stated what free tail this page has: {@link #getFreeSpaceClaim()} has nothing to confront the
   * commit-time measurement with. Not the same as zero, which is a page a write has sealed.
   */
  static final         int     FREE_SPACE_CLAIM_UNKNOWN   = -1;
  private static final byte[]  ZERO_BYTES_ARRAY;
  // Sorted, disjoint and non-adjacent intervals as [from0,to0, from1,to1, ...]. One extra slot is kept free so an
  // insertion can happen before the merge that puts the count back within budget.
  private final        int[]   modifiedRanges             = new int[(MAX_MODIFIED_RANGES + 1) * 2];
  private              int     modifiedRangeCount         = 0;
  // Replay-coverage bookkeeping (issue #5596). declaredCoverage is the set of mechanisms that own the write
  // currently in progress; uncoveredMechanisms is the sticky set of mechanisms that CANNOT account for at least one
  // byte this transaction dirtied on this page. See beginCoveredWrite/isFullyCoveredBy.
  // Plain ints on purpose, like every other field of this class: a MutablePage is one transaction's private image of
  // a page (see the class note above), dirtied only by the thread that owns that transaction and read on the
  // committing thread - which is the same thread, or one the commit hand-off already orders against it. Do NOT
  // introduce a background mutator of a modified image: it would need synchronisation here, and an unsynchronised
  // one could hide a dirtied byte from the coverage proof, which is the very hazard #5596 exists to remove.
  private              int     declaredCoverage           = 0;
  private              int     uncoveredMechanisms        = 0;
  // Free-space bookkeeping (issue #6396). The free tail this transaction's writes SAY the page has, or
  // FREE_SPACE_CLAIM_UNKNOWN when no write has said anything about it, plus whether that number is still EXACT: a
  // write that gives bytes back without reporting them (a delete, an in-place shrink) turns the claim into a lower
  // bound rather than throwing it away, which keeps the over-reporting direction - the one that hands the allocator
  // a page with nothing left - checked on every page. Written only by LocalBucket's write paths and only while
  // assertions are on, and read only by the compression the commit runs on this page, which measures the same
  // quantity from the page itself and so is the one place able to confront what a writer claimed with what it did.
  // Plain fields for the same reason the two above are: this image belongs to one transaction and one thread.
  private              int     freeSpaceClaim             = FREE_SPACE_CLAIM_UNKNOWN;
  private              boolean freeSpaceClaimIsExact      = false;
  // #8492: set once the committing transaction has handed this image to the read cache and the flush queue, after
  // which nothing may write to it again, so the read cache can share its array instead of copying the whole page.
  // Written before the hand-off (a concurrent map/queue insertion) and read only after it, which orders the two.
  private              boolean published                  = false;
  // #13441: set when a synchronous commit wrote a NEWER image of the same page straight to its file while this copy was still in
  // the asynchronous flush pipeline. The flush thread can still be holding this copy (polled but not yet published as in
  // flight), so it checks the flag under the page's I/O lock and skips the write: written after the synchronous image, it
  // would revert the page on disk. Volatile because it is written by the committer and read by the flush thread.
  private volatile     boolean supersededOnDisk           = false;
  // #16081: set when a synchronous write put THIS image on its file while it was still in the asynchronous flush pipeline (a
  // compaction queues a data page when it fills, then writes the same instance again with its series). The flush thread, which
  // can hold it in the batch it is writing, skips it: written again it would leave the file modified after its fsync. Set and
  // read under the page's I/O lock, and cleared by the next publication, since a compaction may still write to the page. An
  // instance written synchronously twice while the flush thread still holds it can be written once more: a redundant write only.
  private volatile     boolean writtenSynchronously       = false;
  // #15919: set on the indexed copy of a page when a copy of it, this one or an older one, could be neither written nor registered
  // as a failed flush: until this one reaches the file, the file misses a committed image whose transaction is otherwise on disk.
  // A flag, since recording it anywhere else could fail for the same reason, a starved heap.
  private volatile     boolean missingFromFile            = false;
  // #9483: whether EVERY write this transaction made to the page was a hole-free one (see beginPackedWrite), so the
  // commit may skip the proof that the page has no hole. Same single-owner contract as the fields above. The sticky
  // flag is the dangerous direction, which is why it is opt-IN: a write is presumed to be able to leave a hole until its
  // writer says otherwise, and a forgotten declaration costs the proof it was always paying, never a skipped one.
  private              boolean packedWriteInProgress      = false;
  private              boolean unpackedWrite              = false;
  // Summary of the record table of the page (see rememberSlotScan): the slot count, the highest record offset, and how far the
  // search for a slot to reuse got (every slot below it is live, or a hole this transaction deleted and may not reuse). Valid
  // until a write touches [0, slotScanEnd) of the page.
  private              int     slotScanEnd              = -1;
  private              int     slotScanRecords          = 0;
  private              int     slotScanLastPosition     = 0;
  private              int     slotScanFirstFree        = 0;
  // AtomicReference so the WAL ack can be taken EXACTLY ONCE (#4928 review): the success path, the
  // file-dropped flush branch and the dropped-file batch purge can race on the same page (the flush loop
  // does not remove pages from the batch list), and a double notifyPageFlushed would steal another page's
  // pending ack - letting the close-time ack gate delete a WAL that still holds unflushed committed data.
  // Holds the WALFile, or WAL_ACK_TAKEN once the ack was taken: a group commit writes its WAL record after the page was
  // published (#10509), and a page released before that must not be attached to the file the record lands in
  private final        AtomicReference<Object> walFile = new AtomicReference<>();
  private static final Object  WAL_ACK_TAKEN              = new Object();
  // The ticket of the last group-commit WAL write that was pending when this page was published, its own transaction's or one it
  // may have read, 0 when there was none (arcadedb.txWalGroupCommit): the page is not written to its data file before the WAL is
  // durable up to it. Set before the page is published, and the publication hands it to the flush thread through the flush
  // queue, which is the happens-before edge the flush thread's read relies on
  private              long    walSyncTicket              = 0;
  // Whether the page's own transaction has a WAL record, written or queued, which the ticket does not tell: a txWAL=false commit
  // has none and carries the ticket of another (issue #16328). Set and handed over as the ticket is
  private              boolean describedByWAL             = false;
  // #10346: set while a statement of the caller's transaction journals what it writes to this page, to take it back if the statement
  // fails. Every write passes through updateModifiedRange(), which is where the bytes are logged, before they change
  private              PageUndoLog undoLog;
  // #10346: the statement that created this page in its transaction or started to journal it, -1 when none did. Lets the transaction
  // tell a page that came with the statement (dropped to take it back) from one it must journal (restored)
  private              long    undoEpoch                  = -1L;
  // #11394: counts every write that reached this page object and every restore of its bytes, and never goes back. Together with the
  // transaction's own counter it says whether anything under the transaction changed since a derived structure was built from it
  private              long    writeStamp;
  // #11590: the record slots the transaction owning this image READ from it, and whether it read the page as a whole (a scan,
  // which also relies on the slots it did not find). The image was taken at the transaction's first write to the page and misses
  // what other transactions committed there since, so a commit-time merge that replays this transaction's writes onto the newer
  // page is sound only when every slot read here still holds the same record there, or is one the merge replays. Never cleared:
  // a read taken back with its statement costs at most a retry. The bit set is allocated at the first read of a single slot.
  private              BitSet  slotsRead;
  private              boolean wholePageRead;
  // #15892: whether a read of the whole page relied on the slots the image has NO record in as well. A scan does not: it reads those from
  // the committed page (see LocalBucket.committedPageHiddenByImage), so what they hold at commit is no stale read of this image
  private              boolean unusedSlotsRead;
  // #13572: whether one of those reads was made when the image was ALREADY stale, another transaction having committed to the page
  // after this transaction's first write to it. A read made while the image was still the committed page plus this transaction's own
  // writes is a valid READ_COMMITTED read: a commit landing after it is an ordinary phantom and must not refuse the merge
  private              boolean staleReadRecorded;
  // #11590: the owning transaction read, through a page a scan kept from an earlier batch, an older version of the page than the one
  // this image was taken from: those reads missed a commit this image already holds, so no comparison with the committed page at
  // commit can vouch for them, and the commit is refused
  private              boolean readAtAnOlderVersion;

  /**
   * The bookkeeping of a page that is not part of its bytes, saved by a {@link PageUndoLog} and given back with them.
   */
  static final class State {
    private final int[]   modifiedRanges = new int[(MAX_MODIFIED_RANGES + 1) * 2];
    private       int     modifiedRangeCount;
    private       int     contentSize;
    private       int     declaredCoverage;
    private       int     uncoveredMechanisms;
    private       int     freeSpaceClaim;
    private       boolean freeSpaceClaimIsExact;
    private       boolean packedWriteInProgress;
    private       boolean unpackedWrite;
    private       int     slotScanEnd;
    private       int     slotScanRecords;
    private       int     slotScanLastPosition;
    private       int     slotScanFirstFree;
  }

  static {
    ZERO_BYTES_ARRAY = new byte[GlobalConfiguration.BUCKET_DEFAULT_PAGE_SIZE.getValueAsInteger()];
  }

  public MutablePage(final PageId pageId, final int size) {
    this(pageId, size, 0);
  }

  /**
   * A zero-filled page written over an image of version {@code version} that is still in the file, for a writer that reuses a
   * page number it gave up (issue #14462: an LSM compaction round rolled back, whose pages the next round writes again). A
   * page made at version 0 there is refused by the version check as a concurrent modification.
   */
  public MutablePage(final PageId pageId, final int size, final int version) {
    this(pageId, size, new byte[size], version, 0);
    // A zero-filled page holds no record, so it has no hole: formatting it is not a write that could leave one.
    final boolean previous = beginPackedWrite();
    try {
      updateModifiedRange(0, size - 1);
    } finally {
      endPackedWrite(previous);
    }
  }

  public MutablePage(final PageId pageId, final int size, final byte[] array, final int version, final int contentSize) {
    super(pageId, size, array, version, contentSize);
  }

  /**
   * Returns a copy of the underlying buffer because it could change in the current thread.
   */
  @Override
  public Binary getImmutableView(final int index, final int length) {
    final int offset = content.getByteBuffer().arrayOffset() + index + PAGE_HEADER_SIZE;
    final Binary copy = new Binary(Arrays.copyOfRange(content.getContent(), offset, offset + length));
    copy.setAutoResizable(true);
    return copy;
  }

  @Override
  public MutablePage modify() {
    return this;
  }

  /**
   * A new page with a copy of this one's bytes, version and content size, and none of its modification bookkeeping: what
   * {@link ImmutablePage#modify()} builds from an immutable page (#12225).
   */
  public MutablePage copy() {
    final byte[] array = content.getByteBuffer().array();
    return new MutablePage(pageId, size, Arrays.copyOf(array, array.length), version, content.size());
  }

  /** Saves the bookkeeping this page keeps about its own modifications into {@code target}, for {@link PageUndoLog}. */
  void captureState(final State target) {
    System.arraycopy(modifiedRanges, 0, target.modifiedRanges, 0, modifiedRanges.length);
    target.modifiedRangeCount = modifiedRangeCount;
    target.contentSize = content.size();
    target.declaredCoverage = declaredCoverage;
    target.uncoveredMechanisms = uncoveredMechanisms;
    target.freeSpaceClaim = freeSpaceClaim;
    target.freeSpaceClaimIsExact = freeSpaceClaimIsExact;
    target.packedWriteInProgress = packedWriteInProgress;
    target.unpackedWrite = unpackedWrite;
    target.slotScanEnd = slotScanEnd;
    target.slotScanRecords = slotScanRecords;
    target.slotScanLastPosition = slotScanLastPosition;
    target.slotScanFirstFree = slotScanFirstFree;
  }

  /** Gives the page back the bookkeeping {@link #captureState} saved. The bytes are the log's to restore. */
  void restoreState(final State source) {
    // the bytes went back to an earlier image: that is a change for whoever derived something from the page
    ++writeStamp;
    System.arraycopy(source.modifiedRanges, 0, modifiedRanges, 0, modifiedRanges.length);
    modifiedRangeCount = source.modifiedRangeCount;
    content.size(source.contentSize);
    declaredCoverage = source.declaredCoverage;
    uncoveredMechanisms = source.uncoveredMechanisms;
    freeSpaceClaim = source.freeSpaceClaim;
    freeSpaceClaimIsExact = source.freeSpaceClaimIsExact;
    packedWriteInProgress = source.packedWriteInProgress;
    unpackedWrite = source.unpackedWrite;
    slotScanEnd = source.slotScanEnd;
    slotScanRecords = source.slotScanRecords;
    slotScanLastPosition = source.slotScanLastPosition;
    slotScanFirstFree = source.slotScanFirstFree;
  }

  void setUndoLog(final PageUndoLog undoLog) {
    this.undoLog = undoLog;
  }

  /**
   * The log this page journals its writes into, or null when no statement does (#10346). Internal: the statement savepoint of the
   * transaction context is the only caller.
   */
  public PageUndoLog getUndoLog() {
    return undoLog;
  }

  /** How many writes and restores this page object had, never decreasing (#11394). Internal: {@link TransactionContext#changeStamp}. */
  public long getWriteStamp() {
    return writeStamp;
  }

  /** The statement that created this page or started to journal it, -1 when none did (#10346). Internal, like {@link #getUndoLog()}. */
  public long getUndoEpoch() {
    return undoEpoch;
  }

  /** Internal, like {@link #getUndoLog()}. */
  public void setUndoEpoch(final long undoEpoch) {
    this.undoEpoch = undoEpoch;
  }

  /**
   * States, for the free-space check of issue #6396, the free tail this page has once the write in progress has
   * landed - the very number the write reports to the bucket's free-space statistics, and an EXACT one. The commit
   * compresses every page a transaction touched and MEASURES the same quantity there, so anything said here is
   * checked a moment later against what the page actually holds.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  void claimFreeSpace(final int freeTailInPage) {
    this.freeSpaceClaim = freeTailInPage;
    this.freeSpaceClaimIsExact = true;
  }

  /**
   * Demotes the claim to a LOWER BOUND: the write in progress gives bytes back - a delete (#6339), an in-place
   * update that shrank - and deliberately does not report them, because the compression the commit runs measures the
   * packed page anyway. Such a write can only move the free tail outwards, so what a previous write said stops being
   * the page's tail and stays a floor under it. Kept rather than dropped, because the floor is exactly what rules
   * out the dangerous direction: a writer claiming MORE free space than the page has.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  void relaxFreeSpaceClaim() {
    this.freeSpaceClaimIsExact = false;
  }

  /**
   * The free tail this transaction's writes claim the page has, or {@link #FREE_SPACE_CLAIM_UNKNOWN} when none of
   * them stated one. Read together with {@link #isFreeSpaceClaimExact()}, which says whether it is the tail itself
   * or a floor under it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  int getFreeSpaceClaim() {
    return freeSpaceClaim;
  }

  /**
   * Whether {@link #getFreeSpaceClaim()} is still the page's free tail rather than a lower bound on it - see
   * {@link #relaxFreeSpaceClaim()}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  boolean isFreeSpaceClaimExact() {
    return freeSpaceClaimIsExact;
  }

  /**
   * Remembers that the record table of this page holds {@code recordCount} slots, that the highest record offset among
   * the live ones is {@code lastRecordPosition} (-1 for none), and that the first slot a new record may take is
   * {@code firstFreeSlot}: every slot below it is live, or a hole this transaction deleted, which it may not reuse. A
   * bucket insert walks the whole record table to find a free slot and the end of the content, which costs time
   * proportional to the slots on the page for EVERY insert; a page this transaction keeps inserting into can answer from
   * this summary instead, picking the search for a hole up where the last insert left it (#10612), so the slots of a page
   * are read once per transaction however many records it takes. The summary is dropped by the next write to the page
   * header or to the record-table slots below {@code recordCount}: every mutation of a page passes
   * {@link #updateModifiedRange}, the same invariant the hole-free shortcut of #9483 stands on. Writes to record content
   * do not touch it, and need not: it holds offsets only, and the caller re-reads the size of the last record on every
   * use.
   *
   * @param firstFreeSlot the first slot a new record may take, {@code recordCount} when it has to be appended
   * @param tableEnd      content-relative offset one past the last record-table slot the summary covers
   */
  void rememberSlotScan(final int recordCount, final int lastRecordPosition, final int firstFreeSlot, final int tableEnd) {
    this.slotScanRecords = recordCount;
    this.slotScanLastPosition = lastRecordPosition;
    this.slotScanFirstFree = firstFreeSlot;
    this.slotScanEnd = PAGE_HEADER_SIZE + tableEnd;
  }

  /**
   * @return true when {@link #rememberSlotScan} still describes the page and the page holds exactly {@code recordCount} slots
   */
  boolean hasSlotScan(final int recordCount) {
    return slotScanEnd >= 0 && slotScanRecords == recordCount;
  }

  /**
   * @return the highest record offset of the page as {@link #rememberSlotScan} stored it; only meaningful while
   * {@link #hasSlotScan} is true for the page's current record count
   */
  int getSlotScanLastPosition() {
    return slotScanLastPosition;
  }

  int getSlotScanFirstFreeSlot() {
    return slotScanFirstFree;
  }

  /**
   * The search for a slot to reuse went on to {@code firstFreeSlot} without any write: the slots it passed are live, or holes
   * this transaction deleted. Not a mutation of the page, so the summary stays valid.
   */
  void advanceSlotScan(final int firstFreeSlot) {
    this.slotScanFirstFree = firstFreeSlot;
  }

  public TrackableBinary getTrackable() {
    final ByteBuffer buffer = content.getByteBuffer();
    buffer.position(PAGE_HEADER_SIZE);
    return new TrackableBinary(this, buffer.slice());
  }

  public void setContentSize(final int value) {
    content.size(value + PAGE_HEADER_SIZE);
  }

  public void clearContent() {
    slotScanEnd = -1;
    content.clear();
  }

  /**
   * Declares this image final: the transaction that wrote it has committed and is handing it to the read cache and the
   * flush queue, and drops every reference of its own. From here on the image is read-only for everybody - the flush
   * thread only reads it - which is what lets {@link CachedPage} share its array rather than copy it (issue #8492).
   * Writers that keep writing a page they published (index compaction, bloom filters) must NOT call this: their pages
   * are still copied.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public void markPublished() {
    this.published = true;
  }

  /**
   * #8492: the read cache shares a published page's array, so a write past publication would change a page other
   * transactions are already reading. Refused in every JVM, not only under assertions: the alternative is silent
   * corruption, and the check is one branch on a path that already bounds-checks every write.
   */
  private void checkNotPublished() {
    if (published)
      throw new IllegalStateException("Page " + pageId + " was modified after it was published to the read cache");
  }

  /** Whether {@link #markPublished()} has been called, i.e. whether this image can be shared without a copy. */
  public boolean isPublished() {
    return published;
  }

  /** #13441: a newer image of this page was written to the file synchronously, so this pending copy must never be. */
  void markSupersededOnDisk() {
    this.supersededOnDisk = true;
  }

  boolean isSupersededOnDisk() {
    return supersededOnDisk;
  }

  /** #16081: this very image was written to the file synchronously while it was pending, so the pending write has nothing to add. */
  void markWrittenSynchronously() {
    this.writtenSynchronously = true;
  }

  boolean isWrittenSynchronously() {
    return writtenSynchronously;
  }

  /** #16081: the page is published again, possibly changed since it was written: its next write must reach the file. */
  void clearWrittenSynchronously() {
    if (writtenSynchronously)
      writtenSynchronously = false;
  }

  /** #15919: the file misses a committed image of this page, and may never get it. */
  void markMissingFromFile() {
    this.missingFromFile = true;
  }

  boolean isMissingFromFile() {
    return missingFromFile;
  }

  public void updateMetadata() {
    checkNotPublished();
    content.putInt(PAGE_VERSION_OFFSET, version);
    content.putInt(PAGE_CONTENTSIZE_OFFSET, content.size());
  }

  public void incrementVersion() {
    version++;
  }

  public int writeNumber(int index, final long content) {
    index += PAGE_HEADER_SIZE;
    final int serializedSize = Binary.getNumberSpace(content); // PRE-CALCULATE THE SIZE
    checkBoundariesOnWrite(index, serializedSize);
    return this.content.putNumber(index, content);
  }

  public int writeLong(int index, final long content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.LONG_SERIALIZED_SIZE);
    this.content.putLong(index, content);
    return Binary.LONG_SERIALIZED_SIZE;
  }

  public int writeInt(int index, final int content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.INT_SERIALIZED_SIZE);
    this.content.putInt(index, content);
    return Binary.INT_SERIALIZED_SIZE;
  }

  public int writeUnsignedInt(int index, final long content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.INT_SERIALIZED_SIZE);
    this.content.putInt(index, (int) content);
    return Binary.INT_SERIALIZED_SIZE;
  }

  public void writeShort(int index, final short content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.SHORT_SERIALIZED_SIZE);
    this.content.putShort(index, content);
  }

  public void writeUnsignedShort(int index, final int content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.SHORT_SERIALIZED_SIZE);
    this.content.putShort(index, (short) content);
  }

  public void writeFloat(int index, final float content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.FLOAT_SERIALIZED_SIZE);
    this.content.putFloat(index, content);
  }

  public void writeDouble(int index, final double content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.DOUBLE_SERIALIZED_SIZE);
    this.content.putDouble(index, content);
  }

  public int writeByte(int index, final byte content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, Binary.BYTE_SERIALIZED_SIZE);
    this.content.putByte(index, content);
    return Binary.BYTE_SERIALIZED_SIZE;
  }

  public int writeBytes(int index, final byte[] content) {
    index += PAGE_HEADER_SIZE;
    final int varSizeBytesUsed = Binary.getUnsignedNumberSpace(content.length);
    checkBoundariesOnWrite(index, varSizeBytesUsed + content.length);
    return this.content.putBytes(index, content);
  }

  public void writeByteArray(int index, final byte[] content) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, content.length);
    this.content.putByteArray(index, content);
  }

  public void writeByteArray(int index, final byte[] content, final int contentOffset, final int contentSize) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, contentSize);
    this.content.putByteArray(index, content, contentOffset, contentSize);
  }

  public void writeZeros(int index, final int contentLength) {
    index += PAGE_HEADER_SIZE;
    checkBoundariesOnWrite(index, contentLength);
    if (contentLength <= ZERO_BYTES_ARRAY.length)
      // FAST COPY
      this.content.putByteArray(index, ZERO_BYTES_ARRAY, 0, contentLength);
    else
      for (int i = 0; i < contentLength; i++)
        this.content.putByte(index + i, (byte) 0);
  }

  public int writeString(final int index, final String content) {
    return writeBytes(index, content.getBytes(DatabaseFactory.getDefaultCharset()));
  }

  public int getAvailableContentSize() {
    return getPhysicalSize() - getContentSize();
  }

  /**
   * Returns the smallest interval that contains every modified byte, i.e. the hull of {@link #getModifiedRanges()}.
   * Callers that must ship the changes (the WAL) use the individual intervals instead, because the hull of a page
   * written at both ends covers the whole page (issue #5470).
   */
  @Override
  public int[] getModifiedRange() {
    if (modifiedRangeCount == 0)
      return new int[] { Integer.MAX_VALUE, -1 };
    return new int[] { modifiedRanges[0], modifiedRanges[modifiedRangeCount * 2 - 1] };
  }

  /**
   * Returns the disjoint modified intervals as [from0,to0, from1,to1, ...] in ascending order, valid up to
   * {@code 2 * }{@link #getModifiedRangeCount()}. The array is the live internal one: read it, never keep it.
   */
  public int[] getModifiedRanges() {
    return modifiedRanges;
  }

  public int getModifiedRangeCount() {
    return modifiedRangeCount;
  }

  /**
   * Ships the whole page with the commit: its WAL entry becomes one segment covering the entire content region, a full
   * image that WAL recovery applies whatever version the page has on disk (issue #11238). For a page whose earlier
   * versions were committed without the WAL and may never have reached the disk.
   */
  public void markFullyModified() {
    updateModifiedRange(PAGE_HEADER_SIZE, getPhysicalSize() - 1);
  }

  /**
   * Declares that every byte the caller is about to write on this page can be re-derived at commit time by the given
   * commit-time replay mechanism(s) - a bit set of {@link #COVERAGE_EDGE_APPEND_MERGE} and
   * {@link #COVERAGE_SLOT_MERGE} - and returns the previous declaration so it can be restored by
   * {@link #endCoveredWrite(int)}. Nesting is therefore supported; callers MUST restore in a {@code finally}.
   * <p>
   * This is the opt-IN half of issue #5596: a commit-time page merge drops this transaction's whole image of the
   * conflicting page and replays only its tracked writes on top of the newer committed version, which is sound only
   * if every byte the transaction wrote is accounted for by one of those tracked writes. Instead of trusting each
   * writer to opt OUT (the {@code poisonEdgeAppendPage}/{@code poisonSlotRebasePage} calls, one forgotten call = a
   * silently lost write), a byte counts as covered only while its writer says so: any write performed outside a
   * declaration permanently marks the page as not re-derivable by the mechanisms that did not declare it.
   * <p>
   * NOTE: this REPLACES the current declaration, it does not union with it - a {@code begin(EDGE)} nested inside a
   * {@code begin(SLOT)} scope declares its writes EDGE-only, not both. That is deliberate: coverage must name the
   * mechanism that actually replays each byte, and a union would let an outer scope vouch for writes it cannot
   * reproduce. Pass the full mask when a write really is replayed by several mechanisms (as
   * {@code compressPage} does with {@link #COVERAGE_ALL_MERGES}).
   */
  public int beginCoveredWrite(final int mechanisms) {
    final int previous = declaredCoverage;
    // The one thing that could turn this backstop into the very hazard it removes: a writer that opens a declaration
    // and never restores it (a missing finally, an exception unwinding past it) leaves the declaration live, so a
    // LATER undeclared write to the same page is wrongly vouched for. No writer legitimately opens a non-zero
    // declaration inside another one - each names the single mechanism that replays its own bytes, and a write
    // replayed by several of them passes the full mask instead - so inheriting a live declaration means exactly that
    // leak. An assertion, not a hard check: it fails fast under -ea (surefire's default) at zero production cost,
    // where the sticky uncovered set still keeps the outcome safe.
    assert previous == 0 || mechanisms == 0 :
        "A covered-write declaration leaked on page " + pageId + " (declared=" + previous
            + "): every beginCoveredWrite must be restored by endCoveredWrite in a finally block";
    declaredCoverage = mechanisms;
    return previous;
  }

  /**
   * Restores the declaration {@link #beginCoveredWrite(int)} replaced. Always call it from a {@code finally} block:
   * leaving a stale declaration behind would make unrelated later writes look covered.
   */
  public void endCoveredWrite(final int previousMechanisms) {
    declaredCoverage = previousMechanisms;
  }

  /**
   * Declares the writes that follow, until {@link #endPackedWrite(boolean)}, as ones that cannot leave a hole in a
   * bucket page that had none: a record appended at the end of the page's content, one overwritten in place by a
   * value of the same footprint, one grown inside the page by shifting what follows it (#9483), the head chunk of a
   * record that spills written into exactly the room its slot had, a continuation chunk appended at the content end of
   * its page, and a chunk's next-chunk pointer rewritten in place (#11925). A page whose every write was declared so (see
   * {@link #hasOnlyPackedWrites()}) skips the commit-time compression, so a declared write also promises it reported the
   * exact free tail it left to the free-space statistics: nothing re-measures the page. That is why a shrink or a delete
   * stays undeclared even when it leaves no hole (the last record of a page), and why any write outside a declaration -
   * a delete, a shrinking update, a record moved behind a placeholder pointer - permanently withdraws the page from that
   * shortcut.
   * Under assertions the commit holds the page to both promises.
   *
   * Package-private: only the bucket's own write paths can know whether a write keeps a page packed.
   *
   * @return the previous declaration, to be handed to {@link #endPackedWrite(boolean)} from a {@code finally} block. A
   * caller that declares only under a condition calls this as {@code condition && page.beginPackedWrite()} and
   * restores under the same condition, so the {@code false} it holds when it did not declare is never handed back.
   */
  boolean beginPackedWrite() {
    final boolean previous = packedWriteInProgress;
    packedWriteInProgress = true;
    return previous;
  }

  void endPackedWrite(final boolean previous) {
    packedWriteInProgress = previous;
  }

  /**
   * Whether every write this transaction made to the page was declared hole-free with {@link #beginPackedWrite()}.
   * A page nothing wrote to is trivially such a page.
   */
  boolean hasOnlyPackedWrites() {
    return !unpackedWrite;
  }

  /**
   * Tells whether EVERY modification this transaction made to this page was declared (see
   * {@link #beginCoveredWrite(int)}) as re-derivable by {@code mechanism}, so a commit-time conflict on the page can
   * be resolved by replaying that mechanism's tracked writes instead of failing the transaction.
   */
  public boolean isFullyCoveredBy(final int mechanism) {
    return (uncoveredMechanisms & mechanism) == 0;
  }

  /** Records that the owning transaction read record slot {@code slot} from this image (#11590). */
  public void markSlotRead(final int slot) {
    if (slotsRead == null)
      slotsRead = new BitSet();
    slotsRead.set(slot);
  }

  /** Records that the owning transaction read this image as a whole, the slots it has no record in included (#11590). */
  public void markWholePageRead() {
    wholePageRead = true;
    unusedSlotsRead = true;
  }

  /**
   * Records that the owning transaction read every record of this image, and read the slots it has no record in from the committed page,
   * as a scan of the page does (#15892).
   */
  public void markAllRecordsRead() {
    wholePageRead = true;
  }

  /** Whether the owning transaction read this image as a whole (#11590). */
  public boolean isWholePageRead() {
    return wholePageRead;
  }

  /** Whether a read of the whole page also relied on the slots this image has no record in (#15892). */
  public boolean isUnusedSlotsRead() {
    return unusedSlotsRead;
  }

  /**
   * Records that the owning transaction read this image after another transaction had committed to the page it was taken from
   * (#13572): only such a read can rest on what the image misses.
   */
  public void markStaleReadRecorded() {
    staleReadRecorded = true;
  }

  /** Whether the owning transaction read this image after another transaction had committed to its page (#13572). */
  public boolean isStaleReadRecorded() {
    return staleReadRecorded;
  }

  /** Records that the owning transaction read this page, kept by a scan, at an older version than this image's (#11590). */
  public void markReadAtAnOlderVersion() {
    readAtAnOlderVersion = true;
  }

  /** Whether the owning transaction read this page at an older version than this image's (#11590). */
  public boolean isReadAtAnOlderVersion() {
    return readAtAnOlderVersion;
  }

  /** Whether the owning transaction read record slot {@code slot} from this image (#11590). */
  public boolean isSlotRead(final int slot) {
    return slotsRead != null && slotsRead.get(slot);
  }

  /** The first slot at or after {@code fromSlot} the owning transaction read from this image, -1 when none (#11590). */
  public int nextSlotRead(final int fromSlot) {
    return slotsRead == null ? -1 : slotsRead.nextSetBit(fromSlot);
  }

  @Override
  public void updateModifiedRange(final int start, final int end) {
    checkNotPublished();
    if (start < 0 || end >= getPhysicalSize() || end < start - 1)
      throw new IllegalArgumentException(
          "Invalid update range (" + start + "-" + end + ") of page " + pageId + ": it must lie in (0-" + (getPhysicalSize()
              - 1) + ") and must not be shorter than empty");

    // #11316: a zero-length write (end == start - 1, what both callers compute for a length of 0) dirties no byte, so
    // it records nothing. Stored, the inverted interval survived to commit, where the WAL refused it as a corrupt page
    // and aborted the transaction, naming the page instead of the write. Every stored interval is thus non-empty.
    if (end < start)
      return;

    // #11394: before the bytes change, as the journal below, so a reader of the stamp never misses a write
    ++writeStamp;

    // #10346: every write passes here BEFORE it changes the bytes, so a statement that has to be taken back finds them as they were
    if (undoLog != null)
      undoLog.beforeWrite(start, end);

    if (start < slotScanEnd)
      slotScanEnd = -1;
    // Whatever the current writer did NOT declare can no longer re-derive this page (issue #5596).
    uncoveredMechanisms |= COVERAGE_ALL_MERGES & ~declaredCoverage;
    // Every mutation of a page MUST pass through here (the WAL ships only what is tracked), which is the invariant the
    // hole-free shortcut of #9483 stands on: a write path that bypassed this method would be taken for hole-free.
    if (!packedWriteInProgress)
      unpackedWrite = true;

    if (modifiedRangeCount == 0) {
      modifiedRanges[0] = start;
      modifiedRanges[1] = end;
      modifiedRangeCount = 1;
      return;
    }

    // Locate the first interval that is not entirely before this one. Adjacency counts as an overlap: two intervals
    // separated by nothing are cheaper to keep as one than to ship with a second 24-byte WAL segment header.
    int i = 0;
    while (i < modifiedRangeCount && modifiedRanges[i * 2 + 1] < start - 1)
      ++i;

    if (i == modifiedRangeCount || modifiedRanges[i * 2] > end + 1) {
      insertModifiedRange(i, start, end);
      return;
    }

    // Absorb interval i, then coalesce every following interval this write bridged over.
    if (start < modifiedRanges[i * 2])
      modifiedRanges[i * 2] = start;

    int to = Math.max(modifiedRanges[i * 2 + 1], end);
    int j = i + 1;
    while (j < modifiedRangeCount && modifiedRanges[j * 2] <= to + 1) {
      to = Math.max(to, modifiedRanges[j * 2 + 1]);
      ++j;
    }
    modifiedRanges[i * 2 + 1] = to;

    if (j > i + 1) {
      System.arraycopy(modifiedRanges, j * 2, modifiedRanges, (i + 1) * 2, (modifiedRangeCount - j) * 2);
      modifiedRangeCount -= j - i - 1;
    }
  }

  /**
   * Inserts a new interval at position {@code index}, keeping the array sorted. When the budget is exhausted the two
   * closest intervals are merged: the gap between them is the only thing that gets shipped needlessly, so merging the
   * smallest one loses the least.
   */
  private void insertModifiedRange(final int index, final int start, final int end) {
    System.arraycopy(modifiedRanges, index * 2, modifiedRanges, (index + 1) * 2, (modifiedRangeCount - index) * 2);
    modifiedRanges[index * 2] = start;
    modifiedRanges[index * 2 + 1] = end;
    ++modifiedRangeCount;

    if (modifiedRangeCount <= MAX_MODIFIED_RANGES)
      return;

    int closest = 0;
    int smallestGap = Integer.MAX_VALUE;
    for (int k = 0; k < modifiedRangeCount - 1; ++k) {
      final int gap = modifiedRanges[(k + 1) * 2] - modifiedRanges[k * 2 + 1];
      if (gap < smallestGap) {
        smallestGap = gap;
        closest = k;
      }
    }

    modifiedRanges[closest * 2 + 1] = modifiedRanges[(closest + 1) * 2 + 1];
    System.arraycopy(modifiedRanges, (closest + 2) * 2, modifiedRanges, (closest + 1) * 2,
        (modifiedRangeCount - closest - 2) * 2);
    --modifiedRangeCount;
  }

  public WALFile getWALFile() {
    return walFile.get() instanceof WALFile file ? file : null;
  }

  public void setWALFile(final WALFile WALFile) {
    this.walFile.set(WALFile);
  }

  /**
   * Attaches the WAL file the page's record was written to, unless the page already has one or its ack was already taken:
   * answers whether it did, which is whether the page now owes the file an ack.
   */
  public boolean attachWALFile(final WALFile file) {
    return walFile.compareAndSet(null, file);
  }

  /**
   * Atomically detaches the WAL file from this page, so the pending-flush ack can be released EXACTLY once
   * whichever of the racing paths (flush success, file-dropped flush branch, dropped-file batch purge) gets
   * here first. Returns {@code null} for every caller but the first.
   */
  public WALFile takeWALFile() {
    return walFile.getAndSet(WAL_ACK_TAKEN) instanceof WALFile file ? file : null;
  }

  /** Whether a WAL record of the transaction that published this page describes it, so that recovery can replay it. */
  public boolean isDescribedByWAL() {
    return describedByWAL;
  }

  public void setDescribedByWAL(final boolean describedByWAL) {
    this.describedByWAL = describedByWAL;
  }

  /** See {@link TransactionManager#awaitWALDurable(long)}: 0 when no WAL write this page depends on was pending at its publication. */
  public long getWALSyncTicket() {
    return walSyncTicket;
  }

  public void setWALSyncTicket(final long walSyncTicket) {
    this.walSyncTicket = walSyncTicket;
  }

  public void move(int startPosition, int destPosition, final int length) {
    if (length < 0)
      throw new IllegalArgumentException(
          "Cannot move a negative number of bytes in page " + pageId + " (startPosition=" + startPosition + " destPosition="
              + destPosition + " length=" + length + " pageSize=" + size + ")");
    startPosition += PAGE_HEADER_SIZE;
    destPosition += PAGE_HEADER_SIZE;
    if (length > 0)
      updateModifiedRange(Math.min(startPosition, destPosition), Math.max(startPosition, destPosition) + length - 1);
    content.move(startPosition, destPosition, length);
  }

  private void checkBoundariesOnWrite(final int start, final int length) {
    if (start < 0)
      throw new IllegalArgumentException("Invalid position " + start);

    if (start + length > getPhysicalSize())
      throw new IllegalArgumentException(
          "Cannot write outside the page space (" + (start + length) + ">" + getPhysicalSize() + ")");

    updateModifiedRange(start, start + length - 1);
  }
}
