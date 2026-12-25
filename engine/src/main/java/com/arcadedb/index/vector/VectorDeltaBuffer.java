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
package com.arcadedb.index.vector;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.index.vector.LSMVectorIndex.DeltaVectorEntry;
import com.arcadedb.utility.IntHashSet;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/**
 * The delta buffer of one {@link LSMVectorIndex}: the vectors written since its graph was last built, which every search scans
 * by brute force, with the count of the entries that still hold their payload and the heap budget those payloads are admitted
 * against.
 * <p>
 * Owned by its index and created with it. It reaches the index only through the index's methods, never its fields, and takes no
 * lock of its own: every writer holds the index write lock, which {@link #queueDeltaEntry} and
 * {@link #recountDeltaResidentPayloads} assert. The list is changed in place under that lock, and replaced, never cleared, by a
 * graph build and by the renumbering of a compaction, so a search that took it keeps reading the list it took. The payload budget
 * is a share of the heap the vector indexes of the database hold together (issue #12379).
 * <p>
 * Moved out of {@link LSMVectorIndex} unchanged (issue #15592).
 */
final class VectorDeltaBuffer {
  private final LSMVectorIndex index;

  // Delta vectors inserted since last graph build, cached in RAM for brute-force scan during search.
  // Writers (put/remove/rebuild) hold write lock; readers (search) take a volatile snapshot.
  private volatile List<DeltaVectorEntry> deltaVectors = new ArrayList<>();

  /**
   * How many entries of {@link #deltaVectors} are currently holding their payload, i.e. what the buffer costs the
   * heap. Not derivable from the buffer size, which counts entries whose payload was declined too.
   */
  private final AtomicInteger deltaResidentPayloads = new AtomicInteger();

  /**
   * What {@link #deltaResidentPayloads} costs the heap, as charged to the ledger the vector indexes of the database
   * share (issue #12379). Moves with the counter, under the same write lock, until the index stops being the
   * schema's: {@link LSMVectorIndex#releaseBackgroundResources()} and {@link LSMVectorIndex#onSuperseded()} close it.
   */
  private final VectorDeltaPayloadLedger.Account deltaPayloadAccount = new VectorDeltaPayloadLedger.Account();

  /**
   * The two terms a buffered payload is admitted against, and when they were computed.
   *
   * @param ownLimit    payloads this index may hold itself: an explicit {@code deltaCacheSize}, or
   *                    {@link Integer#MAX_VALUE} when only the heap share bounds it
   * @param sharedBytes heap the vector indexes of the database may hold in payloads together, or
   *                    {@link VectorDeltaPayloadLedger#NO_SHARED_BUDGET} when the size is explicit
   */
  private record DeltaPayloadBudget(int ownLimit, long sharedBytes, long computedAtMs) {
  }

  /** Cached answer of {@link #computeDeltaPayloadBudget}. */
  private volatile DeltaPayloadBudget deltaPayloadBudget;

  /** How long a computed delta payload budget is reused before the heap is measured again. */
  private static final long DELTA_PAYLOAD_CAPACITY_TTL_MS = 1_000L;

  VectorDeltaBuffer(final LSMVectorIndex index) {
    this.index = index;
  }

  /**
   * Appends the entries the buffer does not already hold and whose vector is still the record's. <b>The caller must hold
   * {@link LSMVectorIndex#lock}'s write lock.</b>
   * <p>
   * The membership test is made against the buffer as it stands NOW, not only against a snapshot taken before the
   * unlocked read that produced {@code entries}: a concurrent {@code put()} could have queued one of these ids
   * meanwhile, and queuing it twice would score the same vector twice in every delta scan (issue #6772).
   * <p>
   * So is the liveness test (issue #15782): a re-embed or a delete that committed after the read has tombstoned the id and
   * dropped what the buffer held for the record, and queuing the entry would put the superseded payload back. The delta scan
   * skips it only while the location index remembers the tombstone, which the next rebuild forgets when it publishes the ids
   * its pages call live. Live rather than not tombstoned, for the same reason and because an aborted commit forgets the ids it
   * was given without a tombstone.
   *
   * @return how many entries were actually added
   */
  int appendToDeltaBuffer(final List<DeltaVectorEntry> entries) {
    if (entries.isEmpty())
      return 0;

    // Sized in TABLE SLOTS, not elements: IntHashSet resizes at a 0.75 load factor, so handing it the element
    // count alone would guarantee one rehash of the whole table on the way in.
    final IntHashSet queued = new IntHashSet((deltaVectors.size() + entries.size()) * 4 / 3 + 1);
    for (final DeltaVectorEntry entry : deltaVectors)
      queued.add(entry.vectorId);

    final VectorLocationIndex locations = index.vectorIndex();
    int added = 0;
    for (final DeltaVectorEntry entry : entries)
      if (locations.isLocationOf(entry.vectorId, entry.rid) && queued.add(entry.vectorId)) {
        queueDeltaEntry(entry);
        added++;
      }
    return added;
  }

  /**
   * Appends one entry to the delta buffer, dropping its payload when the buffer's heap budget cannot afford to
   * keep it (issue #7357), and charging the accounting for what it actually kept.
   * <b>The caller must hold {@link LSMVectorIndex#lock}'s write lock</b>, which is what makes the read-then-increment below
   * safe: every path that queues an entry already holds it, and every path that drains the buffer takes it too.
   * <p>
   * The single door in, and the single place the budget is applied. It was briefly two - a {@code
   * retainDeltaPayload()} consulted by {@code put()}/{@code putBatch()} before constructing the entry, plus this
   * counting the result - and the split had a hole in it (PR #7360 review): {@link VectorGraphLoader#readDeltaEntriesFor} builds
   * entries with full payloads for the two paths that RE-QUEUE vectors rather than write them, the stale prefix's
   * gap ({@link LSMVectorIndex#reuseStalePrefixGraph}) and the unreachable-ordinal re-queue, and neither went past the gate. The
   * gap is "everything written since the persisted graph was built", which on a session reopened after an
   * interrupted load is the whole load - so the one arrival that most needed the bound was the one exempt from it.
   * A budget enforced at the door cannot be walked around by a producer added later.
   * <p>
   * Declining is always safe and never loses a vector: every entry reaching here has its vector on disk already -
   * {@code put()} persists before it queues, and a re-queued entry was read off the pages to begin with - so
   * {@link LSMVectorIndex#deltaVectorOf} can read it again. The cost of declining is a page read per scored entry per query,
   * which is why the budget is heap-relative rather than a flat count: an index whose whole buffer fits keeps
   * behaving exactly as it did before this existed.
   *
   * @param entry the entry to append
   */
  void queueDeltaEntry(final DeltaVectorEntry entry) {
    // Asserted rather than merely documented: the invariant is invisible from the call site, and a future caller
    // that appends without the lock would not fail here - it would corrupt the accounting quietly, which is the
    // kind of bug this counter exists to prevent (PR #7360 review).
    //
    // An assertion and not a hard check because this runs once per written record, and because the audience for it
    // is the test suite rather than production: Surefire sets enableAssertions by default, so every `mvn test` run
    // of this repository executes with -ea and a caller added without the lock trips here before it can ship. A
    // production JVM without -ea would not, which is the accepted trade - the alternative is a lock-state read on
    // the hot path of every insert, to guard against a mistake that only a code change can introduce.
    assert index.isWriteLockedByCurrentThread() : "queueDeltaEntry() without the write lock";

    // A vector this index cannot score stays out of the buffer as the graph build leaves it out of the graph (issue #11635): the
    // float cosine scores a squared norm below 2^-63 as -Infinity, so the vector would be the nearest to every query
    if (entry.vector != null && index.isUnscorable(entry.vector))
      return;

    DeltaVectorEntry queued = entry;
    if (entry.vector != null && !admitDeltaPayload())
      // Re-wrapped rather than mutated, so the entry stays immutable and safe to publish to the lock-free readers
      // of the buffer. Allocated only on the over-budget path, where it replaces a `dimensions * 4` byte retention
      // with a 32-byte object - the trade is decisively in its favour exactly when it is made.
      queued = new DeltaVectorEntry(entry.vectorId, entry.rid, null);

    deltaVectors.add(queued);
    if (queued.vector != null)
      // Already charged to the ledger by admitDeltaPayload()
      deltaResidentPayloads.incrementAndGet();
  }

  /**
   * Whether one more buffered payload may stay on the heap: this index is under its own limit, and the room is
   * reserved in the ledger the vector indexes of the database share (issue #12379). Reserving, rather than comparing
   * against a figure computed a moment ago, is what makes the heap share a bound on all of them together: the room
   * that is left is handed out once, however many indexes are filling at the same time.
   * <b>The caller must hold {@link LSMVectorIndex#lock}'s write lock.</b>
   */
  private boolean admitDeltaPayload() {
    final DeltaPayloadBudget budget = deltaPayloadBudget();
    if (deltaResidentPayloads.get() >= budget.ownLimit)
      return false;
    return deltaPayloadAccount.tryCharge(deltaPayloadLedger(), VectorHeapBudget.bytesPerCachedVector(index.getMetadata().dimensions),
        budget.sharedBytes);
  }

  /**
   * Records that {@code payloads} buffered payloads were added (positive) or left (negative) without going through
   * {@link #queueDeltaEntry}, and charges the shared ledger accordingly. Unconditional: an entry put back was
   * admitted before, and one that left frees its room. <b>The caller must hold {@link LSMVectorIndex#lock}'s write lock.</b>
   */
  void deltaResidentPayloadsChanged(final int payloads) {
    chargeDeltaResidentPayloads(deltaResidentPayloads.addAndGet(payloads));
  }

  /**
   * Recomputes {@link #deltaResidentPayloads} from the buffer, after a rebuild has replaced it wholesale.
   * <b>The caller must hold {@link LSMVectorIndex#lock}'s write lock.</b>
   */
  void recountDeltaResidentPayloads() {
    assert index.isWriteLockedByCurrentThread() : "recountDeltaResidentPayloads() without the write lock";
    int resident = 0;
    for (final DeltaVectorEntry e : deltaVectors)
      if (e.vector != null)
        resident++;
    deltaResidentPayloads.set(resident);
    chargeDeltaResidentPayloads(resident);
  }

  private void chargeDeltaResidentPayloads(final int resident) {
    deltaPayloadAccount.set(deltaPayloadLedger(), resident * VectorHeapBudget.bytesPerCachedVector(index.getMetadata().dimensions));
  }

  /** The ledger the vector indexes of this index's database charge their buffered payloads to (issue #12379). */
  private VectorDeltaPayloadLedger deltaPayloadLedger() {
    // Not through getSchema(), which refuses a closed or fenced database: a rebuild that finishes while the database
    // closes still recounts its buffer, and the statistics are read after the close
    return ((LocalDatabase) index.getDatabase().getEmbedded()).getVectorDeltaPayloadLedger();
  }

  /**
   * The terms a buffered payload is admitted against, cached for {@value #DELTA_PAYLOAD_CAPACITY_TTL_MS} ms.
   * <p>
   * Re-measuring the heap on every insert is not affordable on a path that runs once per written record, and
   * caching it forever is not correct either - the budget has to fall when a rebuild starts holding the old
   * graph alongside the new one, which is precisely when the buffer must stop growing. A one-second window is
   * short next to how long it takes an ingest to fill a budget and long next to the cost of measuring it.
   * <p>
   * Only the BUDGET is cached. What the indexes already hold of it is read from the ledger at every admission, so the
   * window delays noticing that the heap shrank and nothing else (issue #12379).
   */
  private DeltaPayloadBudget deltaPayloadBudget() {
    final long now = System.currentTimeMillis();
    final DeltaPayloadBudget cached = deltaPayloadBudget;
    if (cached != null && now - cached.computedAtMs < DELTA_PAYLOAD_CAPACITY_TTL_MS)
      return cached;

    final DeltaPayloadBudget computed = computeDeltaPayloadBudget(VectorHeapBudget.maxHeapBytes(),
        availableHeapNetOfVectorCaches(VectorHeapBudget.availableHeapBytes()), now);
    deltaPayloadBudget = computed;
    return computed;
  }

  /**
   * The available-heap reading less what the database's search caches and the caches of its running graph builds, this
   * index's own included, plan on (issue #12544): the heap the delta payloads may size their budget against. Both kinds of
   * cache take their room at once and show in the reading only after a collection of the old generation, so a budget taken
   * of the raw reading planned on bytes they had just taken. A database that is closed or fenced refuses the walk over its
   * schema: the statistics still read this budget there, and are answered the raw reading, as before.
   *
   * @param availableHeap the heap available now, as {@link VectorHeapBudget#availableHeapBytes()} reads it
   *
   * @return the bytes, never negative
   */
  long availableHeapNetOfVectorCaches(final long availableHeap) {
    try {
      return Math.max(0L, availableHeap - index.searchCaches().searchCachesPlannedBytes() - index.graphBuildCachesPlannedBytes(true));
    } catch (final DatabaseIsClosedException | DatabaseOperationException e) {
      return availableHeap;
    }
  }

  /**
   * Computes what bounds the payloads this index's delta buffer keeps on the heap.
   * <p>
   * An explicit {@code arcadedb.vectorIndex.deltaCacheSize} wins, with a negative value meaning "keep every
   * payload" - the behaviour before issue #7357, kept reachable because an index whose ingest is bounded by
   * something else pays a page read per scored entry for a bound it does not need. An explicit size is a number of
   * vectors PER INDEX, as it is documented, and no heap share applies to it. Otherwise the budget is the
   * configured share of the heap ceiling, capped at what is currently available: the same arithmetic and the same
   * denominator {@link LSMVectorIndex#computeGraphBuildCacheCapacity} uses.
   * <p>
   * Sharing the denominator with the build cache is NOT a reservation, and nothing here should be read as one (PR
   * #7360 review): this cache and the build cache each take their percent of the same {@code availableHeapBytes()}
   * reading, so within one TTL window both can size themselves against heap the other is about to take. What makes
   * it converge is that a payload kept here becomes live heap, which lowers the next reading for both. The percents
   * are a margin against that lag, not a partition of the heap - which is why the default is a modest 10 and why the
   * ceiling that matters is the one an operator sets when they know what else is running. What the search caches and a
   * running build's cache PLAN on, though, is known, and {@link #deltaPayloadBudget()} takes it off the reading it passes
   * here (issue #12544, {@link #availableHeapNetOfVectorCaches(long)}): those caches take their room in one go, and the
   * reading shows it only after a collection of the old generation.
   * <p>
   * <b>The heap share is the database's, not the index's (issue #12379).</b> A type has one vector index per bucket,
   * so a schema with a few vector properties on bucketed types has dozens of them, and each one used to plan on the
   * whole percent for itself: 66 indexes of a 3 GB heap could keep payloads worth several times the heap, and an
   * ingest that outran the serialized rebuilds filled it. Among the vector indexes of one database it IS a
   * reservation: each payload is admitted by {@link #admitDeltaPayload()} against the bytes they hold together
   * ({@link VectorDeltaPayloadLedger}), so the percent bounds them all whatever their number. Two databases of one JVM
   * still take their share each.
   *
   * @param maxHeap       the heap ceiling to size against
   * @param availableHeap the heap currently free, which caps the heap share
   */
  private DeltaPayloadBudget computeDeltaPayloadBudget(final long maxHeap, final long availableHeap, final long now) {
    final ContextConfiguration configuration = index.getDatabase().getConfiguration();

    final int configured = configuration.getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_DELTA_CACHE_SIZE);
    if (configured < 0)
      return new DeltaPayloadBudget(Integer.MAX_VALUE, VectorDeltaPayloadLedger.NO_SHARED_BUDGET, now);
    if (configured > 0)
      return new DeltaPayloadBudget(configured, VectorDeltaPayloadLedger.NO_SHARED_BUDGET, now);

    final int heapPercent = configuration.getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_DELTA_CACHE_MAX_HEAP_PERCENT);
    if (heapPercent <= 0)
      return new DeltaPayloadBudget(0, 0L, now);

    return new DeltaPayloadBudget(Integer.MAX_VALUE, VectorHeapBudget.buildCacheBudgetBytes(heapPercent, maxHeap, availableHeap),
        now);
  }

  /**
   * How many payloads this index's buffer may hold as things stand: its explicit size, or what it holds plus the
   * room the vector indexes of the database have left in their shared heap budget (issue #12379). A reading for the
   * statistics and for the budget of a transaction's overlay; a payload is admitted by {@link #admitDeltaPayload()},
   * which reserves the room rather than comparing against this.
   *
   * @return the capacity, {@code 0} when nothing may be cached, {@link Integer#MAX_VALUE} when caching is unbounded
   */
  int deltaPayloadCapacity() {
    return deltaPayloadCapacity(deltaPayloadBudget());
  }

  /**
   * Same answer as {@link #deltaPayloadCapacity()}, with the heap figures supplied so a test can pin the
   * auto-sizing branch instead of relying on whatever the live JVM happens to have free (PR #7360 review).
   * <p>
   * The auto-sized branch is what an installation that never touches either new setting gets, so it is the one
   * that most needs pinning - and it is the only one of the three whose answer a test cannot otherwise predict.
   * Package-private and mirroring
   * {@link VectorHeapBudget#buildCacheBudgetBytes(int, long, long)}'s existing seam rather than inventing a new
   * shape for it.
   *
   * @param maxHeap       the heap ceiling to size against
   * @param availableHeap the heap currently free, which caps the answer
   *
   * @return the capacity, never negative
   */
  int computeDeltaPayloadCapacity(final long maxHeap, final long availableHeap) {
    return deltaPayloadCapacity(computeDeltaPayloadBudget(maxHeap, availableHeap, 0L));
  }

  /**
   * Pins the heap figures the delta payload budget is sized against, until the index is closed, so a test can fill a
   * budget of a few vectors through the write path instead of one sized by the JVM it happens to run in.
   */
  void pinDeltaPayloadHeapForTest(final long maxHeap, final long availableHeap) {
    // Stamped at the end of time, so the cached answer never ages out
    deltaPayloadBudget = computeDeltaPayloadBudget(maxHeap, availableHeap, Long.MAX_VALUE);
  }

  private int deltaPayloadCapacity(final DeltaPayloadBudget budget) {
    if (budget.sharedBytes == VectorDeltaPayloadLedger.NO_SHARED_BUDGET)
      return budget.ownLimit;

    // What the OTHER vector indexes of the database hold is charged first: the rest is this index's to fill
    final long heldByOthers = Math.max(0L, deltaPayloadLedger().bytes() - deltaPayloadAccount.charged());
    final long affordable = Math.max(0L, budget.sharedBytes - heldByOthers)
        / VectorHeapBudget.bytesPerCachedVector(index.getMetadata().dimensions);
    return (int) Math.min(affordable, Math.min(budget.ownLimit, Integer.MAX_VALUE / 2));
  }

  /** The buffer itself, never a copy: one volatile read. A search reads it under the index read lock. */
  List<DeltaVectorEntry> deltaEntries() {
    return deltaVectors;
  }

  /** How many entries the buffer holds. */
  int deltaSize() {
    return deltaVectors.size();
  }

  /** Whether the buffer holds no entry. */
  boolean isDeltaEmpty() {
    return deltaVectors.isEmpty();
  }

  /** The vector ids the buffer holds. <b>The caller holds the index read or write lock.</b> */
  IntHashSet queuedDeltaVectorIds() {
    // Sized in TABLE SLOTS, not elements: IntHashSet resizes at a 0.75 load factor, so handing it the
    // element count alone would guarantee one rehash of the whole table on the way in.
    final IntHashSet alreadyQueued = new IntHashSet(deltaVectors.size() * 4 / 3 + 1);
    for (final DeltaVectorEntry entry : deltaVectors)
      alreadyQueued.add(entry.vectorId);
    return alreadyQueued;
  }

  /**
   * Removes the entries {@code filter} accepts. The caller counts the payloads it releases inside its filter and gives them
   * back with {@link #deltaResidentPayloadsChanged(int)}. <b>The caller holds the index write lock.</b>
   */
  boolean removeDeltaEntriesIf(final Predicate<DeltaVectorEntry> filter) {
    return deltaVectors.removeIf(filter);
  }

  /**
   * Puts an entry back as it was, without the payload budget: an entry put back was admitted before, so re-applying the budget
   * could only strip a payload the buffer had already accounted for. <b>The caller holds the index write lock.</b>
   */
  void addDeltaEntryAsIs(final DeltaVectorEntry entry) {
    deltaVectors.add(entry);
  }

  /** Publishes {@code survivors} as the buffer and recounts its payloads. <b>The caller holds the index write lock.</b> */
  void replaceDeltaEntries(final List<DeltaVectorEntry> survivors) {
    this.deltaVectors = survivors;
    recountDeltaResidentPayloads();
  }

  /**
   * Replaces the buffer by its entries renumbered to the ids a compaction just reissued, dropping those whose vector is gone.
   * <b>The caller holds the index write lock.</b>
   */
  void renumberDeltaEntries(final int[] oldVectorIds) {
    final List<DeltaVectorEntry> renumberedDelta = new ArrayList<>(deltaVectors.size());
    for (final DeltaVectorEntry entry : deltaVectors) {
      final int newId = Arrays.binarySearch(oldVectorIds, entry.vectorId);
      if (newId >= 0)
        renumberedDelta.add(new DeltaVectorEntry(newId, entry.rid, entry.vector));
    }
    deltaVectors = renumberedDelta;
    recountDeltaResidentPayloads();
  }

  /** Takes the entry of {@code vectorId} out of the buffer, or null. <b>The caller holds the index write lock.</b> */
  DeltaVectorEntry takeDeltaEntry(final int vectorId) {
    for (final DeltaVectorEntry entry : deltaVectors)
      if (entry.vectorId == vectorId) {
        deltaVectors.remove(entry);
        if (entry.vector != null)
          deltaResidentPayloadsChanged(-1);
        return entry;
      }
    return null;
  }

  /** Puts the buffer's entries of {@link LSMVectorIndex#getStats()}. */
  void populateDeltaStats(final Map<String, Long> stats) {
    // Delta vectors cached in RAM for brute-force scan between rebuilds
    stats.put("deltaVectorsCount", (long) deltaVectors.size());
    // What the buffer costs the heap, as opposed to how many entries it holds: the two diverge once ingest
    // outruns the rebuilds and the payload budget starts declining vectors (issue #7357).
    stats.put("deltaResidentVectors", (long) deltaResidentPayloads.get());
    stats.put("deltaResidentVectorsCapacity", (long) deltaPayloadCapacity());
  }

  /** Stops charging this index's buffered payloads to the database's share of the heap. */
  void closeDeltaPayloadAccount() {
    deltaPayloadAccount.close();
  }
}
