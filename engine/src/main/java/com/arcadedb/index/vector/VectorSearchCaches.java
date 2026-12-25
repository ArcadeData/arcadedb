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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.LSMVectorIndexMetadata;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The search caches of one {@link LSMVectorIndex}: the cache of materialized vectors, the one-bit codes of a BINARY index, their
 * sizing against the heap budget the caches of all the database's vector indexes share, and the pool of graph searchers every
 * search on the index borrows from.
 * <p>
 * Owned by its index and created with it. It reaches the index only through the index's methods, never its fields. Its sizing
 * lock, {@link #SEARCH_CACHE_SIZING_LOCK}, is one lock for the whole JVM (issue #12391): a graph build sizes its own cache under
 * it too, so a build and a search cache are never planned on the same reading of the heap.
 * <p>
 * Moved out of {@link LSMVectorIndex} unchanged (issue #15592).
 */
final class VectorSearchCaches {
  // What the shared budget of the automatically sized search caches always grants the database's first cache (issues #5412 and
  // #12391); a later cache needs only MIN_SEARCH_CACHE_SLOTS of what is left (issue #13260). It is a budget figure, no longer
  // what an index plans on (see MIN_SEARCH_CACHE_SLOTS). At 768 dimensions this is ~25MB, small enough to never matter and
  // large enough that a small index is fully resident from the first query.
  private static final int MIN_SEARCH_CACHE_SIZE = 8_192;
  // Smallest capacity a search cache is given, whatever the budget would afford (perf, issue #13242): the cache of an
  // index plans on the vector ids that index holds, rounded up to a power of two, and never on MIN_SEARCH_CACHE_SIZE. A type
  // has one vector index per bucket (16 in the deployments that pick the hot types' bucket count), so a floor of 8,192 slots
  // planned 33 MB per bucket index at 1024 dimensions for indexes holding a few hundred vectors, and the shared budget was gone
  // before the last indexes were asked: their searches then read every vector from the graph file, one float[] each.
  // The price is that a growing index passes through 1,024, 2,048, 4,096 and 8,192 slots instead of starting at 8,192, and every
  // growth starts the cache empty: O(log n) times over the index's life, and at most that many page reads once per step.
  // It is also the smallest remainder the shared budget hands to a cache past the first (issue #13260).
  private static final int MIN_SEARCH_CACHE_SLOTS = 1_024;
  // Taken by every search cache that grows, in every index (issue #12391): the budget its size is read from is shared by the
  // caches of all the database's vector indexes, so it is read and taken in one step. Sizing is rare - a cache grows
  // O(log n) times over its index's life - and searches on a cache that covers its range never take it.
  static final Object SEARCH_CACHE_SIZING_LOCK = new Object();
  // How long a cache that could not grow for want of budget is not asked again (issue #12391). Every search of an index
  // with no room would otherwise read the heap and walk the schema's indexes to be told the same thing, once per bucket
  // index per query. A cache that is late to grow by this much has lost nothing: it only ever speeds a search up.
  private static final long SEARCH_CACHE_DECLINE_NANOS = TimeUnit.SECONDS.toNanos(1);

  // Index-scoped cache of materialized vectors, shared by every search on this index (issue #5412).
  // Beam search resolves one vector per distance evaluation; before this cache lived at index scope, each
  // query built its own 1024-entry map and discarded it on completion, so every query paid a full record
  // read (or quantized page read) per hop even when repeating the very same query. Flat storage scored in place
  // (issue #11003): no object per vector, and a walk asks it for a similarity rather than for a vector.
  private volatile FlatVectorCache searchVectorCache;
  // The one-bit codes a BINARY index scores its searches on (issue #10968), keyed by vector id like searchVectorCache
  // and cleared, evicted and released wherever that one is. Null for every other quantization.
  private volatile BinaryCodeCache searchBinaryCodes;
  // System.nanoTime() of the last time the vector cache / the BINARY codes were refused room by the shared budget, 0 for
  // never (issue #12391). Read and written without a lock: a stale answer only delays or repeats a sizing decision.
  private volatile long searchVectorCacheDeclinedAt;
  private volatile long searchBinaryCodesDeclinedAt;

  // Index-scoped pool of JVector graph searchers, reused across queries (issue #5413). Allocating a searcher per
  // query made its scratch state (the growable candidate heap above all) the largest single source of garbage on
  // a dense-search workload, and the young-GC frequency that produced was what set the query tail latency.
  private volatile GraphSearcherPool searcherPool;
  private final    Object            searcherPoolLock = new Object();

  private final LSMVectorIndex index;

  VectorSearchCaches(final LSMVectorIndex index) {
    this.index = index;
  }

  /** The cache of materialized vectors as it stands, WITHOUT sizing or creating it: one volatile read. */
  FlatVectorCache vectorCacheHeld() {
    return searchVectorCache;
  }

  /** The one-bit codes of a BINARY index as they stand, WITHOUT sizing or creating them: one volatile read. */
  BinaryCodeCache binaryCodesHeld() {
    return searchBinaryCodes;
  }

  /** Empties both search caches, keeping them allocated. Called when the vector ids are published again. */
  void clearSearchCaches() {
    final FlatVectorCache staleCache = searchVectorCache;
    if (staleCache != null)
      staleCache.clear();
    final BinaryCodeCache staleCodes = searchBinaryCodes;
    if (staleCodes != null)
      staleCodes.clear();
  }

  /** Drops both search caches and the pooled graph searchers, so none of them pins the heap. */
  void releaseSearchCaches() {
    searchVectorCache = null;
    searchBinaryCodes = null;
    releasePooledSearchers();
  }

  /** Puts the search caches' and the searcher pool's entries of {@link LSMVectorIndex#getStats()}. */
  void populateSearchCacheStats(final Map<String, Long> stats) {
    // Index-scoped search cache shared by every query (issue #5412), and the only authority on the vector cache
    // counters. A hit ratio well below 1 on a steady workload means the working set does not fit: raise
    // arcadedb.vectorIndex.searchCacheSize. The counters are striped per thread and so are approximate under
    // concurrency - see VectorCache for why they cannot be atomic (issue #5577).
    final FlatVectorCache searchCache = searchVectorCache;
    stats.put("searchVectorCacheCapacity", searchCache != null ? (long) searchCache.capacity() : 0L);
    // The one-bit codes a BINARY index scores its searches on (issue #10968): 0 for every other quantization
    final BinaryCodeCache searchCodes = searchBinaryCodes;
    stats.put("searchBinaryCodeCacheCapacity", searchCodes != null ? (long) searchCodes.capacity() : 0L);
    final GraphSearcherPool searchers = searcherPool;
    stats.put("pooledGraphSearchers", searchers != null ? (long) searchers.size() : 0L);
    stats.put("vectorCacheHits", searchCache != null ? searchCache.getHits() : 0L);
    stats.put("vectorCacheMisses", searchCache != null ? searchCache.getMisses() : 0L);
  }

  /**
   * Returns the cache of materialized vectors shared by every search on this index (issue #5412), growing it
   * when the corpus has outgrown the current capacity. Capacity only ever moves in powers of two, so a growing
   * index reallocates O(log n) times over its whole lifetime.
   *
   * @return the shared cache, or {@code null} when caching is disabled by configuration
   */
  FlatVectorCache getSearchVectorCache() {
    return getSearchVectorCache(VectorHeapBudget::availableHeapBytes);
  }

  /**
   * {@link #getSearchVectorCache()} against the heap reading the caller supplies, so a test can pin it.
   *
   * @param availableHeap read only when the cache may grow, as {@link VectorHeapBudget#availableHeapBytes()}
   */
  FlatVectorCache getSearchVectorCache(final LongSupplier availableHeap) {
    final LSMVectorIndexMetadata metadata = index.getMetadata();
    final FlatVectorCache cache = searchVectorCache;
    final int wanted = searchCacheCapacity(FlatVectorCache.bytesPerVector(metadata.dimensions), FlatVectorCache.MAX_CAPACITY,
        cache != null ? cache.capacity() : 0, false, availableHeap);
    if (wanted <= 0)
      return null;

    if (cache != null && cache.capacity() >= wanted)
      return cache;

    // Decided again under the lock every sizing takes (issue #12391): two indexes growing at once each read a budget the
    // other was about to take, and both caches went past it
    synchronized (SEARCH_CACHE_SIZING_LOCK) {
      final FlatVectorCache current = searchVectorCache;
      final int decided = searchCacheCapacity(FlatVectorCache.bytesPerVector(metadata.dimensions),
          FlatVectorCache.MAX_CAPACITY, current != null ? current.capacity() : 0, false, availableHeap);
      if (decided <= 0)
        return current;
      if (current != null && current.capacity() >= decided)
        return current;
      final FlatVectorCache grown = new FlatVectorCache(metadata.dimensions, decided);
      searchVectorCache = grown;
      return grown;
    }
  }

  /**
   * Drops {@code vectorId} from both search caches: the materialized vectors and the BINARY codes (issue #10968). Called
   * wherever a vector stops existing, so neither cache pins it.
   */
  void evictFromSearchCaches(final int vectorId) {
    final FlatVectorCache cache = searchVectorCache;
    if (cache != null)
      cache.remove(vectorId);
    final BinaryCodeCache codes = searchBinaryCodes;
    if (codes != null)
      codes.remove(vectorId);
  }

  /**
   * Returns the one-bit codes shared by every search on a BINARY index (issue #10968), growing them when the vector ids
   * have outgrown the current capacity, the way {@link #getSearchVectorCache} grows its cache.
   *
   * @return the shared codes, or {@code null} when the index is not BINARY or caching is disabled by configuration, in
   * which case every search reads the codes it scores from the pages
   */
  BinaryCodeCache getSearchBinaryCodes() {
    return getSearchBinaryCodes(VectorHeapBudget::availableHeapBytes);
  }

  /**
   * {@link #getSearchBinaryCodes()} against the heap reading the caller supplies, so a test can pin it.
   *
   * @param availableHeap read only when the codes may grow, as {@link VectorHeapBudget#availableHeapBytes()}
   */
  BinaryCodeCache getSearchBinaryCodes(final LongSupplier availableHeap) {
    final LSMVectorIndexMetadata metadata = index.getMetadata();
    if (metadata.quantizationType != VectorQuantizationType.BINARY)
      return null;
    final BinaryCodeCache codes = searchBinaryCodes;
    final int wanted = searchCacheCapacity(BinaryCodeCache.bytesPerCode(metadata.dimensions),
        BinaryCodeCache.maxCapacity(metadata.dimensions), codes != null ? codes.capacity() : 0, true, availableHeap);
    if (wanted <= 0)
      return null;

    if (codes != null && codes.capacity() >= wanted)
      return codes;

    synchronized (SEARCH_CACHE_SIZING_LOCK) {
      final BinaryCodeCache current = searchBinaryCodes;
      final int decided = searchCacheCapacity(BinaryCodeCache.bytesPerCode(metadata.dimensions),
          BinaryCodeCache.maxCapacity(metadata.dimensions), current != null ? current.capacity() : 0, true, availableHeap);
      if (decided <= 0)
        return current;
      if (current != null && current.capacity() >= decided)
        return current;
      final BinaryCodeCache grown = new BinaryCodeCache(metadata.dimensions, decided);
      searchBinaryCodes = grown;
      return grown;
    }
  }

  /**
   * How many entries a search cache addressed by vector id holds - the vectors of {@link #getSearchVectorCache} and the
   * BINARY codes of {@link #getSearchBinaryCodes} - and the only place both are sized.
   * <p>
   * An explicit {@code arcadedb.vectorIndex.searchCacheSize} wins. Otherwise the cache is sized to hold the whole corpus -
   * which is the point: a working set that fits never touches disk again - but capped at the configured share of the heap
   * actually AVAILABLE (issue #6503, see {@link VectorHeapBudget}) so a corpus larger than RAM degrades to eviction instead of
   * OOM. The cache only ever grows, so a reading taken while the heap is tight simply declines to grow it further rather than
   * shrinking what is already there.
   * <p>
   * <b>The share is the database's, not the index's (issue #12391).</b> A type has one vector index per bucket, and each
   * of them used to plan on the whole percent of what was free when it grew: 48 caches of a 3 GB heap held 2.1 GB and had
   * planned on 3.4 GB, and the heap ran out. See {@link #affordableSearchCacheEntries(int, long, long, boolean)} for the
   * rule. A cache grows only under one JVM-wide lock, where the budget is read again: sizing happens O(log n) times over an
   * index's life, and two indexes deciding at once each took the room the other was about to.
   * <p>
   * The corpus is the vector ID range rather than the live count: both caches are direct-mapped by id (issues #10968 and
   * #11003), so a capacity at least the range is what keeps every vector in a slot of its own, and a deleted id keeps its
   * place in the range (the plan on the live count was measured and left: with the range 1.4 times the live count, 30% of the
   * lookups missed whatever the budget, issue #13260). See {@link #searchCacheCapacity(long, long, int)} for the rule.
   * <p>
   * This runs on every search, and the heap reading polls every memory pool of the JVM. A cache that already has a slot for
   * every vector id cannot grow, so it is answered without the reading, and so is one the budget refused less than a second
   * ago (issue #12391): both the reading and the walk over the database's indexes are paid again only after that.
   *
   * @param bytesPerEntry   heap one entry costs
   * @param maxCapacity     the most entries the cache can hold: a capacity asked past it would never be reached, and the
   *                        cache rebuilt on every search for it
   * @param currentCapacity capacity of the cache the index holds, 0 for none
   * @param sizingCodes     whether the cache sized is the BINARY codes rather than the vectors
   *
   * @return the number of entries to hold, or 0 when caching is disabled
   */
  private int searchCacheCapacity(final long bytesPerEntry, final int maxCapacity, final int currentCapacity,
      final boolean sizingCodes, final LongSupplier availableHeap) {
    final int configured = index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_SIZE);
    if (configured < 0)
      return 0;
    if (configured > 0)
      return Math.min(configured, maxCapacity);

    final int heapPercent = index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT);
    if (heapPercent <= 0)
      return 0;

    final long idRange = Math.max(MIN_SEARCH_CACHE_SLOTS, Math.max(index.nextIdValue(), index.vectorIndex().size()));
    if (currentCapacity >= idRange)
      return currentCapacity;

    // Refused room a moment ago: the answer is the same until the budget moves, and moving it takes a collection or another
    // index's cache going away. This is what an index left with no cache pays on every search, so it costs neither the
    // heap reading nor the walk over the schema's indexes
    final long declinedAt = sizingCodes ? searchBinaryCodesDeclinedAt : searchVectorCacheDeclinedAt;
    if (declinedAt != 0L && System.nanoTime() - declinedAt < SEARCH_CACHE_DECLINE_NANOS)
      return currentCapacity;

    final long affordable = affordableSearchCacheEntries(heapPercent, bytesPerEntry, availableHeap.getAsLong(), sizingCodes);
    final int capacity = searchCacheCapacity(idRange, Math.min(affordable, maxCapacity), currentCapacity);
    if (capacity <= currentCapacity) {
      // A range the cache does not cover and no room to grow it: what the budget, or the most the cache can hold, allows
      final long nanoTime = System.nanoTime();
      // 0 is "never", and the clock has an arbitrary origin: it may read 0, or be negative
      final long now = nanoTime != 0L ? nanoTime : 1L;
      if (sizingCodes)
        searchBinaryCodesDeclinedAt = now;
      else
        searchVectorCacheDeclinedAt = now;
    }
    return capacity;
  }

  /**
   * How many entries one search cache of this index may plan on, given what every other search cache of the database's
   * vector indexes already plans on (issue #12391), the other cache of this same index included: a BINARY index holds both
   * the vectors and the codes.
   * <p>
   * The percent applies to the heap available now, and what the others plan on - their whole capacity, filled or not, since
   * a cache fills up to it without asking again - is charged against it first. Together the caches therefore never plan on
   * more than the percent, however many indexes the schema has. What the others already hold is NOT credited back to the
   * available heap: the reading is the one of the last collection, and a cache filled since then is in neither it nor any
   * other figure this method can trust, so a credit would count it twice. The filled part of the others' caches is thus
   * charged twice instead - once as missing from the available heap, once in their plan - which errs toward smaller caches.
   * <p>
   * The cache of a graph build running on any vector index of the database is charged the same way (issue #12544): the build
   * sizes it against what the search caches leave ({@link #availableHeapNetOfSearchCaches(long)}) and preloads it at once, and
   * a search cache sized next to it used to plan on the very bytes the build had just taken. A database with a build running
   * therefore has no "first cache" either: the floor below applies only when nothing else plans on the budget.
   * <p>
   * {@code MIN_SEARCH_CACHE_SIZE} is the room the database's first cache is always granted by the budget, so that a small
   * index is still fully resident from its first query on a small heap. It is a budget figure and no longer what an index plans
   * on (issue #13242): the capacity an index is given is the range of its own vector ids rounded up to a power of two
   * ({@code MIN_SEARCH_CACHE_SLOTS} at least, 1,024), cut to that room. A small index therefore plans on a small cache, even as
   * the first of the database, and a type of small bucket indexes no longer spends the budget on the floor. Past the first, an
   * index gets what the shared budget leaves, and none when it leaves less than {@code MIN_SEARCH_CACHE_SLOTS} entries: its
   * searches read the vectors from the pages.
   * <p>
   * <b>The fair share (issue #13260).</b> Caches are sized one at a time, in the order their indexes are first searched, so the
   * first ones used to take their whole plan and the last ones found the budget gone (two types of 16 bucket indexes: all 16 of
   * the second had no cache). A cache is therefore planned at most at its level of the water-filling of the budget over the caches
   * of every index that holds vectors ({@link #fairShareBytes}): an index that wants less than the level keeps all it wants, the
   * others are cut to the level, so the plans scale down together. Every index that holds vectors and has no cache yet is also owed
   * the smallest plan before an index takes more than that of what is left, as the heap reading falls while the caches fill.
   * <p>
   * What an index wants is the range of its vector ids rounded up to a power of two. The locations of an index that is not loaded
   * are not read to count them: a sibling bucket of this index's own type, which the search under way is about to load, wants the
   * whole budget, so that a reopened type is divided evenly; any other counts at the smallest plan, because nothing says it will
   * be searched, and the whole budget would cap every other cache for as long as it stays idle.
   * <p>
   * Known limit: a cache is never shrunk, so what an index already holds above the level stays charged to the others, which are
   * cut to what is left (the smallest plan owed to an index apart). The walk is paid only when a cache is sized or grown, see
   * {@link #searchCacheCapacity(long, int, int, boolean, LongSupplier)}.
   * <p>
   * The share is the database's, and only the database's: the walk sees the caches of this schema, while the heap reading is
   * the JVM's. The caches of another database in the same JVM reach this budget only once they are filled and a collection
   * has counted them in the reading, so each database may still plan on up to the percent.
   *
   * @param heapPercent   the share of the heap the search caches of the database may use together
   * @param bytesPerEntry heap one entry of the cache sized costs
   * @param availableHeap heap currently available, as {@link VectorHeapBudget#availableHeapBytes()} reads it
   * @param sizingCodes   whether the cache sized is this index's BINARY codes rather than its vectors: only that one cache
   *                      is left out of the charge, since it is the one being replaced
   *
   * @return the entries the cache may hold: at least {@code MIN_SEARCH_CACHE_SIZE} for the first cache of the database, at
   * least {@code MIN_SEARCH_CACHE_SLOTS} for the others, or 0 when the budget leaves no useful cache after the caches the
   * database already has
   */
  long affordableSearchCacheEntries(final int heapPercent, final long bytesPerEntry, final long availableHeap,
      final boolean sizingCodes) {
    final Index[] indexes = index.getDatabase().getSchema().getIndexes();
    // Scratch space that fairShareBytes sorts in place: the bytes every cache of the database wants, one item per cache (this
    // method sizes one of them), its own plan at least when it has one. Allocated per call on purpose: this runs only when a
    // cache is sized or grown and was not refused in the last second, never on the search path of a cache that covers its range
    final long[] wants = new long[indexes.length * 2];
    int items = 0;
    long othersPlan = 0L;
    // The smallest plan of every index that holds vectors and has no cache yet, searched or not: it is owed before one takes more
    long pendingMinimum = 0L;
    final TypeIndex searchedType = index.getTypeIndex();
    for (final Index candidate : indexes) {
      if (!(candidate instanceof LSMVectorIndex owner))
        continue;
      // An index that holds no vector and has no cache has nothing to want and is owed nothing; this one is sized whatever it holds.
      // hasAnyVectors() reads a counter and takes no lock: it never loads the locations of the other index
      final boolean holdsVectors = owner == index || owner.hasAnyVectors();
      long wantEntries = owner == index ? searchCacheWantEntries(true) : owner.searchCaches().searchCacheWantEntries(false);
      // Not loaded: it wants the whole budget only when the search under way is about to load it (a bucket of the same type)
      if (wantEntries < 0L && (searchedType == null || owner.getTypeIndex() != searchedType))
        wantEntries = MIN_SEARCH_CACHE_SLOTS;

      final FlatVectorCache vectors = owner.searchCaches().searchVectorCache;
      final long bytesPerVector = FlatVectorCache.bytesPerVector(owner.getMetadata().dimensions);
      final long vectorsPlan = vectors != null ? vectors.capacity() * FlatVectorCache.bytesPerVector(vectors.dimensions()) : 0L;
      if (vectorsPlan > 0L && (owner != index || sizingCodes))
        othersPlan += vectorsPlan;
      else if (vectorsPlan == 0L && holdsVectors && (owner != index || sizingCodes))
        pendingMinimum += MIN_SEARCH_CACHE_SLOTS * bytesPerVector;
      if (holdsVectors || vectorsPlan > 0L)
        wants[items++] = wantBytes(wantEntries, bytesPerVector, vectorsPlan);

      if (owner.getMetadata().quantizationType == VectorQuantizationType.BINARY) {
        final BinaryCodeCache codes = owner.searchCaches().searchBinaryCodes;
        final long bytesPerCode = BinaryCodeCache.bytesPerCode(owner.getMetadata().dimensions);
        final long codesPlan = codes != null ? codes.capacity() * bytesPerCode : 0L;
        if (codesPlan > 0L && (owner != index || !sizingCodes))
          othersPlan += codesPlan;
        else if (codesPlan == 0L && holdsVectors && (owner != index || !sizingCodes))
          pendingMinimum += MIN_SEARCH_CACHE_SLOTS * bytesPerCode;
        if (holdsVectors || codesPlan > 0L)
          wants[items++] = wantBytes(wantEntries, bytesPerCode, codesPlan);
      }
    }
    // The graph builds running on any index of the database, this one included: a build's cache is preloaded as soon as it
    // is sized, before any collection can show it in the available-heap reading (issue #12544). Read from the database's
    // ledger rather than from the indexes walked above, which no longer list an index a schema reload has replaced while its
    // build still runs
    final long builds = index.graphBuildCachesPlannedBytes(true);
    othersPlan += builds;
    final long budget = VectorHeapBudget.budgetBytes(heapPercent, availableHeap);

    // The level of the budget over every cache, in entries of this one. An index never gets less than the smallest cache:
    // below that the budget is simply too small for the number of indexes, and the first to ask are served first
    final long level = fairShareBytes(wants, items, Math.max(0L, budget - builds));
    final long fair = level == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(level / bytesPerEntry, MIN_SEARCH_CACHE_SLOTS);
    final long left = Math.max(0L, budget - othersPlan) / bytesPerEntry;
    // The first cache of the database: nothing is planned beside it, so it takes its fair share of the percent, and the floor when
    // the percent is under it. The indexes that have no cache yet are owed their smallest plan before it, in bytes: an index of 64
    // dimensions sized first would otherwise leave an index of 768 dimensions fewer entries than its minimum
    if (othersPlan == 0L) {
      if (budget / bytesPerEntry < MIN_SEARCH_CACHE_SIZE)
        return MIN_SEARCH_CACHE_SIZE;
      final long beyondPending = entriesPastTheOwedPlans(Math.max(0L, budget - pendingMinimum), pendingMinimum, heapPercent,
          bytesPerEntry);
      return Math.min(Math.max(beyondPending, MIN_SEARCH_CACHE_SLOTS), fair);
    }

    // The indexes that have no cache yet are owed their smallest plan before this one takes more than its own: the available-heap
    // reading falls with the caches already planned as they fill, and the others' plans are charged whole against it, so what is
    // left for the last indexes of a type may be none however fairly the first were cut
    final long spare = entriesPastTheOwedPlans(Math.max(0L, budget - othersPlan - pendingMinimum), pendingMinimum, heapPercent,
        bytesPerEntry);
    final long entries = Math.max(spare, Math.min(left, MIN_SEARCH_CACHE_SLOTS));
    // A few slots are no cache: direct-mapped by id, each id of a range far larger than them evicts the one it shares its slot
    // with on every search, which costs a write per miss. The smallest cache is the smallest plan of an index
    if (entries < MIN_SEARCH_CACHE_SLOTS)
      return 0L;
    return Math.min(entries, fair);
  }

  /**
   * The entries of the cache sized that {@code room} bytes afford, {@code room} being what the budget leaves once the plans owed
   * to the indexes without a cache are set aside. The cache sized lowers the heap reading by its own size once it is filled, and
   * the budget by the percent of that, so when plans are owed ({@code pendingMinimum} is not 0) they are kept out of what is left
   * after that fall: the room is divided by {@code 1 + percent}.
   */
  private static long entriesPastTheOwedPlans(final long room, final long pendingMinimum, final int heapPercent,
      final long bytesPerEntry) {
    return (pendingMinimum > 0L ? room * 100 / (100 + Math.min(heapPercent, 90)) : room) / bytesPerEntry;
  }

  /**
   * The entries a search cache of this index plans on when nothing limits it: the range of its vector ids rounded up to a
   * power of two, {@code MIN_SEARCH_CACHE_SLOTS} at least. The range and not the live count (issue #13260): the cache is
   * direct-mapped by id, an id past the capacity takes the slot of the id its remainder names, and a plan on the live count of
   * an index whose vectors were re-embedded leaves live vectors sharing slots (30% of the searches' lookups missed at a range
   * 1.4 times the live count, however large the budget). The overshoot of the plan is the share's to cut, see
   * {@link #affordableSearchCacheEntries}.
   *
   * @param loadLocations whether the location index may be loaded to read the range: it is for this index, whose search is
   *                      under way, and not for the other indexes of the database, whose first search is not worth the load
   *
   * @return the entries, or -1 when the locations are not loaded and the index holds vectors
   */
  private long searchCacheWantEntries(final boolean loadLocations) {
    final long range;
    // Read on another index's search without its lock: locationsMaterialized is volatile and only ever turns from false to true
    // once the index is published (it is cleared at load, before), so a true read never makes vectorIndex() load the locations,
    // and a stale false only prices the index as not loaded. The range is a sizing hint, a racing insert moving it is harmless
    if (loadLocations || index.areLocationsMaterialized())
      range = Math.max(index.nextIdValue(), index.vectorIndex().size());
    else if (index.hasAnyVectors())
      return -1L;
    else
      range = 0L;
    return roundUpToPowerOfTwo(Math.max(MIN_SEARCH_CACHE_SLOTS, range));
  }

  private static long roundUpToPowerOfTwo(final long value) {
    return value <= 1L ? 1L : Long.highestOneBit(value - 1L) << 1;
  }

  /** The heap a cache planned on {@code wantEntries} costs, {@code plan} at least: the whole budget when the index is not loaded. */
  private static long wantBytes(final long wantEntries, final long bytesPerEntry, final long plan) {
    return wantEntries < 0L ? Long.MAX_VALUE : Math.max(plan, wantEntries * bytesPerEntry);
  }

  /**
   * The water-filling of {@code budget} over the caches that want {@code wants[0 .. count)} bytes: the level at which a cache
   * that wants more is cut, those that want less keeping all of it, and the cuts adding up to the budget.
   *
   * @return the level in bytes, or {@code Long.MAX_VALUE} when every cache gets all it wants
   */
  static long fairShareBytes(final long[] wants, final int count, final long budget) {
    Arrays.sort(wants, 0, count);
    long left = budget;
    for (int i = 0; i < count; i++) {
      final long remaining = count - i;
      // wants[i] * remaining > left, without the overflow of a cache that wants the whole budget
      if (wants[i] > left / remaining)
        return left / remaining;
      left -= wants[i];
    }
    return Long.MAX_VALUE;
  }

  /**
   * The heap the search caches of the database's vector indexes plan on, filled or not (issue #12511): the whole capacity
   * of each vector cache and of each BINARY code cache, as {@link #affordableSearchCacheEntries} charges it.
   * <p>
   * What a cache already holds is charged too, although the available-heap reading may already count it as live. That
   * reading is the one of the last collection of the old generation: a {@link FlatVectorCache} allocates its chunks on first
   * use, and a chunk filled since that collection is in neither the reading nor any other figure this method can trust.
   * Crediting it back would let a build take the bytes a search filled a moment earlier, so the filled part errs toward a
   * smaller build cache instead.
   *
   * @return the bytes, 0 when the database has no search cache
   */
  long searchCachesPlannedBytes() {
    long planned = 0L;
    for (final Index candidate : index.getDatabase().getSchema().getIndexes())
      if (candidate instanceof LSMVectorIndex owner) {
        final FlatVectorCache vectors = owner.searchCaches().searchVectorCache;
        if (vectors != null)
          planned += vectors.capacity() * FlatVectorCache.bytesPerVector(vectors.dimensions());
        final BinaryCodeCache codes = owner.searchCaches().searchBinaryCodes;
        if (codes != null)
          planned += codes.capacity() * BinaryCodeCache.bytesPerCode(owner.getMetadata().dimensions);
      }
    return planned;
  }

  /**
   * The available-heap reading less what the database's search caches plan on ({@link #searchCachesPlannedBytes()}): the
   * heap a graph build and its cache may size themselves against without landing on bytes a search is about to fill
   * (issue #12511). The cache of a build running on ANOTHER vector index of the database is taken off too (issue #12544):
   * it is preloaded as soon as it is sized, and the reading shows it only after a collection of the old generation.
   *
   * @param availableHeap the heap available now, as {@link VectorHeapBudget#availableHeapBytes()} reads it
   *
   * @return the bytes, never negative
   */
  long availableHeapNetOfSearchCaches(final long availableHeap) {
    return Math.max(0L, availableHeap - searchCachesPlannedBytes() - index.graphBuildCachesPlannedBytes(false));
  }

  /**
   * The capacity rule of the search caches, apart from the readings it is taken over.
   * <p>
   * The capacity is the id range rounded up to a power of two, which leaves room for the index to grow and makes a growing
   * index reallocate O(log n) times over its life - but never more than the budget affords. A round-up that does not fit
   * the budget is cut to the budget itself, which still covers the whole range when the budget does: the caches take any
   * capacity, an id below it is its own slot. Rounding it DOWN to a power of two instead, as before issue #11071, gave a
   * 100,000-vector index of 1536 dimensions 65,536 slots under a budget of 120,000, and the ids past them evicted the ids they
   * shared a slot with on every search: about 1.3x the search time.
   * <p>
   * A capacity cut to the budget can no longer double, so it could grow by a few slots every time the heap reading moves,
   * and every growth starts the cache over empty. It only grows by an eighth or more, unless the eighth would leave
   * the range uncovered while the budget covers it.
   *
   * @param idRange         the vector ids to hold, at least {@code MIN_SEARCH_CACHE_SLOTS}
   * @param affordable      the entries the budget affords this cache, 0 when it affords none (issue #12391): at least
   *                        {@code MIN_SEARCH_CACHE_SLOTS} (for the first cache of the database {@code MIN_SEARCH_CACHE_SIZE}),
   *                        at most its fair share ({@link #fairShareBytes}), and at most what the cache can hold
   * @param currentCapacity capacity of the cache the index holds, 0 for none
   *
   * @return the number of entries to hold
   */
  static int searchCacheCapacity(final long idRange, final long affordable, final int currentCapacity) {
    if (currentCapacity >= idRange)
      return currentCapacity;
    final long roundUp = roundUpToPowerOfTwo(idRange);
    final long wanted = Math.min(Math.min(roundUp, affordable), Integer.MAX_VALUE / 2);
    if (currentCapacity > 0 && wanted < currentCapacity + (currentCapacity >>> 3) && wanted < idRange)
      return currentCapacity;
    return (int) Math.max(wanted, currentCapacity);
  }

  /**
   * Returns the pool of JVector graph searchers shared by every search on this index (issue #5413), creating it
   * on first use.
   */
  GraphSearcherPool getSearcherPool() {
    GraphSearcherPool pool = searcherPool;
    if (pool != null)
      return pool;

    synchronized (searcherPoolLock) {
      pool = searcherPool;
      if (pool == null) {
        final int configured = index.getDatabase().getConfiguration()
            .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCHER_POOL_SIZE);
        // 0 = auto: two searchers per core, so every core can keep one checked out while another request is
        // between borrow and release, without retaining one per (potentially 500) HTTP worker thread.
        final int maxIdle = configured == 0 ? Math.max(4, Runtime.getRuntime().availableProcessors() * 2) : configured;
        pool = new GraphSearcherPool(maxIdle);
        searcherPool = pool;
      }
      return pool;
    }
  }

  /**
   * Drops every pooled searcher, and with them the references they hold to the graph they were pooled under.
   * <p>
   * Call this wherever {@link LSMVectorIndex#graphIndex} stops pointing at the graph the pool was populated for. Nulling or
   * replacing that field frees nothing on its own: a pooled searcher keeps its own reference to the graph, so
   * the outgoing generation stays reachable until something empties the pool (issue #6503). {@code borrow()}
   * does empty it on the next search that notices the identity moved, which is why this is a memory concern and
   * never a correctness one - but "the next search" is not a promise, and on the two paths that call this it is
   * either far away (an index that rebuilt and went idle) or never (an index emptied of vectors, where the
   * search path returns before it borrows).
   * <p>
   * Cheap enough to call under the write lock: the pool is bounded at a small multiple of the core count, and
   * closing an on-heap searcher's view is a documented no-op.
   */
  void releasePooledSearchers() {
    final GraphSearcherPool searchers = searcherPool;
    if (searchers != null)
      searchers.clear();
  }
}
