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

import com.arcadedb.utility.VectorApiSupport;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.IndexMaintenanceReads;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.log.LogManager;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Arrays;
import java.util.concurrent.CancellationException;
import java.util.logging.Level;

/**
 * Implements JVector's RandomAccessVectorValues interface with lazy-loading from ArcadeDB pages.
 * Vectors are read from disk on-demand rather than being stored in memory, dramatically reducing
 * RAM usage while leveraging ArcadeDB's PageManager cache for performance.
 * <p>
 * Thread-safe for concurrent reads (each thread gets its own page references from PageManager).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ArcadePageVectorValues implements RandomAccessVectorValues {
  private static final VectorTypeSupport vts = VectorApiSupport.jvectorProvider().getVectorTypeSupport();
  public static final int DEFAULT_CACHE_SIZE = 100_000;

  private final DatabaseInternal    database;
  private final int                 dimensions;
  private final String              vectorPropertyName;
  // Where locations are resolved from. During a search this is the index's live location map, read at traversal
  // time; during a graph build it is an immutable snapshot of the validated live set, so the build cannot be
  // disturbed by concurrent writes.
  //
  // Both are a VectorLocationIndex since issue #5588. The snapshot used to be a
  // Map<Integer, VectorLocationIndex.VectorLocation>, which cost the same ~90 bytes per vector the location index
  // itself used to cost - allocated in full, for the whole duration of every rebuild, on top of the live index.
  private final VectorLocationIndex locations;
  // True when `locations` is a build snapshot rather than the live map. The only behavioural difference is that a
  // build must not short-circuit to the vectors persisted inline in the graph file: it is building that file.
  private final boolean             graphBuilding;
  private final int[]               ordinalToVectorId;
  private final LSMVectorIndex      lsmIndex;         // Used for reading quantized vectors
  // The in-place reader of the documents (issue #11298), made for the thread that read last: not volatile, since a thread that
  // sees another's reader, or none, only makes one of its own
  private       StoredVectorReader  storedVectorReader;
  // The buffers a search scores the vectors it reads from the index pages through ({@link #readQuantizedForScoring}), made for the
  // thread that used them last, like the reader above: a thread that finds another's makes its own
  private       MissScratch         missScratch;

  // Sentinel vector returned for deleted/missing ordinals to prevent NPE in JVector's GraphSearcher (issue #3715).
  // It is a placeholder of the right shape, NOT a low score: no vector scores low against every query, so callers
  // that score what getVector() returns must ask isDeletedSentinel() first and substitute their own floor.
  private final VectorFloat<?> deletedSentinelVector;

  // Cache for graph building - dramatically speeds up repeated vector access. Lock-free and boxing-free to avoid
  // mutex contention and Integer allocation on the hottest path of the engine (issue #5412). Null for a search.
  private final VectorCache vectorCache;

  // Cache for search, owned by the LSMVectorIndex and shared by every query, so a resident working set is not thrown
  // away when a query ends (issue #5412). Flat storage scored in place (issue #11003): a search asks for a similarity
  // ({@link #similarity}), not for a vector. Null for a build, and for a search with caching disabled.
  private final FlatVectorCache searchCache;

  /**
   * Vectors by ordinal, only for a graph build whose cache holds the whole corpus (issue #9233). jvector asks for the
   * operand of every distance evaluation, thousands of times per inserted vector, and answering from here is one array
   * read instead of {@code ordinalToVectorId} + cache slot + {@code Entry} + vector. {@code null} for a search (the
   * index-scoped cache is shared and bounded there) and for a build whose cache is smaller than the corpus, so the
   * array never pins vectors the cache's budget has evicted. Slots left {@code null} fall through to the cache.
   * The array itself costs one reference per ordinal (4 to 8 bytes) on top of the cache budget. The reader outlives the
   * build (the graph it publishes keeps it), so the build empties the array and the cache when it ends (issue #11747).
   */
  private final VectorFloat<?>[] byOrdinal;

  // Raised once the build that read through this reader is over (issue #11747): from then on a read caches nothing
  private volatile boolean buildVectorsReleased;

  private ArcadePageVectorValues(final DatabaseInternal database, final int dimensions,
      final String vectorPropertyName, final VectorLocationIndex locations, final boolean graphBuilding,
      final int[] ordinalToVectorId, final LSMVectorIndex lsmIndex, final VectorCache vectorCache,
      final FlatVectorCache searchCache, final VectorFloat<?>[] byOrdinal) {
    this.database = database;
    this.dimensions = dimensions;
    this.vectorPropertyName = vectorPropertyName;
    this.locations = locations;
    this.graphBuilding = graphBuilding;
    this.ordinalToVectorId = ordinalToVectorId;
    this.lsmIndex = lsmIndex;
    this.vectorCache = vectorCache;
    this.searchCache = searchCache != null && searchCache.dimensions() == dimensions ? searchCache : null;
    this.byOrdinal = byOrdinal;
    this.deletedSentinelVector = createDeletedSentinelVector(dimensions);
  }

  /**
   * A reader over the index's LIVE location map, for searching.
   * <p>
   * A factory and not a constructor because since issue #5588 the search and the graph-build reader take the same
   * argument types and differ only in what they may short-circuit to, which is not something an overload set can
   * say out loud.
   */
  public static ArcadePageVectorValues forSearch(final DatabaseInternal database, final int dimensions,
      final String vectorPropertyName, final VectorLocationIndex locations, final int[] ordinalToVectorId) {
    return forSearch(database, dimensions, vectorPropertyName, locations, ordinalToVectorId, null, null);
  }

  /** A search reader that can also read quantized vectors straight from the index pages. */
  public static ArcadePageVectorValues forSearch(final DatabaseInternal database, final int dimensions,
      final String vectorPropertyName, final VectorLocationIndex locations, final int[] ordinalToVectorId,
      final LSMVectorIndex lsmIndex) {
    return forSearch(database, dimensions, vectorPropertyName, locations, ordinalToVectorId, lsmIndex, null);
  }

  /**
   * A search reader sharing the index-scoped vector cache (issue #5412). Before that cache, every query allocated
   * its own 1024-entry one and dropped it on completion, so a graph traversal re-read from disk every vector any
   * previous query had already materialized.
   */
  static ArcadePageVectorValues forSearch(final DatabaseInternal database, final int dimensions,
      final String vectorPropertyName, final VectorLocationIndex locations, final int[] ordinalToVectorId,
      final LSMVectorIndex lsmIndex, final FlatVectorCache sharedCache) {
    return new ArcadePageVectorValues(database, dimensions, vectorPropertyName, locations, false, ordinalToVectorId,
        lsmIndex, null, sharedCache, null);
  }

  /**
   * A reader over an immutable snapshot of the validated live set, for building a graph. It gets its own bounded
   * cache: the build reads every ordinal repeatedly and from many threads, and the cap is what keeps that from
   * becoming a second full copy of the vector set on heap (issue #3144).
   */
  public static ArcadePageVectorValues forGraphBuild(final DatabaseInternal database, final int dimensions,
      final String vectorPropertyName, final VectorLocationIndex snapshot, final int[] ordinalToVectorId,
      final LSMVectorIndex lsmIndex, final int cacheSize) {
    final int effectiveCacheSize = cacheSize <= 0 ? DEFAULT_CACHE_SIZE : cacheSize;
    return forGraphBuild(database, dimensions, vectorPropertyName, snapshot, ordinalToVectorId, lsmIndex,
        new VectorCache(effectiveCacheSize));
  }

  /**
   * Same reader, over a cache the caller has already warmed.
   * <p>
   * The validation phase reads every vector anyway, so it warms the build cache as it goes. It used to collect
   * those vectors into a {@code HashMap<Integer, VectorFloat<?>>} first and copy them into the cache afterwards,
   * which held both structures at once at the peak of the build: a boxed key, a map node and a table slot per
   * cached vector, on top of the cache entry that survives them. That is around 50 bytes a vector of pure
   * transient overhead - some 500 MB on a ten-million-vector build, at the exact moment the build is about to
   * allocate the graph - and it is not counted by {@link VectorHeapBudget#bytesPerCachedVector(int)}, so it was
   * spent outside the budget that is supposed to bound the build. Handing the cache in and warming it directly
   * removes the intermediate copy entirely.
   */
  public static ArcadePageVectorValues forGraphBuild(final DatabaseInternal database, final int dimensions,
      final String vectorPropertyName, final VectorLocationIndex snapshot, final int[] ordinalToVectorId,
      final LSMVectorIndex lsmIndex, final VectorCache warmedCache) {
    final VectorCache cache = warmedCache != null ? warmedCache : new VectorCache(DEFAULT_CACHE_SIZE);

    // A snapshot of the warmed cache taken once, here (the cache hit/miss counters are not meaningful for this pass). The
    // field is final, so the reader is safely published to the build threads (issue #9233).
    VectorFloat<?>[] flat = null;
    if (warmedCache != null && ordinalToVectorId != null && warmedCache.capacity() >= ordinalToVectorId.length) {
      flat = new VectorFloat<?>[ordinalToVectorId.length];
      for (int i = 0; i < flat.length; i++)
        flat[i] = warmedCache.get(ordinalToVectorId[i]);
    }

    return new ArcadePageVectorValues(database, dimensions, vectorPropertyName, snapshot, true, ordinalToVectorId, lsmIndex,
        cache, null, flat);
  }

  /**
   * Whether this is the placeholder handed back for a vector that could not be read. {@link #getVector} never
   * returns null - a deleted, missing or unreadable ordinal yields the sentinel so JVector's traversal does not
   * NPE (issue #3715) - so a caller that needs a genuine vector has to ask.
   * <p>
   * The check is by reference, so it only recognises a placeholder that never left this instance. One written to disk
   * and read back - {@code LSMVectorIndexGraphFile} persists {@code getVector(ordinal)} inline when
   * {@code storeVectorsInGraph} is on - comes back as a different object and would be scored as an ordinary vector.
   * A rebuild excludes deleted ordinals from the graph it persists, so there is nothing to write today; what keeps
   * that case right regardless is {@link LiveVectorBitsFilter} and the location map, not this guard.
   */
  boolean isDeletedSentinel(final VectorFloat<?> vector) {
    return vector == deletedSentinelVector;
  }

  @Override
  public int size() {
    return ordinalToVectorId != null ? ordinalToVectorId.length : 0;
  }

  @Override
  public int dimension() {
    return dimensions;
  }

  @Override
  public VectorFloat<?> getVector(final int ordinal) {
    if (ordinal < 0 || ordinalToVectorId == null || ordinal >= ordinalToVectorId.length)
      return deletedSentinelVector;

    final VectorFloat<?>[] flat = byOrdinal;
    if (flat != null) {
      final VectorFloat<?> resident = flat[ordinal];
      if (resident != null)
        return resident;
    }

    final int vectorId = ordinalToVectorId[ordinal];

    // Check cache first: the build's own, or during search the index-scoped cache shared by every query
    if (vectorCache != null) {
      final VectorFloat<?> cached = vectorCache.get(vectorId);
      if (cached != null)
        return cached;
    } else if (searchCache != null) {
      final VectorFloat<?> cached = searchCache.get(vectorId);
      if (cached != null)
        return cached;
    }

    return load(ordinal, vectorId, false);
  }

  /**
   * The similarity {@code function} gives {@code query} and the vector at {@code ordinal}, or {@code NaN} when that vector
   * cannot be read: the ordinals {@link #getVector} answers with the deleted sentinel.
   * <p>
   * This is how a search scores a graph node (issue #11003). A resident vector is scored where it lies in the index-scoped
   * {@link FlatVectorCache}, with no vector materialized; one that is not is read as {@link #getVector} reads it, cached, and
   * scored by the same kernel, so the walk ranks every node on the same numbers wherever its vector came from.
   */
  float similarity(final int ordinal, final FlatVectorCache.Query query, final VectorSimilarityFunction function) {
    if (ordinal < 0 || ordinalToVectorId == null || ordinal >= ordinalToVectorId.length)
      return Float.NaN;

    if (searchCache != null) {
      final float resident = searchCache.similarity(ordinalToVectorId[ordinal], query, function);
      if (!Float.isNaN(resident))
        return resident;
      final VectorFloat<?> vector = load(ordinal, ordinalToVectorId[ordinal], true);
      return vector == deletedSentinelVector ? Float.NaN : FlatVectorCache.similarity(function, query, vector, 0, dimensions);
    }

    final VectorFloat<?> vector = getVector(ordinal);
    return vector == deletedSentinelVector ? Float.NaN : FlatVectorCache.similarity(function, query, vector);
  }

  /**
   * The INT8 vector stored at {@code offsetAndFlag} read from its index page into buffers this reader reuses (issue #13154), or {@code null} when
   * {@link #load} has to answer: a build reader (its cache keeps the vector it is given), an index that is not INT8, vectors kept in
   * the graph file, a row that cannot be read or has another width. Where it answers, it answers what {@link #load}
   * reads from the same row, dequantized by the same function, without the {@code byte[]} and {@code float[]} that
   * {@link LSMVectorIndex#readVectorFromOffset} allocates and the wrapper {@code load} makes for every vector (a search whose cache
   * holds a fraction of the index reads hundreds of vectors from their pages).
   * <p>
   * The vector returned is the reader's buffer: valid until the next call on the same thread, so only for scoring it at once and
   * for copying it into the search cache, never for keeping.
   */
  private VectorFloat<?> readQuantizedForScoring(final long offsetAndFlag) {
    if (locations == null || vectorCache != null || byOrdinal != null
        || lsmIndex.metadata.quantizationType != VectorQuantizationType.INT8 || lsmIndex.metadata.storeVectorsInGraph
        || lsmIndex.metadata.dimensions != dimensions)
      return null;

    MissScratch buffers = missScratch;
    if (buffers == null || buffers.owner != Thread.currentThread())
      missScratch = buffers = new MissScratch(dimensions);
    if (lsmIndex.readQuantizedRowFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag), VectorLocationIndex.isCompactedOf(offsetAndFlag),
        buffers.row, 0, buffers.scales) != LSMVectorIndex.ROW_OK)
      return null;

    QuantizedBuildVectors.dequantizeInt8(buffers.row, 0, dimensions, buffers.scales[0], buffers.scales[1], buffers.components);
    lsmIndex.metrics.incrementVectorFetchFromQuantized();
    return buffers.vector;
  }

  /** The quantized row, its scales and the dequantized components of one vector, and the vector over them. Used by one thread. */
  private static final class MissScratch {
    final Thread         owner  = Thread.currentThread();
    final byte[]         row;
    final float[]        scales = new float[2];
    final float[]        components;
    final VectorFloat<?> vector;

    MissScratch(final int dimensions) {
      row = new byte[dimensions];
      components = new float[dimensions];
      vector = vts.createFloatVector(components);
    }
  }

  /**
   * Reads the vector of {@code vectorId} from where it is stored, and caches it. {@link #getVector} after its cache missed.
   * {@code forScoring}: the caller scores the vector at once and does not keep it, so an INT8 vector may come back in the reader's
   * buffers ({@link #readQuantizedForScoring}).
   */
  private VectorFloat<?> load(final int ordinal, final int vectorId, final boolean forScoring) {
    // One lookup, one word: the offset and the compacted flag come out together so they cannot be read from two
    // different generations, and nothing is materialized for an ordinal this method is only going to reject.
    final long offsetAndFlag = locations == null ? VectorLocationIndex.ABSENT : locations.getOffsetAndFlag(vectorId);

    if (offsetAndFlag == VectorLocationIndex.ABSENT)
      // Return sentinel instead of null for deleted/missing entries (issue #3715).
      // JVector's GraphSearcher traverses deleted ordinals in the stale HNSW graph and
      // calls .length() on the vector, causing NPE if null. Results are filtered in post-processing.
      return deletedSentinelVector;

    // Phase 2: Try reading from graph file first if vectors are stored inline
    // Only during search, NOT during graph building: the build is what produces that file.
    if (lsmIndex != null && lsmIndex.metadata.storeVectorsInGraph && !graphBuilding) {
      try {
        final ImmutableGraphIndex graph = lsmIndex.getGraphIndex();
        if (graph instanceof OnDiskGraphIndex) {
          final OnDiskGraphIndex diskGraph =
              (OnDiskGraphIndex) graph;
          // Read vector directly from graph file (no RID lookup needed!)
          final VectorFloat<?> vector = diskGraph.getView().getVector(ordinal);
          if (vector != null) {
            // Track fetch source for metrics
            lsmIndex.metrics.incrementVectorFetchFromGraph();

            cache(vectorId, vector, true);

            return vector;
          }
        }
      } catch (final Exception e) {
        abortIfInterrupted(e, ordinal);
        LogManager.instance().log(this, Level.WARNING,
            "Error reading vector from graph file (ordinal=%d), falling back: %s",
            ordinal, e.getMessage());
      }
    }

    // If LSM index is available and quantization is enabled, try reading from index pages first
    if (lsmIndex != null) {
      try {
        if (forScoring) {
          final VectorFloat<?> scored = readQuantizedForScoring(offsetAndFlag);
          if (scored != null) {
            cache(vectorId, scored, true);
            return scored;
          }
        }
        final float[] vector = lsmIndex.readVectorFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag),
            VectorLocationIndex.isCompactedOf(offsetAndFlag));
        if (vector != null) {
          // Successfully read quantized vector from index pages
          final VectorFloat<?> result = vts.createFloatVector(vector);

          // Track fetch source for metrics
          lsmIndex.metrics.incrementVectorFetchFromQuantized();

          // Cache the result. The cache has a fixed capacity and evicts on collision, so it cannot grow
          // past its budget (issue #3144) and it adapts to the working set instead of freezing on the
          // first vectors loaded (issue #5412).
          cache(vectorId, result, true);

          return result;
        }
      } catch (final Exception e) {
        abortIfInterrupted(e, ordinal);
        // Fall through to document-based retrieval
        LogManager.instance().log(this, Level.WARNING,
            "Error reading quantized vector from index pages (ordinal=%d), falling back to document: %s",
            ordinal, e.getMessage());
      }
    }

    // Fall back to reading from document (for non-quantized indexes or if quantized read failed). This is the
    // only branch that needs the RID as an object, so it is the only one that materializes it - and it is about to
    // do a record read, so the allocation is noise next to what it enables.
    //
    // It is also the only branch that resolves the id's chunk twice, having already done so for the offset above,
    // where the single getLocation() this replaces resolved it once. Quantized indexes never reach here, and the
    // second resolution is an array index and a volatile read against the lookupByRID on the next line, so the
    // asymmetry is real but not worth a combined accessor that would exist for one caller.
    final RID rid = locations.getRid(vectorId);
    if (rid == null)
      return deletedSentinelVector;

    // Whether what the record is about to answer may be kept in the index-scoped cache under this id (issue #13396): asked
    // BEFORE the read, now that the id has been seen live, since a commit concluding between the read and the question would
    // pass it. A record read is not keyed by the id, the way an entry of the index pages is: it answers the version the record
    // holds as the reader sees it, which can be older than the one this id stands for. That read still answers the search
    // that made it, as it always did; kept in the cache, it would score this id by the older vector for every later search
    // until the next rebuild cleared the cache. See LSMVectorIndex.readsCommittedStateOf for the two reads concerned.
    final boolean shareable = isShareableRecordRead(rid);

    try {
      // Where the record lies on its page first (issue #11298): two lookups, a copy of the record and a copy of the
      // property per vector otherwise. Only a usable vector is taken from there, and never the calling transaction's own
      // write, so it is cached as below; every other answer is read again through the record, which reports it.
      if (lsmIndex != null) {
        // One reader for the life of these values (a search, a build) per thread that reads through them: a copy handed to
        // another thread, or a thread of the build reading through a shared instance, gets one of its own
        StoredVectorReader reader = storedVectorReader;
        if (reader == null || !reader.isOwnedByCurrentThread())
          storedVectorReader = reader = lsmIndex.storedVectorReader(vectorPropertyName, dimensions);
        final float[] inPlace = lsmIndex.readStoredVectorInPlace(reader, rid);
        if (inPlace != null) {
          final VectorFloat<?> result = vts.createFloatVector(inPlace);
          lsmIndex.metrics.incrementVectorFetchFromDocuments();
          if (vectorCache != null || searchCache != null)
            cache(vectorId, result, shareable);
          return result;
        }
      }

      final Record record = graphBuilding ? IndexMaintenanceReads.lookupByRID(database, rid, false) : database.lookupByRID(rid, false);

      final Document doc = (Document) record;
      final Object vectorObj = doc.get(vectorPropertyName);
      if (vectorObj == null) {
        // Log the first few failures to help debug
        if (ordinal < 5) {
          LogManager.instance().log(this, Level.SEVERE,
              "Vector property '%s' not found in document %s (ordinal=%d). Available properties: %s",
              vectorPropertyName, rid, ordinal, doc.getPropertyNames());
        }
        return deletedSentinelVector;
      }

      // Unsupported vector property types surface as a WARNING for operational triage.
      final float[] vector;
      try {
        vector = VectorUtils.toFloatArray(vectorObj,
            lsmIndex != null ? lsmIndex.getMetadata().encoding : VectorEncoding.FLOAT32);
      } catch (final IllegalArgumentException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Vector property '%s' has unsupported type %s (RID=%s): %s",
            vectorPropertyName, vectorObj.getClass().getName(), rid, e.getMessage());
        return deletedSentinelVector;
      }

      if (vector.length != dimensions) {
        LogManager.instance().log(this, Level.WARNING,
            "Vector dimension mismatch: expected %d, got %d (RID=%s)",
            dimensions, vector.length, rid);
        return deletedSentinelVector;
      }

      if (lsmIndex != null ? lsmIndex.isUnscorable(vector) : VectorUtils.isZeroVector(vector))
        return deletedSentinelVector;

      final VectorFloat<?> result = vts.createFloatVector(vector);

      // Track fetch source for metrics
      if (lsmIndex != null)
        lsmIndex.metrics.incrementVectorFetchFromDocuments();

      // Cache the result if caching is enabled - unless what was just read is the calling transaction's own
      // uncommitted write (issue #7974). The cache is scoped to the INDEX and outlives the transaction, so a value
      // that a rollback is still free to take back must not be published into it: the record reverts, the cache
      // does not, and every later search on this index then scores that row by an embedding the database does not
      // hold, until the database is closed. The search that read it still gets the value it read - the
      // transaction's own view of its own write is not this method's business to withhold - it simply does not
      // become everybody else's.
      if ((vectorCache != null || searchCache != null) && !isWrittenByCallingTransaction(rid))
        cache(vectorId, result, shareable);

      return result;

    } catch (final RecordNotFoundException e) {
      // DELETED RECORD — return sentinel to avoid NPE in JVector (issue #3715)
      return deletedSentinelVector;
    } catch (final Exception e) {
      abortIfInterrupted(e, ordinal);
      LogManager.instance().log(this, Level.WARNING,
          "Error reading vector from document (ordinal=%d, RID=%s): %s", ordinal, rid, e.getMessage());
      return deletedSentinelVector;
    }
  }

  /**
   * Caches what was read for {@code vectorId}: in the build's own cache always, in the index-scoped search cache only when
   * {@code shareable}, see {@link #isShareableRecordRead}.
   */
  private void cache(final int vectorId, final VectorFloat<?> vector, final boolean shareable) {
    if (buildVectorsReleased)
      return;
    if (vectorCache != null)
      vectorCache.put(vectorId, vector);
    else if (searchCache != null && shareable)
      searchCache.put(vectorId, vector);
  }

  /**
   * Whether a read of the record {@code rid}, about to start, may be kept in the index-scoped search cache (issue #13396). Always
   * true for a build, whose cache is its own and ends with it.
   */
  private boolean isShareableRecordRead(final RID rid) {
    return searchCache == null || lsmIndex == null || lsmIndex.readsCommittedStateOf(rid);
  }

  /**
   * Drops the vectors this build reader holds, once the build that read through it and the persistence of its graph are
   * over (issue #11747). The graph a build publishes does not let go of the reader: jvector's on-heap graph keeps the score
   * provider it was built with, through the diversity provider of every layer, and the provider keeps the reader. Its cache
   * and {@link #byOrdinal} held every vector the build read, a second copy beside the search cache, for as long as that
   * graph was the live one. A published graph is never changed in place, so nothing reads through the reader afterwards; a
   * read that did would find nothing cached and go to the pages, and would cache nothing either.
   */
  void releaseBuildVectors() {
    buildVectorsReleased = true;
    if (vectorCache != null)
      vectorCache.clear();
    if (byOrdinal != null)
      Arrays.fill(byOrdinal, null);
  }

  /**
   * Whether the record just read is one the calling transaction has WRITTEN and not yet committed, so the value
   * read from it is visible to this thread alone and a rollback can still take it back (issue #7974).
   * <p>
   * Asks for the transaction's own written copy rather than for its record cache: the cache also holds records the
   * transaction merely READ, which are committed and perfectly cacheable. A thread with no transaction, or one
   * whose transaction never touched this record, answers false on one null check and one map lookup.
   */
  private boolean isWrittenByCallingTransaction(final RID rid) {
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null && tx.isActive() && tx.getWrittenRecord(rid) != null;
  }

  /**
   * Turns a read that failed because the calling thread was interrupted into a {@link CancellationException},
   * instead of letting it be logged and papered over like a bad vector.
   * <p>
   * Every read in {@link #getVector(int)} swallows its failure and falls through to the next source, ending on the
   * deleted sentinel: the right answer for a vector that is genuinely unreadable, and the wrong one for a thread
   * that has been told to stop. A graph build is cancelled by interrupting its pool workers
   * ({@code LSMVectorIndex.releaseBackgroundResources()}), and {@code PageManager} refuses I/O on an interrupted
   * thread and leaves the flag set - so before this, every read after the interrupt failed, was logged at WARNING,
   * fed the builder a sentinel, and the worker went on to the next node. A 4.2M-vector build cancelled by a database
   * close logged 42,700 such lines in five seconds and kept its pool alive past the close's 5s grace (issue #7432).
   * Throwing here ends the parallel insertion at the first interrupted read, which {@code buildGraphFromScratch}
   * already reports as a cancellation rather than a build failure.
   * <p>
   * Both signals are checked because neither alone is reliable: the flag is what {@code PageManager} leaves behind,
   * but a layer in between may have cleared it while wrapping the exception; the cause chain carries the
   * {@link InterruptedIOException} in that case, but not when the read was refused by a check of the flag alone.
   * Either way the flag is set when this throws, so the cancellation is observable both ways. The flag also makes
   * the trigger deliberately broad: on an interrupted thread ANY read failure is reported as the cancellation,
   * including one that would have been a bad page on an uninterrupted thread. That is the right reading for the
   * only thread that is interrupted today (a build worker being shut down), and it stays right for a query thread
   * cancelled mid-search: whatever else went wrong, the caller asked for the work to stop.
   *
   * @param failure the exception the read failed with
   * @param ordinal the ordinal being read, for the message; -1 when the caller reads by offset rather than ordinal
   *
   * @throws CancellationException when the failure is an interruption
   */
  static void abortIfInterrupted(final Exception failure, final int ordinal) {
    if (!Thread.currentThread().isInterrupted()) {
      if (!causedByInterrupt(failure))
        return;
      // A caught InterruptedException has cleared the flag as part of being thrown; put it back so a caller that
      // keys off the flag rather than off this exception's type still sees the cancellation (PR #7433 review).
      Thread.currentThread().interrupt();
    }
    final CancellationException cancelled = new CancellationException(
        "Vector read interrupted" + (ordinal >= 0 ? " (ordinal=" + ordinal + ")" : "") + ": " + failure.getMessage());
    cancelled.initCause(failure);
    throw cancelled;
  }

  private static boolean causedByInterrupt(final Throwable failure) {
    for (Throwable t = failure; t != null; t = t.getCause())
      if (t instanceof InterruptedException || t instanceof InterruptedIOException || t instanceof ClosedByInterruptException)
        return true;
    return false;
  }

  @Override
  public boolean isValueShared() {
    // Each call to getVector() creates a new float array
    return false;
  }

  @Override
  public RandomAccessVectorValues copy() {
    // This implementation is thread-safe for reads (PageManager handles concurrency)
    //
    // DO NOT make this return a real copy. {@link #isDeletedSentinel} recognises the placeholder by reference, and
    // the sentinel is per-instance, so a copy would carry a different one: every caller that scores through the copy
    // would stop recognising it and would score the placeholder as if it were a vector. That is issue #5558's second
    // cause, and it would come back silently - the placeholder is finite now, so it produces a plausible score rather
    // than the Infinity that used to make it obvious. Sharing one instance is what keeps the guard total.
    return this;
  }

  /**
   * Creates the placeholder handed back for a deleted or unreadable ordinal.
   * <p>
   * It only has to be a well-formed vector of the right dimension: {@link #isDeletedSentinel} is how a caller
   * recognises it, and a caller that scores it anyway must at least get a finite number back. The value used to be
   * {@code Float.MIN_NORMAL} on the theory that it would score very low, which it does not - cosine cancels the
   * magnitude out, and the squared magnitude {@code dimensions * MIN_NORMAL^2} underflows to zero in float, so the
   * similarity came back {@code Infinity} and made every tombstone the best candidate in the beam (issue #5558).
   * <p>
   * <b>There is no safer value to pick.</b> The two differ only in magnitude, so under cosine they point the same way
   * and would score identically if the old one had not underflowed - swapping them changed a broken number into a
   * defined one, not a high rank into a low one. And no constant can do better: for any fixed vector {@code s} there
   * are queries scoring it anywhere in range, so "a placeholder that scores toward the floor" does not exist. That is
   * why the floor is applied by the score function that recognises the placeholder, and why it matters that an
   * unguarded scoring path now fails quietly - it gets a plausible number rather than the {@code Infinity} that used
   * to trip an assertion. {@link #isDeletedSentinel} lists the callers that must ask.
   */
  private static VectorFloat<?> createDeletedSentinelVector(final int dimensions) {
    final float[] sentinel = new float[dimensions];
    Arrays.fill(sentinel, 1.0f);
    return vts.createFloatVector(sentinel);
  }
}
