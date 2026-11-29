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
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.CommittedReadScope;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.Component;
import com.arcadedb.engine.ComponentFactory;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.VectorGraphBuildRefusedException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexFactoryHandler;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.BucketLSMVectorIndexBuilder;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexBuilder;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LSMVectorIndexMetadata;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.LockManager;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RidHashSet;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.NodesIterator;
import io.github.jbellis.jvector.graph.OnHeapGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ImmutablePQVectors;
import io.github.jbellis.jvector.quantization.KMeansPlusPlusClusterer;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import java.io.File;
import java.io.IOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.WeakHashMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.IntStream;

/**
 * Vector index implementation using JVector library with page-based transactional storage.
 * This implementation stores vector data on disk using ArcadeDB's page system for transactional support.
 * Unlike HNSW which uses graph vertices/edges, this stores vectors directly in pages and maintains
 * the graph structure separately for better performance and transactional integrity.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LSMVectorIndex implements Index, IndexInternal {
  public static final  String            FILE_EXT        = "lsmvecidx";
  public static final  int               CURRENT_VERSION = 0;
  public static final  int               DEF_PAGE_SIZE   = 262_144;
  private static final VectorTypeSupport vts             = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  // JVM-wide semaphore limiting the number of concurrent graph rebuilds across all indexes and databases.
  // Multiple concurrent rebuilds are extremely memory-intensive and can cause OOM kills (issue #3868). The permit
  // count is read once at class-load time from the configuration.
  //
  // Held by every build big enough to matter, wherever it was dispatched from - not only the async ones it was
  // introduced for (issue #7814). The build a SEARCH falls through to when there is no usable graph on disk took
  // no permit at all until then, and that is the one that fires for every index of a database at once, on the
  // first query to reach each of them after a reopen: see buildGraphFromScratchUnderRebuildPermit(). It is always
  // acquired BEFORE graphBuildLock, never after, because startAsyncGraphRebuild()'s thread holds it while waiting
  // for that lock.
  private static final int       MAX_CONCURRENT_REBUILDS = GlobalConfiguration.VECTOR_INDEX_MAX_CONCURRENT_REBUILDS
      .getValueAsInteger();
  private static final Semaphore REBUILD_SEMAPHORE       = new Semaphore(MAX_CONCURRENT_REBUILDS);

  /** Test access to {@link #REBUILD_SEMAPHORE}: a columnar test holds its permits to prove the columnar rebuild never waits on them. */
  static Semaphore rebuildSemaphoreForTesting() {
    return REBUILD_SEMAPHORE;
  }

  /**
   * Longest single park of a search waiting on something another thread holds - {@link #graphBuildLock}, a build another
   * search owns, the build its own search handed off - before it checks its statement's guard again (issue #9896). None
   * of those waits can be woken by a termination: an interrupt is not an option (an interrupted thread doing I/O closes
   * the database file channels), and a signal would need the very lock a build holds for its whole length. So this slice
   * is how late a terminated search notices, at the cost of twenty wake-ups a second for a search that waits, and of
   * nothing at all for one that does not. A deadline is never slept through: the slice is cut to what is left of it.
   */
  private static final long GUARDED_WAIT_SLICE_MS = 50;

  // How many of the records a build cannot index its warning names (issue #10938): every one is counted
  private static final int    MAX_REJECTED_RECORDS_REPORTED   = 10;
  /** The statistic counting the records the last build could not index (issue #10938), summed over buckets by TypeIndex. */
  public static final  String LAST_BUILD_SKIPPED_RECORDS_STAT = "lastBuildSkippedRecords";

  /** Live vectors {@link #deriveDimensionsFromData} reads at most before it gives up looking for the size of an index. */
  private static final int    DIMENSIONS_DERIVATION_LIMIT     = 1000;

  /**
   * The key {@link #removalKey} queues a {@code REMOVE} under when the caller has no usable vector (issue #12822): one shared,
   * zero-length instance, so such a removal costs the same whatever the dimensions of the index. It used to be a new all-zero
   * vector of {@code dimensions} floats per removal, which the transaction then compared component by component against every
   * other placeholder of the lane.
   */
  private static final ComparableVector NO_VECTOR_REMOVAL_KEY = new ComparableVector(new float[0]);

  // Page header layout constants
  public static final int OFFSET_FREE_CONTENT = 0;  // 4 bytes
  public static final int OFFSET_NUM_ENTRIES  = 4;   // 4 bytes
  public static final int OFFSET_MUTABLE      = 8;       // 1 byte
  public static final int HEADER_BASE_SIZE    = 9;     // offsetFreeContent(4) + numberOfEntries(4) + mutable(1)

  // Floor for the automatically sized search cache (issue #5412). At 768 dimensions this is ~25MB, small
  // enough to never matter and large enough that a small index is fully resident from the first query.
  private static final int MIN_SEARCH_CACHE_SIZE = 8_192;
  // Taken by every search cache that grows, in every index (issue #12391): the budget its size is read from is shared by the
  // caches of all the database's vector indexes, so it is read and taken in one step. Sizing is rare - a cache grows
  // O(log n) times over its index's life - and searches on a cache that covers its range never take it.
  private static final Object SEARCH_CACHE_SIZING_LOCK = new Object();
  // How long a cache that could not grow for want of budget is not asked again (issue #12391). Every search of an index
  // with no room would otherwise read the heap and walk the schema's indexes to be told the same thing, once per bucket
  // index per query. A cache that is late to grow by this much has lost nothing: it only ever speeds a search up.
  private static final long SEARCH_CACHE_DECLINE_NANOS = TimeUnit.SECONDS.toNanos(1);

  // DOT_PRODUCT is the fast path for cosine on already-normalized data, and JVector documents unit length as its
  // precondition. How many ordinals a rebuild samples to notice that the precondition is not met, and how far a
  // magnitude may drift from 1 before it counts as violated (float accumulation over a few thousand dimensions
  // moves the last digits, so an exact comparison would flag correctly normalized data).
  private static final int    UNIT_VECTOR_SAMPLE_SIZE  = 1_000;
  private static final double UNIT_MAGNITUDE_TOLERANCE = 0.01;
  // Squared bounds, so the sample costs one multiply-add per component and no square root at all.
  private static final double MIN_UNIT_MAGNITUDE_SQUARED = (1.0 - UNIT_MAGNITUDE_TOLERANCE) * (1.0 - UNIT_MAGNITUDE_TOLERANCE);
  private static final double MAX_UNIT_MAGNITUDE_SQUARED = (1.0 + UNIT_MAGNITUDE_TOLERANCE) * (1.0 + UNIT_MAGNITUDE_TOLERANCE);

  /**
   * The narrowest beam a search uses when neither the query nor the index metadata sets {@code efSearch}. It used to be 100 up
   * to 10,000 vectors and {@code max(2k, 20)} from there, so a 10-neighbour query on a graph of 100,000 vectors walked a beam
   * of 20: SIFT 100k recall@10 0.929 against 0.998 at a beam of 100, and a random 1024-d stored vector found itself as the
   * first neighbour in 174 of 300 probes (issue #10704). The beam still grows as {@code 2k} for a larger {@code k}.
   */
  static final int DEFAULT_SEARCH_BEAM_FLOOR = 100;

  // Ceiling on how far findNeighborsFromVectorGrouped will resume a search that has not yet opened `limit` distinct
  // groups, expressed in beams (issue #5761). How far it *needs* to go is a property of the data - a group whose
  // members are all closer to the query than any other group's nearest member has to be walked past before a second
  // group appears - so the choice is between a bound that under-answers on pathological data and an unbounded walk
  // that degenerates to a full scan on a low-cardinality group key. Sixteen beams is ~1,600 candidates at the default
  // efSearch: it covers group densities into the low thousands, and costs well under a millisecond even when it is
  // all spent. A query that exhausts it returns fewer than `limit` groups and is counted in
  // groupedSearchesShortOfLimit, which is the operator's cue to raise efSearch.
  private static final int GROUPED_SEARCH_CANDIDATE_BUDGET_FACTOR = 16;

  // Not final: a compaction swaps in a new data file, and this index is named after its component - see
  // getMostRecentFileName(). Every node names the index after the file it holds, so the leader has to
  // follow its own rename or its schema stops matching the followers that rebuilt it from that file.
  private volatile String              indexName;
  /** The wrapper this bucket sub-index is registered under - see {@link #getTypeIndex()}. */
  private          TypeIndex           typeIndex;
  protected     LSMVectorIndexMutable  mutable;
  private final ReentrantReadWriteLock lock;
  LSMVectorIndexMetadata metadata; // Package-private for Phase 2 access from ArcadePageVectorValues and
  // LSMVectorIndexGraphFile

  // Graph lifecycle management (Phase 2: Disk-based graph storage)
  enum GraphState {
    LOADING,    // No graph available yet (initial state during startup)
    IMMUTABLE,  // OnDiskGraphIndex - lazy-loaded from disk, optimized for searches
    MUTABLE     // OnHeapGraphIndex - in memory, accepting incremental updates
  }

  // Index build state (for crash recovery and WAL bypass safety)
  public enum BUILD_STATE {
    BUILDING,  // Index is being created/rebuilt with WAL disabled
    READY,     // Index is complete and ready for use
    INVALID    // Build was interrupted by crash, needs manual REBUILD INDEX
  }

  private volatile GraphState                    graphState;
  // ISSUE #6772: whether this instance has still to decide what to do with whatever graph is on disk - load it,
  // reuse it as a prefix, or discard it for a rebuild. NOT derivable from graphState, and that is the whole point:
  // LOADING means "no graph in memory yet", but put()/putBatch()/remove() promote LOADING straight to MUTABLE on
  // the first write, and after that promotion "a loaded graph now has pending deltas" and "no graph has been
  // loaded yet and there are pending deltas" are the same state. ensureGraphAvailable() used to gate on LOADING
  // alone, so a session that wrote before it searched skipped the load entirely, left graphIndex null, and had
  // rebuildGraphBeforeSearch() read that null as "small graph" and rebuild the WHOLE index synchronously on the
  // search thread - the ordinary ingest-then-query shape paying exactly the cost issues #6067 and #6655 removed
  // for the sessions that happen not to write first. needsGraphBuild()'s javadoc already draws this distinction
  // for the close path ("LOADING means not loaded into memory, which is not the same as not persisted on disk");
  // this field is that distinction made explicit for the search path, so the promotion can no longer erase it.
  // Starts true - a freshly constructed index has resolved nothing - and is cleared under graphBuildLock by
  // whichever of ensureGraphAvailable(), reuseStalePrefixGraph() or buildGraphFromScratchWithRetry() first settles
  // the question. Cleared at PUBLISH time, not at decision time: see ensureGraphAvailable()'s finally for why the
  // prefix-reuse branch hands ownership of this flag to reuseStalePrefixGraph() instead of clearing it itself.
  private volatile boolean                       persistedGraphUnresolved = true;
  // True while a from-scratch build runs with no graph resident (issue #13212). The build promotes graphState past LOADING and
  // has already cleared persistedGraphUnresolved, so without this a search arriving mid-build would find nothing left for
  // ensureGraphAvailable() to do and answer from the delta buffer alone: no rows for a persisted corpus. Set and cleared under
  // graphBuildLock, so a search that queues behind the build finds the graph published when it gets the lock.
  private volatile boolean                       firstGraphBuildRunning;
  private volatile ImmutableGraphIndex           graphIndex;        // Current graph (OnHeap or OnDisk)
  private volatile int[]                         ordinalToVectorId; // Maps graph ordinals to vector IDs
  // The lookups of the ordinal maps a renumbering compaction translated while the old graph was resident: such a map holds -1 for
  // the ordinals whose vector is gone, so it is not sorted and a lookup by vector id cannot binary search it (issue #9241). Keyed
  // by the identity of the map, so a query holding a map always finds the lookup that belongs to it, and the entry goes with the map.
  private final Map<int[], OrdinalLookup> renumberedLookups = Collections.synchronizedMap(new WeakHashMap<>());

  /** The live ids of an ordinal map holding -1 entries, ascending, and the ordinal of each: a binary search over primitives */
  private record OrdinalLookup(int[] vectorIds, int[] ordinals) {
    int ordinalOf(final int vectorId) {
      final int position = Arrays.binarySearch(vectorIds, vectorId);
      return position < 0 ? -1 : ordinals[position];
    }
  }
  // Lightweight pointer index. Volatile and swapped as a whole (never cleared and refilled in place) so the
  // readers that take no lock - countEntries() and getStats() - always see a complete location set instead of a
  // rebuild in progress (issue #5568). Everything else reaches it through lock.readLock().
  //
  // Read through vectorIndex(), NOT directly: the field holds an EMPTY index until the first caller that actually
  // needs the locations materialises it (issue #6722), and the accessor is what draws that line. The handful of
  // sites that touch the field raw do so deliberately and say why - the loader filling it, the close-time
  // predicates that must not force a materialisation, drop(), and the constructors.
  private volatile VectorLocationIndex           residentLocations;
  // false only between loadVectorsAfterSchemaLoad() finding pages worth reading and the first caller that needs
  // their contents (issue #6722). Rebuilding the map eagerly cost one page parse and one map insert per indexed
  // vector on EVERY open - ~1.4 s at 10M vectors - and charged it to sessions that never search the index; the
  // graph, deferred at the very same call site since it was introduced, has never worked that way. An index
  // created in this process has nothing on disk to materialise, so the field starts out true and the deferral
  // applies only to the load path.
  private volatile boolean                       locationsMaterialized    = true;
  // Serializes the materialisation against concurrent first callers, and is NOT lock: the load is O(index size)
  // page reads and holding the index-wide write lock across it would stall every other reader and writer for its
  // whole duration - the same stall issue #5391 moved the graph-build validation off that lock for. Reentrant, so
  // the defensive isHeldByCurrentThread() check below can tell a re-entrant call apart from a contended one.
  private final    ReentrantLock                 locationsLoadLock        = new ReentrantLock();
  // What loadVectorsAfterSchemaLoad() deferred: load the PQ codebooks together with the locations, or not at all.
  private volatile boolean                       deferredPQLoad;
  // Set if a materialisation ever ran while its own thread held the index-wide write lock, which is the one thing
  // the dedicated load lock exists to prevent (PR #6731 review). Only a test reads it.
  private volatile boolean                       materializedUnderWriteLock;
  private final    AtomicInteger                 nextId;
  private final    AtomicReference<INDEX_STATUS> status;
  /**
   * Set once a graph build left records out because they share a vector id. A compaction of such an index declines
   * (it would erase the shared ids from the pages), so the garbage-ratio trigger must stop asking: each ask is a
   * full graph build that reclaims nothing, repeated after every commit. Cleared only by a new index instance,
   * which is what the rebuild of CHECK DATABASE FIX produces, or by a later build that finds nothing left out. In
   * memory only: after a restart the first build sets it again, at the cost of one build.
   */
  private volatile boolean compactionBlockedBySharedIds;
  /** Records the last build left out of the graph for sharing a vector id; in memory only, like the block above. */
  private volatile int     recordsLeftOutBySharedIds;
  /**
   * Records the last {@link #build} could not index because their value is not a vector of the index's dimensions (issue
   * #10938); in memory only, like the counter above.
   */
  private volatile long    lastBuildSkippedRecords;
  /**
   * Set when the location load did not read every entry on disk (a page cut short, a load that threw partway). The
   * allocator then only knows the ids it read, and the unread entries can hold higher ones: an insert would mint an id
   * a live record already owns, the shared-id damage CHECK DATABASE reports. Vector writes are refused while it is
   * set and CHECK DATABASE lists the index, so FIX rebuilds it. Cleared only by a new index instance (issue #9892).
   */
  private volatile String  locationLoadIncomplete;
  /**
   * Whether a location load was started and abandoned without latching - an {@link Error} or an interruption stopped it
   * (issue #9892). The next attempt then starts from an empty map, never on top of what the abandoned one had read.
   * Guarded by {@link #locationsLoadLock}.
   */
  private boolean          locationLoadAbandoned;
  // Set once the ignored location-cache limit has been reported, so a rebuild does not repeat the warning.
  // compareAndSet, not a plain flag: two threads racing the first call would otherwise both log it.
  private final    AtomicBoolean                 locationCacheCapReported = new AtomicBoolean();
  // Same idea for the DOT_PRODUCT unit-length warning: an ingest crosses the rebuild threshold every time the
  // pending set grows by a fraction of the graph, so a million-row load rebuilds a hundred-odd times and would
  // otherwise repeat the same warning on each of them. Set only when the warning is actually emitted, so an index
  // that starts out normalized and later is not still gets told once.
  private final    AtomicBoolean                 nonUnitVectorsReported   = new AtomicBoolean();

  // Graph file for persistent storage of graph topology
  // Allows lazy-loading graph from disk and avoiding expensive rebuilds
  // Written only under graphBuildLock (builders are serialized against each other by that mutex) or during
  // construction (before the instance escapes), but read by several call sites - getFileIds() in particular -
  // under no lock at all. volatile is what gives those readers a happens-before edge against the writer,
  // matching graphState/graphIndex/ordinalToVectorId/vectorIndex just above, which are read the same way
  // (issue #6527).
  private volatile LSMVectorIndexGraphFile graphFile;
  private final    AtomicInteger           mutationsSinceSerialize;

  // Product Quantization (PQ) for zero-disk-I/O approximate search
  // PQ file stores codebooks and encoded vectors; pqCodes holds them in memory
  private          LSMVectorIndexPQFile pqFile;
  /**
   * Set when a PQ file known to describe an earlier graph could not be deleted (issue #9917): the drop before a graph
   * persist failed, or the drop after a failed PQ write did. Cleared once the file is replaced or gone. While it is set
   * the file on disk cannot vouch for the graph next to it, and {@link LSMVectorIndexGraphSideFiles} refuses to archive
   * the pair. Session-local: a restart forgets it, which the SEVERE log line written when it is set already warns about.
   */
  private volatile boolean             persistedPQKnownStale;
  /**
   * The PQ codes in hand, with the codebook that encoded them and the ordinal map they are laid out by (issue #10786).
   * Published as one reference, so a reader never pairs the codes of one build with the codebook or the map of another.
   * A search reads them only through {@link #pqCodesFor(int[])}, with the ordinal map it pinned beside the graph.
   */
  private volatile PQCodes              pqCodes;
  /** How many vectors the last codebook was trained on; -1 until one has been. */
  private volatile int                  lastPqTrainingSampleSize = -1;
  // How many PQ codes the most recent build carried over from the previous one instead of encoding (issue #10847)
  private volatile int                  lastPqReusedCodes        = -1;
  private static final long             PQ_TRAINING_SAMPLE_SEED  = 0x10514L;

  // Serializes graph builds for this index (issue #5391). Held only by builders, never by readers or writers.
  private final ReentrantLock graphBuildLock = new ReentrantLock();

  // A search thread has decided to build this index's graph from scratch and has not published it yet (issue
  // #7814). Both are guarded by graphBuildLock, and the flag exists because the deciding thread RELEASES that
  // lock before it builds: it has to, since the build queues for the JVM-wide REBUILD_SEMAPHORE and that permit
  // is always taken before graphBuildLock, never after (see ensureGraphAvailable()). A second search arriving in
  // that window would otherwise repeat the whole O(live vector count) validation walk, reach the same answer and
  // queue for a second full build of the same corpus - the cost this gate exists to bound, doubled. It waits on
  // the condition instead, and rechecks: a build that FAILED clears the flag without publishing anything, and
  // the waiter then decides for itself exactly as it would have.
  private       boolean       searchRebuildPending   = false;
  private final Condition     searchRebuildPublished = graphBuildLock.newCondition();

  // Set only inside flush()'s three SKIP branches (issue #6657: released resources and a large index; issue #12120: a close
  // for reopen) - never by the branch that actually attempts a synchronous build, successfully or not - so
  // releaseBackgroundResources()'s recheck of the same flag (see
  // there) can tell "flush() chose not to pay for a rebuild" apart from "flush() tried and either failed or got
  // re-mutated mid-build", which also leaves graphState at MUTABLE but is a different story the recheck must not
  // relabel as a deferral. Reset at the top of every flush(), so a stale true from an earlier close on this same
  // instance can never leak into a later, unrelated one. Plain instance field, not persisted: unlike the manifest
  // flag it gates, its only job is to bridge flush() and releaseBackgroundResources() within ONE close() call on
  // ONE instance, which is exactly the lifetime a field has.
  private volatile boolean flushDeferredRebuild = false;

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

  // Async graph rebuild support (issue #3679): when mutations reach the configured threshold,
  // the graph is rebuilt in a background daemon thread and hot-swapped when ready.
  // This prevents vectorNeighbors queries from blocking for minutes on large indexes.
  private volatile Thread  asyncRebuildThread     = null;
  private volatile boolean asyncRebuildInProgress = false;
  // The build a search decided on and handed off, so the search can stop waiting for it when its statement is
  // cancelled while the build runs on for everyone else (issue #9896). See buildGraphForSearch().
  private volatile Thread  searchBuildThread      = null;
  // The build cache the last graph build ran with, in vectors (issue #11497): reported by getStats(), so a build the heap
  // gate cut down to a smaller cache can be told apart from one that ran with what the configuration asks for.
  private volatile int     lastGraphBuildCacheSize = 0;
  // The heap the cache of the graph build running on this index plans on, 0 when none runs (issue #12544): the float build
  // cache, or the quantized rows and the small float cache next to them. The cache is local to the build and preloaded in
  // place, and the available-heap reading does not show it before a collection of the old generation, so the search caches
  // and the other builds of the database are charged this figure instead, through the database's
  // VectorGraphBuildCacheLedger. Set and charged once the cache is sized, released when the build ends, whether it
  // succeeded or not. One build runs at a time on an index (graphBuildLock).
  private volatile long    graphBuildCachePlannedBytes = 0L;
  // Whether a refusal of a search-decided build has been logged since a build last got through the heap gate: one
  // WARNING per streak (issue #11497), since every query that reaches the missing graph is refused the same way while the
  // heap stays that full, and the second line of a streak tells the operator nothing the first did not.
  private volatile boolean searchBuildRefusalLogged = false;
  // Heap figures pinned by a test in place of the live readings the search-build heap gate takes, -1 when not pinned
  private volatile long    pinnedAvailableHeapForTest   = -1L;
  private volatile long    pinnedReclaimableCacheForTest = -1L;
  // When the last online rebuild was declined for lack of heap (issue #6503). A deferral does not consume the
  // mutations that triggered it - only a successful build does - so without this the trigger is still true the
  // instant the deferred cycle ends, and rebuildGraphBeforeSearch() runs on EVERY query: one rebuild thread, one
  // JVM-wide permit acquire and one WARNING per search, precisely when the JVM is already short of memory.
  private volatile long    lastRebuildDeferralMs  = 0L;
  // The on-heap graph whose persist committed and was certified by the manifest, i.e. the one graph for which
  // gf.loadGraph() reads back the very same ordinals. Reference identity is the whole check: a graph a later build
  // published, or one whose persist failed, is simply not this object (issue #7260). Never set while another graph, or
  // none, is resident: every assignment of graphIndex clears it, because this field alone keeps the whole on-heap graph
  // reachable - its neighbour map and, through the diversity provider, the build's reader and vector cache (issue #12380).
  private volatile ImmutableGraphIndex persistedGraphSource;
  // Deferrals since a rebuild last got through: the WARNING is worth one line per streak, not one per attempt
  // (issue #7260), because the second line of a streak tells the operator nothing the first did not.
  private final AtomicInteger          rebuildDeferralStreak = new AtomicInteger();
  private volatile boolean            demotionFailureLogged;
  // When the resident graph was published: a heap reading only counts it if a collection ended after this.
  private volatile long               graphPublishedAtMs;
  // Incremented each time a graph build snapshots its start mutation counter. Lets callers (and tests) observe
  // that a build has passed the point after which further mutations are preserved rather than folded into the
  // build's own snapshot (issue #3683).
  private volatile long    rebuildSnapshotGeneration = 0;
  /**
   * The data file this compaction holds the commit lock of, or -1. Only touched under {@code graphBuildLock}. The commits of the
   * index are held off for the page read, the document scan fallback when pages miss vectors, and the rewrite.
   */
  private          int     compactionFileLock = -1;

  // Dedicated ForkJoinPool for graph building, so we can shut it down on close() to cancel
  // long-running build operations that would otherwise block server shutdown.
  private volatile ForkJoinPool graphBuildPool;

  // The in-flight task currently submitted to graphBuildPool, if any - the insertion phase's, then the cleanup
  // phase's (JVector's own cleanup() does the identical submit-and-join shape internally, see the MAINTENANCE
  // comment where it is called). shutdownNow() alone does not reliably unblock a caller parked in
  // ForkJoinTask.join() on either: an external (non-pool) joiner ignores Thread.interrupt() and keeps waiting on
  // the task's own completion status, which shutdownNow() only sets for tasks it cancels before they start
  // (issue #5872). releaseBackgroundResources() cancels this handle directly as a last resort, only once
  // shutdownNow() + awaitTermination() has failed to drain the pool naturally - see the comment there for why
  // cancelling it unconditionally would trade the hang for a narrower race.
  private volatile ForkJoinTask<?> graphBuildActiveTask;

  /** {@link ForkJoinPool} rejects anything above this, so a configured graph-build width is clamped to it. */
  private static final int MAX_GRAPH_BUILD_PARALLELISM = 0x7fff;

  // Delta vectors inserted since last graph build, cached in RAM for brute-force scan during search.
  // Writers (put/remove/rebuild) hold write lock; readers (search) take a volatile snapshot.
  /**
   * Package-private rather than private so {@link VectorIndexReplayUndo} can hold the entries a rolled back
   * replay's deletes dropped from the buffer (issue #7931).
   */
  static final class DeltaVectorEntry {
    final int vectorId;
    final RID rid;
    /**
     * The vector, already converted to the JVector representation - or {@code null} when the buffer's heap budget
     * declined to keep it.
     * <p>
     * Holding it is a CACHE, not the record of it: {@code put()} persists the vector before it queues the entry, so
     * the payload here only saves the delta scan a read. Converting once at insert time instead of once per entry
     * per query is what removes a per-query allocation of the whole buffer, the dominant source of GC pressure at
     * scale (issue #5391), so it is kept whenever there is room for it.
     * <p>
     * There is not always room. The buffer holds everything written since the last graph rebuild, and nothing
     * bounds how much that is - an ingest that outruns the rebuilds keeps appending - so a full payload per entry
     * is a second complete copy of the corpus on the heap, exactly the copy issue #3144 removed from the graph
     * build's own vector reader. A 4.2M-record load of 768-dimension embeddings needs 12.9 GB for it alone and
     * died of that at {@code -Xmx16g} (issue #7357). Past
     * {@code arcadedb.vectorIndex.deltaCacheSize} the entry keeps only its id and RID - 32 bytes rather than
     * {@code dimensions * 4} - and {@link #deltaVectorOf} reads the payload back from the pages.
     */
    final VectorFloat<?> vector;

    DeltaVectorEntry(final int vectorId, final RID rid, final VectorFloat<?> vector) {
      this.vectorId = vectorId;
      this.rid = rid;
      this.vector = vector;
    }
  }

  private volatile List<DeltaVectorEntry> deltaVectors = new ArrayList<>();

  // Run by a full rebuild between reading the live set from the pages and publishing it, so a test can commit in between
  private volatile Runnable afterLiveSetReadForTest;
  // Run by a full rebuild between parsing the pages and the cross-check of the live set against the records, so a test can commit
  // a record the pages lack while the records already show it
  private volatile Runnable afterPagesParsedForTest;
  // Run by a storeVectorsInGraph build between publishing the on-heap graph and swapping in the on-disk one (issue #12380)
  private volatile Runnable beforeOnDiskGraphSwapForTest;
  // Run by the load of a persisted graph between its "nothing was deleted" check and the walk that derives the ordinal map, so a
  // test can commit a re-embed in between (issue #13343)
  private volatile Runnable beforeOrdinalWalkForTest;
  // Run by the same load right after that walk, before the publish, so a test can undo what it did before the walk (issue #13343)
  private volatile Runnable afterOrdinalWalkForTest;

  /**
   * The most records {@link #removedDuringRebuild} holds. A rebuild that outlives more removals than this stops recording them and
   * drops what it cannot vouch for instead (see {@link #publishLocationIndex}), so what a long bulk delete costs a rebuild stays
   * at about 16 bytes per record up to this bound (16 MB) and is never exceeded.
   */
  private static final int MAX_TRACKED_REMOVALS = 1 << 20;

  private volatile int maxTrackedRemovals = MAX_TRACKED_REMOVALS;

  /**
   * The records a {@link #remove} replay touched since the full rebuild now running started, or null when none is running. The
   * rebuild reads the pages and the records without the index lock, and the ids it recovers from the records alone (the minted
   * ones, see {@link #buildGraphFromScratchExclusively}) are unknown to the location index a commit tombstones by RID, so a
   * removal that lands after they were read can only be found by the record it removed. Guarded by {@link #lock}'s write lock.
   */
  private RidHashSet removedDuringRebuild;

  /** Whether {@link #removedDuringRebuild} stopped recording because it reached {@link #MAX_TRACKED_REMOVALS}. */
  private boolean removedDuringRebuildOverflowed;

  /**
   * How many entries of {@link #deltaVectors} are currently holding their payload, i.e. what the buffer costs the
   * heap. Not derivable from the buffer size, which counts entries whose payload was declined too.
   */
  private final AtomicInteger deltaResidentPayloads = new AtomicInteger();

  /**
   * The replicated entries being applied on this node that carry pages of this index (issue #13369): from before the first page
   * of the entry is written until the last one is published, see {@link #hasReplicatedApplyInFlight()}.
   */
  private final AtomicInteger replicatedAppliesInFlight = new AtomicInteger();

  /**
   * The records whose vector a commit replay put in this index and whose transaction has not concluded yet (issue #13323), with
   * how many such replays put one: the vector is in the index, the record pages are published only once the replay concludes. A
   * RID is added before its vector becomes visible ({@link VectorIndexReplayUndo#recordPut}) and removed after the pages are
   * published, or after a rollback took the vector back ({@link #putsConcluded}). Per record, not per index: a search hands every
   * other row on without reading it, however many commits are in flight (issue #10973). Empty whenever no commit is in flight, so
   * a search asks an empty map. A replay tracks at most {@link VectorIndexReplayUndo#MAX_TRACKED_PUTS} records here, see
   * {@link #bulkPutsInFlight}.
   */
  private final ConcurrentHashMap<RID, Integer> putsInFlight = new ConcurrentHashMap<>();

  /**
   * The replays in flight that put more records than they track one by one (a bulk load): while one is, every record of the index
   * counts as put by a commit in flight, so the map above stays bounded whatever the size of a transaction (issue #13323).
   */
  private final AtomicInteger bulkPutsInFlight = new AtomicInteger();

  /**
   * The ids a replicated page mentions, collected by {@link #applyReplicatedPageUpdate(MutablePage, boolean)} to judge
   * each one by its state before the page (issue #9857). Only touched under {@link #lock}'s write lock, so one instance
   * serves every page instead of an allocation per page on the replication path.
   */
  private final IntHashSet replicatedPageSeenIds = new IntHashSet();

  /**
   * What {@link #deltaResidentPayloads} costs the heap, as charged to the ledger the vector indexes of the database
   * share (issue #12379). Moves with the counter, under the same write lock, until the index stops being the
   * schema's: {@link #releaseBackgroundResources()} and {@link #onSuperseded()} close it.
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

  /**
   * Ordinals of the RESIDENT graph that no path from its entry node reaches (issue #5615), or {@code null} when
   * this session has not established the answer for the graph it is serving - it has neither built one nor loaded
   * one from disk yet.
   * <p>
   * Set by a build (from its own connectivity walk) and by the load path (from the manifest next to the graph it
   * loaded), so it always describes the graph {@link #graphIndex} currently holds. Two things read it: the manifest
   * write, so the set survives the process that discovered it (issue #7190), and {@link #getStats()}, so an
   * operator can see that N vectors are reachable only through the delta scan.
   */
  private volatile int[] graphUnreachableOrdinals = null;

  /**
   * Exponential moving average of the nodes a graph walk scores per query, from JVector's own
   * {@code visitedCount}. The denominator of {@link #deltaScanBudget()} (issue #6797); 0 until a search has
   * actually walked this index's graph. See {@link #recordGraphWalkCost(int)} for why it is measured rather than
   * derived, and why a plain volatile is enough.
   */
  private volatile int graphWalkVisited;

  /**
   * Similarity computations the brute-force delta scan has performed since the last graph build, summed across
   * every query. The amortization half of {@link #deltaScanOverBudget()} (issue #6797): a rebuild is only worth
   * triggering once the scans it would have removed have already cost more than the rebuild itself will, which
   * is what keeps the extra rebuild CPU this policy introduces bounded by the query CPU it saves.
   */
  private final AtomicLong deltaScanWorkSinceRebuild = new AtomicLong();

  // Inactivity rebuild timer (issue #3737): when mutations exist but haven't reached the threshold,
  // a timer triggers an async rebuild after a period of inactivity.
  private volatile TimerTask inactivityRebuildTask;
  private volatile Timer     inactivityTimer;

  /**
   * {@link System#nanoTime()} of the most recent mutation, which is what the inactivity window is measured
   * against.
   * <p>
   * The window used to be measured by CANCELLING and rescheduling the timer task on every mutation. That is a
   * monitor acquisition, a {@code Timer.purge()} of the task queue under the timer's own lock, and a fresh
   * {@code TimerTask} allocation, all on the path that runs once per written record - which on the 4.2M-record
   * load of issue #7357 is 4.2M of each, to move a deadline. Writing a timestamp costs one volatile store, and
   * the armed task checks the deadline when it fires and re-arms itself for the remainder if it is early. Same
   * window, same semantics, one task per quiet period instead of one per write.
   */
  private volatile long lastMutationNanos = System.nanoTime();

  /**
   * How many bulk loads have suspended this index's speculative background maintenance (issue #7357), zero when
   * none has.
   * <p>
   * Counted rather than flagged so overlapping suspensions compose: a caller that suspends must be able to resume
   * without cancelling somebody else's suspension.
   */
  private final AtomicInteger backgroundMaintenanceSuspensions = new AtomicInteger();

  // Compaction support
  private final    AtomicInteger           currentMutablePages;
  private final    int                     minPagesToScheduleACompaction;
  private          LSMVectorIndexCompacted compactedSubIndex;
  private volatile boolean                 valid      = true;
  private volatile BUILD_STATE             buildState = BUILD_STATE.READY;
  /** Guards the decision of the dimensions of an index that takes them from its first vector (issue #10915). */
  private final Object                     dimensionsDecision = new Object();
  /** The last look for the dimensions in the records of the type that found no vector, or null (issues #10915, #13214). */
  private volatile DerivationMiss          derivationMiss;
  // A schema reload has published another instance in place of this one (issue #8310): it may still serve a query
  // that resolved it before the swap, but it starts no maintenance of its own any more. Separate from `valid`, which
  // an in-flight query must keep reading as true. Volatile for runInactivityRebuild(), the one reader outside the
  // instance monitor.
  private volatile boolean                 superseded;

  // Page tracking for inserts (avoids getTotalPages() issue with transaction-local pages)
  // Protected by write lock, reset to -1 after transaction commits or graph rebuilds
  private int currentInsertPageNum = -1;

  // Metrics tracking - package-private to allow access from ArcadePageVectorValues
  final LSMVectorIndexMetrics metrics = new LSMVectorIndexMetrics();

  public interface GraphBuildCallback {
    /**
     * Called periodically during graph index construction.
     *
     * @param phase          Current phase: "validating", "building", "optimizing" or "persisting". "building" inserts
     *                       every vector into the graph and reports {@code processedNodes} out of {@code totalNodes};
     *                       "optimizing" is JVector's second pass over the finished graph (neighbor refinement and
     *                       degree enforcement) and exposes no per-node progress, so it repeats the final counts.
     *                       It is not a quick finalisation - on a large corpus it can cost as much wall clock as the
     *                       insertion it follows (issue #5577)
     * @param processedNodes Number of unique nodes processed so far
     * @param totalNodes     Total number of nodes to process
     * @param vectorAccesses Total number of vector accesses (getVector calls)
     */
    void onGraphBuildProgress(String phase, int processedNodes, int totalNodes, long vectorAccesses);
  }

  private static final class GraphBuildDiagnosticsSnapshot {
    private final long   heapUsedBytes;
    private final long   heapMaxBytes;
    private final long   offHeapBytes;
    private final long   vectorIndexBytes;
    private final long   graphFileBytes;
    private final long   pqFileBytes;
    private final long   compactedFileBytes;
    private final String fileBreakdown;

    private GraphBuildDiagnosticsSnapshot(final long heapUsedBytes, final long heapMaxBytes, final long offHeapBytes,
        final long vectorIndexBytes, final long graphFileBytes,
        final long pqFileBytes, final long compactedFileBytes,
        final String fileBreakdown) {
      this.heapUsedBytes = heapUsedBytes;
      this.heapMaxBytes = heapMaxBytes;
      this.offHeapBytes = offHeapBytes;
      this.vectorIndexBytes = vectorIndexBytes;
      this.graphFileBytes = graphFileBytes;
      this.pqFileBytes = pqFileBytes;
      this.compactedFileBytes = compactedFileBytes;
      this.fileBreakdown = fileBreakdown;
    }

    private double heapUsedMb() {
      return heapUsedBytes / (1024.0 * 1024.0);
    }

    private double heapMaxMb() {
      return heapMaxBytes / (1024.0 * 1024.0);
    }

    private double offHeapMb() {
      return offHeapBytes / (1024.0 * 1024.0);
    }

    private double totalFilesMb() {
      final long total = vectorIndexBytes + graphFileBytes + pqFileBytes + compactedFileBytes;
      return total / (1024.0 * 1024.0);
    }
  }

  private boolean isGraphBuildDiagnosticsEnabled() {
    return getDatabase().getConfiguration().getValueAsBoolean(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_DIAGNOSTICS);
  }

  private GraphBuildDiagnosticsSnapshot captureGraphBuildDiagnostics() {
    final MemoryMXBean memoryBean = ManagementFactory.getMemoryMXBean();
    final MemoryUsage heap = memoryBean != null ? memoryBean.getHeapMemoryUsage() : null;
    final long heapUsed = heap != null ? heap.getUsed() : 0L;
    final long heapMax = heap != null ? (heap.getMax() > 0 ? heap.getMax() : heap.getCommitted()) : 0L;

    long directBytes = 0L;
    long mappedBytes = 0L;
    for (final BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
      if (pool == null)
        continue;
      final String name = pool.getName();
      if ("direct".equalsIgnoreCase(name)) {
        directBytes = pool.getMemoryUsed();
      } else if ("mapped".equalsIgnoreCase(name)) {
        mappedBytes = pool.getMemoryUsed();
      }
    }
    final long offHeap = directBytes + mappedBytes;

    final long vectorIndexBytes = safeFileSize(
        mutable != null && mutable.getComponentFile() != null ? Path.of(mutable.getComponentFile().getFilePath()) :
            null);
    final LSMVectorIndexGraphFile gf = graphFile;
    final long graphFileBytes = safeFileSize(
        gf != null && gf.getComponentFile() != null ?
            Path.of(gf.getComponentFile().getFilePath()) : null);
    final long pqFileBytes = safeFileSize(pqFile != null ? pqFile.getFilePath() : null);
    final long compactedFileBytes = safeFileSize(
        compactedSubIndex != null && compactedSubIndex.getComponentFile() != null ?
            Path.of(compactedSubIndex.getComponentFile().getFilePath()) :
            null);

    final String breakdown = String.format("idx=%.1f, graph=%.1f, pq=%.1f, compacted=%.1f",
        vectorIndexBytes / (1024.0 * 1024.0),
        graphFileBytes / (1024.0 * 1024.0), pqFileBytes / (1024.0 * 1024.0), compactedFileBytes / (1024.0 * 1024.0));

    return new GraphBuildDiagnosticsSnapshot(heapUsed, heapMax, offHeap, vectorIndexBytes, graphFileBytes, pqFileBytes,
        compactedFileBytes, breakdown);
  }

  private static long safeFileSize(final Path path) {
    if (path == null)
      return 0L;
    try {
      return Files.size(path);
    } catch (final IOException e) {
      return 0L;
    }
  }

  /**
   * Rewrite the index data file keeping only the live entries, and swap it in: this is what a compaction of an
   * LSM_VECTOR index is. The quantized payload is never re-quantized, but the vector id IS reissued: every entry is
   * renumbered densely from 0, in ascending old-id order, so the id space is dense by construction after every
   * compaction instead of merely bounding the partially drained band trailing the live region (issue #5870). The
   * graph ordinals rebuilt right after read the reassigned ids off the same {@code liveEntries} objects, so they
   * stay valid without a second pass.
   * <p>
   * The whole rewrite runs under the index write lock. A compaction is an explicit maintenance operation, its cost
   * is one sequential pass over the live vectors, and blocking writers for it is the price of not having to
   * reconcile entries that arrive while the file is being replaced.
   * <p>
   * Both old files - the previous data file and the legacy compacted component, if the index still has one - are
   * dropped afterwards, leaving the index with a single data file. That is what actually returns the space to the
   * filesystem: leaving the old file behind was why compaction used to make the index bigger, not smaller. It is
   * also what makes the renumbering safe with respect to tombstones: every on-disk tombstone for an id being
   * discarded or reissued lived only in one of these two files, and {@link #publishLocationIndex} discards the
   * in-memory {@code DeletedIds} bitset the same way on every rebuild, so no stale "deleted" answer for an old id
   * survives to be paired with the live vector that now holds the same (reissued) number.
   *
   * @param liveEntries the live set, re-pointed and renumbered in place at the new file
   *
   * @return true when the file was actually rewritten and the location index re-published with it, false when the
   * rewrite was skipped
   */
  private boolean rewriteDataFileWithLiveEntries(final Collection<VectorEntryForGraphBuild> liveEntries) {
    if (liveEntries.isEmpty()) {
      LogManager.instance().log(this, Level.INFO, "Skipping compaction of vector index '%s': no live vectors", indexName);
      return false;
    }

    for (final VectorEntryForGraphBuild entry : liveEntries)
      if (entry.absoluteFileOffset < 0 || entry.entryLength <= 0) {
        // A recovery fallback (document scan / in-memory recovery) contributed entries that are not on any page, so
        // they cannot be copied byte for byte. Rebuilding the graph is still correct, and COMPACT INDEX reports the
        // index as not compacted, but an operator who asked for space back is not getting it: say so at WARNING.
        LogManager.instance().log(this, Level.WARNING,
            "Skipping compaction of vector index '%s': the live set contains vectors recovered outside the index "
                + "pages, so no space was reclaimed. Retry once a rebuild has persisted them",
            indexName);
        return false;
      }

    final DatabaseInternal database = getDatabase();
    // Defense in depth, not the live check: the one call site runs inside a CommittedReadScope, where the caller's
    // transaction is suspended and this can only ever answer false. buildGraphFromScratchWithRetry() asks the same
    // question before opening that scope, which is where a compaction requested from inside a transaction is
    // actually refused (issue #7974). This stays for a future caller that reaches here without the scope.
    if (database.isTransactionActive())
      throw new IllegalStateException("Cannot compact vector index '" + indexName + "' inside a transaction");

    final int oldFileId = getFileId();
    final LockManager.LOCK_STATUS locked = database.getTransactionManager().tryLockFile(oldFileId, 0,
        Thread.currentThread());
    if (locked == LockManager.LOCK_STATUS.NO)
      throw new IllegalStateException("Cannot compact vector index '" + indexName + "': cannot lock file " + oldFileId);

    int newFileId = -1;
    // Whether an HA compaction took over the commit lock of the new file, to keep it until the entry creating the file is accepted
    boolean newFileLockKept = false;
    LSMVectorIndexMutable previousMutable = null;
    LSMVectorIndexCompacted previousCompacted = null;

    try {
      lock.writeLock().lock();
      try {
        final int last_ = getComponentName().lastIndexOf('_');
        final String newName = getComponentName().substring(0, last_) + "_" + System.nanoTime();

        final LSMVectorIndexMutable newMutable = new LSMVectorIndexMutable(database, newName,
            database.getDatabasePath() + File.separator + newName, mutable.getDatabase().getMode(), getPageSize(),
            PaginatedComponent.TEMP_EXT + LSMVectorIndexMutable.FILE_EXT);
        newMutable.setMainIndex(this);
        database.getSchema().getEmbedded().registerFile(newMutable);
        newFileId = newMutable.getFileId();

        if (database.getTransactionManager().tryLockFile(newFileId, 0, Thread.currentThread()) == LockManager.LOCK_STATUS.NO)
          throw new IllegalStateException(
              "Cannot compact vector index '" + indexName + "': cannot lock the new file " + newFileId);

        // Copy the live entries, in vector id order, into freshly built pages of the new file. They are also
        // RENUMBERED here, densely from 0: this is the one moment in the index's life where reissuing every id
        // costs nothing extra, since the whole live set is already being walked and rewritten (issue #5870). Ids
        // are handed out in ascending old-id order, which preserves the relative order #4581's ordinal map depends
        // on and guarantees newId <= oldId for every entry (N distinct non-negative integers sorted ascending are
        // each >= their rank), so a renumbered entry is never bigger on disk than the one it replaces.
        final List<VectorEntryForGraphBuild> sorted = new ArrayList<>(liveEntries);
        sorted.sort((a, b) -> Integer.compare(a.vectorId, b.vectorId));
        // the old id of each entry, ascending: the position of an old id is its new one (issue #9241)
        final int[] oldVectorIds = new int[sorted.size()];
        for (int i = 0; i < oldVectorIds.length; i++)
          oldVectorIds[i] = sorted.get(i).vectorId;

        final List<MutablePage> newPages = new ArrayList<>();
        final int pageSize = getPageSize();
        final int pageSizeContent = pageSize - BasePage.PAGE_HEADER_SIZE - HEADER_BASE_SIZE;
        MutablePage page = null;
        int pageNum = -1;
        int freeContent = 0;
        int entriesInPage = 0;
        int denseId = 0;
        final byte[] buffer = new byte[maxEntryLength(sorted)];

        for (final VectorEntryForGraphBuild entry : sorted) {
          final int oldVectorId = entry.vectorId;
          final int newVectorId = denseId++;
          // The vector id is the leading varint of the on-disk entry (LSMVectorIndexPageParser), so a renumbering
          // has to re-encode it - a verbatim byte copy would keep shipping the old id. The rest of the entry (RID,
          // deleted flag, quantization payload) is untouched and copied as-is.
          final int oldIdSize = Binary.getNumberSpace(oldVectorId);
          final int newIdSize = Binary.getNumberSpace(newVectorId);
          final int restLength = entry.entryLength - oldIdSize;
          final int newEntryLength = newIdSize + restLength;

          // Every entry came off a page of this same size, so it fits in a fresh one. Check it anyway: if a future
          // change ever let the pages shrink under an existing index, the loop below would create a new page and
          // then write straight past its end, and a compaction that silently corrupts is the worst possible one.
          if (newEntryLength > pageSizeContent)
            throw new IndexException(
                "Cannot compact vector index '" + indexName + "': entry of vector " + oldVectorId + " is "
                    + newEntryLength + " bytes and does not fit in a " + pageSizeContent + " byte page");

          if (page == null || page.getMaxContentSize() - freeContent < newEntryLength) {
            if (page != null) {
              // Seal the page just filled: only the last page of the file stays open for new writes.
              page.writeByte(OFFSET_MUTABLE, (byte) 0);
              newPages.add(page);
            }
            page = new MutablePage(new PageId(database, newFileId, ++pageNum), pageSize);
            page.writeInt(OFFSET_FREE_CONTENT, HEADER_BASE_SIZE);
            page.writeInt(OFFSET_NUM_ENTRIES, 0);
            page.writeByte(OFFSET_MUTABLE, (byte) 1);
            freeContent = HEADER_BASE_SIZE;
            entriesInPage = 0;
          }

          readRawEntry(entry, buffer);
          page.writeNumber(freeContent, newVectorId);
          page.writeByteArray(freeContent + newIdSize, buffer, oldIdSize, restLength);

          // Re-point the entry at its new home and its new id before anything downstream reads it back.
          entry.absoluteFileOffset = (long) pageNum * pageSize + BasePage.PAGE_HEADER_SIZE + freeContent;
          entry.isCompacted = false;
          entry.vectorId = newVectorId;

          freeContent += newEntryLength;
          entriesInPage++;
          page.writeInt(OFFSET_FREE_CONTENT, freeContent);
          page.writeInt(OFFSET_NUM_ENTRIES, entriesInPage);
        }
        newPages.add(page); // the last page stays mutable: new vectors append to it

        // The live set now occupies exactly ids [0, denseId), so the dense count IS the next id to hand out: future
        // inserts continue the dense sequence instead of resuming from whatever the pre-compaction high-water mark
        // was, which is what keeps the id space dense rather than merely bounding the partially drained band
        // (issue #5870). Set before publishLocationIndex(), which reads this field back below.
        nextId.set(denseId);

        final List<MutablePage> versionedPages = new ArrayList<>(newPages.size());
        for (final MutablePage p : newPages) {
          // A page built outside a transaction carries no content size, and updatePageVersion persists exactly that
          // in the page header: without this the pages reload as empty and the whole index reads as lost.
          p.setContentSize(p.getMaxContentSize());
          versionedPages.add(database.getPageManager().updatePageVersion(p, true));
        }
        database.getPageManager().writePages(versionedPages, false);

        newMutable.updatePageCount(newPages.size());
        newMutable.removeTempSuffix();

        // SWAP: from here on every reader sees the compacted file
        previousMutable = mutable;
        previousCompacted = compactedSubIndex;
        mutable = newMutable;
        compactedSubIndex = null;
        currentInsertPageNum = newPages.size() - 1;
        currentMutablePages.set(1);

        // Issue #13336: the new data file stays locked until the cluster knows it (an HA compaction publishes it later), so a commit
        // that resolves this index from now on cannot ship its entries into it ahead of the entry creating it: the followers skipped
        // such a page (the file did not exist there yet), created the file one version behind and refused the next commit on it as
        // a WAL version gap. Same as the LSM tree split (issue #12236).
        // Unlike the split, the publication comes after the whole graph build here, so the hold spans it. That costs no new stall:
        // a leader commit already waits at the recording-session gate for the whole session (up to the HA quorum timeout), and the
        // only commits this lock adds a wait to are those on this index that passed the gate before the session opened or gave up
        // on it. One that still finds the lock held after COMMIT_LOCK_TIMEOUT fails with a retryable LockTimeoutException, where
        // before it shipped its pages ahead of the file and sent every follower into a resync.
        if (database.getWrappedDatabaseInstance().keepLockedUntilCompactionIsPublished(newFileId))
          newFileLockKept = true;

        // Re-point the location index at the new file in the SAME critical section that swapped it (issue #5568).
        // The entries above already carry their new offsets; leaving the swap to the caller would open a window in
        // which the index answers offsets into a file that no longer exists - a search landing there reads another
        // entry's bytes, or the dropped compacted component through a null reference.
        publishLocationIndex(liveEntries);

        // The renumbering reissued every id, and what is resident still speaks the old ones until the graph this build is about
        // to make is published: the resident graph's ordinal map and the pending entries of the delta buffer. Both are
        // translated here, in the critical section of the swap, rather than dropped (the buffer was emptied for issue #9071,
        // which made every record added since the last build unsearchable for the whole build, issue #9241). An id that is no
        // longer live (deleted, or superseded by a newer vector of its record) has no new one: its ordinal answers -1, which
        // every reader of the map treats as a vector that is gone. The write lock is held.
        renumberResidentIds(oldVectorIds);

        // The rename and the schema re-keying are ONE step and must stay adjacent: `indexName` is volatile and read
        // without this lock (getName(), which is what TransactionIndexContext keys a lane by), so between these two
        // statements the index answers to a name the schema does not know yet - a milder recurrence of the very bug
        // this fixes. Nothing separates them today and nothing should: the registry is keyed by the name the index
        // answers to, and everything that resolves an index by name goes through it - index maintenance queued on
        // the transaction above all, which is silently discarded when the name it was queued under is no longer
        // registered (issue #6105).
        final String previousIndexName = indexName;
        indexName = newMutable.getName();
        ((LocalSchema) database.getSchema()).indexRenamed(previousIndexName, this);

        ((LocalSchema) database.getSchema()).setMigratedFileId(oldFileId, newFileId);
        database.getSchema().getEmbedded().saveConfiguration();

        LogManager.instance().log(this, Level.INFO,
            "Compacted vector index '%s': %d live vectors in %d pages (was file %d, now file %d)",
            indexName, sorted.size(), newPages.size(), oldFileId, newFileId);

      } catch (final IOException | InterruptedException e) {
        if (e instanceof InterruptedException)
          Thread.currentThread().interrupt();
        throw new IndexException("Error compacting vector index '" + indexName + "'", e);
      } finally {
        lock.writeLock().unlock();
      }

      // Drop the replaced files OUTSIDE the write lock, as the LSM-tree compaction does: deleteFile also purges
      // their pages from the page cache, and a reader that captured the old component must be able to finish.
      dropReplacedComponent(previousMutable);
      dropReplacedComponent(previousCompacted);

      return true;
    } finally {
      if (newFileId > -1 && !newFileLockKept)
        database.getTransactionManager().unlockFile(newFileId, Thread.currentThread());
      if (locked == LockManager.LOCK_STATUS.YES)
        database.getTransactionManager().unlockFile(oldFileId, Thread.currentThread());
    }
  }

  private static int maxEntryLength(final List<VectorEntryForGraphBuild> entries) {
    int max = 0;
    for (final VectorEntryForGraphBuild e : entries)
      if (e.entryLength > max)
        max = e.entryLength;
    return max;
  }

  /** Read the raw bytes of an entry from the file it currently lives in, into the first {@code entryLength} bytes. */
  private void readRawEntry(final VectorEntryForGraphBuild entry, final byte[] buffer) {
    final int pageSize = getPageSize();
    final int pageNum = (int) (entry.absoluteFileOffset / pageSize);
    final int contentOffset = (int) (entry.absoluteFileOffset % pageSize) - BasePage.PAGE_HEADER_SIZE;
    final int fileId = entry.isCompacted ? compactedSubIndex.getFileId() : getFileId();

    try {
      final BasePage page = getDatabase().getPageManager()
          .getImmutablePage(new PageId(getDatabase(), fileId, pageNum), pageSize, false, false);
      page.readByteArray(contentOffset, buffer, 0, entry.entryLength);
    } catch (final IOException e) {
      throw new IndexException(
          "Error reading vector " + entry.vectorId + " of index '" + indexName + "' while compacting", e);
    }
  }

  /** Delete a data file that a compaction replaced, with its pages and its schema registration. */
  private void dropReplacedComponent(final PaginatedComponent component) {
    if (component == null)
      return;
    final DatabaseInternal database = getDatabase();
    try {
      if (database.isOpen()) {
        database.getPageManager().deleteFile(database, component.getFileId());
        database.getFileManager().dropFile(component.getFileId());
        database.getSchema().getEmbedded().removeFile(component.getFileId());
      } else {
        final File file = component.getOSFile();
        if (file != null && file.exists() && !file.delete())
          LogManager.instance().log(this, Level.WARNING, "Error deleting replaced index file '%s'", file.getPath());
      }
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error dropping the file replaced by the compaction of '%s': %s",
          indexName, e.getMessage());
    }
  }

  private static OrdinalLookup lookupOf(final int[] map) {
    int live = 0;
    for (final int vectorId : map)
      if (vectorId >= 0)
        live++;
    final int[] vectorIds = new int[live];
    final int[] ordinals = new int[live];
    // the live ids are ascending, as in the map this one was translated from
    for (int ordinal = 0, i = 0; ordinal < map.length; ordinal++)
      if (map[ordinal] >= 0) {
        vectorIds[i] = map[ordinal];
        ordinals[i++] = ordinal;
      }
    return new OrdinalLookup(vectorIds, ordinals);
  }

  /**
   * Translates the ids the resident graph's ordinal map and the delta buffer hold into the ids a renumbering compaction
   * handed out. Called with the write lock held, in the section that swaps the data file and publishes the new location
   * index, so no reader sees one generation of ids through the other (issue #9241).
   *
   * @param oldVectorIds the ids of the live set before the renumbering, ascending; the position of an id is its new id
   */
  private void renumberResidentIds(final int[] oldVectorIds) {
    final int[] oldOrdinalMap = ordinalToVectorId;
    if (oldOrdinalMap != null && oldOrdinalMap.length > 0) {
      final int[] renumbered = new int[oldOrdinalMap.length];
      boolean anyDead = false;
      // both are ascending: one pass over the two
      for (int ordinal = 0, next = 0; ordinal < renumbered.length; ordinal++) {
        final int oldId = oldOrdinalMap[ordinal];
        while (next < oldVectorIds.length && oldVectorIds[next] < oldId)
          next++;
        final boolean live = next < oldVectorIds.length && oldVectorIds[next] == oldId;
        renumbered[ordinal] = live ? next : -1;
        anyDead |= !live;
      }
      if (anyDead)
        renumberedLookups.put(renumbered, lookupOf(renumbered));
      ordinalToVectorId = renumbered;
      // Every ordinal keeps its vector, only the id naming it changes: codes laid out by the old map are the new one's
      // (issue #10786)
      final PQCodes held = pqCodes;
      if (held != null && held.ordinalMap() == oldOrdinalMap)
        pqCodes = held.boundTo(renumbered);
    }
    // Codes bound to any other map name their vectors by ids that were just reissued to other vectors: unbound, so neither a
    // search nor the next build, which carries codes over by vector id (issue #10847), reads them by the new ids
    final PQCodes stale = pqCodes;
    if (stale != null && stale.ordinalMap() != null && stale.ordinalMap() != ordinalToVectorId)
      pqCodes = stale.boundTo(null);

    final List<DeltaVectorEntry> renumberedDelta = new ArrayList<>(deltaVectors.size());
    for (final DeltaVectorEntry entry : deltaVectors) {
      final int newId = Arrays.binarySearch(oldVectorIds, entry.vectorId);
      if (newId >= 0)
        renumberedDelta.add(new DeltaVectorEntry(newId, entry.rid, entry.vector));
    }
    deltaVectors = renumberedDelta;
    recountDeltaResidentPayloads();
  }

  /**
   * Replace the location index with one holding exactly {@code liveEntries}, published by a single reference
   * assignment to the volatile field (issue #5568).
   * <p>
   * The replacement is populated on a DETACHED instance on purpose. Refilling the live index in place - clear()
   * followed by one addOrUpdate per entry - is atomic only for whoever holds the index lock. The searches do
   * ({@code lock.readLock()} covers their {@code vectorIndex.size() == 0} short-circuit and the RID filters), but
   * {@link #countEntries()} and {@link #getStats()} take no lock at all, and they observed the map mid-refill and
   * reported an arbitrary fraction of its real content - a different wrong number on each run after a compaction,
   * because the rebuild a compaction triggers was still refilling the map while the caller counted it.
   * <p>
   * A swap fixes that without putting a lock on a read path, and it is what makes the invariant structural rather
   * than a rule every future reader has to remember. It also covers a hazard the read lock cannot: a compaction
   * swaps the data file in one write-locked section and used to re-publish the locations in a later one, so a
   * search could take the read lock in between and resolve old offsets against the new file. That is why the
   * compaction publishes from inside the section that swaps the file.
   * <p>
   * Callers must hold the write lock: it is what keeps a concurrent insert or remove from mutating the instance
   * being replaced (its mutation would be dropped by the swap), not what protects the readers.
   * <p>
   * The CPU cost is the same as the in-place refill it replaces, but peak heap is not: the instance being replaced
   * stays reachable for its in-flight readers while the new one is built, so a rebuild transiently holds two
   * location sets instead of one. That is a bounded, promptly released spike and the price of the atomicity, and
   * issue #5588 made it far cheaper: a location generation costs about
   * {@value VectorLocationIndex#APPROX_RETAINED_BYTES_PER_LOCATION} bytes per live entry rather than ~90.
   * <p>
   * The population loop runs under the write lock even though only the final store needs it. Hoisting it out would
   * shorten the locked window, but it would also let an insert commit into the instance about to be discarded, so
   * the loss window for a concurrent write would grow by the whole population. Holding the lock keeps exactly the
   * exclusion the in-place refill had, and the loop is an in-memory map fill - tens of milliseconds on a 200K
   * index, not the O(index size) document reads issue #5391 moved out of this lock.
   *
   * @param liveEntries the live set the index must hold, already pointing at the file that is current now
   */
  private void publishLocationIndex(final Collection<VectorEntryForGraphBuild> liveEntries) {
    publishLocationIndex(liveEntries, null, Integer.MAX_VALUE);
  }

  /**
   * {@link #publishLocationIndex(Collection)} for a live set read from the pages BEFORE the write lock was taken, as a
   * full rebuild reads it: the commits that landed in between went into {@code replaced} only, and publishing the pages
   * alone would lose them. A lost delete made the vector live again, so a search returned the deleted record; a lost
   * insert left its record without a location, so the record's delete wrote no tombstone and the next rebuild brought the
   * vector back from the pages (issue #11099). Both are taken over from {@code replaced}: a tombstone it holds for an id
   * the pages still call live, and every id it was handed from {@code idsFrom} on (the build's snapshot of the id
   * sequence, so no id the pages answered for, which the page replay may have left out on purpose) that the pages did not
   * yield, live or tombstoned.
   * <p>
   * Some of those tombstones belong to a commit replay whose transaction can still abort, and a rebuild cannot tell them
   * apart: {@link #undoReplay} lifts them in whatever generation is current, which is why they are carried rather than
   * dropped.
   *
   * @param replaced the location index being replaced, or null when no commit can have landed since the pages were read
   * @param idsFrom  the first id handed out after the pages started being read
   */
  private void publishLocationIndex(final Collection<VectorEntryForGraphBuild> liveEntries, final VectorLocationIndex replaced,
      final int idsFrom) {
    publishLocationIndex(liveEntries, replaced, idsFrom, null);
  }

  /**
   * {@link #publishLocationIndex(Collection, VectorLocationIndex, int)} for a live set that also holds ids no location index ever
   * had: the ones the build minted for records it found by scanning them and nowhere else. A commit tombstones the ids its
   * location index holds for a RID, so a delete or a SET NULL committed after the build read such a record leaves no mark on its
   * minted id, and the id was published live for a record that has no vector: {@code countEntries()} above the number of records
   * with one for the life of the session, and a search that answers a record that is gone (issue #13148). The id is judged by
   * the record instead: it is left out when a removal may have touched the record since the build started (the rebuild records
   * them, see {@link #removedDuringRebuild}), or when the location index has meanwhile been given an id of its own for it, which
   * is the one that stands for the record from here on (the loops below carry it over).
   *
   * @param mintedIds the ids of {@code liveEntries} minted by the build, or null when it minted none
   */
  private void publishLocationIndex(final Collection<VectorEntryForGraphBuild> liveEntries, final VectorLocationIndex replaced,
      final int idsFrom, final IntHashSet mintedIds) {
    // The location index never evicts, so it will hold every live entry and is sized for exactly that: the hint is
    // the live count itself, NOT the classic size*4/3 load-factor pre-adjustment. ConcurrentHashMap's constructor
    // argument is an element-count estimate that it divides by the load factor itself (`initialCapacity +
    // (initialCapacity >>> 1) + 1`, rounded up to a power of two), unlike HashMap's, which is a bucket count.
    // Pre-adjusting on top of that provisioned ~1.33x more table than the rebuild can ever use.
    final VectorLocationIndex rebuilt = new VectorLocationIndex(Math.max(16, liveEntries.size()));
    final boolean judgeMintedIds = replaced != null && mintedIds != null && !mintedIds.isEmpty();
    int droppedMintedIds = 0;
    for (final VectorEntryForGraphBuild entry : liveEntries) {
      if (judgeMintedIds && mintedIds.contains(entry.vectorId) && (mayHaveBeenRemovedDuringRebuild(entry.rid)
          || replaced.getVectorIdsForRid(entry.rid).length > 0)) {
        // Neither live nor tombstoned: the id was never on a page and no later reader has a use for it
        droppedMintedIds++;
        continue;
      }
      rebuilt.addOrUpdate(entry.vectorId, entry.isCompacted, entry.absoluteFileOffset, entry.rid, false);
      if (replaced != null && replaced.isDeleted(entry.vectorId))
        rebuilt.markDeleted(entry.vectorId);
    }
    if (droppedMintedIds > 0)
      LogManager.instance().log(this, Level.FINE,
          "Rebuild of index %s left %d vector ids out of the location index: minted from records that a commit has removed or given an id since",
          indexName, droppedMintedIds);
    if (replaced != null)
      for (int id = Math.max(0, idsFrom); id < nextId.get(); id++)
        if (!rebuilt.isLive(id) && !rebuilt.isDeleted(id)) {
          if (replaced.isLive(id)) {
            final long offsetAndFlag = replaced.getOffsetAndFlag(id);
            final RID rid = replaced.getRid(id);
            if (offsetAndFlag != VectorLocationIndex.ABSENT && rid != null)
              rebuilt.addOrUpdate(id, VectorLocationIndex.isCompactedOf(offsetAndFlag), VectorLocationIndex.offsetOf(offsetAndFlag),
                  rid, false);
          } else if (replaced.isDeleted(id))
            rebuilt.addOrUpdate(id, false, 0L, null, true);
        }
    // An id below the snapshot that the pages did not yield either: a commit that had replayed its index operations (handing out
    // the id and recording its location) when the snapshot was taken, and had not yet written its pages when they were read, which
    // is what a page reader sees of a commit until its second phase. The loop above starts at the snapshot and cannot know it, so
    // the record would be left with no location while the pages hold its vector (issue #12828). Only a live location of a record the
    // rebuilt index has no live id for is taken over: an id the pages answered for, or one a record left out of the pages on purpose
    // shares with another, is never one of those.
    if (replaced != null) {
      final int below = Math.min(Math.max(0, idsFrom), nextId.get());
      final PrimitiveIterator.OfInt replacedLive = replaced.getAllVectorIds().iterator();
      while (replacedLive.hasNext()) {
        final int id = replacedLive.nextInt();
        if (id >= below)
          break;
        if (rebuilt.isLive(id) || rebuilt.isDeleted(id))
          continue;
        final long offsetAndFlag = replaced.getOffsetAndFlag(id);
        final RID rid = replaced.getRid(id);
        if (offsetAndFlag != VectorLocationIndex.ABSENT && rid != null && rebuilt.getVectorIdsForRid(rid).length == 0)
          rebuilt.addOrUpdate(id, VectorLocationIndex.isCompactedOf(offsetAndFlag), VectorLocationIndex.offsetOf(offsetAndFlag), rid,
              false);
      }
    }
    // The rebuilt index only knows the ids that are still live, so its high-water mark can be lower than the one
    // already handed out. Carry the sequence over, or the next insert would reuse an id a tombstone still refers to.
    // A renumbering compaction (issue #5870) already reset `nextId` to the dense live count before calling this,
    // so on that path the two operands are equal and the max is a no-op - the dense count IS the carried sequence.
    rebuilt.setNextId(Math.max(rebuilt.getNextId(), nextId.get()));
    residentLocations = rebuilt;
    // The search vector cache is keyed by vector id, and a renumbering compaction (issue #5870) hands every id to a
    // different record: a surviving entry would score graph nodes against the vector of whichever record held that
    // id before (issue #8957). Cleared in the same critical section that publishes the new ids. Every publish clears, not only the
    // renumbering one: rebuilds are rare and heavy, and a single rule is easier to keep correct than a per-caller flag.
    final FlatVectorCache staleCache = searchVectorCache;
    if (staleCache != null)
      staleCache.clear();
    final BinaryCodeCache staleCodes = searchBinaryCodes;
    if (staleCodes != null)
      staleCodes.clear();
    // The replacement is the complete live set, read from the pages by the caller that built it, so it satisfies
    // the deferred load of issue #6722 outright - materialising afterwards would parse the same pages a second
    // time and then overwrite this instance with the result. Ordered after the swap: a reader that sees the flag
    // flip must see the instance it vouches for.
    locationsMaterialized = true;
  }

  /**
   * An immutable copy of the locations {@code vectorIds} currently resolve to, for a graph or PQ build to read
   * without being disturbed by concurrent writes.
   * <p>
   * Since issue #5588 the snapshot is a location index of the same shape as the live one rather than a
   * {@code Map<Integer, VectorLocation>}: the map carried the whole per-entry overhead the primitive layout exists
   * to remove, allocated in full for the duration of a build and on top of the live index it was copied from.
   *
   * @param source    the location index to copy from
   * @param vectorIds the ids the build will walk
   */
  private static VectorLocationIndex snapshotOf(final VectorLocationIndex source, final int[] vectorIds) {
    final VectorLocationIndex snapshot = new VectorLocationIndex(Math.max(16, vectorIds.length));
    for (final int vectorId : vectorIds) {
      final long offsetAndFlag = source.getOffsetAndFlag(vectorId);
      if (offsetAndFlag == VectorLocationIndex.ABSENT)
        continue;
      final RID rid = source.getRid(vectorId);
      if (rid != null)
        snapshot.addOrUpdate(vectorId, VectorLocationIndex.isCompactedOf(offsetAndFlag),
            VectorLocationIndex.offsetOf(offsetAndFlag), rid, false);
    }
    return snapshot;
  }

  /**
   * Merge one page entry into the live set being rebuilt, applying LSM merge-on-read: the highest vector id for a
   * RID wins, and on a tie the entry read later wins (pages are parsed in write order). A winning tombstone removes
   * the RID from the live set instead of adding it.
   */
  private static void mergeEntryIntoLiveSet(final Map<RID, VectorEntryForGraphBuild> liveSet,
      final LSMVectorIndexPageParser.VectorEntry entry, final boolean isCompacted) {
    final VectorEntryForGraphBuild existing = liveSet.get(entry.rid);
    if (existing != null && entry.vectorId < existing.vectorId)
      return; // superseded by a newer vector for the same RID

    if (entry.deleted)
      liveSet.remove(entry.rid);
    else
      liveSet.put(entry.rid,
          new VectorEntryForGraphBuild(entry.vectorId, entry.rid, isCompacted, entry.absoluteFileOffset,
              entry.entryLength));
  }

  /**
   * Helper class for collecting vector entries during graph build.
   * Used to avoid race conditions with concurrent VectorLocationIndex modifications.
   */
  private static class VectorEntryForGraphBuild {
    // Not final: a compaction renumbers the live set densely from 0 (issue #5870), reassigning this in place so
    // every reader of the same liveEntries collection - including the caller that fed it in - observes the new id.
    int       vectorId;
    final RID rid;
    // Not final: a compaction rewrites the data file underneath the live set and re-points these at the new file.
    boolean   isCompacted;
    long      absoluteFileOffset;
    /** Size of the entry on its page, or -1 when it was recovered from a document instead of read from a page. */
    final int entryLength;

    VectorEntryForGraphBuild(final int vectorId, final RID rid, final boolean isCompacted,
        final long absoluteFileOffset) {
      this(vectorId, rid, isCompacted, absoluteFileOffset, -1);
    }

    VectorEntryForGraphBuild(final int vectorId, final RID rid, final boolean isCompacted,
        final long absoluteFileOffset, final int entryLength) {
      this.vectorId = vectorId;
      this.rid = rid;
      this.isCompacted = isCompacted;
      this.absoluteFileOffset = absoluteFileOffset;
      this.entryLength = entryLength;
    }
  }

  public static class LSMVectorIndexFactoryHandler implements IndexFactoryHandler {
    @Override
    public IndexInternal create(final IndexBuilder<? extends Index> builder) {
      final BucketLSMVectorIndexBuilder vectorBuilder = (BucketLSMVectorIndexBuilder) builder;
      final LSMVectorIndexMetadata vectorMetadata = vectorBuilder.getVectorMetadata();

      // "dimensions" is the one vector setting with no usable default: every put() and every graph
      // build compares the candidate vector length against metadata.dimensions, so a zero (or
      // negative) value yields an index that silently accepts writes and never indexes a single
      // vector. Refusing it here covers all creation entry points at once - SQL METADATA, the
      // schema builders and the importers - instead of only the SQL one (issue #5607).
      // The exception is an index that asks to be sized by its first vector (issue #10915): the schema-before-data order of a
      // script that creates the index and then writes its data
      if (vectorMetadata.dimensions < 1 && !vectorMetadata.sizeOnFirstVector)
        throw new IndexException(
            "LSM_VECTOR index '" + builder.getIndexName() + "' requires a positive 'dimensions' setting (got "
                + vectorMetadata.dimensions
                + "): it must match the number of components of the indexed vectors, e.g. METADATA {\"dimensions\": 384}, or the "
                + "index must take them from its first vector: METADATA {\"sizeOnFirstVector\": true}");

      // Reject the (encoding=INT8, quantization=INT8) combination: wire/storage is already int8,
      // and JVector's internal INT8 scalar quantization re-runs the same lossy reduction on the
      // float vectors we just dequantized at ingest. The user's intent is almost certainly one or
      // the other, not both. If a future use case justifies this combination, lift the guard with
      // a deliberate justification - silent double-processing is the failure mode we are blocking.
      if (vectorMetadata.encoding == VectorEncoding.INT8 && vectorMetadata.quantizationType == VectorQuantizationType.INT8)
        throw new IndexException(
            """
            Combining encoding=INT8 with quantization=INT8 is redundant: the property is already byte-quantized \
            at the wire level, so JVector's internal INT8 scalar quantization would re-quantize the \
            dequantized floats. Pick one (encoding=INT8 for payload/storage savings, OR quantization=INT8 \
            for index-internal compression) but not both.""");

      // Property-type / encoding consistency: the document property type is what callers actually
      // pass into put(); the encoding is what the index expects. A mismatch (e.g. ARRAY_OF_FLOATS
      // property declared with encoding=INT8) yields a value that toFloatArray cannot dequantize
      // and the put() path either silently treats stored floats as if they were the int8 input
      // (encoding=INT8 + ARRAY_OF_FLOATS), or surfaces a confusing rejection at every query
      // (encoding=FLOAT32 + BINARY). Checking up front turns those silent or late failures into
      // a single clear builder-time error.
      final DocumentType propertyOwner = builder.getDatabase().getSchema().getType(vectorBuilder.getTypeName());
      final String propertyName = vectorBuilder.getPropertyNames()[0];
      final Property property = propertyOwner.getPolymorphicPropertyIfExists(propertyName);
      if (property != null) {
        final Type propertyType = property.getType();
        if (vectorMetadata.encoding == VectorEncoding.INT8 && propertyType != Type.BINARY)
          throw new IndexException(
              "Vector index encoding=INT8 requires property '" + propertyName + "' to be declared as BINARY (one byte per dim), "
                  + "but it is declared as " + propertyType + ". Either change the property type to BINARY or set encoding=FLOAT32.");
        if (vectorMetadata.encoding == VectorEncoding.FLOAT32 && propertyType == Type.BINARY)
          throw new IndexException(
              "Vector index encoding=FLOAT32 (default) does not support a BINARY property '" + propertyName
                  + "'. Either declare the property as ARRAY_OF_FLOATS or set encoding=INT8 to ingest pre-quantized bytes.");
      }

      return new LSMVectorIndex(builder.getDatabase(), builder.getIndexName(), builder.getFilePath(),
          ComponentFile.MODE.READ_WRITE, builder.getPageSize(),
          vectorMetadata.copy(vectorBuilder.getTypeName(), vectorBuilder.getPropertyNames(), -1));
    }
  }

  public static class PaginatedComponentFactoryHandlerUnique implements ComponentFactory.PaginatedComponentFactoryHandler {
    @Override
    public Component createOnLoad(final DatabaseInternal database, final String name, final String filePath,
        final int id,
        final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
      // Check if this is a compacted index file (created during compaction)
      if (filePath.endsWith(LSMVectorIndexCompacted.FILE_EXT))
        return new LSMVectorIndexCompacted(null, database, name, filePath, id, mode, pageSize, version);

      // Otherwise, load as main mutable index
      return new LSMVectorIndex(database, name, filePath, id, mode, pageSize, version).mutable;
    }
  }

  /**
   * Constructor for creating a new index. Every construction-time setting arrives on a single
   * {@link LSMVectorIndexMetadata}, so the metadata is fully populated before the instance escapes;
   * previously the factory passed 17 positional args and then post-mutated {@code metadata.encoding}
   * after the constructor returned (issue #4134), and later a value object whose own field list could
   * (and did) fall behind the metadata's (issue #5639).
   * <p>
   * The caller must pass an instance it does not keep - typically {@link LSMVectorIndexMetadata#copy} of
   * the builder's - because {@code buildState} and the corpus-dependent fields are per-index state.
   */
  public LSMVectorIndex(final DatabaseInternal database, final String name, final String filePath,
      final ComponentFile.MODE mode, final int pageSize, final LSMVectorIndexMetadata metadata) {
    try {
      this.indexName = name;

      this.metadata = metadata;

      this.lock = new ReentrantReadWriteLock();
      warnIfLocationCacheSizeConfigured(database);
      this.residentLocations = new VectorLocationIndex();
      this.ordinalToVectorId = new int[0];
      this.nextId = new AtomicInteger(0);
      this.status = new AtomicReference<>(INDEX_STATUS.AVAILABLE);

      // Initialize graph lifecycle management
      this.graphState = GraphState.LOADING;
      this.mutationsSinceSerialize = new AtomicInteger(0);

      // Initialize compaction fields
      this.currentMutablePages = new AtomicInteger(0); // No page0 - start with 0 pages
      this.minPagesToScheduleACompaction = database.getConfiguration()
          .getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE);
      this.compactedSubIndex = null;

      // Create the component that handles page storage
      this.mutable = new LSMVectorIndexMutable(database, indexName, filePath, mode, pageSize);
      this.mutable.setMainIndex(this);

      // Create graph file component (same timing as mutable - outside transaction)
      final String graphFileName = indexName + "_vecgraph";
      final String graphFilePath = filePath + "_vecgraph";
      this.graphFile = new LSMVectorIndexGraphFile(database, graphFileName, graphFilePath, mode, pageSize);
      this.graphFile.setMainIndex(this);
      database.getSchema().getEmbedded().registerFile(this.graphFile);

      // Create PQ file handler for Product Quantization (zero-disk-I/O search)
      // Note: PQ file uses direct I/O (not ArcadeDB pages) since it's loaded entirely into memory
      this.pqFile = createPQFileWithFallback(mutable.getFilePath());

      LogManager.instance()
          .log(this, Level.FINE, "Created LSMVectorIndex: indexName=%s, vectorFileId=%d, graphFileId=%d", indexName,
              mutable.getFileId(), graphFile.getFileId());

      initializeGraphIndex();
    } catch (final IOException e) {
      throw new IndexException("Error on creating index '" + name + "'", e);
    }
  }

  /**
   * Constructor for loading an existing index
   */
  protected LSMVectorIndex(final DatabaseInternal database, final String name, final String filePath, final int id,
      final ComponentFile.MODE mode, final int pageSize, final int version) throws IOException {
    this.indexName = name;

    this.metadata = new LSMVectorIndexMetadata(null, new String[0], -1);
    this.lock = new ReentrantReadWriteLock();
    warnIfLocationCacheSizeConfigured(database);
    this.residentLocations = new VectorLocationIndex();
    this.ordinalToVectorId = new int[0];
    this.nextId = new AtomicInteger(0);
    this.status = new AtomicReference<>(INDEX_STATUS.AVAILABLE);

    // Initialize graph lifecycle management
    this.graphState = GraphState.LOADING;
    this.mutationsSinceSerialize = new AtomicInteger(0);

    // Create the component that handles page storage
    this.mutable = new LSMVectorIndexMutable(database, name, filePath, id, mode, pageSize, version);
    this.mutable.setMainIndex(this);

    // Discover and load graph file if it exists on disk.
    // If no graph file exists yet, graphFile stays null and will be created lazily
    // by getOrCreateGraphFile() when buildGraphFromScratch() first needs to persist.
    this.graphFile = discoverAndLoadGraphFile();
    if (this.graphFile != null)
      this.graphFile.setMainIndex(this);

    // Create PQ file handler (for zero-disk-I/O search)
    // PQ data will be loaded after schema loads metadata (see loadVectorsAfterSchemaLoad)
    this.pqFile = createPQFileWithFallback(mutable.getFilePath());

    // Initialize compaction fields
    this.currentMutablePages = new AtomicInteger(mutable.getTotalPages());
    this.minPagesToScheduleACompaction = database.getConfiguration()
        .getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE);

    // Discover and load compacted sub-index file if it exists (critical for replicas after compaction)
    LogManager.instance().log(this, Level.FINE, "Attempting to discover compacted sub-index for index: %s", null, name);
    this.compactedSubIndex = discoverAndLoadCompactedSubIndex();
    if (this.compactedSubIndex != null) {
      LogManager.instance()
          .log(this, Level.WARNING, "Successfully loaded compacted sub-index: %s (fileId=%d)",
              this.compactedSubIndex.getName(),
              this.compactedSubIndex.getFileId());
    } else {
      LogManager.instance().log(this, Level.FINE, "No compacted sub-index found for index: %s", null, name);
    }

    // DON'T load vectors here - metadata.dimensions is still -1 at this point!
    // Vector loading is deferred until after schema loads metadata via onAfterSchemaLoad() hook.
    // See loadVectorsAfterSchemaLoad() method which is called by LSMVectorIndexMutable.onAfterSchemaLoad()
  }

  private LSMVectorIndexPQFile createPQFileWithFallback(final String primaryBasePath) {
    // Use the component file path as canonical. If legacy PQ exists at a shorter base name, migrate it once.
    final LSMVectorIndexPQFile pq = new LSMVectorIndexPQFile(primaryBasePath);

    // Derive a legacy base path by stripping the first extension (e.g., drop .4.262144.v0.lsmvecidx)
    String legacyBasePath = null;
    final int dot = primaryBasePath.indexOf('.');
    if (dot > 0) {
      legacyBasePath = primaryBasePath.substring(0, dot);
    }

    if (!pq.exists() && legacyBasePath != null) {
      final LSMVectorIndexPQFile legacyPQ = new LSMVectorIndexPQFile(legacyBasePath);
      if (legacyPQ.exists()) {
        try {
          final var targetParent = pq.getFilePath().getParent();
          if (targetParent != null && !Files.exists(targetParent)) {
            Files.createDirectories(targetParent);
          }
          Files.move(legacyPQ.getFilePath(), pq.getFilePath(), StandardCopyOption.REPLACE_EXISTING);
          LogManager.instance().log(this, Level.INFO,
              "Migrated PQ file from legacy path %s to canonical %s", legacyPQ.getFilePath(), pq.getFilePath());
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING,
              "Failed to migrate PQ file from legacy path %s to canonical %s: %s", legacyPQ.getFilePath(),
              pq.getFilePath(),
              e.getMessage());
        }
      }
    }

    return pq;
  }

  /**
   * Load vectors from pages after schema has loaded metadata.
   * Called by LSMVectorIndexMutable.onAfterSchemaLoad() after dimensions are set from schema.json.
   */
  public void loadVectorsAfterSchemaLoad() {
    LogManager.instance()
        .log(this, Level.FINE, "loadVectorsAfterSchemaLoad called for index %s: dimensions=%d, mutablePages=%d, hasGraphFile=%s",
            null, indexName, metadata.dimensions, mutable.getTotalPages(), graphFile != null);

    // CRASH RECOVERY: Check if index was BUILDING when database crashed/shutdown
    try {
      final BUILD_STATE loadedState = BUILD_STATE.valueOf(this.metadata.buildState);
      if (loadedState == BUILD_STATE.BUILDING) {
        // Index was being built when database crashed/shutdown
        LogManager.instance().log(this, Level.WARNING,
            "Vector index '%s' was BUILDING during last shutdown. Marking as INVALID. Run 'REBUILD INDEX %s' to recover.",
            indexName, indexName);

        this.buildState = BUILD_STATE.INVALID;
        this.metadata.buildState = BUILD_STATE.INVALID.name();

        // Persist INVALID state immediately
        try {
          getDatabase().getSchema().getEmbedded().saveConfiguration();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.SEVERE,
              "Failed to persist INVALID state for index '%s' after crash detection", e, indexName);
        }
      } else {
        this.buildState = loadedState;
      }
    } catch (final Exception e) {
      // Old index without buildState field - assume READY
      this.buildState = BUILD_STATE.READY;
      this.metadata.buildState = BUILD_STATE.READY.name();
    }

    // Only load vectors if we have valid metadata (dimensions > 0, or still to be derived) and pages exist - and even then, only note
    // that there is something to read. The parse itself is deferred to the first caller that needs a location
    // (issue #6722): it is one page parse plus one map insert per indexed vector, it produces nothing the page
    // cache can amortise across opens, and a session that opens the database to write one document or to read an
    // unrelated type used to pay all of it. The graph is deferred at this very same call site for the same
    // reason, so this makes the cheap half of the pair behave like the expensive half already does.
    // An index that takes its dimensions from its first vector and has none yet (issue #10915) needs them too: it derives them
    // from the vectors its records hold, through the locations, when the schema was saved before the decision (issue #13214)
    if ((metadata.dimensions > 0 || metadata.sizeOnFirstVector) && mutable.getTotalPages() > 0) {
      this.deferredPQLoad = metadata.quantizationType == VectorQuantizationType.PRODUCT && pqFile != null;
      this.locationsMaterialized = false;
      LogManager.instance()
          .log(this, Level.FINE,
              "Deferring the vector location load of index %s to its first use (dimensions=%d, pages=%d, fileId=%d)",
              null, indexName, metadata.dimensions, mutable.getTotalPages(), mutable.getFileId());
    } else {
      LogManager.instance()
          .log(this, Level.FINE, "Skipping vector load for index %s (dimensions=%d, pages=%d)", null, indexName,
              metadata.dimensions, mutable.getTotalPages());
    }
  }

  /**
   * The resident location index, materialised first if this is the first access since the database was opened.
   * <p>
   * Every reader and writer of the locations goes through here rather than through the field, which is what makes
   * the deferral of issue #6722 structural instead of a rule each new call site has to remember. The steady-state
   * cost is one volatile boolean read on a branch that predicts perfectly once the index has been materialised.
   *
   * @return the location index, fully populated
   */
  private VectorLocationIndex vectorIndex() {
    if (!locationsMaterialized)
      materializeLocations();
    return residentLocations;
  }

  /**
   * Parse the index pages into the resident location map, once, on whichever thread gets there first (issue #6722).
   * <p>
   * Everything this does used to run inside {@link #loadVectorsAfterSchemaLoad()}, on the thread opening the
   * database; the only change is when. The failure handling is deliberately the same too: one attempt, a warning
   * if it fails, and the index carries on with whatever was read - retrying on the next access would turn a
   * corrupt page into a full re-parse per query instead of per open.
   */
  private void materializeLocations() {
    // The loader reaches the location index through the field, not through vectorIndex(), so this cannot normally
    // recurse. Kept anyway because a future call site inside the load would otherwise deadlock on a non-reentrant
    // lock or, worse, load twice: a re-entrant caller is inside the population and must see the instance as it is.
    // It says so at WARNING rather than returning quietly: handing back a half-filled map is the right thing to do
    // for a caller that is inside the fill, but it is a silent under-materialisation for anyone else, and the
    // comment above will not catch it if the invariant is ever broken (PR #6731 review).
    if (locationsLoadLock.isHeldByCurrentThread()) {
      LogManager.instance().log(this, Level.WARNING,
          "Re-entrant materialisation of the location index of %s: a call site inside the load asked for the map "
              + "it is filling, so it sees only what has been read so far", indexName);
      return;
    }

    locationsLoadLock.lock();
    try {
      if (locationsMaterialized)
        return; // another thread materialised it while this one waited

      // The whole point of the dedicated lock is that this scan does NOT run inside the index-wide exclusive
      // section, so record whether it did and let a test assert on it (PR #6731 review) - the invariant lives in
      // the call sites, which is exactly the kind of thing that regresses silently when one of them moves.
      if (lock.isWriteLockedByCurrentThread())
        materializedUnderWriteLock = true;

      if (locationLoadAbandoned) {
        // What the abandoned attempt read is thrown away here rather than when it failed: under an OutOfMemoryError the
        // failure handler is the worst place to allocate, and nothing reads the map before this attempt latches it.
        residentLocations = new VectorLocationIndex();
        locationLoadIncomplete = null;
        locationLoadAbandoned = false;
      }

      boolean abandoned = false;
      try {
        LogManager.instance()
            .log(this, Level.FINE, "Loading vectors for index %s on first use (dimensions=%d, pages=%d, fileId=%d)",
                null, indexName, metadata.dimensions, mutable.getTotalPages(), mutable.getFileId());

        loadVectorsFromPages();

        // Graph will be lazy-loaded on first search via ensureGraphAvailable()
        // Don't build it here - causes deadlock during database load when PageManager isn't fully ready
        LogManager.instance().log(this, Level.FINE,
            "Successfully loaded %d vector locations for index %s (graph will be lazy-loaded on first search)",
            null, residentLocations.size(), indexName);

        // Load PQ data if PRODUCT quantization is enabled. Deferred together with the locations rather than
        // separately: the ordinals a PQ search resolves are the ones this map hands out, so the two are only ever
        // useful as a pair, and splitting them would buy a second lazy gate for no saving. Before the latch below, so a
        // reader that sees the locations materialised sees the codebooks too. With a failure handling of its own:
        // codebooks that cannot be read say nothing about the ids on disk, so they must not refuse vector writes (issue
        // #9892) - the index answers approximate searches exactly instead.
        if (deferredPQLoad)
          try {
            if (pqFile.loadPQ()) {
              final PQVectors loaded = pqFile.getPQVectors();
              // Bound to no map yet: no graph is chosen, and the reopen route that chooses one adopts them only for the
              // graph their recorded fingerprint names (issues #10698, #10786)
              this.pqCodes = loaded != null ?
                  new PQCodes(pqFile.getProductQuantization(), loaded, null, pqFile.codebookStatsOf(loaded)) :
                  null;
              LogManager.instance().log(this, Level.INFO,
                  "PQ data loaded for index %s: %d vectors ready for zero-disk-I/O search",
                  indexName, loaded != null ? loaded.count() : 0);
            }
          } catch (final Exception e) {
            if (LSMVectorIndexPageParser.isInterruption(e))
              throw e;
            LogManager.instance().log(this, Level.WARNING,
                "Could not load the PQ data of index %s, approximate searches fall back to exact ones: %s", indexName,
                e.getMessage());
          }
      } catch (final Exception e) {
        if (LSMVectorIndexPageParser.isInterruption(e)) {
          // Interrupted, or the database closed under it: transient, exactly like the Error below, and handled the same
          // way (issue #9892). Latching here is what left whole files unread for the life of the process.
          abandoned = true;
          throw e instanceof RuntimeException r ? r : new IndexException("Interrupted loading the vectors of index '" + indexName + "'", e);
        }
        LogManager.instance()
            .log(this, Level.WARNING, "Could not load vectors from pages for index %s: %s", indexName, e.getMessage());
        this.graphState = GraphState.LOADING;
        // Whatever the parse did not reach may hold ids above the ones it read.
        markLocationLoadIncomplete("the load failed: " + e);
      } catch (final Error e) {
        // An OutOfMemoryError (or any Error) is not the corrupt index the one-attempt contract is about: it is
        // transient, and latching the half-filled map would leave the allocator below the ids of every page the load
        // never reached for the life of the process, so each insert would take an id a live record already owns
        // (issue #9892). Leave the materialisation open: the next access loads again, from an empty map.
        abandoned = true;
        throw e;
      } finally {
        if (abandoned)
          locationLoadAbandoned = true;
        else {
          // The load may have thrown AFTER inserting entries, and the failure above is swallowed by design (one
          // attempt, carry on with whatever was read). Leaving the allocator at 0 on top of those entries is exactly
          // what allocateVectorId() exists to prevent: the next put() would hand out 0, 1, 2... and addOrUpdate
          // would supersede live vectors instead of adding new ones (issue #6762). A no-op on the success path,
          // where loadVectorsFromPages() already computed the same value.
          syncNextIdWithResidentLocations();
          // Written last, and volatile: a thread that reads it true has a happens-before edge on every entry the
          // loop above put into the map, which is what lets vectorIndex()'s fast path hand the instance out with no
          // lock at all. Set even when the load threw, so the one-attempt contract above holds.
          this.locationsMaterialized = true;
        }
      }
    } finally {
      locationsLoadLock.unlock();
    }
  }

  /**
   * Reserve the next vector id.
   * <p>
   * The sequence is derived from the highest id already on disk, and that high-water mark is something only the
   * load knows: an id handed out before the locations have been materialised would restart at 0 and silently
   * supersede the entries it collides with, so an insert into a reopened index loses a vector per insert instead
   * of adding one (issue #6722). The gate is the whole point of routing every allocation through here.
   *
   * @return an id no live or tombstoned vector of this index has ever used
   */
  private int allocateVectorId() {
    vectorIndex();
    return nextId.getAndIncrement();
  }

  /**
   * Records that the location load missed entries on disk, so the allocator cannot be trusted to stay above every id
   * already handed out. Logged once at SEVERE: from here on vector writes to this index fail until it is rebuilt.
   */
  private void markLocationLoadIncomplete(final String reason) {
    if (locationLoadIncomplete != null)
      return;
    locationLoadIncomplete = reason;
    LogManager.instance().log(this, Level.SEVERE,
        "Vector index '%s' could not read every entry of its pages (%s): new vectors are refused (an insert, or an "
            + "update that changes a vector), since their ids could collide with the unread ones. Rebuild the index "
            + "(REBUILD INDEX or CHECK DATABASE FIX)", indexName, reason);
  }

  /**
   * Refuses a vector write when the allocator only knows part of the ids on disk: the alternative is minting an id a
   * live record already owns, and that record silently drops out of vector search.
   */
  private void checkIdAllocatorIsComplete() {
    vectorIndex();
    final String reason = locationLoadIncomplete;
    if (reason != null)
      throw new IndexException("Vector index '" + indexName + "' refuses new vectors (an insert, or an update that changes "
          + "a vector): its location load was incomplete (" + reason + "), so a new vector id could collide with an "
          + "existing one. Deleting stays possible. Rebuild the index (REBUILD INDEX " + indexName
          + " or CHECK DATABASE FIX)");
  }

  /**
   * Whether this index holds any vector at all, answered without materialising the location map (issue #6722).
   * <p>
   * Exists for the close-time predicates: {@link #needsGraphBuild} runs on every {@link #flush()}, including the
   * one a session that never touched this index still triggers on close, and forcing the deferred parse there
   * would hand back at close exactly the cost the deferral removes from open. Before the locations are
   * materialised nothing can have mutated them, so "does this index hold vectors" is precisely "does it have
   * pages" - a counter rather than a scan. The two answers differ only for an index whose every entry is a
   * tombstone, where this one is the conservative direction: it says yes, and the build it lets through finds
   * nothing to do.
   */
  private boolean hasAnyVectors() {
    if (locationsMaterialized)
      return residentLocations.size() > 0;
    return mutable.getTotalPages() > 0 || (compactedSubIndex != null && compactedSubIndex.getTotalPages() > 0);
  }

  /**
   * Discovers and loads the compacted sub-index file if it exists.
   * This is critical for replicas after compaction, where VectorLocationIndex entries
   * may reference fileId of the compacted file, but the compacted component isn't loaded.
   *
   * @return The loaded compacted sub-index, or null if none found
   */
  private LSMVectorIndexCompacted discoverAndLoadCompactedSubIndex() {
    try {
      final DatabaseInternal database = getDatabase();
      final String componentName = mutable.getName();

      // Extract the index name prefix (everything up to the last '_')
      final int lastUnderscore = componentName.lastIndexOf('_');
      if (lastUnderscore == -1) {
        // No underscore in name - no compacted file expected
        return null;
      }

      final String namePrefix = componentName.substring(0, lastUnderscore);

      // First, check if compacted file is already loaded in schema (all files)
      // This handles the case where the file was already loaded by LocalSchema.load()
      for (int i = 0; i < 1000; i++) {  // Check up to 1000 file IDs
        try {
          final Component comp = database.getSchema().getFileByIdIfExists(i);
          if (comp instanceof LSMVectorIndexCompacted) {
            final String compName = comp.getName();
            if (compName.startsWith(namePrefix + "_") && !compName.equals(componentName)) {
              LogManager.instance()
                  .log(this, Level.SEVERE, "Found existing compacted sub-index in schema: %s (fileId=%d)", compName,
                      comp.getFileId());
              return (LSMVectorIndexCompacted) comp;
            }
          }
        } catch (final Exception e) {
          // File ID doesn't exist, continue
        }
      }

      // If not found in schema, look for ComponentFile in FileManager
      // FileManager tracks all files on disk with their fileIds
      ComponentFile compactedComponentFile = null;
      long highestTimestamp = -1;

      LogManager.instance().log(this, Level.FINE, "Searching FileManager for compacted files with prefix: %s", null, namePrefix);

      for (final ComponentFile file : database.getFileManager().getFiles()) {
        // FileManager.getFiles() is a sparse list: dropped slots are null. Skip them
        // (same defensive pattern used in discoverAndLoadGraphFile() below).
        if (file == null)
          continue;

        final String fileName = file.getComponentName();
        final String fileExt = file.getFileExtension();

        // Check if this is a compacted sub-index file matching our pattern
        if (LSMVectorIndexCompacted.FILE_EXT.equals(fileExt) && fileName.startsWith(namePrefix + "_") && !fileName.equals(
            componentName)) {

          // Extract timestamp from filename to find most recent
          final int lastUnder = fileName.lastIndexOf('_');
          if (lastUnder != -1) {
            try {
              final long timestamp = Long.parseLong(fileName.substring(lastUnder + 1));
              if (timestamp > highestTimestamp) {
                highestTimestamp = timestamp;
                compactedComponentFile = file;
              }
            } catch (final NumberFormatException e) {
              // Not a valid timestamp, skip
            }
          }
        }
      }

      if (compactedComponentFile == null) {
        // No compacted file found
        return null;
      }

      // Load the compacted sub-index using the ComponentFile's metadata (includes fileId)
      final String compactedName = compactedComponentFile.getComponentName();
      final int compactedFileId = compactedComponentFile.getFileId();
      final String compactedPath = compactedComponentFile.getFilePath();
      final int pageSize = compactedComponentFile instanceof PaginatedComponentFile ?
          ((PaginatedComponentFile) compactedComponentFile).getPageSize() :
          mutable.getPageSize();
      final int version = compactedComponentFile.getVersion();

      // Create the compacted index component from the ComponentFile
      final LSMVectorIndexCompacted compactedIndex = new LSMVectorIndexCompacted(this, database, compactedName,
          compactedPath,
          compactedFileId, database.getMode(), pageSize, version);

      // NOTE: Do NOT register with schema here - the file is already registered by LocalSchema.load()
      // when it scans the database directory. Registering twice causes "File with id already exists" error.

      LogManager.instance()
          .log(this, Level.WARNING, "Discovered and loaded compacted sub-index: %s (fileId=%d, pages=%d)",
              compactedName,
              compactedIndex.getFileId(), compactedIndex.getTotalPages());

      return compactedIndex;

    } catch (final Exception e) {
      // A failure here orphans an existing compacted file on disk for the lifetime of the process,
      // silently degrading kNN performance. Log at SEVERE with the stack trace so it is not missed.
      LogManager.instance().log(this, Level.SEVERE, "Error discovering compacted sub-index for %s", e, indexName);
      return null;
    }
  }

  /**
   * Discovers and loads the graph file if it exists.
   * Called during index loading to reconnect with persisted graph topology.
   *
   * @return The loaded graph file, or null if none found
   */
  private LSMVectorIndexGraphFile discoverAndLoadGraphFile() {
    try {
      final DatabaseInternal database = getDatabase();
      final String expectedGraphFileName = mutable.getName() + "_" + LSMVectorIndexGraphFile.FILE_EXT;

      LogManager.instance()
          .log(this, Level.FINE, "Discovering graph file for index %s, looking for: %s", indexName,
              expectedGraphFileName);

      // Look for ComponentFile in FileManager
      for (final ComponentFile file : database.getFileManager().getFiles()) {
        if (file != null && LSMVectorIndexGraphFile.FILE_EXT.equals(file.getFileExtension()) && file.getComponentName()
            .equals(expectedGraphFileName)) {

          final int pageSize = file instanceof PaginatedComponentFile ?
              ((PaginatedComponentFile) file).getPageSize() :
              mutable.getPageSize();

          final LSMVectorIndexGraphFile graphFile = new LSMVectorIndexGraphFile(database, file.getComponentName(),
              file.getFilePath(), file.getFileId(), database.getMode(), pageSize, file.getVersion());

          database.getSchema().getEmbedded().registerFile(graphFile);

          LogManager.instance().log(this, Level.INFO, "Discovered and loaded graph file: %s (fileId=%d)",
              graphFile.getName(),
              graphFile.getFileId());

          return graphFile;
        }
      }

      LogManager.instance()
          .log(this, Level.FINE, "No graph file found in FileManager for index %s. Graph will be built on first search.",
              indexName);
      return null;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error discovering graph file for %s: %s", indexName,
          e.getMessage());
      return null;
    }
  }

  /**
   * Returns the existing graphFile or lazily creates one on disk when needed (e.g. first graph build
   * on an index that was loaded without a persisted .vecgraph file). This avoids creating empty files
   * eagerly in the loading constructor.
   */
  private LSMVectorIndexGraphFile getOrCreateGraphFile() {
    final LSMVectorIndexGraphFile existing = graphFile;
    if (existing != null)
      return existing;

    try {
      final DatabaseInternal db = getDatabase();
      final String graphFileName = indexName + "_" + LSMVectorIndexGraphFile.FILE_EXT;
      // Derive from the BARE index path, exactly as the creating constructor does. mutable.getFilePath()
      // already carries the ".<fileId>.<pageSize>.v<version>.lsmvecidx" suffix, and ComponentFile derives a
      // component's registered name from its path, so appending here produced the name
      // "<index>.<fileId>.<pageSize>.v<version>.lsmvecidx_vecgraph". discoverAndLoadGraphFile() looks for
      // "<mutable.getName()>_vecgraph", which that can never match, so the file was written, never found
      // again, and re-created on every open.
      final String graphFilePath =
          db.getDatabasePath() + File.separator + indexName + "_" + LSMVectorIndexGraphFile.FILE_EXT;
      this.graphFile = new LSMVectorIndexGraphFile(db, graphFileName, graphFilePath,
          db.getMode(), mutable.getPageSize());
      this.graphFile.setMainIndex(this);
      db.getSchema().getEmbedded().registerFile(this.graphFile);
      LogManager.instance().log(this, Level.INFO, "Created graph file on demand for index: %s", indexName);
      return graphFile;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Could not create graph file for index %s: %s",
          indexName, e.getMessage());
      return null;
    }
  }

  /**
   * Initialize graph index - called during index creation/loading.
   * For new indexes, builds graph immediately. For loaded indexes, graph is lazy-loaded on first search.
   */
  private void initializeGraphIndex() {
    // For newly created indexes (during constructor), build graph immediately
    // For loaded indexes, graph will be lazy-loaded on first search via ensureGraphAvailable()
    if (vectorIndex().size() > 0 && graphState == GraphState.LOADING) {
      // Check if we can lazy-load from persisted graph
      final LSMVectorIndexGraphFile gf = graphFile;
      if (gf != null && gf.hasPersistedGraph()) {
        LogManager.instance().log(this, Level.INFO, "Graph will be lazy-loaded from disk for index: %s", indexName);
        return;
      }

      // No persisted graph - build now for new indexes
      // NOTE: buildGraphFromScratch() manages locking internally
      // Don't hold lock here - JVector uses parallel threads during graph build
      buildGraphFromScratch();
    }
  }

  /**
   * A persisted graph {@link #ensureGraphAvailable()} decided is eligible for reuse as a prefix (issue #6655),
   * carrying exactly what {@link #reuseStalePrefixGraph} needs to act on that decision after the write lock
   * detecting it has been released.
   *
   * @param loadedGraph              the graph loaded from disk, already verified against the manifest
   * @param ordinalToVectorId        the ids the graph's ordinals resolve to, followed by every live vector the
   *                                 graph does not cover. NOT "every live id": since issue #7842 the leading
   *                                 {@code graphSize} entries are what the graph was BUILT over, which may include
   *                                 ids that have since been tombstoned (PR #7844 review)
   * @param graphSize                how many of {@code ordinalToVectorId}'s leading entries the graph covers
   * @param vectorProp               the vector property name, for reading the gap vectors back
   * @param unreachableOrdinals      ordinals of the loaded graph its own build could not link, from the manifest
   *                                 (issue #7190) - never {@code null}
   * @param tombstonedOrdinals       how many of those leading entries answer for a vector that has since been
   *                                 deleted, charged to the rebuild schedule by {@link #reuseStalePrefixGraph}
   * @param graphFingerprint         the fingerprint the manifest certifies for the graph's own ordinals, which is the
   *                                 identity the PQ codes paired with it must record (issue #10698)
   */
  private record ReuseCandidate(ImmutableGraphIndex loadedGraph, int[] ordinalToVectorId, int graphSize,
                                 String vectorProp, int[] unreachableOrdinals, int tombstonedOrdinals,
                                 long graphFingerprint) {
  }

  /**
   * {@code true} while {@link #ensureGraphAvailable()} still has work to do: either no graph has been materialised
   * in memory for this instance yet ({@link GraphState#LOADING}), or one has not been but a write already promoted
   * the state past LOADING ({@link #persistedGraphUnresolved} - issue #6772).
   * <p>
   * The second disjunct is the one that makes an ingest-then-query session reach the same persisted-graph load and
   * prefix reuse (issue #6655) a query-only session gets. Without it the promotion {@code put()}/{@code putBatch()}
   * /{@code remove()} perform on the first write closes the door on the load for the rest of the session, and the
   * first search pays a full synchronous rebuild through {@link #rebuildGraphBeforeSearch()}'s null-graph arm
   * instead.
   * <p>
   * That disjunct is additionally conditioned on {@link #graphIndex} being null, which is the structural half of
   * the answer: whatever the latch says, an index that already has a graph in memory has nothing left for
   * {@link #ensureGraphAvailable()} to do, and this is what keeps a publish path that forgets to clear the latch
   * (the chunked initial build reaches one through {@link #buildGraphFromScratchWithRetry}, but nothing forces a
   * future one to) from making every search reload and re-validate a graph that is already resident.
   * <p>
   * The third disjunct, {@link #firstGraphBuildRunning}, covers a from-scratch build that runs with no graph resident
   * (issue #13212): that build clears the latch and promotes the state past LOADING before it publishes the graph, so
   * without it a search arriving mid-build would answer from the delta buffer alone. It is read AFTER the latch on
   * purpose: {@link #buildGraphFromScratchWithRetry} raises the flag before it clears the latch, so a read that finds
   * the latch cleared is guaranteed to find the flag raised (or the build finished and the flag lowered).
   */
  private boolean graphNotYetMaterialised() {
    return graphState == GraphState.LOADING || (persistedGraphUnresolved && graphIndex == null) || firstGraphBuildRunning;
  }

  /**
   * Loads the graph of this index now instead of on the first search (issue #8852), so a service can pay the cost
   * of a restart before the first user query arrives. A no-op when the graph is already resident. Safe to call
   * from any thread and concurrently with searches: it goes through the same one-owner protocol a search does.
   */
  @Override
  public void warmUp() {
    ensureGraphAvailable(WorkGuard.forCommandDeadline(null));
  }

  /**
   * Whether this instance has a graph resident: it has been searched, or built, in this process. A schema reload re-creates
   * every index cold (issue #10021), and this is how it knows to warm this one's successor in the background instead of
   * leaving the cost to the first search. An index never searched since the database opened has nothing to lose, and is
   * not warmed: that would charge a replica for indexes nobody queries.
   */
  @Override
  public boolean isWarm() {
    return graphIndex != null;
  }

  /**
   * Ensure graph is available for searching. Lazy-loads from disk if needed.
   * This is the entry point for all search operations.
   * <p>
   * Reached on the first search of a session whether or not that session has already written to the index
   * (issue #6772): see {@link #graphNotYetMaterialised()}.
   * <p>
   * Every wait in here - for {@link #graphBuildLock}, for a build another search owns, for the build this search hands
   * off - checks {@code guard} between two slices of {@link #GUARDED_WAIT_SLICE_MS}, so a statement that is terminated
   * or runs out of time stops waiting instead of sitting out a build of the whole corpus (issue #9896).
   */
  private void ensureGraphAvailable(final WorkGuard guard) {
    if (!graphNotYetMaterialised())
      return; // Graph already available or being built

    // Materialise the locations before graphBuildLock rather than through the vectorIndex() calls below, which
    // run under it (issue #6722): the deferred parse is O(index size) page reads, and paying it inside the mutex
    // would make every other builder on this index wait out a scan that has nothing to do with graph building.
    vectorIndex();
    deriveDimensionsFromData();

    // Serialize against buildGraphFromScratch() and other concurrent callers of this method, the same way
    // buildGraphFromScratchWithRetry() serializes builders against each other (issue #6713). The persisted-graph
    // validation below is O(live vector count) - for quantization types without inline storage it is one document
    // lookup plus one property read per live vector - and used to run entirely under lock.writeLock(), stalling
    // every reader and writer of the index for the whole scan on a session's first search that finds a persisted
    // graph after a reopen, exactly the stall issue #5391 already moved buildGraphFromScratchExclusively's own
    // validation loop off of. Builders wait on this mutex; searches and inserts never touch it, so serializing
    // here does not reintroduce the stall. graphBuildLock is reentrant, so the fallback call to
    // buildGraphFromScratch() at the end of this method - which acquires the same lock - is safe from here.
    //
    // Populated below when a stale persisted graph qualifies for reuse as a prefix (issue #6655) instead of
    // falling through to a synchronous buildGraphFromScratch(); consumed after graphBuildLock is released.
    // reuseStalePrefixGraph() does real per-vector I/O for the gap past graphSize, and that must not run while
    // lock.writeLock() is held - it would stall every other reader and writer of this index for as long as the
    // read takes, exactly the stall buildGraphFromScratchWithRetry()'s own javadoc moved the (much larger)
    // full-rebuild validation off this same lock for (issue #5391; PR #6712 review).
    ReuseCandidate prefixReuseCandidate = null;

    // Whether this thread is the one that has to build the graph from scratch. Decided under graphBuildLock and
    // acted on after it is released, for the reason spelled out where it is set (issue #7814).
    boolean buildFromScratch = false;

    // Whether this thread got as far as settling what happens to the on-disk graph. The latch cleared in the
    // finally below means "still to be decided", so only a thread that decided may clear it - and the wait at the
    // top of this locked section throws on an interrupt, which would otherwise reach that finally with both
    // decision variables still at their initial values and clear a latch this thread never owned, while the
    // thread that does own it is still building.
    boolean decisionTaken = false;

    lockGraphBuild(guard);
    try {
      // A from-scratch build another search thread has already decided on runs outside this lock (issue #7814),
      // so waiting it out here is what keeps this thread from repeating the O(live vector count) validation walk
      // below only to queue for a second build of the same corpus. Rechecked rather than assumed on wake-up: a
      // build that failed signals without having published anything, and this thread then decides for itself.
      awaitPendingSearchRebuild(this::graphNotYetMaterialised, guard);
      decisionTaken = true;

      // Double-check after acquiring the lock
      if (!graphNotYetMaterialised())
        return; // Another thread already resolved this while we waited for graphBuildLock

      final PersistedGraphCheck check = loadPersistedGraphOrDecidePrefix();
      if (check.fullyLoaded())
        return;
      prefixReuseCandidate = check.prefix();

      // No persisted graph, load failed, or it was stale with no usable prefix - build from scratch. Skipped
      // when the stale graph was instead reused as a prefix above (issue #6655): that already put the index to
      // work as MUTABLE, and a synchronous rebuild here would throw that work away and pay for it again.
      //
      // DECIDED here and PERFORMED after this lock is released (issue #7814), the same shape the prefix branch
      // below already has. The build now queues for the JVM-wide REBUILD_SEMAPHORE, and this lock must not be
      // held across that wait: every other acquisition of that permit in this class takes it BEFORE
      // graphBuildLock - startAsyncGraphRebuild()'s daemon thread does, and so does the inactivity timer's
      // synchronous arm - and the timer dispatches an async rebuild for an index this session has never loaded
      // (issue #6798), which is precisely the state this method is in. Waiting for a permit while holding the
      // lock its holder is blocked on is a deadlock, broken only by the permit timeout ten minutes later.
      buildFromScratch = prefixReuseCandidate == null;
      if (buildFromScratch)
        searchRebuildPending = true;
    } finally {
      // Cleared in a finally rather than on the success paths only, because the latch means "still to be decided",
      // not "decided successfully" (issue #6772): a graph loaded, a rebuild from scratch, and a load that threw and
      // fell through to the rebuild have all settled the question of what happens to the on-disk graph, and leaving
      // the latch set on any of them would make the NEXT search redo the O(live vector count) validation scan above.
      // A build that fails outright still leaves graphState at LOADING, and graphNotYetMaterialised() keeps
      // answering true on that alone, so the retry this method has always offered is unaffected.
      //
      // The prefix-reuse branch is the exception, and it is deliberately NOT cleared here: it has decided but not
      // yet PUBLISHED - reuseStalePrefixGraph() runs after this lock is released and only sets graphIndex there.
      // Clearing at decision time would open a window in which graphState is already MUTABLE (this session wrote
      // before it searched - the very case this fix exists for), the latch is false, and graphIndex is still null,
      // so a SECOND search thread would find graphNotYetMaterialised() false, fall through to
      // rebuildGraphBeforeSearch(), read that null as "small graph" and run the whole synchronous rebuild this fix
      // removes - the same cost back, gated on a race instead of on a promotion (PR #6784 review). Ownership of the
      // latch passes to reuseStalePrefixGraph(), which clears it under the same mutex once the graph is published.
      // The from-scratch branch is the second exception, for the same reason as the prefix one: it has decided
      // but not yet built, and buildGraphFromScratchWithRetry() clears the latch itself the moment it starts.
      if (decisionTaken && prefixReuseCandidate == null && !buildFromScratch)
        persistedGraphUnresolved = false;
      graphBuildLock.unlock();
    }

    if (buildFromScratch)
      // Hands the ownership back however the build ends. Asked to also clear persistedGraphUnresolved: normally it is
      // already false - buildGraphFromScratchWithRetry() clears it as its first act - but a build that never got that
      // far, because queueing for the permit was interrupted, must not leave the latch set against a decision made and
      // abandoned.
      buildGraphForSearch(this::graphNotYetMaterialised, true, guard);

    if (prefixReuseCandidate != null) {
      // Unlocked with respect to lock.writeLock(): reuseStalePrefixGraph() does its own graphBuildLock-serialized
      // I/O and a brief re-lock only to publish (see its javadoc). A second search thread that slips in between
      // this unlock and that method's own lock() still sees the latch set, so the worst it can do is repeat the
      // validation scan and reach the same decision - one of the two then loses the graphIndex double-check and
      // discards its work. That is exactly what a racing pair already does on the query-only path of issue #6655,
      // where graphState stays LOADING across the same window, and it is bounded by a scan rather than by a
      // rebuild.
      reuseStalePrefixGraph(prefixReuseCandidate, guard);
    }
  }

  /**
   * Outcome of {@link #loadPersistedGraphOrDecidePrefix()}: either the persisted graph was already fully
   * up to date and has been published (nothing more for the caller to do), a stale-but-verified prefix is
   * available for the caller to reuse via {@link #reuseStalePrefixGraph}, or neither and the caller must
   * build from scratch.
   */
  private record PersistedGraphCheck(boolean fullyLoaded, ReuseCandidate prefix) {
    private static final PersistedGraphCheck LOADED   = new PersistedGraphCheck(true, null);
    private static final PersistedGraphCheck UNUSABLE = new PersistedGraphCheck(false, null);
  }

  /**
   * The persisted-graph-on-disk decision shared by {@link #ensureGraphAvailable()} and the async-rebuild path
   * (issue #6859): load it, validate it against the live vector set, and either publish it outright (up to
   * date), hand back a {@link ReuseCandidate} for the caller to reuse as a prefix (stale only because more
   * vectors were added - issue #6655), or say neither is possible.
   * <p>
   * Must be called while holding {@link #graphBuildLock} - it publishes {@link #graphIndex} directly in the
   * "up to date" case, and both callers already serialize their own decision under that lock for exactly this
   * reason. Does no I/O beyond the graph load and the live-set validation scan; the prefix reuse's own gap read
   * happens later, unlocked, in {@link #reuseStalePrefixGraph}.
   */
  private PersistedGraphCheck loadPersistedGraphOrDecidePrefix() {
    // Try to load persisted graph from disk
    // IMPORTANT: If PRODUCT quantization is enabled but there is no PQ data to use, we need to rebuild
    // the graph from scratch so that ordinalToVectorId is consistent between graph and PQ.
    // Loading graph from disk and then building PQ separately causes ordinal mismatch.
    //
    // "No PQ data to use" is asked of hasUsableData(), not exists() (issue #9796): a file that is on disk but cannot be
    // read is no PQ data, and exists() answers it the opposite way from isPQReady(), which sent the open down the route
    // this comment warns against.
    //
    // hasUsableData() only learns that a file is unreadable once a load has been tried, and the PQ is loaded together
    // with the locations (see materializeLocations). ensureGraphAvailable() has done that by the time it gets here, but
    // the async rebuild path has not: so the locations are materialised first, here, rather than assuming the caller did.
    // Only for a PRODUCT-quantized index, and the walk below needs them anyway.
    final boolean productQuantized = metadata.quantizationType == VectorQuantizationType.PRODUCT && pqFile != null;
    if (productQuantized)
      vectorIndex();
    final boolean needsGraphRebuildForPQ = productQuantized && !pqFile.hasUsableData();
    if (needsGraphRebuildForPQ) {
      LogManager.instance().log(this, Level.INFO,
          """
              PRODUCT quantization enabled but there is no usable PQ file (missing, or present and unreadable) - \
              rebuilding graph from scratch for ordinal consistency: %s""",
          indexName);
    }

    final LSMVectorIndexGraphFile gf = graphFile;
    if (gf == null || !gf.hasPersistedGraph() || needsGraphRebuildForPQ)
      return PersistedGraphCheck.UNUSABLE;

    // FIX FOR #3135, NARROWED BY #7842: what a graph ordinal means is not in the graph, and the walk below
    // re-derives it as "the live vector ids, ascending". That derivation is only the array the graph was built
    // with while the live set has not lost a member: tombstone one vector and every ordinal past it slides down
    // by one, so the graph and the array describe different records - which is why #3135 refused such a graph
    // outright. The refusal is an O(N) rebuild for a single tombstone, and it fires on reopen, on the calling
    // search thread, for every index at once (issue #7814).
    //
    // Since #7842 the array is RECORDED next to the graph instead of re-derived, and when that recording is
    // present and still describes these records there is nothing to re-derive and nothing to rebuild: an ordinal
    // whose vector id has been tombstoned is a dead node, and LiveVectorBitsFilter already refuses to return one
    // from a search while the beam keeps walking through it (issue #5558). Only an index whose graph predates the
    // recording - or whose recording no longer matches - still pays the rebuild.
    //
    // The recording is consulted only once something HAS been deleted, and the walk below is left exactly as it
    // was otherwise. That is not caution for its own sake: the walk does not merely rebuild the array, it also
    // re-reads and re-validates every vector, and drops the ones that no longer read back as a vector of the right
    // arity. The recording cannot answer that question, so replacing the walk with it wholesale would trade a
    // check this index has always made for a faster reopen. Deletions are the case where the walk's answer is
    // WRONG rather than merely slower, and that is the case taken here.
    //
    // ISSUE #13343: the generation is read BEFORE the deleted count, and both before the walk below, which runs without the
    // index lock. Compared again under the publish lock, it is what proves that no id left the live set while the walk
    // derived the ordinal map - which the deleted count alone cannot, since a replay that tombstones an id and is undone
    // brings it back to zero.
    final VectorLocationIndex locationsBeforeWalk = vectorIndex();
    final long removalGenerationBeforeWalk = locationsBeforeWalk.getRemovalGeneration();
    if (locationsBeforeWalk.getDeletedCount() > 0) {
      final PersistedGraphCheck viaOrdinalMap = reusePersistedGraphDespiteDeletions(gf, false);
      if (viaOrdinalMap != null)
        return viaOrdinalMap;

      final int liveVectors = vectorIndex().size();
      LogManager.instance().log(this, Level.INFO,
          """
              Deleted vectors detected in index %s of database %s (%d deleted, %d live) and no usable ordinal map \
              is recorded next to its graph - rebuilding it from scratch over those %d vectors to ensure ordinal \
              consistency (issues #3135, #7842)""",
          indexName, getDatabase().getName(), vectorIndex().getDeletedCount(), liveVectors, liveVectors);
      return PersistedGraphCheck.UNUSABLE;
    }

    // ISSUE #8852: nothing deleted, so the ordinal map recorded next to the graph (issue #7842) is still the array
    // the graph was built with, and the location index can vouch for it without the per-vector document read the
    // walk below performs. That read was the whole cost of the first search after a reopen: O(N) document
    // deserializations on the calling thread (2.8 s at 1M vectors, 17.9 s at 10M). Only an exact cover is taken
    // here - a live set the map does not cover completely (vectors added since, or ones the build dropped as
    // unusable) still goes through the walk, which is the one that knows how to tell those apart. PRODUCT included:
    // with nothing deleted its PQ codes are on the same dense ordinal space as the recorded map.
    final PersistedGraphCheck viaOrdinalMap = reusePersistedGraphDespiteDeletions(gf, true);
    if (viaOrdinalMap != null)
      return viaOrdinalMap;

    final Runnable beforeOrdinalWalk = beforeOrdinalWalkForTest;
    if (beforeOrdinalWalk != null)
      beforeOrdinalWalk.run();

    try {
      final var loadedGraph = gf.loadGraph();

      // Rebuild ordinalToVectorId from vectorIndex
      // IMPORTANT: Must match the validation logic used during graph building
      final String vectorProp =
          vectorPropertyName();

      // One read of the location index for the whole walk, both because a per-element accessor call would
      // re-check the materialisation flag on every live vector and because a compaction swaps the instance
      // (issue #5568) - a filter that straddled the swap would mix two generations of offsets.
      final VectorLocationIndex validationLocations = vectorIndex();
      final int[] rebuiltOrdinalToVectorId = validationLocations.getAllVectorIds().filter(id -> {
        final long offsetAndFlag = validationLocations.getOffsetAndFlag(id);
        if (offsetAndFlag == VectorLocationIndex.ABSENT) {
          return false;
        }

        // Re-validate vectors to match graph building logic
        // NOTE: PRODUCT quantization does NOT store vectors in pages - must read from documents like NONE
        final boolean hasInlineQuantization = metadata.quantizationType == VectorQuantizationType.INT8 ||
            metadata.quantizationType == VectorQuantizationType.BINARY;
        if (hasInlineQuantization) {
          // With INT8/BINARY quantization: verify we can read the quantized vector from pages
          try {
            final float[] vector = readVectorFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag),
                VectorLocationIndex.isCompactedOf(offsetAndFlag));
            return vector != null && vector.length == metadata.dimensions && !isUnscorable(vector);
          } catch (final Exception e) {
            return false;
          }
        } else {
          // Without quantization: validate by reading from document.
          try {
            final RID rid = validationLocations.getRid(id);
            if (rid == null)
              return false;
            final Record record = getDatabase().lookupByRID(rid, false);
            if (record == null)
              return false;
            final Document doc = (Document) record;
            final Object vectorObj = doc.get(vectorProp);
            if (vectorObj == null)
              return false;
            final float[] vector = VectorUtils.toFloatArray(vectorObj, metadata.encoding);
            return vector.length == metadata.dimensions && !isUnscorable(vector);
          } catch (final Exception e) {
            return false;
          }
        }
      }).sorted().toArray();

      final Runnable afterOrdinalWalk = afterOrdinalWalkForTest;
      if (afterOrdinalWalk != null)
        afterOrdinalWalk.run();

      final int graphSize = loadedGraph != null ? loadedGraph.size() : 0;
      LogManager.instance().log(this, Level.INFO,
          "Loaded graph from disk for index: %s, graphSize=%d, ordinalToVectorIdLength=%d, vectorIndexSize=%d",
          indexName, graphSize, rebuiltOrdinalToVectorId.length, validationLocations.size());

      // CRITICAL FIX FOR #3722: a persisted graph with fewer nodes than there are active vectors is stale -
      // vectors were added after it was last built and persisted. On database restart deltaVectors (volatile)
      // are lost and graphState is set to IMMUTABLE, so rebuildGraphBeforeSearch() never triggers and search
      // can only find nodes in the stale graph.
      //
      // ISSUE #6106: that comparison is about how MANY vectors there are, and reusing the graph needs to know
      // WHICH ones. The graph is addressed by ordinal, and ordinal i means a record only through the array
      // rebuilt just above; pair a graph with an array from another generation of the live set and every node
      // answers for a record it was never built from - a wrong-but-plausible result, not a failure. Counts
      // cannot separate the two: since the renumbering compaction of issue #5870 every generation's ids are
      // densely [0, N), so two generations holding different records routinely produce arrays of identical
      // length. The manifest written next to the graph records the correspondence itself, and comparing
      // against it is what makes the reuse safe rather than merely plausible.
      final LSMVectorIndexGraphManifest.Content persistedManifest = gf.getManifest().read();

      final String staleReason;
      if (persistedManifest == null) {
        // No manifest: a graph persisted by a version older than this check, or one whose persist was
        // interrupted before it could write one. Judge it the historical way, by node count, rather than
        // forcing every existing index to rebuild on the first open after an upgrade - but widen the
        // comparison to ANY difference, because a graph larger than the live set lines its ordinals up no
        // better than a smaller one: everything past the end of the rebuilt array is dropped as out of
        // bounds, and everything before it can still address the wrong record.
        staleReason = graphSize != rebuiltOrdinalToVectorId.length ?
            "it has no manifest and holds %d nodes against %d active vectors".formatted(graphSize,
                rebuiltOrdinalToVectorId.length) :
            null;
        if (staleReason == null) {
          // Also counted, not only logged: a WARNING is easy to miss, and "is this index still on the weaker
          // comparison?" is a question an operator should be able to ask the stats rather than the log file.
          metrics.incrementUnverifiedGraphReuses();
          LogManager.instance().log(this, Level.WARNING,
              "Vector index %s is reusing a persisted graph that carries no manifest: its %d nodes match the "
                  + "live vector count, but nothing on disk says they describe these records (issue #6106). "
                  + "The next graph persist writes one; REBUILD INDEX forces it now",
              indexName, graphSize);
        }
      } else if (persistedManifest.vectorCount() != rebuiltOrdinalToVectorId.length
          || persistedManifest.fingerprint() != LSMVectorIndexGraphManifest.fingerprintOf(
          rebuiltOrdinalToVectorId, validationLocations::getRid)) {
        staleReason = "it was built over %d records the manifest fingerprints as %s, not over the %d now live".formatted(
            persistedManifest.vectorCount(), Long.toHexString(persistedManifest.fingerprint()),
            rebuiltOrdinalToVectorId.length);
      } else if (graphSize != rebuiltOrdinalToVectorId.length) {
        // The manifest agrees with the live set but the pages do not: a truncated or otherwise damaged
        // persist. Nothing here can repair it, so rebuild.
        staleReason = "the pages hold %d nodes while its manifest and the live set both say %d".formatted(
            graphSize, rebuiltOrdinalToVectorId.length);
      } else
        staleReason = null;

      if (staleReason != null) {
        // ISSUE #6655: a graph stale ONLY because more vectors were added since it was built - no deletions
        // (guaranteed by the getDeletedCount() guard above, which sends an index with tombstones down
        // reusePersistedGraphDespiteDeletions instead) and, when a manifest is present, its fingerprint
        // proves the graph's own ordinals [0, graphSize) still resolve to exactly the records they were built
        // from - is not wrong, only behind. That is the identical staleness rebuildGraphBeforeSearch()'s async
        // policy already tolerates mid-session (a graph missing the newest vectors, not one describing the
        // wrong ones), so it is reused immediately instead of paying a synchronous full rebuild on the calling
        // search thread for however large the WHOLE index has become - the reopen-time counterpart of #6067's
        // close-time deferral, reached through the general stale-persisted-graph path rather than only the
        // deferred-close one. A missing manifest cannot support this: the weak node-count comparison above
        // proves nothing about WHICH records a same-sized graph describes, and a prefix of it proves even
        // less. Below the async-rebuild threshold a synchronous rebuild is already cheap, so it is left alone.
        // vectorIndex.size(), not graphIndex.size() as rebuildGraphBeforeSearch()'s analogous check uses:
        // graphIndex is not yet set on this path (that is the whole point - the persisted graph has not been
        // published to it yet), so the only live-vector count available here is the index's, which is also
        // the more conservative of the two whenever they would differ (rebuiltOrdinalToVectorId.length can
        // be smaller after validation filtering, never larger) - "is this worth deferring" errs towards yes.
        final int[] prefix = persistedManifest != null && graphSize == persistedManifest.vectorCount()
            && graphSize < rebuiltOrdinalToVectorId.length && graphSize > 0
            && validationLocations.size() >= ASYNC_REBUILD_MIN_GRAPH_SIZE
            && persistedManifest.fingerprint() == LSMVectorIndexGraphManifest.fingerprintOf(
            Arrays.copyOf(rebuiltOrdinalToVectorId, graphSize), validationLocations::getRid) ?
            rebuiltOrdinalToVectorId : null;

        if (prefix != null) {
          // Deliberately not done here: reuseStalePrefixGraph() does real I/O for the gap and must run
          // unlocked (see the field javadoc above). Only the decision - not the read - belongs under this
          // lock, same as every other branch in this method.
          return new PersistedGraphCheck(false,
              // Zero by construction: this branch is only reached with no tombstones at all (issue #7842).
              new ReuseCandidate(loadedGraph, prefix, graphSize, vectorProp, persistedManifest.unreachableOrdinals(),
                  0, persistedManifest.fingerprint()));
        }
        LogManager.instance().log(this, Level.INFO,
            "Persisted graph is not usable for index %s: %s - rebuilding from scratch (issues #3722, #6106)",
            indexName, staleReason);
        // Don't use the stale graph as IMMUTABLE - fall through to buildGraphFromScratch() below unless the
        // prefix reuse above already queued a deferred reuse
        return PersistedGraphCheck.UNUSABLE;
      }

      // Graph is up to date - publish it under a brief write lock (issue #6713), then finish PQ
      // (if needed) unlocked, mirroring buildGraphFromScratchExclusively's own publish step.
      final int[] unreachableOrdinals = persistedManifest != null ?
          persistedManifest.unreachableOrdinals() : EMPTY_ORDINALS;

      // Nodes the build that produced this graph could not link are physically in it and unreachable to every beam
      // search, at any efSearch. The session that built it served them from the delta scan; this one has to do the
      // same or they are simply gone while totalVectors still counts them (issue #7190). Read here, BEFORE the
      // publish below and unlocked because it is real I/O, so the graph and the entries that complete it become
      // visible in the same write lock: publishing first and queueing afterwards would leave a window in which a
      // search sees the graph without them, which is the very thing this fix exists to stop. Same order as the
      // stale-prefix path, which reads its gap before publishing for the identical reason.
      final List<DeltaVectorEntry> unreachableEntries = readUnreachableEntries(unreachableOrdinals,
          rebuiltOrdinalToVectorId, rebuiltOrdinalToVectorId.length, vectorProp);

      // ISSUE #10698: the PQ codes were published with the locations, before any graph was chosen, so this is where
      // they are adopted for THIS graph - and they are only if they record it. The exact-cover reopen asks the same
      // question, but its "no" only sends the open here, and without asking again the walk paired that same graph with
      // the very codes the question had refused. The identity is the one the manifest certifies for the array just
      // rebuilt (the comparison above proved them equal), or, for a graph persisted without a manifest, the fingerprint
      // of that array computed here: the same value a manifest would carry for it. That computation is one location
      // lookup per ordinal, O(N), paid only by a PRODUCT index persisted without a manifest, on top of the walk above
      // that already read every vector's document.
      final long graphFingerprint = productQuantized ?
          persistedManifest != null ? persistedManifest.fingerprint() :
              LSMVectorIndexGraphManifest.fingerprintOf(rebuiltOrdinalToVectorId, validationLocations::getRid) : 0L;
      final PQCodes checkedCodes = pqCodes;
      final String pqMismatch = productQuantized ?
          pqCodesMismatch(checkedCodes != null ? checkedCodes.codes() : null, rebuiltOrdinalToVectorId.length,
              graphFingerprint) : null;

      final int queuedUnreachable;
      lock.writeLock().lock();
      try {
        // ISSUE #13343: the walk above ran without this lock, and the only guard against a tombstone sliding the ordinals down - the
        // deleted count read at the top of this method - was read before it. A re-embed (a tombstone for the old id and a new id, so
        // the count does not move) that landed in between leaves an array that lost that id and gained the new one at its end: the
        // length of the graph, with every ordinal after the removed id paired with the id of the next record. Asked again here,
        // where no writer can move it. A location index replaced meanwhile (a compaction, issue #5568) is another generation of ids
        // altogether. A graph with a manifest is judged by the fingerprint above, which covers the ids of the walked array, so a
        // shifted array cannot pass it. A graph without one has nothing else to stand on: it is rebuilt when any id left the live
        // set or came back into it since the deleted count was read. The removal generation, not the deleted count, because a
        // replicated re-embed whose transaction aborted after the walk is undone by forgetting the new id and lifting the old
        // tombstone, which brings the count back to zero on the same instance while the walked array still holds the shift.
        final boolean renumbered = validationLocations != vectorIndex();
        final boolean removedDuringWalk = !renumbered && persistedManifest == null && (validationLocations != locationsBeforeWalk
            || validationLocations.getRemovalGeneration() != removalGenerationBeforeWalk);
        if (renumbered || removedDuringWalk) {
          LogManager.instance().log(this, Level.INFO,
              "Persisted graph is not usable for index %s: %s while its ordinal map was being derived - rebuilding from scratch "
                  + "(issue #13343)", indexName, renumbered ? "the vector ids were renumbered" : "a vector left the live set");
          return PersistedGraphCheck.UNUSABLE;
        }
        // In the same lock as the graph, so no search walks the new graph through codes built for another one, and the
        // codes that were built for it are bound to its map in the same step (issue #10786)
        if (pqMismatch != null)
          dropProductQuantizationCodes();
        else if (productQuantized)
          adoptPQCodesFor(checkedCodes, rebuiltOrdinalToVectorId);
        this.graphIndex = loadedGraph;
        // A graph read from the pages has no on-heap twin (issue #12380)
        this.persistedGraphSource = null;
        this.graphUnreachableOrdinals = unreachableOrdinals;
        this.ordinalToVectorId = rebuiltOrdinalToVectorId;
        // Appended, never counted as mutations and never promoting graphState - see readUnreachableEntries().
        queuedUnreachable = appendToDeltaBuffer(unreachableEntries);
        if (graphState == GraphState.LOADING)
          this.graphState = GraphState.IMMUTABLE;
        // else: a concurrent put()/putBatch()/remove() already advanced graphState to MUTABLE while
        // this validation ran unlocked. The freshly loaded graph is still a correct base for
        // mergeWithDeltaScan() to merge against - it was built from a vectorIndex snapshot taken during
        // that validation, and whatever changed since then is already in deltaVectors - but overwriting
        // MUTABLE back to IMMUTABLE here would hide those pending deltas from search.
      } finally {
        lock.writeLock().unlock();
      }

      if (queuedUnreachable > 0)
        LogManager.instance().log(this, Level.INFO,
            "Queued %d of the %d vector(s) the persisted graph of index %s leaves unreachable into the delta scan, "
                + "which is the only way a search can return them (issue #7190)", queuedUnreachable,
            unreachableOrdinals.length, indexName);

      // Build PQ when there are no codes for this graph: no PQ data at all (a graph built before PRODUCT quantization
      // was added), or codes that were discarded just above because they were built for another graph (issue #10698)
      if (pqMismatch != null) {
        LogManager.instance().log(this, Level.INFO,
            "PQ codes of index %s %s: building PQ for the persisted graph (issue #10698)", indexName, pqMismatch);
        // One read of the array: the codes are laid out by it, and they are recorded as built for the persisted graph
        // only while it is still the very array that graph was validated against above (issue #10584)
        final int[] pqOrdinals = ordinalToVectorId;
        rebuildProductQuantizationFor(pqOrdinals, vectorProp,
            pqOrdinals == rebuiltOrdinalToVectorId ? Long.valueOf(graphFingerprint) : null);
      }

      return PersistedGraphCheck.LOADED;
    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.WARNING, "Failed to load graph for %s, will rebuild: %s", indexName, e.getMessage());
      return PersistedGraphCheck.UNUSABLE;
    }
  }

  /**
   * The deletion counterpart of {@link #loadPersistedGraphOrDecidePrefix()}'s recompute walk: decide what to do with
   * a persisted graph some of whose nodes now answer for tombstoned vectors, using the ordinal map recorded next to
   * it instead of re-deriving one from a live set the deletions have shifted (issue #7842).
   * <p>
   * Called from {@link #loadPersistedGraphOrDecidePrefix()} and therefore under {@link #graphBuildLock}, with the
   * same contract: it may publish {@link #graphIndex} itself, or hand back a {@link ReuseCandidate} for the caller
   * to reuse unlocked, and it does no I/O beyond the graph load and the validation walk.
   * <p>
   * Validation is what separates "this graph is behind" from "this graph describes something else", and a vector id
   * alone cannot answer it: a compaction renumbers the whole live set densely from 0 (issue #5870), so an id that
   * survives a crash between the renumbering and the graph persist is live, in range, and means a different record.
   * Every ordinal is therefore checked against the RID recorded with it - live ids must still hold exactly that
   * location, and an id that is neither live nor tombstoned is one this index never issued, which says the id space
   * moved underneath the graph. Either failure gives the graph up to the rebuild, which is what this path replaces
   * rather than weakens.
   * <p>
   * The dead ordinals left behind are charged to {@link #mutationsSinceSerialize} rather than compacted here. That
   * is deliberate: a tombstoned node IS pending work, and counting it as such puts it under every policy the engine
   * already has for pending work - the ratio-scaled threshold, the inactivity timer, the JVM-wide
   * {@code REBUILD_SEMAPHORE} and the heap admission check - instead of under a second, parallel schedule. It is
   * also what keeps a reopened index from silently accumulating tombstones forever: the counter starts each session
   * at what the graph actually owes, not at zero.
   *
   * <b>The validation walk is O(N) on the calling thread, and that is the accepted trade, not an oversight</b> (PR
   * #7844 review). It is one location-index lookup per ordinal - no vector read, no distance computation, no graph
   * construction - against the full rebuild it replaces, which is O(N) beam searches AND serializes on the JVM-wide
   * {@code REBUILD_SEMAPHORE}. Putting the walk itself under admission control would gate the cheap thing on the
   * machinery built for the expensive one; the rebuild path's own gap is issue #7814 and stays there.
   *
   * Also the no-deletions fast path of issue #8852: with {@code exactCoverOnly} it answers only when the map covers
   * the live set exactly and every ordinal is live, which is the common restart, and returns {@code null} for
   * anything else so the caller's own walk decides. A PRODUCT-quantized index takes that fast path as well, because
   * while nothing is deleted the recorded map is exactly the array its PQ codes were built with; it is refused for
   * PRODUCT whenever something was deleted ({@code exactCoverOnly} false), and an index persisted without a map, or
   * whose PQ codes are not one per mapped ordinal, is left to the walk.
   *
   * @param gf             the component holding the persisted graph, already known to have one
   * @param exactCoverOnly refuse (return {@code null}) when live vectors exist that the map does not cover, instead
   *                       of reusing the graph as a prefix
   *
   * @return the decision, or {@code null} when this path cannot make one and the caller should rebuild
   */
  private PersistedGraphCheck reusePersistedGraphDespiteDeletions(final LSMVectorIndexGraphFile gf,
      final boolean exactCoverOnly) {
    final boolean productQuantized = metadata.quantizationType == VectorQuantizationType.PRODUCT;
    if (productQuantized && !exactCoverOnly) {
      // PQ codes are addressed by the same ordinal and are produced, wholesale, by the rebuild this path avoids.
      // Reusing a graph whose ordinal space has holes would pair it with a codebook built over a dense one, so
      // PRODUCT keeps the rebuild until the PQ format learns to carry holes of its own.
      //
      // Logged here rather than left to the caller's fallback line, which would say "no usable ordinal map is
      // recorded" - true but beside the point for an index that would refuse one however good it was, and
      // misleading to whoever is reading these logs to find out why a PQ index keeps rebuilding (PR #7844 review).
      // Only this call says it: the exact-cover call below runs with nothing deleted, and reaching it is not a
      // deletion.
      LogManager.instance().log(this, Level.INFO,
          "Deleted vectors detected in index %s, which uses PRODUCT quantization: its PQ codes are addressed by the "
              + "same ordinals the rebuild reassigns, so the graph is rebuilt from scratch rather than reused "
              + "(issue #7842)", indexName);
      return null;
    }

    // The exact-cover reuse of a PRODUCT index (no deletions): the recorded map is then the very array the PQ codes
    // were built with, so the pair stays consistent without a rebuild. It needs both halves of that pair in hand -
    // codes loaded, one per mapped ordinal, and recorded as built for the graph the manifest certifies - and
    // otherwise leaves the decision to the caller's walk, which also builds a missing PQ.
    //
    // "codes" is a snapshot taken once, here, before the map is read, and every PQ check below is made against it and
    // against the identity pqFile recorded for that same instance. That is deliberate: a concurrent swap of pqCodes
    // (a rebuild publishing new codes) leaves these checks answering for the old codes, never for a mixture of old and
    // new, and a wrong answer in either direction is safe - the only outcome a stale snapshot can reach is "no reuse"
    // (the count or the identity no longer matches what the manifest and the map say), and the caller's walk decides.
    final PQCodes checkedCodes = pqCodes;
    final PQVectors codes = checkedCodes != null ? checkedCodes.codes() : null;
    if (productQuantized && (pqFile == null || !pqFile.isPQReady() || codes == null))
      return null;

    final LSMVectorIndexGraphManifest.Content manifest = gf.getManifest().read();
    if (manifest == null || manifest.vectorCount() <= 0)
      // No manifest, or one that refuses these pages outright: nothing here can second-guess that (issue #6106).
      return null;

    final LSMVectorIndexOrdinalMapFile.Content persistedMap = gf.getManifest().readOrdinalMap();
    if (persistedMap == null || persistedMap.size() != manifest.vectorCount())
      // Written by a build older than issue #7842, lost with a backup that did not carry the sidecar, or not the
      // map of the generation the manifest describes.
      return null;

    final VectorLocationIndex locations = vectorIndex();
    final int[] mapVectorIds = persistedMap.vectorIds();
    if (productQuantized) {
      if (codes.count() != mapVectorIds.length) {
        // Codes that are not one per ordinal of the map were not built with it (a PQ file of another generation of the
        // graph), and an ordinal without a code would score the wrong vector or none
        LogManager.instance().log(this, Level.INFO,
            "PQ codes of index %s number %d but its persisted graph has %d ordinals: they were not built for it, so the "
                + "ordinal map is not used to reopen it", indexName, codes.count(), mapVectorIds.length);
        return null;
      }
      // A count says how many, not which. A rebuild can keep the count and reassign the ordinals, and codes of the
      // old assignment would then be paired with the new graph's vectors without anything failing. The fingerprint of
      // the ordinal -> (vector id, RID) map the codes were built for is recorded with them, and it has to be the one
      // the manifest certifies for this graph. A file written before it was recorded carries none and takes the walk.
      final Long codesBuiltFor = pqFile.graphFingerprintOf(codes);
      if (codesBuiltFor == null || codesBuiltFor != manifest.fingerprint()) {
        LogManager.instance().log(this, Level.INFO,
            "PQ codes of index %s %s, so the ordinal map is not used to reopen it", indexName,
            codesBuiltFor == null ? "record no graph they were built for" :
                "were built for another graph than the persisted one");
        return null;
      }
    }
    if (exactCoverOnly) {
      // The two sidecars are written as a pair, but they are separate files: a map that is not the one the manifest
      // certifies (a restored or swapped graph, issue #6106) must not vouch for these pages. Recomputing the
      // fingerprint from the map's own words costs no location read and no allocation.
      long fingerprint = LSMVectorIndexGraphManifest.fingerprintSeed(mapVectorIds.length);
      for (int ordinal = 0; ordinal < mapVectorIds.length; ordinal++)
        fingerprint = persistedMap.hasRid(ordinal) ?
            LSMVectorIndexGraphManifest.fingerprintAccumulate(fingerprint, mapVectorIds[ordinal],
                persistedMap.bucketIds()[ordinal], persistedMap.positions()[ordinal]) :
            LSMVectorIndexGraphManifest.fingerprintAccumulate(fingerprint, mapVectorIds[ordinal], null);
      if (fingerprint != manifest.fingerprint())
        return null;
    }
    int liveOrdinals = 0;
    for (int ordinal = 0; ordinal < mapVectorIds.length; ordinal++) {
      final int vectorId = mapVectorIds[ordinal];
      // Ascending is not a nicety: the gap computation below finds the vectors missing from this array with a
      // binary search over it, and reuseStalePrefixGraph()/snapshotOf() read the result the same way.
      if (ordinal > 0 && vectorId <= mapVectorIds[ordinal - 1]) {
        LogManager.instance().log(this, Level.WARNING,
            "Vector graph ordinal map of index %s is not ascending at ordinal %d: rebuilding instead of reusing it",
            indexName, ordinal);
        return null;
      }

      if (locations.isLive(vectorId)) {
        if (!persistedMap.hasRid(ordinal)
            || !locations.isLocationOf(vectorId, persistedMap.bucketIds()[ordinal], persistedMap.positions()[ordinal])) {
          LogManager.instance().log(this, Level.INFO,
              "Vector id %d of index %s no longer holds the location its persisted graph was built over - the id "
                  + "space was reissued under that graph (issue #5870), so it is rebuilt from scratch",
              vectorId, indexName);
          return null;
        }
        ++liveOrdinals;
      } else if (!locations.isDeleted(vectorId)) {
        LogManager.instance().log(this, Level.INFO,
            "Vector id %d of its persisted graph is unknown to index %s - neither live nor tombstoned - so the "
                + "graph is rebuilt from scratch rather than reused",
            vectorId, indexName);
        return null;
      }
    }

    if (productQuantized && liveOrdinals != mapVectorIds.length) {
      // A vector deleted while this ran, since the caller read the count: the dense PQ ordinal space the exact-cover
      // reuse relies on has a hole after all, so the caller's walk decides, as it did before the map was recorded
      LogManager.instance().log(this, Level.INFO,
          "A vector of index %s was deleted while its persisted graph was being validated: its PQ codes need a dense "
              + "ordinal space, so the ordinal map is not used to reopen it", indexName);
      return null;
    }

    final ImmutableGraphIndex loadedGraph;
    try {
      loadedGraph = gf.loadGraph();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Failed to load the persisted graph of index %s alongside its ordinal map, will rebuild: %s", indexName,
          e.getMessage());
      return null;
    }
    if (loadedGraph == null || loadedGraph.size() != mapVectorIds.length) {
      LogManager.instance().log(this, Level.INFO,
          "Persisted graph of index %s holds %d nodes while its ordinal map describes %d: rebuilding from scratch",
          indexName, loadedGraph != null ? loadedGraph.size() : 0, mapVectorIds.length);
      return null;
    }

    final int deadOrdinals = mapVectorIds.length - liveOrdinals;
    // Live vectors the graph does not cover at all - written after it was persisted. size() is the live count
    // (a tombstoned id keeps no location since issue #5516) and every live id in the map was just counted, so
    // whatever is left over is exactly the gap.
    final int gap = locations.size() - liveOrdinals;
    final String vectorProp = vectorPropertyName();

    if (gap > 0 && exactCoverOnly)
      return null;

    if (gap > 0) {
      // Deletions AND later insertions: the stale-prefix reuse of issue #6655, which until now could not be
      // reached at all once anything had been deleted. Below the async-rebuild floor a full rebuild is already
      // cheap, and that is the same line #6655 draws for the no-deletions case.
      if (locations.size() < ASYNC_REBUILD_MIN_GRAPH_SIZE)
        return null;

      final int[] extended = appendVectorsMissingFrom(mapVectorIds, locations, gap);
      if (extended == null)
        return null;

      // The merge's own count, not the estimate that sized it: gap was read off locations.size() before the walk,
      // so a write landing in between makes the two differ, and the one that describes what was actually queued is
      // the one worth logging (PR #7844 review).
      LogManager.instance().log(this, Level.INFO,
          "Reusing the persisted graph of index %s as a prefix although %d of its %d nodes are now tombstoned: %d "
              + "live vectors are not in it yet (issues #6655, #7842)",
          indexName, deadOrdinals, mapVectorIds.length, extended.length - mapVectorIds.length);
      return new PersistedGraphCheck(false,
          new ReuseCandidate(loadedGraph, extended, mapVectorIds.length, vectorProp, manifest.unreachableOrdinals(),
              deadOrdinals, manifest.fingerprint()));
    }

    // The graph covers every live vector. Read what its own build left unreachable before publishing, for the same
    // reason the up-to-date branch of loadPersistedGraphOrDecidePrefix() does: the graph and the entries that
    // complete it have to become visible in the same write lock (issue #7190).
    final int[] unreachableOrdinals = manifest.unreachableOrdinals();
    final List<DeltaVectorEntry> unreachableEntries = readUnreachableEntries(unreachableOrdinals, mapVectorIds,
        mapVectorIds.length, vectorProp);

    final int queuedUnreachable;
    lock.writeLock().lock();
    try {
      // The codes checked above against the fingerprint the manifest certifies for this map are the ones bound to it
      // (issue #10786); without PRODUCT quantization there are none
      if (productQuantized)
        adoptPQCodesFor(checkedCodes, mapVectorIds);
      this.graphIndex = loadedGraph;
      // A graph read from the pages has no on-heap twin (issue #12380)
      this.persistedGraphSource = null;
      this.graphUnreachableOrdinals = unreachableOrdinals;
      this.ordinalToVectorId = mapVectorIds;
      queuedUnreachable = appendToDeltaBuffer(unreachableEntries);
      if (deadOrdinals > 0) {
        // What the graph owes, made visible to the policies that already decide when to pay it - which all read
        // mutationsSinceSerialize, and all of which rebuildGraphBeforeSearch() gates on MUTABLE. IMMUTABLE here
        // would publish the count and then hide it, so the tombstones would sit in the graph until an unrelated
        // write happened to reopen the question. MUTABLE is also what reuseStalePrefixGraph() publishes for the
        // same situation - a graph that is correct to search but behind the live set. addAndGet, not set: a write
        // that landed while the validation above ran unlocked has already counted itself here.
        //
        // deadOrdinals itself is a count taken over a set that was not frozen, and deliberately so. The one
        // mutation that could make an unfrozen walk WRONG rather than merely approximate - a compaction renumbering
        // the id space underneath it (issue #5870), which would let some ordinals be validated against the old
        // numbering and some against the new - cannot interleave with it at all: the renumbering happens inside
        // buildGraphFromScratchExclusively, which runs under graphBuildLock, and this walk is called by
        // loadPersistedGraphOrDecidePrefix() while holding that same mutex. Ordinary deletes are what remains, and
        // they are approximate by design. A delete committed DURING the walk above may have been read as live, in
        // which case this misses it - but that
        // delete added itself to this very counter under its own write lock, so the total still moves; or it may
        // have been read as dead, in which case both it and this count it and the total is one high. Neither
        // direction can be wrong in the way that would matter: this number decides only WHEN the compaction runs,
        // never what the graph answers. Which vectors a search may return is not read from here at all - it is
        // re-read live, per traversed ordinal, by LiveVectorBitsFilter (issue #5558), which is why the walk can
        // run unlocked in the first place. Freezing the live set across an O(N) walk would stall every reader and
        // writer of this index to make a scheduling hint exact.
        mutationsSinceSerialize.addAndGet(deadOrdinals);
        this.graphState = GraphState.MUTABLE;
      } else if (graphState == GraphState.LOADING)
        this.graphState = GraphState.IMMUTABLE;
      // else: a concurrent write already promoted it to MUTABLE while this validation ran - see the identical
      // branch in loadPersistedGraphOrDecidePrefix() for why that must not be overwritten back.
    } finally {
      lock.writeLock().unlock();
    }

    if (deadOrdinals == 0 && exactCoverOnly) {
      metrics.incrementGraphLoadsFromOrdinalMap();
      LogManager.instance().log(this, Level.FINE,
          "Loaded the persisted graph of index %s through its ordinal map: %d nodes validated against the location "
              + "index, no vector document read (issue #8852)", indexName, mapVectorIds.length);
      return PersistedGraphCheck.LOADED;
    }
    if (deadOrdinals > 0)
      metrics.incrementGraphReusesWithTombstonedNodes();
    LogManager.instance().log(this, Level.INFO,
        "Reusing the persisted graph of index %s with %d of its %d nodes tombstoned, instead of rebuilding it from "
            + "scratch (issue #7842). Searches skip those nodes already; a rebuild folds them out once the ordinary "
            + "mutation threshold (%d) is crossed%s",
        indexName, deadOrdinals, mapVectorIds.length, getEffectiveMutationsBeforeRebuild(),
        queuedUnreachable > 0 ?
            ", plus %d vector(s) its build left unreachable and queued into the delta scan".formatted(
                queuedUnreachable) : "");

    return PersistedGraphCheck.LOADED;
  }

  /**
   * The ordinal map, extended with the live vector ids it does not cover, so
   * {@link #reuseStalePrefixGraph(ReuseCandidate)} can read them as its gap.
   * <p>
   * A linear merge rather than a binary search per live id: both sequences are ascending - the map by construction
   * (the validation walk above has just proved it) and {@code getAllVectorIds()} by contract - so the set difference
   * costs O(live + map) instead of O(live log map), and this runs on the search thread that reopened the index with
   * nothing bounding how large either side is (PR #7844 review).
   *
   * @param expectedMissing how many ids the caller already knows are missing, as the initial capacity
   *
   * @return the extended array, or {@code null} when the missing ids are not all past the end of the map - which
   * cannot happen while ids are handed out monotonically, and means the array cannot be used as a prefix if it does
   */
  private int[] appendVectorsMissingFrom(final int[] mapVectorIds, final VectorLocationIndex locations,
      final int expectedMissing) {
    int[] missing = new int[Math.max(16, expectedMissing)];
    int missingCount = 0;
    int mapCursor = 0;
    final PrimitiveIterator.OfInt live = locations.getAllVectorIds().iterator();
    while (live.hasNext()) {
      final int vectorId = live.nextInt();
      // Both cursors only ever advance, which is what makes this one pass over each sequence.
      while (mapCursor < mapVectorIds.length && mapVectorIds[mapCursor] < vectorId)
        ++mapCursor;
      if (mapCursor < mapVectorIds.length && mapVectorIds[mapCursor] == vectorId)
        continue;

      if (missingCount == missing.length)
        missing = Arrays.copyOf(missing, missingCount * 2);
      missing[missingCount++] = vectorId;
    }

    if (missingCount == 0)
      return mapVectorIds;

    if (mapVectorIds.length > 0 && missing[0] <= mapVectorIds[mapVectorIds.length - 1]) {
      LogManager.instance().log(this, Level.INFO,
          "Vector id %d of index %s is live, missing from the persisted graph and below its highest ordinal: the "
              + "graph cannot be reused as a prefix, rebuilding instead",
          missing[0], indexName);
      return null;
    }

    final int[] extended = new int[mapVectorIds.length + missingCount];
    System.arraycopy(mapVectorIds, 0, extended, 0, mapVectorIds.length);
    System.arraycopy(missing, 0, extended, mapVectorIds.length, missingCount);
    return extended;
  }

  /**
   * Reuse a persisted graph that {@link #ensureGraphAvailable()} found stale only because more vectors were added
   * since it was built - no deletions, and its manifest-verified ordinals {@code [0, graphSize)} still resolve to
   * exactly the records they were built from - instead of discarding it for a synchronous full rebuild (issue
   * #6655).
   * <p>
   * Called UNLOCKED with respect to {@link #lock}: the gap past {@code graphSize} is read from disk (a page read,
   * or a document lookup for the non-quantized case) via {@link ArcadePageVectorValues}, real per-vector I/O that
   * must not run while {@code lock.writeLock()} is held - that would stall every other reader and writer of this
   * index for as long as the read takes, exactly the stall {@link #buildGraphFromScratchWithRetry} moved the
   * (much larger) full-rebuild validation off this same lock for (issue #5391). {@link #graphBuildLock} is what
   * makes running unlocked safe here: it serializes this method against a concurrent {@code buildGraphFromScratch}
   * and against a second concurrent caller that reached the same reuse decision (both publish
   * {@link #graphIndex}/{@link #ordinalToVectorId}/{@link #graphState}, so they cannot be allowed to interleave),
   * the identical role it already plays for {@code buildGraphFromScratchWithRetry}. Only the brief publish step at
   * the end takes {@code lock.writeLock()}, to make the state change visible/consistent to concurrent readers -
   * not to protect the read.
   * <p>
   * The vectors past {@code graphSize} are not yet in the graph, and for a session that is only now discovering
   * them on reopen they are not in {@link #deltaVectors} either: that buffer is in-memory only (issue #3722).
   * Queuing them here - the same re-queue {@link #buildGraphFromScratch()} performs for a node its own build left
   * unreachable - is what keeps every live vector searchable immediately through the ordinary delta scan, rather
   * than trading this fix's latency win for a window where they silently do not come back.
   * <p>
   * A session that WROTE before it searched (issue #6772) reaches this method with some of that gap already in
   * {@link #deltaVectors} - its own writes, which went into the location index as well - so the gap is filtered
   * against the buffer twice: once before the read, to avoid fetching back from disk what is already in memory,
   * and once under the publish lock, to catch anything a concurrent writer queued while the read ran unlocked.
   *
   * @param candidate the eligibility decision {@link #ensureGraphAvailable()} made under its write lock
   */
  private void reuseStalePrefixGraph(final ReuseCandidate candidate, final WorkGuard guard) {
    final ImmutableGraphIndex loadedGraph = candidate.loadedGraph();
    final int[] rebuiltOrdinalToVectorId = candidate.ordinalToVectorId();
    final int graphSize = candidate.graphSize();
    final String vectorProp = candidate.vectorProp();

    // Declared out here rather than beside the publish below because the rebuild decision at the tail of this
    // method - past graphBuildLock - is made on it (issue #7183).
    int queuedIntoDelta = 0;

    lockGraphBuild(guard);
    try {
      // Double-check that nobody published a graph while this call waited for graphBuildLock - a concurrent
      // buildGraphFromScratch(), or a second reuseStalePrefixGraph() that queued behind this same mutex and ran
      // first. Asked of graphIndex rather than of graphState (issue #6772): graphState is no longer LOADING on
      // the ingest-then-query path this method now also serves - the session's own writes promoted it to MUTABLE
      // before the first search - so the old graphState test would have refused every reuse it exists to perform.
      // graphIndex is the thing a publisher actually sets, which makes it the exact question. The IMMUTABLE arm
      // catches the one publisher that leaves it null: a from-scratch build that found no valid vectors at all,
      // after which reusing a graph built over vectors that are evidently gone would be wrong rather than stale.
      if (graphIndex != null || graphState == GraphState.IMMUTABLE)
        return;

      // Vector ids the caller's own session already queued into the delta buffer (issue #6772). The ordinary
      // ingest-then-query shape reaches this method with its own writes sitting in deltaVectors AND, because
      // those writes went into the location index too, sitting inside the gap past graphSize - so queuing the
      // gap wholesale would duplicate every one of them in the delta scan and double-count them in
      // mutationsSinceSerialize. Excluded BEFORE the read rather than filtered after it, because skipping the
      // read is most of the point: a session that inserted a million vectors before its first query would
      // otherwise pay a page lookup per vector to fetch back what is already in memory beside it.
      final IntHashSet alreadyQueued;
      lock.readLock().lock();
      try {
        // Sized in TABLE SLOTS, not elements: IntHashSet resizes at a 0.75 load factor, so handing it the
        // element count alone would guarantee one rehash of the whole table on the way in.
        alreadyQueued = new IntHashSet(deltaVectors.size() * 4 / 3 + 1);
        for (final DeltaVectorEntry entry : deltaVectors)
          alreadyQueued.add(entry.vectorId);
      } finally {
        lock.readLock().unlock();
      }

      // Trimmed to the gap before it is handed anywhere else: snapshotOf() and computeGraphBuildCacheCapacity()
      // both size their work off whatever array they are given, and only ordinals [graphSize, length) are ever
      // read below. Handing them the full live-vector array (as an earlier version of this fix did) made the
      // snapshot and the build reader's cache scale with the WHOLE index - exactly the O(index size) cost this
      // fix exists to avoid - rather than with how much is actually missing from the graph (PR #6712 review).
      // Ascending order is preserved by the filter, which is what snapshotOf() and the ordinal mapping below
      // both assume.
      int gapCount = 0;
      final int[] gapCandidates = new int[rebuiltOrdinalToVectorId.length - graphSize];
      for (int i = graphSize; i < rebuiltOrdinalToVectorId.length; i++) {
        final int vectorId = rebuiltOrdinalToVectorId[i];
        if (!alreadyQueued.contains(vectorId))
          gapCandidates[gapCount++] = vectorId;
      }
      final int[] gapOrdinalToVectorId = gapCount == gapCandidates.length ? gapCandidates :
          Arrays.copyOf(gapCandidates, gapCount);

      // Collected into a local list first, exactly the way buildGraphFromScratchExclusively collects its own
      // unreachable-node re-queue before its publish step: appended into the shared deltaVectors only once this
      // method holds lock.writeLock() below, never while unlocked.
      final List<DeltaVectorEntry> gapEntries = readDeltaEntriesFor(gapOrdinalToVectorId, vectorProp);

      // The graph being reused is a prefix of the live set, so the nodes ITS build could not link are ordinals
      // below graphSize and are covered by neither the gap above nor anything in memory (issue #7190). Read them
      // here, with the gap, so one reopen produces one complete delta buffer.
      final List<DeltaVectorEntry> unreachableEntries = readDeltaEntriesFor(
          unreachableVectorIdsOf(candidate.unreachableOrdinals(), rebuiltOrdinalToVectorId, graphSize, alreadyQueued),
          vectorProp);

      // ISSUE #10698: the PQ codes are adopted for this graph here, the way the up-to-date branch of
      // loadPersistedGraphOrDecidePrefix() adopts them for its own: only if they are one per ordinal of the prefix and
      // record the graph the manifest certifies for it. Otherwise they are dropped in the publish below and rebuilt
      // for the prefix right after it.
      final boolean productQuantized = metadata.quantizationType == VectorQuantizationType.PRODUCT && pqFile != null;
      final PQCodes checkedCodes = pqCodes;
      final String pqMismatch = productQuantized ?
          pqCodesMismatch(checkedCodes != null ? checkedCodes.codes() : null, graphSize, candidate.graphFingerprint()) : null;
      final int[] graphOrdinalToVectorId = Arrays.copyOf(rebuiltOrdinalToVectorId, graphSize);

      // Publish. The graph is not published for the whole unlocked read above - insert() does not wait on it -
      // so a concurrent write could have landed on this index in the meantime and already appended its own
      // entries to deltaVectors and its own count to mutationsSinceSerialize. Appending to the buffer rather
      // than replacing it, and addAndGet() rather than a plain set(), is what keeps those instead of silently
      // dropping them.
      final int queuedUnreachable;
      lock.writeLock().lock();
      try {
        if (pqMismatch != null)
          dropProductQuantizationCodes();
        else if (productQuantized)
          adoptPQCodesFor(checkedCodes, graphOrdinalToVectorId);
        this.graphIndex = loadedGraph;
        // A graph read from the pages has no on-heap twin (issue #12380)
        this.persistedGraphSource = null;
        this.graphUnreachableOrdinals = candidate.unreachableOrdinals();
        this.ordinalToVectorId = graphOrdinalToVectorId;
        queuedIntoDelta = appendToDeltaBuffer(gapEntries);
        queuedUnreachable = appendToDeltaBuffer(unreachableEntries);
        this.graphState = GraphState.MUTABLE;
        // Only the gap counts as pending work. A node the persisted graph leaves unreachable is not a mutation -
        // it is already in that graph, a rebuild does not remove it, and counting it would let an index whose last
        // build orphaned a node rebuild itself on every reopen. Same reasoning, and same consequences, as the
        // re-queue buildGraphFromScratchExclusively does at the end of a build.
        // A node that answers for a DELETED vector, on the other hand, IS pending work: it is in the graph, a
        // rebuild is what removes it, and counting it is what puts it on the ordinary threshold's schedule rather
        // than on a second one of its own (issue #7842).
        this.mutationsSinceSerialize.addAndGet(queuedIntoDelta + candidate.tombstonedOrdinals());
      } finally {
        lock.writeLock().unlock();
      }

      metrics.incrementStalePrefixGraphReuses();
      if (candidate.tombstonedOrdinals() > 0)
        metrics.incrementGraphReusesWithTombstonedNodes();
      LogManager.instance().log(this, Level.INFO,
          "Reusing persisted graph for index %s as a stale prefix: %d of %d live vectors are already in the "
              + "graph, %d queued into the delta buffer pending an async rebuild (issues #6655, #6772)%s",
          indexName, graphSize, rebuiltOrdinalToVectorId.length, queuedIntoDelta,
          queuedUnreachable > 0 ?
              ", plus %d its build left unreachable and which the delta scan has to serve (issue #7190)".formatted(
                  queuedUnreachable) : "");

      // Still under graphBuildLock, which every writer of the PQ file holds. The gap is served by the delta scan and
      // needs no code: the codes cover exactly the ordinals of the graph just published.
      if (pqMismatch != null) {
        LogManager.instance().log(this, Level.INFO,
            "PQ codes of index %s %s: building PQ for the reused graph prefix (issue #10698)", indexName, pqMismatch);
        rebuildProductQuantizationFor(graphOrdinalToVectorId, vectorProp, candidate.graphFingerprint());
      }
    } finally {
      // ensureGraphAvailable() handed the latch over rather than clearing it at decision time, so this is where it
      // is released - after the publish above and, crucially, still under graphBuildLock, so the next thread to
      // take that mutex sees the cleared latch and the published graphIndex together rather than one without the
      // other (PR #6784 review). In the finally for the same reason it is one there: the early return above and any
      // exception have both settled the question just as much as the publish has, and a latch left set would make
      // every later search redo ensureGraphAvailable()'s O(live vector count) validation scan.
      persistedGraphUnresolved = false;
      graphBuildLock.unlock();
    }

    // Outside graphBuildLock, the same scope buildGraphFromScratchWithRetry leaves for what runs after it
    // publishes: only the build/reuse itself needs to be serialized, not its follow-up work.
    //
    // The gap queued above is served correctly by the delta scan, so folding it into the graph is a COST decision,
    // and the mutation threshold is the decision (issue #7183). This used to call startAsyncGraphRebuild()
    // unconditionally, "so the gap just queued is closed promptly instead of waiting on the ordinary mutation
    // threshold" - which for a gap of one vector meant rebuilding every node in the graph for that one vector, on
    // the first search of a session that had done nothing but insert it, with startAsyncGraphRebuild() itself
    // logging the threshold it was ignoring. A process that opens, searches once and exits then paid a full
    // rebuild plus the close()-time join on the thread running it, found the same one vector still queued on the
    // next open (the rebuild was cancelled before it could persist), and did it all again. The inactivity timer had
    // the same shape and learned the same lesson in #6857; this is that fix on this door. The triggers asked here
    // are exactly rebuildGraphBeforeSearch()'s large-graph arm: enough mutations have piled up, or the delta scan
    // those mutations left behind has outgrown the graph walk it supplements (issue #6797). A gap below both stays
    // in the delta buffer, which is what the buffer is for.
    //
    // The inactivity timer is armed either way: as the fallback for when the async attempt above is skipped
    // (already in progress, or still cooling down from a prior heap deferral - see
    // isCoolingDownFromRebuildDeferral()), and as the path that eventually folds in a gap too small to trigger
    // anything here once the index goes quiet.
    if (queuedIntoDelta > 0
        && (mutationsSinceSerialize.get() >= getEffectiveMutationsBeforeRebuild() || deltaScanOverBudget()))
      startAsyncGraphRebuild();
    scheduleInactivityRebuild();
  }

  /**
   * Reads the vectors behind {@code vectorIdsAscending} and wraps them as delta-buffer entries, skipping anything
   * that cannot be read back as a real vector.
   * <p>
   * Does real per-vector I/O (a page read, or a document lookup for the non-quantized case) and so must be called
   * WITHOUT {@link #lock}'s write lock, exactly like the gap read it was extracted from - holding it here would
   * stall every reader and writer of this index for the duration. The entries are returned rather than appended for
   * the same reason: the append is the only part that needs the lock, and it is
   * {@link #appendToDeltaBuffer(List)}'s job.
   *
   * @param vectorIdsAscending vector ids to read, ascending - the order {@link #snapshotOf} assumes
   * @param vectorProp         the vector property name, for the document-read fallback
   *
   * @return the readable entries, in the same order; empty when there was nothing to read
   */
  private List<DeltaVectorEntry> readDeltaEntriesFor(final int[] vectorIdsAscending, final String vectorProp) {
    if (vectorIdsAscending == null || vectorIdsAscending.length == 0)
      return List.of();

    // Sized off the ids actually being read, never off the whole index: snapshotOf() and
    // computeGraphBuildCacheCapacity() both scale their work with whatever array they are handed (PR #6712 review).
    final RandomAccessVectorValues vectors = ArcadePageVectorValues.forGraphBuild(getDatabase(),
        metadata.dimensions, vectorProp,
        snapshotOf(vectorIndex(), vectorIdsAscending), vectorIdsAscending, this,
        computeGraphBuildCacheCapacity(vectorIdsAscending.length));

    final List<DeltaVectorEntry> entries = new ArrayList<>(vectorIdsAscending.length);
    for (int ordinal = 0; ordinal < vectorIdsAscending.length; ordinal++) {
      final int vectorId = vectorIdsAscending[ordinal];
      final RID rid = vectorIndex().getRid(vectorId);
      if (rid == null)
        continue; // gone since the array above was built; the next mutation or rebuild picks it up
      // getVector() resolves the location through the snapshot and never returns null: an unreadable ordinal comes
      // back as the sentinel, which would pair a genuine RID with a meaningless distance in the delta scan.
      final VectorFloat<?> vector = vectors.getVector(ordinal);
      if (vector == null || (vectors instanceof final ArcadePageVectorValues pageValues
          && pageValues.isDeletedSentinel(vector)))
        continue;
      entries.add(new DeltaVectorEntry(vectorId, rid, vector));
    }
    return entries;
  }

  /**
   * Appends the entries the buffer does not already hold. <b>The caller must hold {@link #lock}'s write lock.</b>
   * <p>
   * The membership test is made against the buffer as it stands NOW, not only against a snapshot taken before the
   * unlocked read that produced {@code entries}: a concurrent {@code put()} could have queued one of these ids
   * meanwhile, and queuing it twice would score the same vector twice in every delta scan (issue #6772).
   *
   * @return how many entries were actually added
   */
  private int appendToDeltaBuffer(final List<DeltaVectorEntry> entries) {
    if (entries.isEmpty())
      return 0;

    // Sized in TABLE SLOTS, not elements: IntHashSet resizes at a 0.75 load factor, so handing it the element
    // count alone would guarantee one rehash of the whole table on the way in.
    final IntHashSet queued = new IntHashSet((deltaVectors.size() + entries.size()) * 4 / 3 + 1);
    for (final DeltaVectorEntry entry : deltaVectors)
      queued.add(entry.vectorId);

    int added = 0;
    for (final DeltaVectorEntry entry : entries)
      if (queued.add(entry.vectorId)) {
        queueDeltaEntry(entry);
        added++;
      }
    return added;
  }

  /**
   * Reads the vectors of a loaded graph's unreachable ordinals, ready to be queued into the delta buffer so this
   * session serves them exactly the way the session that built the graph did (issue #7190).
   * <p>
   * Returned rather than appended, and therefore called BEFORE the caller publishes the graph: appending is the only
   * part that needs {@link #lock}'s write lock, and doing it in the same write lock that publishes the graph is what
   * keeps a search from ever seeing that graph without the entries which complete it.
   * <p>
   * The caller must append these with {@link #appendToDeltaBuffer(List)} and touch neither
   * {@code mutationsSinceSerialize} nor {@link #graphState} on their account: those nodes are not pending work. They
   * are already in the graph on disk, a rebuild does not remove them - a Vamana build orphans a fresh set - and
   * treating them as mutations would make an index whose last build orphaned one node rebuild itself on every open,
   * and {@code flush()} rebuild on every close. The identical reasoning, and the identical pair of consequences, is
   * spelled out where {@code buildGraphFromScratchExclusively} makes the same re-queue at the end of a build. The
   * cost of leaving the state alone is that these entries are scanned by every query until some real mutation
   * triggers a rebuild, which is the same cost the building session paid.
   * <p>
   * Called while holding {@link #graphBuildLock} (both call sites do) and NOT {@link #lock}'s write lock, which the
   * per-vector read it performs must not run under.
   *
   * @param unreachableOrdinals ordinals from the graph's manifest, ascending
   * @param ordinalToVectorId   the ordinal &rarr; vector id array those ordinals index into
   * @param graphNodes          how many leading entries of that array the graph covers
   * @param vectorProp          the vector property name, for the document-read fallback
   *
   * @return the entries to append; empty when there is nothing to re-queue
   */
  private List<DeltaVectorEntry> readUnreachableEntries(final int[] unreachableOrdinals,
      final int[] ordinalToVectorId, final int graphNodes, final String vectorProp) {
    if (unreachableOrdinals == null || unreachableOrdinals.length == 0)
      return List.of();

    final IntHashSet alreadyQueued;
    lock.readLock().lock();
    try {
      alreadyQueued = new IntHashSet(deltaVectors.size() * 4 / 3 + 1);
      for (final DeltaVectorEntry entry : deltaVectors)
        alreadyQueued.add(entry.vectorId);
    } finally {
      lock.readLock().unlock();
    }

    return readDeltaEntriesFor(
        unreachableVectorIdsOf(unreachableOrdinals, ordinalToVectorId, graphNodes, alreadyQueued), vectorProp);
  }

  /**
   * Vector ids of the ordinals a persisted graph's own build could not link (issue #7190), ready for
   * {@link #readDeltaEntriesFor}.
   * <p>
   * An ordinal at or past {@code graphNodes} is dropped rather than trusted: the manifest is verified against the
   * live set before this runs, so it should not happen, but resolving an out-of-range ordinal through that array
   * would pair a delta entry with a record the graph never held.
   *
   * @param unreachableOrdinals ordinals recorded in the manifest, ascending
   * @param ordinalToVectorId   the ordinal &rarr; vector id array the graph's ordinals index into
   * @param graphNodes          how many leading entries of that array the graph covers
   * @param alreadyQueued       vector ids the delta buffer already holds, skipped before any read is paid for
   *
   * @return the ids to read, ascending; empty when there is nothing to re-queue
   */
  private static int[] unreachableVectorIdsOf(final int[] unreachableOrdinals, final int[] ordinalToVectorId,
      final int graphNodes, final IntHashSet alreadyQueued) {
    if (unreachableOrdinals == null || unreachableOrdinals.length == 0)
      return EMPTY_ORDINALS;

    int count = 0;
    final int[] candidates = new int[unreachableOrdinals.length];
    for (final int ordinal : unreachableOrdinals) {
      if (ordinal < 0 || ordinal >= graphNodes || ordinal >= ordinalToVectorId.length)
        continue;
      final int vectorId = ordinalToVectorId[ordinal];
      // -1: the vector is gone (a map translated by a compaction)
      if (vectorId >= 0 && !alreadyQueued.contains(vectorId))
        candidates[count++] = vectorId;
    }
    return count == candidates.length ? candidates : Arrays.copyOf(candidates, count);
  }

  /**
   * Build (or rebuild) the vector graph immediately instead of waiting for the next search-triggered lazy build.
   * Useful after bulk inserts/updates when callers want the graph to be ready right away.
   */
  public void buildVectorGraphNow() {
    buildVectorGraphNow(null);
  }

  /**
   * Builds the vector graph now if, and only if, the index has vectors the graph does not cover yet.
   * <p>
   * The end of a bulk load, done synchronously. {@link #buildVectorGraphNow(GraphBuildCallback)} always rebuilds;
   * a loader that touched a type carrying several vector indexes, or one whose index was already current, would
   * pay a full O(N) build for nothing. The other trigger a load has is the inactivity timer, and that one is
   * asynchronous: it fires a window after the load, on a background thread, and a caller that closes the database
   * once the load returns - which is what every loader does - cancels it and loses the build (issue #7432, where a
   * 20-minute build over 4.2M vectors was cancelled five seconds after "Import complete"). A load is not complete
   * until the index it wrote to is queryable at index speed, so {@code GraphImporter} calls this before returning.
   * <p>
   * Pending work is what {@link #put} and the reopen gap detection count in {@code mutationsSinceSerialize}: the
   * vectors the delta scan is serving in place of the graph. A count of zero means the graph already covers every
   * vector this index holds, and nothing is built.
   *
   * @param graphCallback optional progress callback invoked during graph construction/persistence; null logs the
   *                      build's progress the way an automatic rebuild does
   *
   * @return true when a build ran, false when the graph was already current
   */
  public boolean buildVectorGraphIfPending(final GraphBuildCallback graphCallback) {
    checkIsValid();
    if (mutationsSinceSerialize.get() == 0)
      return false;
    buildVectorGraphNow(graphCallback);
    return true;
  }

  /**
   * Build (or rebuild) the vector graph immediately with an optional progress callback.
   * This forces a full rebuild even if the mutation threshold has not been reached yet.
   *
   * @param graphCallback optional progress callback invoked during graph construction/persistence
   */
  public void buildVectorGraphNow(final GraphBuildCallback graphCallback) {
    checkIsValid();

    // Prevent concurrent graph rebuilds and signal callers to retry if the index is busy.
    if (!status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE))
      throw new NeedRetryException("Vector index '" + indexName + "' is not available for rebuild");

    try {
      // Force rebuild from on-disk pages, bypassing mutation thresholds and lazy-load behavior. The build does not need
      // LOADING (it never reads the state), and LOADING means "no graph in memory yet" to ensureGraphAvailable(): set
      // with a graph resident, it sent every search to wait on graphBuildLock for the whole rebuild instead of
      // answering from that graph plus the delta scan, as it does during an async rebuild (issue #11129). So LOADING
      // only when nothing is resident, where a search has nothing to answer from but this build.
      final ImmutableGraphIndex graphBefore = graphIndex;
      if (graphBefore == null)
        graphState = GraphState.LOADING;
      // Zeroed for the build's duration: with the state no longer forced to LOADING, the pending count is what the
      // search, inactivity and chained triggers read, and they would start a second full rebuild behind this one for
      // mutations this build is about to absorb. Handed back when the build fails without publishing a graph, so the
      // vectors it did not absorb still count towards the next rebuild instead of being scanned for the rest of the
      // session (PR #11130 review).
      final int pendingBefore = mutationsSinceSerialize.getAndSet(0);
      boolean built = false;
      try {
        buildGraphFromScratchWithRetry(graphCallback, false, false);
        built = true;
      } finally {
        if (!built && graphIndex == graphBefore)
          mutationsSinceSerialize.addAndGet(pendingBefore);
      }
    } finally {
      status.set(INDEX_STATUS.AVAILABLE);
    }
  }

  /**
   * Ordinals that no path from the entry node reaches. Beam search only ever follows edges forward from the entry
   * node, so such a node can never be returned no matter how wide the beam - the graph build occasionally leaves one
   * with a full out-degree and no in-edges (issue #5615). Callers keep those vectors searchable through the delta
   * scan instead.
   * <p>
   * The walk unions the edges of every level, while a search descends the levels before beam-searching level 0.
   * Union-reachability is therefore a superset of what a search can reach: this never invents an orphan, but a node
   * reachable only through a higher-level in-edge is not reported. That suits the observed defect, which is a node
   * with no in-edges at any level, and keeps the check conservative - a false orphan would cost a duplicate delta
   * entry on every search.
   *
   * @return the unreachable ordinals, empty when every node is reachable
   */
  int[] findUnreachableOrdinals(final ImmutableGraphIndex graph) {
    try (final ImmutableGraphIndex.View view = graph.getView()) {
      final int upper = graph.getIdUpperBound();
      if (upper <= 0)
        return EMPTY_ORDINALS;

      final boolean[] reached = new boolean[upper];
      final int[] queue = new int[upper];
      int head = 0, tail = 0;

      final ImmutableGraphIndex.NodeAtLevel entryNode = view.entryNode();
      if (entryNode == null) {
        LogManager.instance().log(this, Level.WARNING,
            "Graph for index %s has no entry node, skipping the connectivity check", indexName);
        return EMPTY_ORDINALS;
      }
      final int entry = entryNode.node;
      if (entry < 0 || entry >= upper)
        return EMPTY_ORDINALS;
      reached[entry] = true;
      queue[tail++] = entry;

      final int maxLevel = graph.getMaxLevel();
      while (head < tail) {
        final int node = queue[head++];
        for (int level = 0; level <= maxLevel; level++) {
          final NodesIterator neighbors;
          try {
            // A node absent from a level yields an empty iterator rather than an exception
            // (OnHeapGraphIndex.getNeighborsIterator returns EMPTY_NODE_ITERATOR for both an out-of-range level
            // and an unmapped node), so this walks the levels without paying for control flow. The catch only
            // guards View implementations that choose to throw instead.
            neighbors = view.getNeighborsIterator(level, node);
          } catch (final Exception e) {
            continue;
          }
          // Skip one node rather than letting an NPE unwind to the outer catch, which would abandon the walk and
          // silently treat every remaining node as reachable.
          if (neighbors == null)
            continue;
          while (neighbors.hasNext()) {
            final int next = neighbors.nextInt();
            if (next >= 0 && next < upper && !reached[next]) {
              reached[next] = true;
              queue[tail++] = next;
            }
          }
        }
      }

      int unreachable = 0;
      for (int node = 0; node < upper; node++)
        if (!reached[node] && graph.containsNode(node))
          unreachable++;

      if (unreachable == 0)
        return EMPTY_ORDINALS;

      final int[] result = new int[unreachable];
      int i = 0;
      for (int node = 0; node < upper; node++)
        if (!reached[node] && graph.containsNode(node))
          result[i++] = node;
      return result;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not verify graph connectivity for index %s: %s", indexName, e.getMessage());
      return EMPTY_ORDINALS;
    }
  }

  /**
   * Returns this index's dedicated graph-build pool, creating it on first use and replacing it when the configured
   * width has changed since it was created.
   * <p>
   * The pool is dedicated rather than shared with {@code QueryEngineManager}'s so that {@code shutdownNow()} can
   * cancel an in-flight build on close: JVector's {@code GraphIndexBuilder} does not observe an interrupt on the
   * calling thread, only on its workers.
   * <p>
   * <b>Width.</b> It used to be hard-wired to {@code availableProcessors() / 2}, which was never a measured choice -
   * it arrived with the pool itself, whose reason for existing was cancellation. A DEEP-10M A/B contributed on
   * issue #5577 put the price of the halving at 17.1% of the whole build with recall unchanged, so the automatic
   * width is now the core count minus one. The core left free is deliberate and is the only reason not to take them
   * all: a rebuild can fire on a live index at any time, and it must not be able to occupy every core that the
   * request, I/O and GC threads need. Deployments at either extreme - a bulk import with nothing else running, or a
   * latency-sensitive index that must not feel a rebuild at all - set
   * {@link GlobalConfiguration#VECTOR_INDEX_GRAPH_BUILD_PARALLELISM} explicitly.
   */
  private synchronized ForkJoinPool getOrCreateGraphBuildPool() {
    final int wanted = computeGraphBuildParallelism();

    ForkJoinPool pool = graphBuildPool;
    if (pool != null && !pool.isShutdown() && pool.getParallelism() == wanted)
      return pool;

    // A reconfigured width takes effect on the next build. The pool being replaced can never have a build running
    // on it: every live caller of this method is inside buildGraphFromScratchExclusively, which runs under
    // graphBuildLock, so at most one build per index exists at a time and it is the one asking for this pool.
    // shutdown() rather than shutdownNow() keeps that true
    // even if a future caller breaks the invariant: the work would finish rather than fail.
    if (pool != null && !pool.isShutdown())
      pool.shutdown();

    final int cores = Runtime.getRuntime().availableProcessors();
    if (wanted > cores)
      LogManager.instance().log(this, Level.WARNING,
          "Vector index %s will build its graph with %d threads on %d available cores. Graph construction is "
              + "CPU-bound, so oversubscribing it makes the build slower, not faster: lower %s unless the core count "
              + "is deliberately understated for this process",
          indexName, wanted, cores, GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_PARALLELISM.getKey());

    pool = new ForkJoinPool(wanted);
    graphBuildPool = pool;
    return pool;
  }

  /**
   * @return the configured graph-build pool width, or the automatic one (all cores but one) when unset. A configured
   * value is clamped to what {@link ForkJoinPool} accepts, so a typo in the setting cannot turn every rebuild into an
   * {@code IllegalArgumentException} from the pool constructor.
   */
  private int computeGraphBuildParallelism() {
    final int configured = getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_PARALLELISM);
    if (configured > 0)
      return Math.min(configured, MAX_GRAPH_BUILD_PARALLELISM);
    return Math.max(1, Runtime.getRuntime().availableProcessors() - 1);
  }

  /**
   * Build graph from scratch by reading all active vectors and constructing the graph index.
   * After building, persists the graph to disk and transitions to IMMUTABLE state.
   */
  private void buildGraphFromScratch() {
    buildGraphFromScratch(null, false);
  }

  /**
   * Build graph from scratch with optional progress callback.
   *
   * @param graphCallback   Optional callback for graph build progress
   * @param compactDataFile When true the index data file is also rewritten with only the live entries, which is how
   *                        {@code COMPACT INDEX} reclaims the superseded ones. Automatic rebuilds pass false: they
   *                        run unattended and must not swap files under the writers.
   */
  private void buildGraphFromScratch(final GraphBuildCallback graphCallback, final boolean compactDataFile) {
    // buildGraphFromScratchWithRetry() reads pages directly and rebuilds vectorIndex
    // No need to reload here - just call the retry logic directly
    buildGraphFromScratchWithRetry(graphCallback, compactDataFile, false);
  }

  /**
   * Rebuilds the way {@link #flush()} does on the close path: releases everything holding the OLD graph on the
   * heap before starting, instead of at the end. A from-scratch build otherwise retains that graph plus its own
   * full working set (build cache, JVector builder, ordinal map) for the whole build, which is what makes a
   * rebuild cost about 1.7x what building the same corpus from nothing costs and what runs a large index out of
   * heap (issue #6503). Releasing first roughly halves the peak.
   * <p>
   * <b>All four references have to go, not just {@link #graphIndex}.</b> {@link #persistedGraphSource} is the same
   * object again whenever the resident on-heap graph was persisted and certified, which is the ordinary state of an
   * index without {@code storeVectorsInGraph} (issue #12380). {@link #searchVectorCache} is the
   * obvious third one. The fourth is the searcher pool: a pooled searcher holds the {@code ImmutableGraphIndex}
   * it was pooled under, so a populated pool pins the old graph however many times {@code graphIndex} is nulled.
   * That is not hypothetical on the path this method exists for - {@code LocalDatabase.closeDurableParts()}
   * calls {@code index.flush()} BEFORE {@code index.releaseBackgroundResources()}, so on a database close the
   * pool is still full when this runs, and clearing it here rather than relying on the caller having done it is
   * what makes the release actually release anything.
   * <p>
   * <b>Safe only because no search can be in flight.</b> {@code flush()} has already CAS-ed {@link #status} to
   * {@code UNAVAILABLE}, and a database close does not return requests to the pool afterwards. That is a
   * caller-side contract, though, not something this class enforces: the search methods gate on
   * {@code lock.readLock()} alone and never consult {@link #status}. A reader that violated it would not crash
   * or read torn state - it takes the {@code graphIndex == null} branch and is served from the delta scan - but
   * it would get an incomplete result set, and for the whole duration of the rebuild rather than for the instant
   * around the swap. Degrading rather than corrupting is why this is acceptable on a path where the contract
   * holds, and exactly why it must not be used where it does not.
   * <p>
   * Deliberately not used by an online rebuild ({@link #rebuildGraphBeforeSearch()}, {@link #startAsyncGraphRebuild()},
   * an explicit {@link #buildVectorGraphNow(GraphBuildCallback)}, or {@code compact()}): none of those gate
   * concurrent searches on {@link #status}, so the old graph and cache must stay resident until the new one is
   * ready to swap in.
   * <p>
   * Package-private so tests can drive it directly with a progress callback.
   *
   * @param graphCallback optional progress callback invoked during graph construction/persistence
   */
  void buildGraphFromScratchReleasingResidentGraph(final GraphBuildCallback graphCallback) {
    buildGraphFromScratchWithRetry(graphCallback, false, true);
  }

  /**
   * Internal implementation of buildGraphFromScratch.
   * Always reads directly from pages to avoid race conditions with concurrent VectorLocationIndex modifications.
   *
   * @param graphCallback Optional callback for graph build progress
   */
  private void buildGraphFromScratchWithRetry(final GraphBuildCallback graphCallback, final boolean compactDataFile,
      final boolean releaseResidentGraphFirst) {
    buildGraphFromScratchWithRetry(graphCallback, compactDataFile, releaseResidentGraphFirst, 0);
  }

  /**
   * {@link #buildGraphFromScratchWithRetry(GraphBuildCallback, boolean, boolean)} with the build cache held to at most
   * {@code buildCacheCapacityCap} vectors, which is how a search-decided build that does not fit the heap with its full
   * cache runs with the smaller one the heap gate measured for it (issue #11497).
   *
   * @param buildCacheCapacityCap the most vectors the build cache may hold, or 0 (or less) for no cap: the cache is then
   *                              sized by {@link #computeGraphBuildCacheCapacity(int)} alone
   */
  private void buildGraphFromScratchWithRetry(final GraphBuildCallback graphCallback, final boolean compactDataFile,
      final boolean releaseResidentGraphFirst, final int buildCacheCapacityCap) {
    // A compaction rewrites the data file outside transactional control, so it may not run under a caller's
    // transaction. That guard belongs to rewriteDataFileWithLiveEntries and still stands there, but from here on
    // the build runs with the caller's transaction suspended and would therefore never see one: asked here,
    // before the suspension, it still answers about the caller.
    final DatabaseInternal database = getDatabase();
    if (compactDataFile && database.isTransactionActive())
      throw new IllegalStateException("Cannot compact vector index '" + indexName + "' inside a transaction");

    // Serialize graph builds for this index. The index write lock used to do this implicitly by covering the
    // whole preparation phase; now that the O(index size) validation runs unlocked (issue #5391), two builds
    // could interleave their vectorIndex re-sync and their ordinal-map publication and leave a searcher with an
    // ordinal map pointing at locations another build had just cleared. Builders wait on this mutex; searches
    // and inserts never touch it, so it does not reintroduce the stall.
    boolean ownsFirstGraphBuildFlag = false;
    graphBuildLock.lock();
    try {
      // Whatever is on disk is about to be superseded by this build, so there is nothing left for
      // ensureGraphAvailable() to resolve (issue #6772): a search that arrives mid-build does not re-validate a graph file this
      // build is replacing. Set before the build rather than after it; a build that fails leaves graphState at LOADING, which
      // graphNotYetMaterialised() still answers true on, so the retry path is unaffected.
      //
      // With no graph resident, a search arriving mid-build has nothing to answer from but this build, whatever graphState the
      // build has promoted to by then: it queues behind graphBuildLock like one that arrived before the build (issue #13212).
      // The flag is raised BEFORE the latch is cleared, and graphNotYetMaterialised() reads the latch before the flag: a
      // lock-free search that reads the latch already cleared is then guaranteed to read the flag raised, so there is no
      // instant at which it can read both false while graphIndex is still null (an index written to before its first search
      // has graphState already MUTABLE, so the LOADING term does not cover that instant).
      ownsFirstGraphBuildFlag = graphIndex == null && !firstGraphBuildRunning;
      if (ownsFirstGraphBuildFlag)
        firstGraphBuildRunning = true;
      persistedGraphUnresolved = false;

      // The graph is derived state: it describes the database as the last COMMITTED transaction left it, it is
      // persisted, and every other transaction searches it. This build can be reached from inside a caller's
      // transaction all the same - rebuildGraphBeforeSearch() rebuilds synchronously, on the calling thread,
      // whenever the resident graph is small - and without this every record it reads would come back through
      // that transaction. An embedding written and not yet committed was baked into the graph that way and the
      // rollback could not take it back (issue #7974). Suspending covers every read the build makes on this
      // thread at once: the page parse, the document-scan recovery fallback and its bucket count, the per-vector
      // validation reads, JVector's lazy reads during construction, and the inline vectors the persist writes.
      // The persist keeps opening a transaction of its own (issue #7058) - it now opens it on the suspended
      // thread's fresh context, so it cannot reach the caller's at all rather than merely promising not to.
      try (final CommittedReadScope ignored = CommittedReadScope.open(database)) {
        // A compaction reads the live set off the pages and then replaces the data file with a rewrite of it: whatever a
        // commit adds to the old file in between is in neither, and the old file is then dropped (issue #9071). The commits
        // of this index are kept out from before the pages are read until the new file is in, which is the only span where
        // the live set has to equal the file. Released by the build as soon as the rewrite is done, so the graph build that
        // follows does not hold writers up.
        compactionFileLock = compactDataFile ? lockDataFileForCompaction() : -1;
        try {
          startTrackingRemovals();
          buildGraphFromScratchExclusively(graphCallback, compactDataFile, releaseResidentGraphFirst, buildCacheCapacityCap);
        } finally {
          stopTrackingRemovals();
          // The build cache was local to the build, so it is garbage now, whether the build succeeded or not (issue #12544)
          releaseGraphBuildCacheCharge();
          releaseCompactionFileLock();
        }
      }
    } finally {
      // The scan work this build was meant to make unnecessary has been paid for; start the amortization window
      // again (issue #6797). Reset for a FAILED build too, deliberately: the buffer it did not drain is still
      // there and still being scanned, so the counter refills on its own, and making the retry wait out another
      // full window is what stops a build that keeps failing from being retried in a tight loop.
      //
      // Racy by design, in one direction only: a query that started before this line can land its addAndGet()
      // after it, crediting the new window with a scan performed against the buffer this build just drained. The
      // effect is bounded by the queries in flight at this instant and biases the next rebuild marginally early -
      // never late - which is the same tolerance graphWalkVisited is documented to have. Closing it would mean
      // holding a lock across the whole build to bracket a counter that only feeds a heuristic.
      deltaScanWorkSinceRebuild.set(0L);
      // Before the unlock, so a search queued behind this build finds the flag clear and the graph published (or the build failed)
      if (ownsFirstGraphBuildFlag)
        firstGraphBuildRunning = false;
      graphBuildLock.unlock();
    }
  }

  /**
   * Takes the lock commits take on this index's data file, waiting as long as a commit waits for it, so that no commit can add to
   * the file while a compaction reads its live set and swaps the rewrite in (issue #9071). Commits lock their files before they take
   * the index lock and so does this, in the same order. When the lock is already held by this thread (the rewrite itself asks for
   * it too) nothing is taken and nothing is released here.
   *
   * Lock order: this runs under {@code graphBuildLock}, and no commit path takes the file lock and then {@code graphBuildLock}
   * (commits take the file lock, then the index lock; only searches and rebuild threads take {@code graphBuildLock}, holding no file
   * lock), so the two cannot invert. A {@link TimeoutException} is what {@link #compact()} treats as "retry later".
   * <p>
   * Only the mutable data file is locked, not every file of the index: it is the one the rewrite replaces and the only one commits
   * append to (the compacted sub-index is read-only).
   *
   * @return the file id to release, or -1 when this call did not take the lock
   *
   * @throws TimeoutException when the commits of the index did not leave the file free: the compaction is retried later
   */
  private int lockDataFileForCompaction() {
    final DatabaseInternal database = getDatabase();
    final int fileId = getFileId();
    final LockManager.LOCK_STATUS locked = database.getTransactionManager().tryLockFile(fileId,
        database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT), Thread.currentThread());
    if (locked == LockManager.LOCK_STATUS.NO)
      throw new TimeoutException("Cannot compact vector index '" + indexName + "': timeout locking file " + fileId);
    return locked == LockManager.LOCK_STATUS.YES ? fileId : -1;
  }

  /**
   * Starts recording the records a {@link #remove} replay touches, from before the full rebuild takes its snapshot to its publish.
   * The publish asks which records were removed in between (see {@link #publishLocationIndex}).
   */
  private void startTrackingRemovals() {
    lock.writeLock().lock();
    try {
      removedDuringRebuild = new RidHashSet();
      removedDuringRebuildOverflowed = false;
    } finally {
      lock.writeLock().unlock();
    }
  }

  /** Stops the recording {@link #startTrackingRemovals()} started and gives its memory back. Safe to call without one. */
  private void stopTrackingRemovals() {
    lock.writeLock().lock();
    try {
      discardRemovalTracking();
    } finally {
      lock.writeLock().unlock();
    }
  }

  /** {@link #stopTrackingRemovals()} for a caller that already holds the write lock. */
  private void discardRemovalTracking() {
    removedDuringRebuild = null;
    removedDuringRebuildOverflowed = false;
  }

  /** Called by a {@link #remove} replay under the write lock: a no-op unless a full rebuild is running. */
  private void trackRemovalForRebuild(final RID rid) {
    final RidHashSet tracked = removedDuringRebuild;
    if (tracked == null)
      return;
    if (tracked.size() >= maxTrackedRemovals) {
      // Past the bound the memory goes back and the publish treats every record as possibly removed
      removedDuringRebuild = null;
      removedDuringRebuildOverflowed = true;
    } else
      tracked.add(rid);
  }

  /**
   * Whether a {@link #remove} replay may have touched {@code rid} since the running rebuild started. Under the write lock. Answers
   * yes for every record once the recording overflowed, and no for every record when no rebuild is running.
   */
  private boolean mayHaveBeenRemovedDuringRebuild(final RID rid) {
    final RidHashSet tracked = removedDuringRebuild;
    return tracked != null ? tracked.contains(rid) : removedDuringRebuildOverflowed;
  }

  /** Lets the commits of this index in again. Idempotent: the build releases it after the rewrite and the caller on every exit. */
  private void releaseCompactionFileLock() {
    final int fileId = compactionFileLock;
    if (fileId < 0)
      return;
    compactionFileLock = -1;
    getDatabase().getTransactionManager().unlockFile(fileId, Thread.currentThread());
  }

  private void buildGraphFromScratchExclusively(final GraphBuildCallback graphCallback, final boolean compactDataFile,
      final boolean releaseResidentGraphFirst, final int buildCacheCapacityCap) {
    // Everything below reads the location index, and the id snapshot a few lines down reads the id sequence the
    // load derives from it, so materialise it up front (issue #6722) rather than at whichever of those happens to
    // come first. A snapshot taken against an unmaterialised sequence would be 0, and every vector id would then
    // compare as "added after this build started" and be dropped from the delta scan.
    vectorIndex();
    deriveDimensionsFromData();

    if (releaseResidentGraphFirst) {
      // See buildGraphFromScratchReleasingResidentGraph() for why this is safe only on that path, and why the
      // searcher pool has to be emptied too: a pooled searcher holds the graph it was pooled under, so leaving
      // the pool populated would keep the old graph reachable and release nothing.
      lock.writeLock().lock();
      try {
        this.graphIndex = null;
        // The fourth reference (issue #12380): a resident on-heap graph whose persist was certified is also held as the
        // twin of its pages, and kept, that field pinned the whole graph for the build this release makes room for
        this.persistedGraphSource = null;
        // Cleared with the graph, for the same reason (issue #7190): the ordinals describe the generation being
        // released, and a build that then fails would leave getStats() reporting them against no resident graph.
        // The set on disk is untouched, so a later load reads it back from the manifest.
        this.graphUnreachableOrdinals = EMPTY_ORDINALS;
        this.searchVectorCache = null;
        this.searchBinaryCodes = null;
        releasePooledSearchers();
      } finally {
        lock.writeLock().unlock();
      }
    }

    // Snapshot the next vector ID (which delta entries this build includes) and the mutation counter (how much of
    // it this build is paying off) AS ONE INSTANT (issue #7742).
    //
    // Both are written by the same write-locked section of put()/putBatch(): the id is allocated first, the
    // mutation counted last. Reading them unlocked lets a writer land between the two, and the two answers then
    // describe different instants in the only direction that strands a vector: the id is read BEFORE the
    // allocation, so the new entry is at or past the snapshot and survives the trim at the end of the build, while
    // the mutation counter is read AFTER the increment, so the subtraction below pays that same entry off. The
    // buffer is then left holding a genuinely pending vector that the counter says is not there - so the chained
    // rebuild declines (it compares that counter with the threshold) and cancelInactivityRebuildTimer() cancels
    // the one mechanism that would otherwise still pick it up. Nothing absorbs it for the rest of the session, and
    // every query scans it, forever.
    //
    // The read lock is all it takes: writers mutate both under the write lock, and holding it for two volatile
    // reads costs a rebuild nothing next to the build it is about to run.
    int deltaSnapshotId;
    final int mutationsAtBuildStart;
    lock.readLock().lock();
    try {
      deltaSnapshotId = nextId.get();
      mutationsAtBuildStart = mutationsSinceSerialize.get();
    } finally {
      lock.readLock().unlock();
    }
    // Publish that the snapshot has been taken: mutations recorded after this point survive the build.
    rebuildSnapshotGeneration++;

    // Always have a progress reporter: if caller didn't provide one, log throttled progress every ~5s
    final GraphBuildCallback effectiveGraphCallback;
    if (graphCallback != null) {
      effectiveGraphCallback = graphCallback;
    } else {
      final long[] lastLogTimeMs = { System.currentTimeMillis() };
      final int[] lastLoggedProcessed = { -1 };
      effectiveGraphCallback = (phase, processedNodes, totalNodes, vectorAccesses) -> {
        if (totalNodes <= 0)
          return;

        final long now = System.currentTimeMillis();
        final boolean progressed = processedNodes != lastLoggedProcessed[0];
        final boolean timeElapsed = now - lastLogTimeMs[0] >= 5000;
        final boolean reachedEnd = processedNodes >= totalNodes && lastLoggedProcessed[0] != totalNodes;
        final boolean shouldLog = progressed && (timeElapsed || reachedEnd);

        if (shouldLog) {
          if (isGraphBuildDiagnosticsEnabled()) {
            final GraphBuildDiagnosticsSnapshot diagnostics = captureGraphBuildDiagnostics();
            LogManager.instance().log(this, Level.INFO,
                "Graph build %s: %d/%d (vector accesses=%d, heap=%.1f/%.1fMB, offheap=%.1fMB, files=%.1fMB [%s])",
                phase, processedNodes, totalNodes, vectorAccesses,
                diagnostics.heapUsedMb(), diagnostics.heapMaxMb(), diagnostics.offHeapMb(),
                diagnostics.totalFilesMb(), diagnostics.fileBreakdown);
          } else {
            LogManager.instance().log(this, Level.INFO,
                "Graph build %s: %d/%d (vector accesses=%d)", phase, processedNodes, totalNodes, vectorAccesses);
          }
          lastLogTimeMs[0] = now;
          lastLoggedProcessed[0] = processedNodes;
        }
      };
    }
    // CRITICAL FIX: Collect vectors DIRECTLY from pages instead of from vectorIndex.
    // This avoids race conditions where concurrent replication adds entries to vectorIndex
    // that don't yet exist on disk pages. We iterate pages and read what's actually persisted.
    final LiveSetReplay replay = new LiveSetReplay(Math.max(16, vectorIndex().size() * 4 / 3));
    final Map<RID, VectorEntryForGraphBuild> ridToLatestVector = replay.byRid;
    final int[] totalEntriesRead = { 0 };
    final int[] filteredDeletedVectors = { 0 };

    final DatabaseInternal database = getDatabase();

    // Read from compacted sub-index if it exists, then from the mutable one: pages are parsed in write order, so
    // merging them with "the entry of highest id wins, ties go to the later one" reproduces the LSM read semantics.
    // A tombstone carries the SAME id as the entry it kills, which is why ties must go to the later entry: dropping
    // tombstones here (as this loop used to do) left every deleted RID in the live set, so the next rebuild put the
    // deleted vectors back into the graph and into the location index.
    // Strict when compacting (issue #7045): a page the parser cannot read to the end is cut short - every entry from
    // the failing one to the end of that page silently missing from the result - and a rebuild survives that thanks
    // to the recovery fallbacks below. A compaction does not: it rewrites the data file from this very set and then
    // reclaims the source, so a truncated set here would be shipped as the whole live set and the vectors it lacks
    // would be gone for good. Fail the compaction instead, before any file is created or replaced.
    if (compactedSubIndex != null) {
      LSMVectorIndexPageParser.parsePages(database, compactedSubIndex.getFileId(), compactedSubIndex.getTotalPages(),
          getPageSize(), true, compactDataFile, entry -> {
            totalEntriesRead[0]++;
            if (entry.deleted)
              filteredDeletedVectors[0]++;
            replay.accept(entry, true);
          });
    }

    // Read from mutable index (its entries are newer than the compacted ones)
    LSMVectorIndexPageParser.parsePages(database, getFileId(), getTotalPages(), getPageSize(), false, compactDataFile,
        entry -> {
      totalEntriesRead[0]++;
      if (entry.deleted)
        filteredDeletedVectors[0]++;
      replay.accept(entry, false);
    });

    // Build ordinal mapping from deduplicated vectors read directly from pages
    final int[] activeVectorIds = ridToLatestVector.values().stream().mapToInt(v -> v.vectorId).sorted().toArray();

    // Log statistics
    if (filteredDeletedVectors[0] > 0)
      LogManager.instance().log(this, Level.INFO,
          "Graph build from pages: %d total entries, %d deleted, %d active for graph",
          totalEntriesRead[0], filteredDeletedVectors[0], activeVectorIds.length);

    final Runnable afterPagesParsed = afterPagesParsedForTest;
    if (afterPagesParsed != null)
      afterPagesParsed.run();

    // The ids the document scan below minted for records the index knows nothing about. Unlike every other id of the live set they
    // are known to no location index, so no commit can tombstone them by RID: the publish has to judge them (issue #13148).
    final IntHashSet mintedIds = new IntHashSet();

    // SECONDARY DEFENSE (issue #3722): Cross-check page-parsed vectors against actual document count.
    // If pages have corrupted entries (e.g., old-format tombstones), the parser may miss many vectors.
    // In that case, fall back to scanning documents directly to rebuild the vector list.
    if (metadata.associatedBucketId != -1) {
      try {
        final Bucket bucket = database.getSchema().getBucketById(metadata.associatedBucketId);
        final long docCount = database.countBucket(bucket.getName());
        if (ridToLatestVector.size() < docCount * 8 / 10) {
          LogManager.instance().log(this, Level.WARNING,
              """
              Page-parsed vectors (%d) significantly less than document count (%d) for index %s. \
              Falling back to document scan to recover missing vectors.""",
              ridToLatestVector.size(), docCount, indexName);

          // Scan all documents in the associated bucket to find vectors missing from the page-parsed set
          final String vectorProp =
              vectorPropertyName();
          final VectorLocationIndex scanLocations = vectorIndex();
          database.scanBucket(bucket.getName(), record -> {
            final Document doc = (Document) record;
            final RID rid = doc.getIdentity();
            if (!ridToLatestVector.containsKey(rid)) {
              // A record the pages lack and the location index holds is a commit that replayed its vector (its location and its
              // delta entry) before the pages were read and published its pages and record after: not a vector the index lost.
              // It keeps the id it has. A second, minted id would be one nobody can tombstone (a delete of the record finds
              // the first and leaves this one live for good) and would count the record twice when the publish carries the first
              // over as well (issue #13148). The highest id wins, as everywhere else in the live set.
              final int[] knownIds = scanLocations.getVectorIdsForRid(rid);
              if (knownIds.length > 0) {
                final int knownId = knownIds[knownIds.length - 1];
                final long offsetAndFlag = scanLocations.getOffsetAndFlag(knownId);
                // Gone since it was listed: a commit is removing the record, and there is nothing to add for it
                if (offsetAndFlag != VectorLocationIndex.ABSENT)
                  ridToLatestVector.put(rid, new VectorEntryForGraphBuild(knownId, rid,
                      VectorLocationIndex.isCompactedOf(offsetAndFlag), VectorLocationIndex.offsetOf(offsetAndFlag)));
                return true;
              }
              // Document exists but was not found in pages nor in the location index - add it with a synthetic vector ID.
              final Object vectorObj = doc.get(vectorProp);
              if (vectorObj != null) {
                try {
                  final float[] vector = VectorUtils.toFloatArray(vectorObj, metadata.encoding);
                  // what put() refuses stays out of the graph too: a NaN or Infinity component, left out by the build that met
                  // it (issue #10938), has a NaN distance to every other vector
                  if (vector.length == metadata.dimensions && !isUnscorable(vector) && VectorUtils.isFinite(vector)) {
                    final int syntheticId = allocateVectorId();
                    mintedIds.add(syntheticId);
                    ridToLatestVector.put(rid, new VectorEntryForGraphBuild(syntheticId, rid, false, -1));
                  }
                } catch (final IllegalArgumentException ignored) {
                  // unsupported vector type for this index encoding - skip
                }
              }
            }
            return true;
          });

          LogManager.instance().log(this, Level.INFO,
              "After document scan fallback: %d active vectors for graph build (was %d from pages only)",
              ridToLatestVector.size(), activeVectorIds.length);
        }
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING,
            "Document count cross-check failed for index %s: %s", indexName, e.getMessage());
      }
    }

    // TERTIARY DEFENSE (issue #3722): Cross-check against in-memory vectorIndex.
    // The vectorIndex contains entries from pages loaded at startup PLUS entries added via put().
    // If page parsing missed vectors (corruption, stale page count, etc.) but they exist in
    // the in-memory vectorIndex, recover them. This catches cases where the document scan
    // fallback could not trigger (e.g., typeName is null, countType failed, or the type has
    // multiple buckets making the count comparison unreliable).
    // It runs after a document scan too: a commit still between its replay and its publication has its vector in the
    // in-memory index only, and neither its pages nor its record are visible to the scan (issue #11962). Left out of the
    // live set, the publish below would drop its location along with it.
    final VectorLocationIndex recoveryLocations = vectorIndex();
    final int inMemorySize = recoveryLocations.size();
    if (inMemorySize > ridToLatestVector.size()) {
      final int pageParsedCount = ridToLatestVector.size();
      // Recover entries from the in-memory vectorIndex that are missing from pages
      recoveryLocations.getAllVectorIds().forEach(vectorId -> {
        final long offsetAndFlag = recoveryLocations.getOffsetAndFlag(vectorId);
        if (offsetAndFlag == VectorLocationIndex.ABSENT)
          return;
        final RID rid = recoveryLocations.getRid(vectorId);
        if (rid != null && !ridToLatestVector.containsKey(rid))
          ridToLatestVector.put(rid, new VectorEntryForGraphBuild(vectorId, rid,
              VectorLocationIndex.isCompactedOf(offsetAndFlag), VectorLocationIndex.offsetOf(offsetAndFlag)));
      });
      if (ridToLatestVector.size() > pageParsedCount)
        LogManager.instance().log(this, Level.WARNING,
            "Recovered %d vectors from in-memory index (page-parsed: %d, in-memory: %d) for index %s",
            ridToLatestVector.size() - pageParsedCount, pageParsedCount, inMemorySize, indexName);
    }

    final boolean leftRecordsOut = collapseToWhatALoadKeeps(replay);

    // COMPACTION (issue #5516 follow-up): the live set just computed IS the compacted content of this index, so
    // when the caller asked for a compaction the data file is rewritten here, from the very same set the graph is
    // about to be built on. Doing it in the rebuild instead of in a separate compactor is what keeps the two from
    // disagreeing on what "live" means. Entries are re-pointed at the new file below, so everything downstream
    // (validation, preload, vectorIndex re-sync, graph build) transparently uses the compacted file.
    // A completed rewrite already re-published the location index against the new file, inside the critical section
    // that swapped it - re-publishing an identical copy below would only reopen the window it closed (issue #5568).
    // Not when records were just left out: rewriting the data file from the collapsed set would erase the losers'
    // entries from the pages, and with them the only evidence of how two records came to share an id.
    if (compactDataFile && leftRecordsOut)
      LogManager.instance().log(this, Level.WARNING,
          "Compaction of index %s did not rewrite its data file: records were left out for sharing a vector id, and "
              + "rewriting would erase them from the pages. Run CHECK DATABASE FIX to rebuild the index",
          indexName);
    final boolean locationIndexAlreadyPublished = compactDataFile && !leftRecordsOut && rewriteDataFileWithLiveEntries(
        ridToLatestVector.values());
    if (locationIndexAlreadyPublished) {
      // (The file lock is held here: it was taken by this build, or by a caller that holds it for the whole build.)
      // The rewrite renumbered every vector and reset the id sequence to the dense count, so the snapshot taken above is a
      // high-water mark of ids that no longer exist: kept, it would trim as "already in the graph" the ids the next commits
      // hand out below it (issue #9071). Nothing has been committed since the pages were read, so the current sequence is the
      // first id this build does not cover.
      lock.readLock().lock();
      try {
        deltaSnapshotId = nextId.get();
      } finally {
        lock.readLock().unlock();
      }
    }
    // The file is final now, and the commits held off since the pages were read can go on: the ids they hand out continue
    // the dense sequence the rewrite just set
    releaseCompactionFileLock();

    // Rebuild ordinal mapping (may have changed after document scan fallback)
    final int[] finalActiveVectorIdsFromPages = ridToLatestVector.values().stream()
        .mapToInt(v -> v.vectorId).sorted().toArray();

    final Runnable afterLiveSetRead = afterLiveSetReadForTest;
    if (afterLiveSetRead != null)
      afterLiveSetRead.run();

    // Acquire the write lock only to re-sync vectorIndex with what the pages actually hold. The
    // validation/preload phase that follows is O(active vectors) - one document read plus one vector copy each -
    // and used to run under this same lock, freezing every insert and every search on the index for the whole
    // rebuild. On a 200K-vector index that is minutes of blocked commits, surfacing as commit lock timeouts and
    // multi-minute query stalls (issue #5391). It only touches thread-confined structures plus the internally
    // synchronized vectorIndex, so it now runs unlocked.
    lock.writeLock().lock();
    final int[] vectorIds;
    try {
      // CRITICAL: If we couldn't read any live entry from pages, DON'T replace vectorIndex - use what's already
      // in memory! Publishing an empty location index here would drop entries that only exist in RAM.
      if (!ridToLatestVector.isEmpty()) {
        // Update vectorIndex to match what we found on pages (sync it with disk state), keeping the writes committed
        // since the pages were read (issue #11099)
        if (!locationIndexAlreadyPublished)
          publishLocationIndex(ridToLatestVector.values(), vectorIndex(), deltaSnapshotId, mintedIds);
        vectorIds = finalActiveVectorIdsFromPages; // Use vector IDs from pages (may include doc-scan fallback)
      } else {
        // Build vector IDs from existing vectorIndex
        final VectorLocationIndex liveLocations = vectorIndex();
        vectorIds = liveLocations.getAllVectorIds().filter(liveLocations::isLive).sorted().toArray();

        // Pages holding no live vector is the ordinary state of a brand new index, and of one whose records have
        // all been deleted: there the tombstones cancel every entry out. Neither says the database is going away,
        // and neither is worth a level operators alert on. Only a disagreement between the two sources is: memory
        // still knows about live vectors the pages did not yield, which is what an interrupted rebuild or an
        // unreadable data file looks like. Report what was observed, never a cause that was not checked.
        LogManager.instance().log(this, vectorIds.length > 0 ? Level.WARNING : Level.FINE,
            "No live vector read from the pages of index %s (%d entries parsed): building the graph from the in-memory index instead (%d live of %d entries)",
            indexName, totalEntriesRead[0], vectorIds.length, liveLocations.size());
      }
      // Published: every commit from here on tombstones through the ids the new location index holds, so the records need no more
      // watching, and a build that runs on for minutes holds no memory for them
      discardRemovalTracking();
    } finally {
      lock.writeLock().unlock();
    }

    final RandomAccessVectorValues vectors;
    // What jvector's builder reads through. The same reader as `vectors` unless the build keeps quantized rows
    // (issue #10543), whose vectors are shared scratch that the persistence below must not be handed.
    final RandomAccessVectorValues buildVectors;
    QuantizedBuildVectors quantizedBuildStore = null;
    final int[] finalActiveVectorIds;
    {
      // Create a SNAPSHOT of vectorIndex for JVector to use safely
      final String vectorProp =
          vectorPropertyName();

      // CRITICAL FIX: Validate vectors before building graph to filter out deleted documents
      // When a document is deleted, getVector() returns null which breaks JVector index building
      final int expectedSize = vectorIds.length;
      // The snapshot is a location index of its own, not a Map of location objects: it used to cost the same ~90
      // bytes per vector the live index used to cost, allocated in full for the whole duration of the build and on
      // top of the live index (issue #5588).
      final VectorLocationIndex vectorLocationSnapshot = new VectorLocationIndex(Math.max(16, expectedSize));

      // Issue #3144: for inline-quantized indexes (INT8/BINARY) the graph builder reads vectors
      // straight from index pages on any thread (getImmutablePage needs no DatabaseContext). Document-based
      // indexes (NONE/PRODUCT) still need a full preload because JVector's worker threads cannot lookupByRID
      // without a transaction context bound to the thread. Both kinds of index now share the same heap-percent
      // cache budget (issue #7146); this flag only changes how a miss is resolved, not how large the cache is.
      final boolean inlineQuantization = metadata.quantizationType == VectorQuantizationType.INT8
          || metadata.quantizationType == VectorQuantizationType.BINARY;
      // ORDERING: the budget is a share of the heap ceiling, then capped at currently AVAILABLE heap
      // (issues #6503 / #7146), so this must stay AFTER the releaseResidentGraphFirst block at the top of this
      // method. On the close path that block has already dropped the old graph, the search cache and the pooled
      // searchers, so the available-heap cap no longer counts them. Move this call above that block - or that
      // block below this call - and the close-path rebuild would shrink its own build cache to make room for
      // memory it is in the act of freeing.
      //
      // A cap is the heap gate's answer for a search-decided build that does not fit with the full cache (issue #11497).
      // Applied as a ceiling on the size computed here, never as the size itself: the corpus can have shrunk since the
      // gate measured it, and the cap is the most the heap allowed, not an amount the build has to claim.
      //
      // Sized and charged in one step, under the lock every search cache sizes itself under (issue #12544): a search cache
      // published between the reading this size is taken of and the charge would plan on the same heap as the build. The
      // allocations and the preload stay outside, so a search waits for arithmetic only.
      final int graphBuildCacheSize;
      final int quantizedCapacity;
      synchronized (SEARCH_CACHE_SIZING_LOCK) {
        final int computedBuildCacheSize = computeGraphBuildCacheCapacity(expectedSize);
        graphBuildCacheSize = buildCacheCapacityCap > 0 ?
            Math.min(computedBuildCacheSize, buildCacheCapacityCap) : computedBuildCacheSize;

        // Issue #10543: an INT8/BINARY corpus that this budget cannot hold as float vectors is kept as the quantized rows
        // the pages store, which are a quarter (INT8) to a thirty-second (BINARY) of the size, and the build reads the
        // rest from the pages into a scratch vector. Floats are the worse use of the same budget for a corpus that does
        // not fit: a miss dequantized into a new array that was published into the cache, evicting another, and at
        // 13.8M x 768 that churn pinned the heap at 17-24 GB and slowed the build to one vector every five seconds.
        // A corpus the float cache does hold is left alone: its vectors are read with no dequantization at all.
        quantizedCapacity = inlineQuantization && graphBuildCacheSize < expectedSize
            ? quantizedBuildCapacity(graphBuildCacheSize, expectedSize) : 0;

        // Published before the preload below fills the cache, so a search cache sized or grown on another index of the
        // database from now on is charged what this build is about to take
        chargeGraphBuildCache(graphBuildCachePlannedBytes(graphBuildCacheSize, quantizedCapacity, expectedSize));
      }
      lastGraphBuildCacheSize = graphBuildCacheSize;
      // Never preload more than the cache can hold: the surplus used to be read, boxed and then dropped.
      final int preloadBudget = Math.min(expectedSize, graphBuildCacheSize);

      if (quantizedCapacity > 0)
        quantizedBuildStore = QuantizedBuildVectors.create(metadata.quantizationType, metadata.dimensions, quantizedCapacity);
      // Reused by every candidate that does not end up in the store, and for the reconstruction that checks one
      final byte[] validationRow = quantizedBuildStore != null ?
          new byte[QuantizedBuildVectors.rowBytes(metadata.quantizationType, metadata.dimensions)] : null;
      final float[] validationFloats = quantizedBuildStore != null ? new float[metadata.dimensions] : null;
      final float[] rowScales = new float[2];

      // Warm the build cache in place rather than through an intermediate map. The validation loop below reads
      // every vector anyway; collecting them into a HashMap first and copying that into the cache afterwards held
      // both at once at the peak of the build, for a boxed key, a map node and a table slot per vector that
      // VectorHeapBudget.bytesPerCachedVector() does not account for. Sizing the cache from the heap ceiling
      // (issue #7146) makes that intermediate copy scale with the corpus, so it is the wrong moment to be paying
      // ~50 extra bytes a vector immediately before the graph itself is allocated.
      // Same fallback forGraphBuild() applied when it allocated the cache itself, so a non-positive capacity still
      // yields the flat default rather than a one-slot cache. A build that keeps quantized rows has no use for the
      // float cache beyond the few vectors the persistence reads by name.
      final VectorCache buildCache = new VectorCache(quantizedBuildStore != null ?
          SMALL_BUILD_CACHE_SIZE :
          graphBuildCacheSize <= 0 ? ArcadePageVectorValues.DEFAULT_CACHE_SIZE : graphBuildCacheSize);
      int preloadedVectorCount = 0;
      // Ids of the vectors the build keeps, in the order of vectorIds, which is ascending. A primitive array: this used
      // to be a List<Integer> that was then sorted into a second boxed copy, about a gigabyte of garbage at the 13.8M
      // vectors of issue #10543, allocated at the moment the build is about to claim the heap for its graph.
      final int[] validVectorIds = new int[expectedSize];
      int validVectorCount = 0;
      int skippedDeletedDocs = 0;

      // Index the delta buffer by vector id so the document-based validation below can reuse the vectors it
      // already holds in RAM (issue #5391). Only references are stored, so this costs a few tens of bytes per
      // pending vector and saves a record read plus a full vector copy for each of them.
      final Map<Integer, VectorFloat<?>> deltaSnapshotById;
      if (inlineQuantization)
        deltaSnapshotById = Collections.emptyMap();
      else {
        // Under the read lock, like every other walk of this buffer outside the write lock (issue #7742): writers
        // APPEND to the list in place, so iterating it unlocked threw ConcurrentModificationException and killed
        // the whole build - which then neither chained into another rebuild nor paid off the mutations it had
        // snapshotted, so an index under sustained ingestion stopped absorbing anything at all. Held only for the
        // map build, which is a few tens of bytes a pending vector and no I/O; the per-vector validation that
        // follows stays unlocked, which is the property issue #5391 added.
        //
        // Deliberately NOT one critical section with the deltaSnapshotId/mutationsAtBuildStart pair taken at the
        // top of this method, and it does not need to be (PR #8001 review). That pair has to describe ONE instant
        // because the two answers are compared against each other. This map is only a CACHE: it saves the
        // validation below a record read it can perform perfectly well itself. A writer landing between the two
        // sections can append an entry this map misses, and the validation then reads that vector back instead of
        // finding it here; it can delete one, and the validation finds the id tombstoned and skips it. Neither
        // changes what the build produces - only how it got there.
        deltaSnapshotById = new HashMap<>(deltaVectors.size() * 4 / 3 + 1);
        lock.readLock().lock();
        try {
          // Only the entries that still carry a payload: this map exists to save the validation below a record read
          // it can perform perfectly well itself, so reading a declined payload back from the pages here would move
          // the read rather than avoid it, and would do it for every buffered vector instead of on demand.
          for (final DeltaVectorEntry e : deltaVectors)
            if (e.vector != null)
              deltaSnapshotById.put(e.vectorId, e.vector);
        } finally {
          lock.readLock().unlock();
        }
      }

      // Progress tracking for validation phase
      final int totalVectorsToValidate = vectorIds.length;
      int validatedCount = 0;
      final long VALIDATION_PROGRESS_INTERVAL = 1000;

      int validationAttempts = 0;
      int validationSuccesses = 0;
      int validationNullVectors = 0;
      int validationWrongDimensions = 0;
      int validationAllZeros = 0;

      final VectorLocationIndex buildLocations = vectorIndex();
      for (int vectorId : vectorIds) {
        final long offsetAndFlag = buildLocations.getOffsetAndFlag(vectorId);
        if (offsetAndFlag != VectorLocationIndex.ABSENT) {
          final RID vectorRid = buildLocations.getRid(vectorId);
          final boolean locationIsCompacted = VectorLocationIndex.isCompactedOf(offsetAndFlag);
          final long locationOffset = VectorLocationIndex.offsetOf(offsetAndFlag);
          if (vectorRid == null)
            continue;
          validationAttempts++;

          // CRITICAL FIX: When INT8/BINARY quantization is enabled, vectors are stored in index pages, not documents
          // Skip expensive document validation and trust the page data we already read
          // NOTE: PRODUCT quantization does NOT store vectors in pages - it uses a separate PQ file built AFTER
          // graph construction
          // So for PRODUCT, we must read from documents just like NONE
          if (quantizedBuildStore != null) {
            // The row is copied from the page straight into the store (or, once the store is full, into a row that
            // only serves to validate it), so a vector costs no allocation however many the corpus holds.
            try {
              final boolean keep = quantizedBuildStore.hasRoom();
              final byte[] target = keep ? quantizedBuildStore.writableChunk() : validationRow;
              final int targetOffset = keep ? quantizedBuildStore.writableOffset() : 0;
              final int status = readQuantizedRowFromOffset(locationOffset, locationIsCompacted, target, targetOffset,
                  rowScales);
              if (status != ROW_OK) {
                if (status == ROW_WRONG_DIMENSIONS)
                  validationWrongDimensions++;
                else
                  validationNullVectors++;
                skippedDeletedDocs++;
              } else if (isUnscorableRow(target, targetOffset, rowScales, validationFloats)) {
                validationAllZeros++;
                skippedDeletedDocs++;
              } else {
                vectorLocationSnapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
                validVectorIds[validVectorCount++] = vectorId;
                // Committed in the order of the ids, which is the order of the ordinals the graph is built over
                if (keep)
                  quantizedBuildStore.commit(rowScales[0], rowScales[1]);
                validationSuccesses++;
              }
            } catch (final Exception e) {
              // Error reading quantized vector - skip. The reader logs its own failures; this keeps whatever else got here
              LogManager.instance().log(this, Level.FINE, "Skipping vector %d of index %s during the graph build: %s", vectorId,
                  indexName, e.getMessage());
              skippedDeletedDocs++;
            }
          } else if (inlineQuantization) {
            // With INT8/BINARY quantization: vectors are in index pages, document validation not needed
            // Just validate that we can read the quantized vector
            try {
              final float[] vector = readVectorFromOffset(locationOffset, locationIsCompacted);
              if (vector != null && vector.length == metadata.dimensions) {
                if (!isUnscorable(vector)) {
                  vectorLocationSnapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
                  validVectorIds[validVectorCount++] = vectorId;
                  // Only warm the cache up to the budget; the rest are re-read from index pages
                  // lazily during the build (issue #3144).
                  if (preloadedVectorCount < preloadBudget) {
                    buildCache.put(vectorId, vts.createFloatVector(vector));
                    preloadedVectorCount++;
                  }
                  validationSuccesses++;
                } else {
                  validationAllZeros++;
                  skippedDeletedDocs++;
                }
              } else {
                // Could not read quantized vector - skip
                if (vector == null) {
                  validationNullVectors++;
                } else {
                  validationWrongDimensions++;
                }
                skippedDeletedDocs++;
              }
            } catch (final Exception e) {
              // Error reading quantized vector - skip
              skippedDeletedDocs++;
            }
          } else {
            // Without quantization the vector only lives in the document, so every vector costs one record
            // read plus one on-heap copy. The delta buffer already holds the converted vector for everything
            // ingested since the last rebuild - which under sustained ingestion is most of what this rebuild is
            // absorbing - so reuse those instances instead of re-reading and re-copying them (issue #5391).
            // Delta entries are keyed by the same monotonic vector id the pages carry, and an update removes
            // the old entry and adds a new id, so a hit here can never be a stale version of the vector.
            final VectorFloat<?> fromDelta = deltaSnapshotById.get(vectorId);
            if (fromDelta != null) {
              if (fromDelta.length() == metadata.dimensions && !isUnscorable(fromDelta)) {
                vectorLocationSnapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
                validVectorIds[validVectorCount++] = vectorId;
                if (preloadedVectorCount < preloadBudget) {
                  buildCache.put(vectorId, fromDelta);
                  preloadedVectorCount++;
                }
              }
            } else {
              // Without quantization: validate by reading from document.
              try {
                final Record record = database.lookupByRID(vectorRid, false);

                final Document doc = (Document) record;
                final Object vectorObj = doc.get(vectorProp);

                if (vectorObj != null) {
                  final float[] vector = VectorUtils.toFloatArray(vectorObj, metadata.encoding);

                  // what put() refuses stays out of the graph too: a NaN or Infinity component, left out by the build that met
                  // it (issue #10938), has a NaN distance to every other vector
                  if (vector.length == metadata.dimensions && !isUnscorable(vector) && VectorUtils.isFinite(vector)) {
                    vectorLocationSnapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
                    validVectorIds[validVectorCount++] = vectorId;
                    if (preloadedVectorCount < preloadBudget) {
                      buildCache.put(vectorId, vts.createFloatVector(vector));
                      preloadedVectorCount++;
                    }
                  }
                }

              } catch (final RecordNotFoundException e) {
                // Document was deleted - skip this vector
                skippedDeletedDocs++;
              } catch (final Exception e) {
                // Other errors - skip this vector
                skippedDeletedDocs++;
              }
            }
          }
        }

        // Report validation progress
        validatedCount++;
        if (effectiveGraphCallback != null && validatedCount % VALIDATION_PROGRESS_INTERVAL == 0) {
          effectiveGraphCallback.onGraphBuildProgress("validating", validatedCount, totalVectorsToValidate, 0);
        }
      }

      // Final validation progress report
      if (effectiveGraphCallback != null && validatedCount > 0) {
        effectiveGraphCallback.onGraphBuildProgress("validating", validatedCount, totalVectorsToValidate, 0);
      }

      if (skippedDeletedDocs > 0) {
        LogManager.instance()
            .log(this, Level.INFO, "Filtered out %d vectors with deleted/invalid documents during graph build",
                skippedDeletedDocs);
      }

      // Use validated vector IDs instead of unfiltered ones
      // IMPORTANT: Must be sorted to match the ordinal order used when loading from disk. They are already: vectorIds is
      // ascending and the loop above keeps its order. The quantized rows were committed in that order, so for them a
      // different one would be a different graph, and sorting the ids afterwards would not move the rows with them.
      final int[] filteredVectorIds =
          validVectorCount == validVectorIds.length ? validVectorIds : Arrays.copyOf(validVectorIds, validVectorCount);
      for (int i = 1; i < filteredVectorIds.length; i++)
        if (filteredVectorIds[i - 1] > filteredVectorIds[i]) {
          if (quantizedBuildStore != null)
            throw new IllegalStateException("The vector ids of index " + indexName + " are not ascending at ordinal " + i);
          Arrays.sort(filteredVectorIds);
          break;
        }
      finalActiveVectorIds = filteredVectorIds;

      if (filteredVectorIds.length == 0) {
        // Re-acquire the write lock only to publish index state (issue #5391).
        lock.writeLock().lock();
        try {
          this.ordinalToVectorId = filteredVectorIds;
          this.graphIndex = null;
          // No resident graph, so no twin of one either: kept, the field held the last on-heap graph of an index emptied
          // of its vectors for the life of the index object (issue #12380)
          this.persistedGraphSource = null;
          // Cleared with the graph it describes: this build published none, so the previous generation's orphans
          // describe nothing that is resident any more, and getStats() would otherwise report unreachable nodes for
          // an index that has no graph at all (issue #7190).
          this.graphUnreachableOrdinals = EMPTY_ORDINALS;
          // Nulling the field is not enough to free the graph: a pooled searcher holds the graph it was pooled
          // under (issue #6503). Normally borrow() drains the pool when it notices the identity moved, but this
          // path leaves no graph to search, and findNeighborsFromVector() returns on `graphIndex == null` BEFORE
          // it ever borrows - so nothing would ever drain it, and an index whose vectors were all deleted would
          // keep its last full graph resident for the life of the index object.
          releasePooledSearchers();
          mutationsSinceSerialize.addAndGet(-mutationsAtBuildStart);
          this.graphState = deltaVectors.isEmpty() ? GraphState.IMMUTABLE : GraphState.MUTABLE;
        } finally {
          lock.writeLock().unlock();
        }
        LogManager.instance().log(this, Level.INFO, "No vectors to index, graph is null for index: " + indexName);
        return;
      }

      if (quantizedBuildStore != null)
        logQuantizedBuildStore(quantizedBuildStore, filteredVectorIds.length, vectorProp);
      else
        LogManager.instance().log(this, Level.INFO,
            "Building graph with %d vectors using property '%s' (cache enabled: size=%d of %d)",
            filteredVectorIds.length, vectorProp, graphBuildCacheSize, filteredVectorIds.length);

      // Create lazy-loading vector values that reads vectors from documents or index pages (if quantized), over
      // the cache the validation phase above already warmed in place. That is what lets JVector's parallel
      // ForkJoinPool threads resolve a vector without a DatabaseContext of their own for lookupByRID.
      final ArcadePageVectorValues pageVectors = ArcadePageVectorValues.forGraphBuild(database, metadata.dimensions,
          vectorProp,
          vectorLocationSnapshot,  // Use immutable snapshot
          finalActiveVectorIds, this,  // Pass LSM index reference for quantization support
          buildCache  // already holds the preloadBudget vectors read during validation
      );

      vectors = pageVectors;
      if (quantizedBuildStore != null) {
        buildVectors = QuantizedBuildVectorValues.create(quantizedBuildStore, metadata.quantizationType,
            finalActiveVectorIds.length, metadata.dimensions, nonResidentRows(vectorLocationSnapshot, finalActiveVectorIds));
        metrics.setGraphBuildQuantizedResident(quantizedBuildStore.size());
      } else {
        buildVectors = pageVectors;
        metrics.setGraphBuildQuantizedResident(0L);
      }

      reportNonUnitVectorsOnDotProduct(pageVectors, finalActiveVectorIds.length);

      // The ordinal map is NOT published here (issue #8862): graphIndex is still the previous graph, and a search
      // walking it would resolve its ordinals through the new map. It goes out with the new graph below.
      lock.writeLock().lock();
      try {
        this.graphState = GraphState.MUTABLE;
      } finally {
        lock.writeLock().unlock();
      }
    }

    try {
      // Build the graph index using JVector 4.0 API (WITHOUT holding our lock - JVector uses parallel threads)
      LogManager.instance()
          .log(this, Level.INFO,
              "Building JVector graph index with " + vectors.size() + " vectors for index: " + indexName);

      // Create BuildScoreProvider for index construction.
      // When PRODUCT quantization is enabled, use PQ-accelerated build: compute PQ first, then build graph
      // using PQ scores (zero disk I/O during graph construction, ~10-50x faster).
      final BuildScoreProvider scoreProvider;
      PQVectors earlyPqVectors = null;
      ProductQuantization earlyPq = null;
      LSMVectorIndexPQFile.CodebookStats earlyPqStats = null;

      if (metadata.quantizationType == VectorQuantizationType.PRODUCT && isPQTrainable(vectors.size())) {
        LogManager.instance().log(this, Level.INFO,
            "PQ-accelerated graph build: computing PQ codebooks before graph construction for index: %s", indexName);
        final long pqStart = System.currentTimeMillis();

        // Keeps the codebook of the previous build while it fits, and encodes only the vectors it has no code for (issue
        // #10847). An ordinal whose vector cannot be read yields the placeholder, not null, and encoding that would put a
        // PQ code carrying the placeholder's own direction into the table: it gets the all-zero code, "no information
        // here", which keeps the code array dense (issue #5558).
        final PQEncoding encoding = encodeProductQuantization(vectors, finalActiveVectorIds);
        earlyPq = encoding.quantization();
        earlyPqVectors = encoding.codes();
        earlyPqStats = encoding.stats();

        LogManager.instance().log(this, Level.INFO,
            "PQ computed in %d ms (%d vectors, %d encoded, %d subspaces). Using PQ scores for graph build.",
            System.currentTimeMillis() - pqStart, earlyPqVectors.count(), earlyPqVectors.count() - encoding.reused(),
            earlyPq.getSubspaceCount());

        scoreProvider = BuildScoreProvider.pqBuildScoreProvider(metadata.similarityFunction, earlyPqVectors);
      } else {
        if (metadata.quantizationType == VectorQuantizationType.PRODUCT)
          LogManager.instance().log(this, Level.INFO,
              "Index %s holds %d vectors, fewer than the %d configured PQ clusters: building the graph with exact scores and "
                  + "without PQ. A later rebuild will enable PQ once the index is large enough (issue #5417)",
              indexName, vectors.size(), metadata.pqClusters);

        scoreProvider = BuildScoreProvider.randomAccessScoreProvider(buildVectors, metadata.similarityFunction);
      }

      // Build the graph index (parallel operation - no lock held)
      // Use a dedicated pool so we can cancel building on shutdown via shutdownNow()
      final ForkJoinPool buildPool = getOrCreateGraphBuildPool();
      final ImmutableGraphIndex builtGraph;
      // Not a try-with-resources: releaseBackgroundResources()'s fallback (issue #5872) can force the
      // insertionTask.join() below to unblock with a CancellationException while a straggler worker is still
      // legitimately inside builder.addGraphNode() - a try-with-resources would still call builder.close() on
      // its way out in that case, which is exactly the close()-vs-in-flight-worker race that fallback exists
      // alongside. close() is called explicitly on every other exit below, and deliberately skipped on that one.
      final GraphIndexBuilder builder = new GraphIndexBuilder(
          scoreProvider,
          metadata.dimensions,
          metadata.maxConnections,  // M parameter (graph degree)
          metadata.beamWidth,       // efConstruction (construction search depth)
          metadata.neighborOverflowFactor,    // neighbor overflow factor (default: 1.2)
          metadata.alphaDiversityRelaxation,  // alpha diversity relaxation (default: 1.2)
          metadata.addHierarchy,
          true,            // enable concurrent updates
          buildPool,       // simdExecutor - dedicated pool for cancellation support
          buildPool);      // parallelExecutor
      try {

        final int totalNodes = vectors.size();

        // Nodes whose insertion has returned. This is the only honest progress signal available.
        //
        // The monitor used to poll builder.getGraph().getIdUpperBound(), which JVector defines as
        // "highest node id seen so far + 1". Insertion runs as IntStream.range(0, size).parallel(), so a worker
        // reaches the top of the range within seconds of the start and that number pins at 100% while nearly the
        // whole build is still ahead: on a 10M-vector corpus the first progress line already read 90.7% and the
        // last one reported completion with 23 minutes of work left (issue #5577). Worse than useless as a
        // progress bar, it also made the build look like it had a second, silent phase - three rounds of external
        // profiling went into explaining a phase boundary that was only the meter saturating.
        final AtomicInteger insertedNodes = new AtomicInteger();
        final AtomicReference<String> currentPhase = new AtomicReference<>("building");

        // The monitor thread polls, but the phase boundaries are pushed from here so that they are reported whatever
        // the poll happens to land on: a build that finishes between two polls must still report its last node, not
        // whatever fraction the previous poll caught. Serialized because the two producers would otherwise race on
        // whatever state the callback keeps - the default one below keeps throttling state in plain arrays.
        final Object progressLock = new Object();
        final GraphBuildCallback reportProgress = (phase, processedNodes, total, vectorAccesses) -> {
          if (effectiveGraphCallback == null)
            return;
          synchronized (progressLock) {
            effectiveGraphCallback.onGraphBuildProgress(phase, processedNodes, total, vectorAccesses);
          }
        };

        // Start progress monitoring thread if callback provided
        final Thread progressMonitor;
        final AtomicBoolean buildComplete = new AtomicBoolean(false);
        if (effectiveGraphCallback != null) {
          progressMonitor = new Thread(() -> {
            try {
              while (!buildComplete.get()) {
                // Read the counters under the same lock that publishes them, not before taking it. Capturing
                // outside would let a sample read just before the insertion join is pushed after the main thread's
                // end-of-insertion sample, so a consumer would see progress go backwards from complete.
                // The monitor holds the lock across the callback either way, so this only adds the two reads.
                synchronized (progressLock) {
                  final int inserted = insertedNodes.get();
                  final int insertsInProgress = builder.insertsInProgress();

                  // Report progress
                  reportProgress.onGraphBuildProgress(currentPhase.get(), inserted, totalNodes,
                      inserted + insertsInProgress);
                }

                // Sleep briefly before next poll
                Thread.sleep(100); // Poll every 100ms
              }
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            } catch (final Exception e) {
              LogManager.instance().log(this, Level.WARNING,
                  "Error in graph build progress monitor: " + e.getMessage());
            }
          }, "JVector-Progress-Monitor-" + indexName);
          progressMonitor.setDaemon(true);
          progressMonitor.start();
        } else {
          progressMonitor = null;
        }

        try {
          // This is GraphIndexBuilder.build() unrolled: the same parallel insertion over the same pool, followed by
          // the same cleanup(). Driving the two steps here is what lets the counter above see a completed insertion
          // and what makes the boundary between them observable at all - JVector emits nothing between them, and
          // cleanup() is not a quick finalisation but a second refinement pass over the graph that can be worth as
          // much wall clock as the insertion itself (issue #5577).
          //
          // MAINTENANCE: this mirrors GraphIndexBuilder.build() as of JVector 4.0.0-rc.9, which is exactly
          //   simdExecutor.submit(() -> IntStream.range(0, size).parallel().forEach(
          //       n -> addGraphNode(n, vv.get().getVector(n)))).join();
          //   cleanup();
          //   return graph;
          // Nothing here detects it if a future jvector.version adds a step around those two, so re-read build()
          // when bumping the dependency. The alternative - calling build() and keeping the broken meter - is worse:
          // it is what hid a phase worth half the wall clock of a large build.
          final Supplier<RandomAccessVectorValues> vectorSupplier = buildVectors.threadLocalSupplier();

          // One shared atomic per node is affordable here in a way the vector cache counters were not: a node costs
          // a whole beam search over the graph built so far, thousands of distance evaluations, so the increment is
          // orders of magnitude below the work it measures rather than comparable to it.
          final long insertStart = System.currentTimeMillis();
          // Keep the task handle reachable from releaseBackgroundResources() so a close() during this join()
          // can force it to a terminal (cancelled) status instead of relying on shutdownNow() and an interrupt
          // that this external joiner ignores (issue #5872). The assignment below is a few bytecodes after
          // submit() returns; a close() landing in that gap reads a stale null and falls back to shutdownNow()
          // alone, same as before this field existed. Narrow enough to accept: graphBuildLock already limits
          // this index to one build at a time, so the gap is a handful of instructions, not a stretch of work.
          final ForkJoinTask<?> insertionTask = buildPool.submit(() -> IntStream.range(0, totalNodes).parallel().forEach(node -> {
            builder.addGraphNode(node, vectorSupplier.get().getVector(node));
            insertedNodes.incrementAndGet();
          }));
          graphBuildActiveTask = insertionTask;
          try {
            insertionTask.join();
          } finally {
            graphBuildActiveTask = null;
          }
          final long insertElapsed = System.currentTimeMillis() - insertStart;

          // Close the insertion phase and open the next one atomically with respect to the monitor. Flipping the
          // phase first and pushing the final sample after left a window in which the monitor could emit an
          // "optimizing" sample and the explicit "building" one land behind it, so a live progress bar would see
          // the phase go forwards and then back.
          synchronized (progressLock) {
            reportProgress.onGraphBuildProgress("building", totalNodes, totalNodes, totalNodes);
            currentPhase.set("optimizing");
          }
          LogManager.instance().log(this, Level.INFO,
              "Graph insertion completed for index %s: %d vectors inserted in %d ms with %d build threads. "
                  + "Starting the optimization phase (neighbor refinement and degree enforcement)",
              indexName, totalNodes, insertElapsed, buildPool.getParallelism());

          final long cleanupStart = System.currentTimeMillis();
          // MAINTENANCE: as of jvector 4.0.0-rc.9, GraphIndexBuilder.cleanup() does its own
          // parallelExecutor.submit(...).join() internally (twice: connection refinement, then degree
          // enforcement) - the identical external-join shape the insertion phase above has its own protection
          // for. Wrapping the call the same way, instead of invoking builder.cleanup() directly, is what lets
          // releaseBackgroundResources()'s fallback reach a close() that races the cleanup phase too, not just
          // insertion (issue #5872 review round 4): without this wrapper, cleanup()'s internal join()s are
          // jvector-owned tasks this engine has no handle to and could hang exactly as the original bug did,
          // just one phase later. Re-check this shape when bumping jvector.version.
          final ForkJoinTask<?> cleanupTask = buildPool.submit(builder::cleanup);
          graphBuildActiveTask = cleanupTask;
          try {
            cleanupTask.join();
          } finally {
            graphBuildActiveTask = null;
          }
          builtGraph = builder.getGraph();

          reportProgress.onGraphBuildProgress("optimizing", totalNodes, totalNodes, totalNodes);
          LogManager.instance().log(this, Level.INFO,
              "Graph optimization completed for index %s in %d ms (insertion %d ms, total %d ms)",
              indexName, System.currentTimeMillis() - cleanupStart, insertElapsed,
              System.currentTimeMillis() - insertStart);
        } finally {
          // Stop progress monitoring. Interrupt as well as flagging: the monitor sleeps 100ms between polls,
          // so flag-only shutdown made every rebuild pay up to an extra 100ms of pure wait (issue #5391).
          buildComplete.set(true);
          if (progressMonitor != null) {
            progressMonitor.interrupt();
            try {
              progressMonitor.join(1000); // Wait up to 1 second for clean shutdown
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        }

        LogManager.instance().log(this, Level.INFO, "JVector graph index built successfully");
      } catch (final CancellationException e) {
        // Do not close(): see the comment where builder is constructed above. Verified against jvector
        // 4.0.0-rc.9 that every GraphIndexBuilder this engine constructs backs onto OnHeapGraphIndex, whose
        // View.close() is a documented no-op ("No resources to close"), so this leaks nothing beyond ordinary
        // heap objects (a handful of per-thread GraphSearcher entries) that GC reclaims once unreferenced - not
        // a file handle or native/off-heap resource. Skip regardless of today's implementation detail: it is a
        // defensive choice this engine cannot rely on jvector to preserve across versions.
        throw e;
      } catch (final AssertionError e) {
        LogManager.instance().log(this, Level.SEVERE, "JVector assertion failed during graph build (dimensions=%d, vectors=%d): %s",
            metadata.dimensions, vectors.size(), e.getMessage());
        closeGraphBuilderQuietly(builder);
        throw e;
      } catch (final Throwable t) {
        closeGraphBuilderQuietly(builder);
        throw t;
      }
      closeGraphBuilderQuietly(builder);

      // Nothing reads the quantized rows again - the unreachable-node scan and the persistence below go through the
      // page reader - and they can be most of the heap, so they go back before the graph is written, not with this
      // method's frame. Only on this path: a cancelled build leaves them to the collector, since a worker that has
      // not noticed yet may still be reading. Here the insertion and the cleanup have both returned and the builder is
      // closed, so no reader can still be live.
      if (quantizedBuildStore != null)
        quantizedBuildStore.release();

      // The build occasionally leaves a node with a full out-degree and no in-edges, which no beam search can reach
      // at any efSearch (issue #5615). Collect those vectors here, before the write lock, so neither the O(V+E)
      // walk nor the vector reads stall concurrent searches; they are re-queued into the delta buffer below and
      // stay searchable through the delta scan until the next rebuild wires them into the graph.
      //
      // Only the from-scratch build needs this. Vectors ingested through the live builder are already in the
      // delta buffer from the moment they are inserted, so an orphan there is served by the delta scan until a
      // rebuild absorbs it - at which point this check runs over it.
      //
      // Re-queueing deliberately does not bump mutationsSinceSerialize: a re-queued vector is not a mutation, and
      // counting it would let an index whose last build orphaned a node rebuild itself forever. Two consequences,
      // both accepted:
      //  - the decrement just above may take the counter to zero and cancel the inactivity rebuild timer, so an
      //    otherwise idle index has no self-scheduled path out of scanning these entries until the next real
      //    mutation. That is the price of not spinning on rebuilds;
      //  - deltaVectors is in-memory, so a restart drops the re-queue - and the persisted graph still physically
      //    holds the orphan and reports the same node count as the ordinal map, so the staleness check on load sees
      //    an up-to-date graph and nothing rebuilds. Those vectors were then gone from every search at any
      //    efSearch while totalVectors still counted them, silently (issue #7190). The ordinals are therefore
      //    recorded in the graph manifest below and re-queued by the load path, which is what makes a reopened
      //    session serve them exactly the way this one does.
      final int[] unreachableOrdinals = findUnreachableOrdinals(builtGraph);
      final List<DeltaVectorEntry> unreachableEntries = new ArrayList<>();
      for (final int ordinal : unreachableOrdinals) {
        if (ordinal >= finalActiveVectorIds.length)
          continue;
        final int vectorId = finalActiveVectorIds[ordinal];
        // Anything at or past the snapshot is already carried over by the trim below; re-adding it here would
        // score the same vector twice in the delta scan.
        if (vectorId >= deltaSnapshotId)
          continue;
        final RID vectorRid = vectorIndex().getRid(vectorId);
        if (vectorRid == null)
          continue;
        // getVector() resolves the location through the build snapshot and never returns null: an unreadable
        // ordinal comes back as the sentinel, which would pair a real RID with a meaningless distance in the
        // delta scan. The location check above cannot stand in for this - it reads the live index, not the
        // snapshot, and says nothing about the six document-read failures that also yield the sentinel.
        final VectorFloat<?> vector = vectors.getVector(ordinal);
        if (vector == null || (vectors instanceof final ArcadePageVectorValues pageValues
            && pageValues.isDeletedSentinel(vector)))
          continue;
        unreachableEntries.add(new DeltaVectorEntry(vectorId, vectorRid, vector));
      }
      if (!unreachableEntries.isEmpty())
        LogManager.instance().log(this, Level.WARNING,
            "Graph build left %d of %d vectors unreachable for index %s: serving them from the delta scan, and "
                + "recording them in the graph manifest so a reopened session serves them the same way (issue "
                + "#7190). A later rebuild does not repair this - a Vamana build orphans a fresh set - so the count "
                + "does not converge downwards", unreachableEntries.size(), finalActiveVectorIds.length, indexName);

      // Reacquire write lock to update graph state
      lock.writeLock().lock();
      try {
        // The ordinal map and the graph it describes change together (issue #8862).
        this.ordinalToVectorId = finalActiveVectorIds;
        this.graphIndex = builtGraph;
        // Not persisted yet: a failed persist below must leave no earlier generation vouching for this one (#7260).
        this.persistedGraphSource = null;
        this.graphPublishedAtMs = System.currentTimeMillis();
        // Published together with the graph they describe, and unconditionally - an empty set is the answer for
        // almost every build, and leaving a previous build's set in place would make the manifest below vouch for
        // ordinals this graph does not orphan (issue #7190).
        this.graphUnreachableOrdinals = unreachableOrdinals;
        // Hand the PREVIOUS generation back now rather than at the next search. borrow() drains the pool when it
        // sees the identity has moved, so this is not a correctness fix - a stale searcher is never handed out -
        // but "the next search" is not a promise on an index that has just rebuilt and gone quiet, which is the
        // ordinary shape after an inactivity-timer rebuild. Until that search arrives the pool keeps the whole
        // old graph reachable, and this is the exact moment heap is tightest: the new graph is live and the
        // build's working set has not been collected yet (issue #6503).
        releasePooledSearchers();
        // Track graph rebuild metric
        metrics.incrementGraphRebuildCount();
        // A build got through, so whatever heap shortage deferred the last online attempt is no longer in the
        // way: clear the cooldown rather than let a stale deferral keep gating triggers (issue #6503).
        lastRebuildDeferralMs = 0L;
        rebuildDeferralStreak.set(0);
        // Reset page tracking since we rebuilt from persisted pages
        currentInsertPageNum = -1;

        // Keep the delta entries this build did not incorporate: the ones inserted DURING it (vectorId >= snapshot), and
        // the ones before its snapshot that it could not read but are still live (issue #11962). A commit replays its
        // vectors into the location index and the delta before its pages and records are published - on a Raft leader for
        // the whole quorum round trip - so a build in that window finds neither, and validation drops the vector like a
        // deleted one. Trimmed here as well, it was in neither the graph nor the delta once its commit completed, and no
        // search found it until a later rebuild. An abort takes such an entry back out of both (undoReplay). A vector the
        // build leaves out by its value - one this index cannot score, such as an all-zero placeholder under COSINE - is
        // not kept: the delta scan would score it as NaN, which is why the graph leaves it out in the first place.
        final VectorLocationIndex liveLocations = vectorIndex();
        final List<DeltaVectorEntry> remaining = new ArrayList<>();
        for (final DeltaVectorEntry e : deltaVectors)
          if (e.vectorId >= deltaSnapshotId || (e.vector != null && Arrays.binarySearch(finalActiveVectorIds, e.vectorId) < 0
              && liveLocations.isLive(e.vectorId) && e.vector.length() == metadata.dimensions && !isUnscorable(e.vector)))
            remaining.add(e);

        // Entries inserted DURING the rebuild are genuinely pending: a later rebuild incorporates them, so they
        // must keep the index MUTABLE. Nodes this build left unreachable are not pending work. They are already
        // in the graph file, the delta scan already serves them, and a rebuild does not remove them - a Vamana
        // build simply orphans a fresh set, so the count does not converge downwards. Deriving graphState from
        // both collapses "has unflushed writes" into "has orphans", and flush() - which tests graphState alone,
        // unlike rebuildGraphBeforeSearch() - then rebuilds the whole graph when a session that built or wrote
        // closes, with nothing to flush. The mutation counter is already guarded against this same loop above
        // ("would rebuild itself forever"); the state flag was not.
        final boolean hasPendingWrites = !remaining.isEmpty();

        // The survivors are published FIRST, and the orphans queued through the door afterwards, rather than the
        // one addAll() this replaces (PR #7360 review). addAll() went around queueDeltaEntry(), so the payload
        // budget did not reach these entries - the third site with that shape, after the write path and the
        // stale-prefix gap. It is also the worst of the three to leave uncapped: a Vamana build orphans a FRESH
        // set every time, so this count does not converge downwards (issue #7190), and on a corpus that keeps
        // re-triggering rebuilds it would keep adding full payloads to a buffer nothing else was allowed to grow.
        this.deltaVectors = remaining;
        recountDeltaResidentPayloads();
        for (final DeltaVectorEntry unreachable : unreachableEntries)
          queueDeltaEntry(unreachable);

        // Subtract only mutations present at build start, preserving concurrent ones
        mutationsSinceSerialize.addAndGet(-mutationsAtBuildStart);

        // Cancel inactivity timer if all mutations were flushed (issue #3737)
        if (mutationsSinceSerialize.get() <= 0)
          cancelInactivityRebuildTimer();

        // Only transition to IMMUTABLE if no new mutations arrived during rebuild. Nodes this build orphaned are
        // deliberately not consulted here - see hasPendingWrites above.
        this.graphState = hasPendingWrites ? GraphState.MUTABLE : GraphState.IMMUTABLE;
      } finally {
        lock.writeLock().unlock();
      }

      // COMPACT INDEX just renamed this index above (rewriteDataFileWithLiveEntries sets indexName to the new
      // mutable's name), but getOrCreateGraphFile() only derives a fresh path when graphFile is null: left
      // alone, it would silently overwrite the pre-compaction graph file in place, still registered under a
      // name discoverAndLoadGraphFile() can no longer find on the next open - the one orphan and one avoidable
      // rebuild issue #6495's fix otherwise still leaves behind. Dropping the reference here, immediately
      // before it is read, makes the persist step below register a fresh file under the CURRENT name instead,
      // so the very next open finds it - zero rebuilds, zero orphans - exactly like the mutable/compacted
      // components a compaction replaces just above. Unlike those two, the stale file is NOT torn down here:
      // it stays the only usable persisted graph until the replacement is CERTIFIED (graphCertified, set once
      // writeGraphManifest() has vouched for committed pages), not merely once getOrCreateGraphFile() hands
      // back an empty file object. A write or commit failure in between restores this reference instead (see
      // the catch block below and the graphCertified check further down), so a failed persist still leaves
      // something usable on disk rather than nothing.
      final LSMVectorIndexGraphFile staleGraphFileFromCompaction = locationIndexAlreadyPublished ? graphFile : null;
      if (staleGraphFileFromCompaction != null)
        graphFile = null;

      // Persist graph to disk IMMEDIATELY in its own transaction
      // This ensures the graph is available on next database open (fast restart)
      final LSMVectorIndexGraphFile gf = getOrCreateGraphFile();
      if (gf == null && staleGraphFileFromCompaction != null)
        // getOrCreateGraphFile() could not create a replacement at all: keep serving this session from the
        // stale, pre-compaction file rather than losing the graph outright. It stays orphaned under its old
        // name, exactly as before this change, and is picked up again the next time something finds graphFile
        // null.
        this.graphFile = staleGraphFileFromCompaction;
      if (gf != null) {
        final int totalNodes = graphIndex.getIdUpperBound();
        LogManager.instance().log(this, Level.FINE, "Writing vector graph to disk for index: %s (nodes=%d)",
            indexName, totalNodes);

        // Report persistence phase start
        if (effectiveGraphCallback != null)
          effectiveGraphCallback.onGraphBuildProgress("persisting", 0, totalNodes, 0);

        // Start a dedicated transaction for graph persistence with chunked commits. ALWAYS one of its own, nested
        // when the calling thread already holds one (issue #7058): the graph is derived state computed from
        // committed pages, so it commits on its own terms, and the transaction a caller opened around the search
        // (or the DDL) that triggered this rebuild has to be left exactly as it was found - neither committed on
        // its behalf nor switched to WAL-less. Committing it from here was what turned a similarity search inside
        // an explicit Bolt transaction into a COMMIT failing with "Transaction not begun": the search rebuilt the
        // graph synchronously, this step committed the session's transaction, and the client's own COMMIT then
        // found nothing left to commit.
        //
        // The transaction opened here is tracked by identity, and re-tracked after every chunk commit, so the
        // rollback in the catch below can only ever target THIS transaction: a nested commit that failed has
        // already been popped, and rolling back "whatever is current" at that point would roll back the caller's.
        // Re-tracked rather than assumed stable: with no caller transaction the thread's single TransactionContext
        // is reused across begin()/commit() cycles (nothing to pop), with one it is a fresh object every time.
        final long chunkSizeMB = getTxChunkSize();

        // Every commit below - the per-chunk ones and the final one - waits for the vecgraph file lock on the
        // bulk budget rather than on the interactive one (issue #7361). It has to: an ordinary insert commit takes
        // that file's lock too, because LSMVectorIndex.getFileIds() puts the companion graph file in every one of
        // its lock sets (#4937), so under a live ingest this persist queues behind the loader routinely. On the
        // 5s interactive default one such wait discarded a graph build that had cost 27 minutes, to spare a wait
        // of about seven seconds.
        final long commitLockTimeout = getGraphPersistCommitLockTimeout();

        final TransactionContext[] persistTransaction = new TransactionContext[1];
        database.begin();
        persistTransaction[0] = database.getTransaction();
        persistTransaction[0].setUseWALForThisTransaction(false);
        persistTransaction[0].setCommitLockTimeout(commitLockTimeout);

        final ChunkCommitCallback chunkCallback = bytesWritten -> {
          LogManager.instance().log(this, Level.INFO,
              "Graph persistence chunk complete: %.1fMB written", bytesWritten / (1024.0 * 1024.0));

          // Commit current transaction
          database.commit();

          // Start new transaction and disable WAL
          database.begin();
          persistTransaction[0] = database.getTransaction();
          persistTransaction[0].setUseWALForThisTransaction(false);
          persistTransaction[0].setCommitLockTimeout(commitLockTimeout);
        };

        // Flipped the moment the manifest certifies the committed pages. Everything after that point - the
        // OnDiskGraphIndex reload, the PQ persist - is about making THIS session faster, not about what is on
        // disk, so a failure there must not un-certify a graph that committed correctly and cost the next open a
        // rebuild it does not need.
        boolean graphCertified = false;

        try {
          dropPersistedProductQuantizationBeforeGraphWrite();
          gf.writeGraph(graphIndex, vectors, chunkSizeMB, chunkCallback, earlyPq, earlyPqVectors);

          // Report persistence completion
          if (effectiveGraphCallback != null) {
            effectiveGraphCallback.onGraphBuildProgress("persisting", totalNodes, totalNodes, 0);
          }

          // Commit the transaction to persist graph pages
          database.commit();
          persistTransaction[0] = null;
          LogManager.instance().log(this, Level.FINE, "Vector graph persisted and committed for index: %s",
              indexName);

          // Only now that the pages are committed may the manifest vouch for them (issue #6106). Written after the
          // commit and never before: a manifest that outlived a persist which did not complete would be the one
          // thing able to certify a graph nobody built. And only once the pages are on the disk: they were committed
          // without the WAL, so a kill before the asynchronous flush wrote them would leave the manifest vouching for
          // pages that are not there (issue #11238). Uncertified, the manifest refuses the pages, rather than leaving none
          // (which the next open would read as "unverifiable" and judge by node count), and the graph is rebuilt.
          final boolean graphOnDisk = isOnDisk(gf);
          final Long certifiedFingerprint = graphOnDisk ? writeGraphManifest(gf, finalActiveVectorIds) : null;
          if (!graphOnDisk)
            gf.getManifest().markUnusable("graph pages not on the disk yet");
          graphCertified = graphOnDisk;
          // Identity, not a flag: if graphIndex was replaced since publish, admitByDemotingResidentGraph() compares
          // this reference against the then-resident graph and finds no match. Only a graph the disk holds can be demoted
          // to it and read back later.
          if (graphCertified)
            persistedGraphSource = builtGraph;

          // The replacement is certified now, so the stale pre-compaction file it supersedes is safe to drop -
          // outside any lock, because a reader that already captured it must be able to finish (see
          // dropReplacedComponent()). Doing this only now, rather than as soon as gf existed, is what keeps a
          // write or commit failure above from deleting the one persisted graph the index still has. An uncertified
          // replacement (its pages not on the disk yet) keeps it too, and the catch below can still fall back to it.
          if (staleGraphFileFromCompaction != null && graphCertified)
            dropReplacedComponent(staleGraphFileFromCompaction);

          // When storeVectorsInGraph is enabled, reload the graph as OnDiskGraphIndex so the
          // current session benefits from inline vector storage immediately. This is safe because
          // the transaction has been committed above, so all graph pages are flushed and visible.
          if (metadata.storeVectorsInGraph) {
            try {
              final OnDiskGraphIndex diskGraph = gf.loadGraph();
              if (diskGraph != null) {
                final Runnable beforeSwap = beforeOnDiskGraphSwapForTest;
                if (beforeSwap != null)
                  beforeSwap.run();
                lock.writeLock().lock();
                try {
                  this.graphIndex = diskGraph;
                  // The on-heap graph is no longer resident, so nothing can be demoted to this twin (issue #7260 compares
                  // the resident graph against it): kept, the field held the whole build graph - its neighbour map, and
                  // through the diversity provider the build's reader and vector cache - until the next build (issue #12380)
                  this.persistedGraphSource = null;
                  // A search between the publication above and this swap pooled a searcher on the on-heap graph, which
                  // holds it as firmly as the field did (issue #12380): hand it back now, as the publication does for the
                  // generation before it
                  releasePooledSearchers();
                  if (deltaVectors.isEmpty())
                    this.graphState = GraphState.IMMUTABLE;
                } finally {
                  lock.writeLock().unlock();
                }
                LogManager.instance().log(this, Level.INFO,
                    "Graph reloaded as OnDiskGraphIndex with inline vectors for index: %s", indexName);
              }
            } catch (final Exception e) {
              LogManager.instance().log(this, Level.WARNING,
                  "Could not reload graph as OnDiskGraphIndex (will use in-memory graph): %s: %s",
                  e.getClass().getSimpleName(), e.getMessage());
            }
          }

          // Persist Product Quantization if PRODUCT quantization is enabled
          if (metadata.quantizationType == VectorQuantizationType.PRODUCT && pqFile != null) {
            if (earlyPq != null && earlyPqVectors != null) {
              // PQ was already computed for accelerated graph build — just persist it
              LogManager.instance().log(this, Level.INFO,
                  "Persisting PQ computed during accelerated graph build for index: %s", indexName);
              persistProductQuantization(earlyPq, earlyPqVectors, finalActiveVectorIds, certifiedFingerprint, earlyPqStats);
            } else {
              buildAndPersistPQ(vectors, finalActiveVectorIds,
                  vectors.size() == finalActiveVectorIds.length ? certifiedFingerprint : null);
            }
          }
        } catch (final Throwable e) {
          // Throwable, not Exception: an OutOfMemoryError raised anywhere in this block - most likely while
          // persisting a graph large enough that the old graph plus the new one no longer both fit - is an Error,
          // and used to escape this handler entirely. That skipped both the rollback below and markUnusable(),
          // so a build that died mid-persist left a dangling transaction and a manifest that still vouched for
          // whatever the pages happened to hold (issue #6503).
          //
          // Rollback on error - the persist transaction only, and only while it is still the current one (see
          // the begin above): once it is committed, or popped by a commit that failed, "current" is the caller's.
          final TransactionContext openedHere = persistTransaction[0];
          // Captured before the rollback: afterwards "current" is the caller's transaction, whose status says
          // nothing about the persist that failed.
          final TransactionContext.STATUS persistStatus = openedHere != null ? openedHere.getStatus() : null;
          if (openedHere != null && openedHere.isActive() && database.getTransaction() == openedHere) {
            try {
              database.rollback();
            } catch (final Exception rollbackEx) {
              // Ignore rollback errors
            }
          }
          // This method swallows the failure and lets the index keep running without a persisted graph, so what is
          // left on the pages outlives this process. It could be the previous generation intact (the write never
          // touched a page), a partial rewrite whose earlier chunks already committed, or anything between - so the
          // manifest has to refuse it. Leaving no manifest instead would read as "unverifiable" on the next open
          // and fall back to the node-count comparison, which is what issue #6106 is about.
          //
          // Unless the graph already got its manifest: past that point the pages are a committed generation the
          // manifest correctly describes, and a PQ or reload failure says nothing about them.
          //
          // writeGraph() marks its own failures the same way before rethrowing, so this repeats that one small
          // write when the failure came from in there. Cheap, and on a path already logged as SEVERE.
          if (!graphCertified) {
            gf.getManifest().markUnusable("graph persist failed: " + e);
            // And the in-memory length with it. The failure may be the commit above, which writeGraph() has
            // already returned from, so it is the only one able to drop what that write recorded (issue #7362).
            gf.discardRecordedGraphBytes();
            // The replacement never got certified, so it was never dropped above either: restore the stale
            // file as the active graph rather than leaving the index with no usable persisted graph at all.
            // gf itself is now unreachable from any field - drop it here (outside any lock, same reasoning as
            // dropReplacedComponent()'s other callers) rather than leaving an uncertified, unusable file behind
            // as a second orphan alongside the very one this whole rebuild was trying to eliminate. The stale
            // file stays orphaned under its old (pre-compaction) name; the next build attempt finds graphFile
            // null again and retries under the current one.
            if (staleGraphFileFromCompaction != null) {
              this.graphFile = staleGraphFileFromCompaction;
              dropReplacedComponent(gf);
            }
          }
          // THE EXCEPTION IS THE THROWABLE OF THE CALL, NOT A SURPLUS FORMAT ARGUMENT: THE STACK TRACE GOES WHEREVER THE
          // SEVERE LINE GOES, WHERE IT USED TO BE PRINTED ONLY BEHIND A DEBUG FLAG NOTHING EVER SET (#9984)
          LogManager.instance().log(this, Level.SEVERE,
              "PERSIST: Failed to persist graph for %s (nodes=%d, storeVectorsInGraph=%b, txStatus=%s): %s - %s",
              e,
              indexName,
              totalNodes,
              metadata.storeVectorsInGraph,
              persistStatus,
              e.getClass().getSimpleName(),
              e.getMessage());
          // Don't throw - allow the index to continue working, just won't have persisted graph
        }
      } else {
        LogManager.instance().log(this, Level.SEVERE, "PERSIST: graphFile is NULL, cannot persist graph for index: %s", indexName);
      }

      LogManager.instance().log(this, Level.INFO, "Built graph for index: " + indexName);

    } catch (final CancellationException e) {
      // releaseBackgroundResources() is this exception's only source, by two routes: it cancels the insertion task
      // directly (issue #5872), and its pool shutdownNow() interrupts the workers, whose next vector read then
      // throws this rather than feeding the builder a sentinel (issue #7432). Either way it sets valid = false
      // first, so isValid() is always false by the time this runs. Expected shutdown, not a build failure: no
      // SEVERE log, and IndexException would misreport it as one.
      LogManager.instance().log(this, Level.INFO, "Graph build for index %s cancelled: index is closing", indexName);
      throw e;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error building graph from scratch", e);
      throw new IndexException("Error building graph from scratch", e);
    } finally {
      // The published graph keeps the build reader reachable through jvector's score provider (issue #11747): its vectors go
      // now, after the persistence above read through it, rather than staying beside the search cache with the graph
      if (vectors instanceof final ArcadePageVectorValues buildReader)
        buildReader.releaseBuildVectors();
    }
  }

  /**
   * Best-effort {@link GraphIndexBuilder#close()}: a close failure here must not mask whatever primary exception
   * (if any) is already propagating.
   */
  private void closeGraphBuilderQuietly(final GraphIndexBuilder builder) {
    try {
      builder.close();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Error closing graph builder for index %s: %s", indexName, e.getMessage());
    }
  }

  /**
   * Warns once when a {@code DOT_PRODUCT} index is being built over vectors that are not unit length.
   * <p>
   * {@code VectorSimilarityFunction.DOT_PRODUCT} scores {@code (1 + dot(a, b)) / 2} and documents unit length as its
   * precondition: it exists as the cheap path for cosine on data that is already normalized. Honour it and the raw dot
   * product stays in {@code [-1, 1]}, so the score stays in {@code [0, 1]} and zero is a genuine floor, which is what
   * {@link #UNREADABLE_NODE_SCORE} relies on to keep an unreadable node from outranking a real one. Break it and the
   * dot product is unbounded below, real vectors can score under zero, and a tombstone at exactly zero wastes beam
   * budget. It cannot enter a result - {@code LiveVectorBitsFilter} decides membership, not the score - so the cost is
   * recall and work, not a wrong answer. Silently worse rankings than COSINE would have given is the opposite of the
   * reason to pick this metric, hence the warning.
   * <p>
   * The rebuild has already read and validated every vector, so sampling costs no I/O beyond what the cache already
   * holds, and it is bounded at {@link #UNIT_VECTOR_SAMPLE_SIZE} ordinals regardless of index size. Unreadable
   * ordinals are skipped: the placeholder {@code ArcadePageVectorValues} hands back is all ones, whose magnitude is
   * {@code sqrt(dimensions)}, and counting it would report a normalization problem the data does not have.
   *
   * @param vectors     the vector view the graph is about to be built on
   * @param totalActive number of active ordinals in that view
   */
  private void reportNonUnitVectorsOnDotProduct(final ArcadePageVectorValues vectors, final int totalActive) {
    if (metadata.similarityFunction != VectorSimilarityFunction.DOT_PRODUCT || nonUnitVectorsReported.get())
      return;

    final int sampleSize = Math.min(totalActive, UNIT_VECTOR_SAMPLE_SIZE);
    int sampled = 0;
    int nonUnit = 0;

    for (int ordinal = 0; ordinal < sampleSize; ordinal++) {
      final VectorFloat<?> vector = vectors.getVector(ordinal);
      if (vector == null || vectors.isDeletedSentinel(vector))
        continue;

      double magnitudeSquared = 0.0;
      for (int i = 0; i < vector.length(); i++) {
        final float component = vector.get(i);
        magnitudeSquared += (double) component * component;
      }

      ++sampled;
      if (magnitudeSquared < MIN_UNIT_MAGNITUDE_SQUARED || magnitudeSquared > MAX_UNIT_MAGNITUDE_SQUARED)
        ++nonUnit;
    }

    if (nonUnit == 0 || !nonUnitVectorsReported.compareAndSet(false, true))
      return;

    LogManager.instance().log(this, Level.WARNING,
        "Vector index '%s' uses DOT_PRODUCT but %d of the %d sampled vectors (%d%%) are not unit length. DOT_PRODUCT is "
            + "defined only for normalized vectors, so search quality is degraded: normalize the vectors on ingest or "
            + "recreate the index with COSINE. This is reported once per index",
        indexName, nonUnit, sampled, nonUnit * 100 / sampled);
  }

  /**
   * Refuses whatever is on the graph pages after a build that did not finish. The alternative - leaving no
   * manifest - reads as "persisted by an older version" on the next open and falls back to the node-count
   * comparison, which is exactly the check issue #6106 replaces.
   *
   * @param cause what went wrong; recorded in the manifest for a human, nothing reads it back
   */
  private void markGraphManifestUnusable(final Exception cause) {
    final LSMVectorIndexGraphFile gf = graphFile;
    if (gf != null) {
      gf.getManifest().markUnusable("index build failed: " + cause);
      gf.discardRecordedGraphBytes();
    }
  }

  /**
   * Records, next to the graph pages that have just been committed, which records that graph was built over
   * (issue #6106). Call this only after the commit: the manifest is the one thing able to certify a graph, so it
   * must never outlive a persist that did not complete.
   * <p>
   * The RIDs come from the live location index rather than from the build snapshot because a vector id's RID is
   * fixed for the life of that id - an update issues a new id rather than re-pointing an existing one - so the two
   * cannot disagree. An id whose location has since gone reads as absent here and is equally absent from the array
   * the load path rebuilds, which makes the graph fail the check and be rebuilt: the conservative direction.
   *
   * @param persistedTo            the component the graph was written to
   * @param graphOrdinalToVectorId ordinal &rarr; vector id array the graph was built with
   *
   * @return the fingerprint the manifest now certifies for that array, or {@code null} when nothing was certified
   */
  private Long writeGraphManifest(final LSMVectorIndexGraphFile persistedTo, final int[] graphOrdinalToVectorId) {
    if (persistedTo == null || graphOrdinalToVectorId == null || graphOrdinalToVectorId.length == 0)
      return null;

    // The ordinals the build that produced these pages could not link (issue #7190). Read from the field rather
    // than passed in because both callers reach here right after a build published it, and only that build knows
    // the answer: the connectivity walk runs over the graph object, not over anything on disk.
    final int[] unreachable = graphUnreachableOrdinals;

    // The length the write ended on, so the next session measures the JVector footer from what was actually
    // written instead of re-deriving it from a page count that the async flush thread is still catching up to
    // (issue #7362).
    // The ordinal map is recorded for every quantization, PRODUCT included. A PRODUCT index does not consult it once
    // something has been deleted (its PQ codes must stay on a dense ordinal space, see
    // reusePersistedGraphDespiteDeletions()), but with nothing deleted the map is exactly the array its PQ codes were
    // built with, and the reopen reads it to skip the per-vector document walk (issue #8852). An index persisted
    // before this carries no map and is read the walk's way.
    return persistedTo.getManifest().write(graphOrdinalToVectorId, vectorIndex()::getRid, true,
        unreachable != null ? unreachable : EMPTY_ORDINALS,
        persistedTo.getLastWrittenGraphBytes());
  }

  /**
   * Certifies the graph a replicated compaction has just shipped to this node, when the compaction created this index's
   * graph file (issue #13484). Called by the replication layer of a follower right after it applied the entry of a
   * compaction, and before it applies any later entry.
   * <p>
   * A compaction rebuilds the graph on the leader and ships its pages with the new data file, but the manifest and the
   * ordinal map that say which records the graph was built over are plain files next to it, which nothing replicates.
   * Without them a follower could reuse those pages only while nothing was deleted (the walk of
   * {@link #loadPersistedGraphOrDecidePrefix()} re-derives the map from the live set): the first deletion that arrived
   * before its first search sent every compacted piece to a rebuild from scratch, on every follower, which the leader
   * never pays.
   * <p>
   * Here, and only here, the map is known exactly rather than guessed. The compaction rewrote the data file with the live
   * vectors renumbered densely from 0 (issue #5870) and built the graph over those ids, ascending, minus any its
   * validation refused; and the change applied just before this call (one entry, or the chunks and instalments a large one
   * ships in) is the whole content of the new data file. So when
   * the location index holds no tombstone, its live ids are exactly {@code [0, N)} and the graph has {@code N} nodes,
   * the build refused nothing and ordinal {@code i} is vector id {@code i}. Any other shape (a refused vector, a write
   * already on top of the rewrite after a replay, a manifest already present, PRODUCT quantization, whose codes are not
   * shipped either) leaves the index as it was, to the ordinary load path. The ordinals the leader's build left
   * unreachable are not shipped either, and are found again here with the same walk the build runs.
   *
   * @param addedFileIds the ids of the files the applied change created, over all of its entries
   *
   * @return whether the shipped graph is now certified
   */
  public boolean certifyGraphShippedByReplicatedCompaction(final Set<Integer> addedFileIds) {
    final LSMVectorIndexGraphFile gf = graphFile;
    if (gf == null || addedFileIds == null || !addedFileIds.contains(gf.getFileId()) || !gf.hasPersistedGraph())
      return false;
    if (metadata.quantizationType == VectorQuantizationType.PRODUCT)
      return false;
    final LSMVectorIndexGraphManifest manifest = gf.getManifest();
    if (manifest.exists())
      return false;

    // Never waited for: this runs on the replication apply thread, and a search that already holds the lock is resolving the
    // graph of this instance itself, possibly with a build that takes minutes
    if (!graphBuildLock.tryLock())
      return false;
    try {
      if (graphIndex != null)
        // Something already resolved the graph of this instance: nothing left to certify for it
        return false;

      // Timed because it runs on the apply thread every database of the node shares. It reads back the data and graph pages the
      // change has just written (one parse of the locations, one walk of the graph), the same order of work as applying them
      final long startNanos = System.nanoTime();
      final VectorLocationIndex locations = vectorIndex();
      if (locations.getDeletedCount() > 0)
        return false;
      final int[] liveIds = locations.getAllVectorIds().filter(locations::isLive).sorted().toArray();
      // Dense [0, N): the renumbered content of the rewrite and nothing else
      if (liveIds.length == 0 || liveIds[0] != 0 || liveIds[liveIds.length - 1] != liveIds.length - 1)
        return false;

      final int[] unreachableOrdinals;
      try (final OnDiskGraphIndex shipped = gf.loadGraph()) {
        if (shipped == null || shipped.size() != liveIds.length) {
          LogManager.instance().log(this, Level.INFO,
              "The graph a replicated compaction shipped for index %s holds %d nodes against %d live vectors: it is not "
                  + "certified, and the index rebuilds its graph on first use", indexName, shipped != null ? shipped.size() : 0,
              liveIds.length);
          return false;
        }
        unreachableOrdinals = findUnreachableOrdinals(shipped);
      }

      manifest.write(liveIds, locations::getRid, true, unreachableOrdinals, 0L);
      LogManager.instance().log(this, Level.INFO,
          "Certified the graph a replicated compaction shipped for index %s: %d nodes over the vector ids [0, %d), %d "
              + "unreachable, in %d ms (issue #13484)", indexName, liveIds.length, liveIds.length, unreachableOrdinals.length,
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
      return true;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not certify the graph a replicated compaction shipped for index %s, it is rebuilt on first use: %s", indexName,
          e.toString());
      return false;
    } finally {
      graphBuildLock.unlock();
    }
  }

  /**
   * How long one commit of a bulk graph persist waits for its file locks (issue #7361).
   * <p>
   * {@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT} is sized for an interactive transaction, where giving up fast
   * is right because the caller retries cheaply. Nothing about a graph persist fits that: it commits once per
   * {@link GlobalConfiguration#INDEX_BUILD_CHUNK_SIZE_MB}, each of those commits is a step of a build that already
   * cost minutes, and losing any one of them discards the build and marks the pages unusable. Falls back to the
   * commit default only if the bulk budget is configured smaller, so this can never make the persist give up
   * sooner than it does today.
   */
  private long getGraphPersistCommitLockTimeout() {
    final ContextConfiguration configuration = getDatabase().getConfiguration();
    final long bulkTimeout = configuration.getValueAsLong(GlobalConfiguration.INDEX_BUILD_COMMIT_LOCK_TIMEOUT);
    if (bulkTimeout <= 0)
      // Wait indefinitely, as the LockManager reads it.
      return bulkTimeout;

    final long commitTimeout = configuration.getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT);
    return commitTimeout <= 0 ? commitTimeout : Math.max(bulkTimeout, commitTimeout);
  }

  /**
   * @return the component this index's persisted graph lives on, or {@code null} when it has none yet. Package
   * private: for tests that have to inspect the persisted graph directly, nothing else.
   */
  LSMVectorIndexGraphFile getGraphFile() {
    return graphFile;
  }

  /**
   * @return where this index keeps its product quantization, or {@code null} when it is not PRODUCT-quantized - the
   * same condition {@code loadPersistedGraphOrDecidePrefix()} uses to decide that a graph without usable PQ data must
   * be rebuilt. For {@link LSMVectorIndexGraphSideFiles}, which has to archive the file with the graph it belongs to.
   */
  Path getProductQuantizationFilePath() {
    final LSMVectorIndexPQFile pq = pqFile;
    return metadata.quantizationType == VectorQuantizationType.PRODUCT && pq != null ? pq.getFilePath() : null;
  }

  /** @return whether the PQ file on disk is known to describe an earlier graph than the one persisted next to it */
  boolean isPersistedPQKnownStale() {
    return persistedPQKnownStale;
  }

  /** Test hook: behave as if the resident graph's persist never certified (issue #7260). */
  void forgetPersistedGraphSourceForTest() {
    persistedGraphSource = null;
  }

  /** Test hook: the on-heap graph the index keeps as the certified twin of its pages, if any (issue #12380). */
  ImmutableGraphIndex persistedGraphSourceForTest() {
    return persistedGraphSource;
  }

  private long getTxChunkSize() {
    long chunkSizeMB = getDatabase().getConfiguration().getValueAsLong(GlobalConfiguration.INDEX_BUILD_CHUNK_SIZE_MB);
    if (chunkSizeMB <= 0) {
      final long configuredChunkSize = chunkSizeMB;
      chunkSizeMB = 50;
      LogManager.instance()
          .log(this, Level.WARNING, "arcadedb.index.buildChunkSizeMB was %dMB during graph persistence; forcing fallback to 50MB",
              configuredChunkSize);
    }
    return chunkSizeMB;
  }

  /**
   * Whether this index's database replicates its commits: asked of the current wrapper, which is the Raft-replicated
   * database on an HA node, and never of the inner instance, which is not replicated by itself.
   */
  private boolean isReplicated() {
    return getDatabase().getWrappedDatabaseInstance().isReplicated();
  }

  /** Fraction of the replicated entry cap one replicated bulk-load chunk may take: one half (see {@link #getBulkLoadChunkSizeBytes}). */
  private static final long REPLICATED_CHUNK_SHARE_OF_ENTRY_CAP = 2;

  /**
   * How many estimated bytes of vectors one transaction of {@link #bulkLoadVectorData} may accumulate before it is
   * committed: {@link GlobalConfiguration#INDEX_BUILD_CHUNK_SIZE_MB}, and on a replicated database no more than
   * {@link #REPLICATED_CHUNK_SHARE_OF_ENTRY_CAP} of what one replicated entry may carry (issue #8905).
   * <p>
   * The bulk load commits through the wrapper, and on the ordinary arm of a replicated commit one chunk IS one
   * replicated entry. The stock 50MB chunk sat above the stock 32MB entry cap
   * ({@link GlobalConfiguration#maxReplicatedRaftEntrySize}), so a large enough build failed with
   * {@code ReplicatedEntryTooLargeException}.
   * <p>
   * The load counts ESTIMATED bytes ({@code dimensions * 4 + 32} per vector), and that estimate is an upper bound of
   * what it writes per vector: an index page entry is three varints, two flag bytes and, under INT8 or BINARY
   * quantization, the quantized vector with 8 to 12 bytes of metadata (see {@code persistVectorWithLocation}); the
   * float vector itself stays in the document. Measured, 60,000 vectors of 2 dimensions - 2.3MB estimated - made a
   * 538KB entry. The other half of the cap is headroom for what the estimate does not see: the per-page WAL framing,
   * a chunk boundary checked only after each record, and the tombstone a build over a populated index writes beside
   * each record's fresh vector (issue #9506, not charged to the estimate on its own - see bulkLoadVectorData). Shrinking
   * that headroom means charging the tombstones there.
   * <p>
   * The graph persists are not bounded here: they commit on the inner instance and never replicate (see the PHASE 3
   * guard in {@link #build(BuildIndexCallback, GraphBuildCallback, boolean)}).
   * <p>
   * The cap is the one {@code ha-raft} enforces at submit, further bounded by the 64MB of uncompressed payload its
   * codec accepts per entry for a cluster that raised the cap past that. It is read from the wrapper's
   * {@link DatabaseInternal#getReplicationConfiguration()}, the configuration the replication layer enforces it from,
   * not from this database's own, which never sees a cap set only in the server configuration (issue #9430).
   */
  private long getBulkLoadChunkSizeBytes() {
    final long chunkSizeBytes = getTxChunkSize() * 1024 * 1024;
    if (!isReplicated())
      return chunkSizeBytes;

    final long entryCap = Math.min(GlobalConfiguration.maxReplicatedRaftEntrySize(
        getDatabase().getWrappedDatabaseInstance().getReplicationConfiguration()),
        GlobalConfiguration.MAX_REPLICATED_UNCOMPRESSED_ENTRY_BYTES);
    return Math.min(chunkSizeBytes, entryCap / REPLICATED_CHUNK_SHARE_OF_ENTRY_CAP);
  }

  /**
   * Product Quantization can only be trained when the training set holds at least as many vectors as clusters per subspace:
   * JVector's k-means++ rejects a cluster count larger than the number of points. A freshly created index, a test fixture or
   * the first seconds of an ingest therefore cannot train a codebook at all (issue #5417).
   * <p>
   * Instead of clamping K down to the vector count, the index simply runs without PQ while it is that small. Clamping would
   * persist a degenerate codebook (one centroid per vector), lose the FusedPQ inline optimization (which requires exactly 256
   * clusters) and pin the index to that codebook until the next rebuild, all to compress a data set that is trivially small.
   * Running without PQ costs nothing at this size: graph construction uses exact scores and searches fall back to an exact
   * scan. The next rebuild from scratch upgrades the index to full PQ as soon as enough vectors are present.
   *
   * @param vectorCount number of vectors available for training
   *
   * @return true when the training set is large enough to compute the configured codebook
   */
  private boolean isPQTrainable(final int vectorCount) {
    return vectorCount >= metadata.pqClusters;
  }

  /**
   * Trains the PQ codebook of this index on at most {@code pqTrainingLimit} vectors (issue #10514).
   * <p>
   * The sample is a fixed-seed random subset of the ordinals, so the same data always trains on the same vectors, and it
   * never has fewer vectors than there are clusters, which JVector's k-means++ refuses. The codebook itself is NOT a
   * function of the data: JVector seeds k-means++ from {@code ThreadLocalRandom} and runs it in parallel, so two trainings
   * of one sample give different centroids, and an approximate search over near-ties may rank them differently (#11035). JVector caps whatever it is given at
   * {@link ProductQuantization#MAX_PQ_TRAINING_SET_SIZE} on its own, so the effective size is capped at that too and
   * {@link #getLastPqTrainingSampleSize()} reports what the codebook really saw.
   */
  private ProductQuantization trainProductQuantization(final RandomAccessVectorValues vectors, final int pqSubspaces,
      final ForkJoinPool pool) {
    final int total = vectors.size();
    final int sample = Math.min(total, Math.min(Math.max(metadata.pqTrainingLimit, metadata.pqClusters),
        ProductQuantization.MAX_PQ_TRAINING_SET_SIZE));
    lastPqTrainingSampleSize = sample;
    final RandomAccessVectorValues training = sample >= total ? vectors : new SampledVectorValues(vectors, sampleOrdinals(total, sample));
    // On the graph-build pool, not on JVector's default executors, so arcadedb.vectorIndex.graphBuildParallelism bounds the
    // CPU of the whole rebuild and nothing of it lands on the common pool (issue #10847)
    return ProductQuantization.compute(training, pqSubspaces, metadata.pqClusters, metadata.pqCenterGlobally,
        KMeansPlusPlusClusterer.UNWEIGHTED, pool, pool);
  }

  // How many vectors the reconstruction error of a codebook is measured on: enough for a stable mean, few enough that the
  // measure costs nothing next to the build (issue #10847)
  private static final int PQ_ERROR_SAMPLE_SIZE = 1024;
  // Below this many vectors added since the codebook was trained, their error says nothing yet: the growth factor decides
  private static final int PQ_ERROR_MIN_NEW_VECTORS = 32;
  // One chunk of codes is one byte array: below the array limit, with room to spare
  private static final int PQ_CODES_CHUNK_BYTES = 1 << 30;

  /**
   * The codebook and the codes a build publishes: the codes of {@code vectors}, one per ordinal of {@code ordinalMap}.
   *
   * @param reused how many codes were carried over from the previous build rather than encoded
   */
  record PQEncoding(ProductQuantization quantization, PQVectors codes, LSMVectorIndexPQFile.CodebookStats stats, int reused) {
  }

  /**
   * Encodes {@code vectors} with Product Quantization, keeping the codebook of the previous build while it still fits the
   * data (issue #10847). Every rebuild used to train a new codebook and encode every vector again, also when a few percent
   * of them had changed: at 1M vectors the PQ step alone took 26-37 s of every rebuild.
   * <p>
   * The codebook in hand is kept when it was built with the same configuration, it encoded vectors this build still has
   * (its codes are bound to the ordinal map they were encoded by), and it passes the two tests of
   * {@link GlobalConfiguration#VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR} and
   * {@link GlobalConfiguration#VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO}: the index has not outgrown it, and the vectors added
   * since are not encoded measurably worse than the ones it was trained on. A kept codebook keeps the code of every vector
   * it already encoded: a vector id is never reissued for another vector (an update of a record mints a new id, and the
   * renumbering of a compaction carries the codes over to the new ids), so the same id is the same vector. Only the vectors
   * added since are encoded. Anything else trains a new codebook, as {@code REBUILD INDEX} does by building a new index.
   * <p>
   * Training and encoding run on the graph-build pool.
   *
   * @param ordinalMap the ordinal map {@code vectors} is laid out by, or {@code null} when it is laid out by none: then no
   *                   code can be carried over
   */
  PQEncoding encodeProductQuantization(final RandomAccessVectorValues vectors, final int[] ordinalMap) {
    final ForkJoinPool pool = getOrCreateGraphBuildPool();
    final int pqSubspaces = resolvePQSubspaces();
    final int count = vectors.size();

    final PQCodes held = pqCodes;
    final String keptBecause = reusableCodebookVerdict(held, pqSubspaces, count, ordinalMap);
    if (keptBecause == null) {
      final int[] previousOrdinals = previousOrdinalsOf(held.ordinalMap(), ordinalMap);
      final int[] reused = new int[1];
      final PQVectors codes = encodeVectors(held.quantization(), vectors, previousOrdinals, held.codes(), pool, reused);
      final double ratio = getDatabase().getConfiguration().getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO);
      final double error = ratio > 0 ? meanErrorOfNewVectors(held.quantization(), vectors, previousOrdinals) : Double.NaN;
      final double baseline = held.stats().baselineError();
      if (Double.isNaN(error) || error <= Math.max(baseline, Double.MIN_NORMAL) * ratio) {
        lastPqReusedCodes = reused[0];
        LogManager.instance().log(this, Level.INFO,
            "PQ codebook of index %s kept (trained at %d vectors, now %d): %d codes carried over, %d vectors encoded%s",
            indexName, held.stats().trainedAtCount(), count, reused[0], count - reused[0],
            Double.isNaN(error) ? "" : String.format(Locale.ENGLISH, ", reconstruction error %.4g against %.4g", error, baseline));
        return new PQEncoding(held.quantization(), codes, held.stats(), reused[0]);
      }
      LogManager.instance().log(this, Level.INFO,
          "PQ codebook of index %s trained again: the vectors added since it was trained are encoded with a reconstruction error of "
              + "%.4g against %.4g, past the ratio %.2f of %s", indexName, error, baseline, ratio,
          GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO.getKey());
    } else
      LogManager.instance().log(this, Level.FINE, "PQ codebook of index %s trained: %s", indexName, keptBecause);

    final ProductQuantization quantization = trainProductQuantization(vectors, pqSubspaces, pool);
    final PQVectors codes = encodeVectors(quantization, vectors, null, null, pool, new int[1]);
    lastPqReusedCodes = 0;
    final double baseline = meanRelativeError(quantization, vectors, sampleOrdinals(count, Math.min(count, PQ_ERROR_SAMPLE_SIZE)));
    return new PQEncoding(quantization, codes,
        new LSMVectorIndexPQFile.CodebookStats(count, Double.isNaN(baseline) ? 0D : baseline), 0);
  }

  /**
   * {@code null} when the codebook of {@code held} may be kept for a build of {@code count} vectors laid out by
   * {@code ordinalMap}, else why it may not.
   */
  private String reusableCodebookVerdict(final PQCodes held, final int pqSubspaces, final int count, final int[] ordinalMap) {
    if (held == null || held.quantization() == null || held.codes() == null)
      return "no codebook in hand";
    if (held.stats() == null)
      return "the codebook in hand carries no statistics (written by an older build)";
    if (held.ordinalMap() == null || ordinalMap == null || held.ordinalMap().length != held.codes().count()
        || ordinalMap.length != count)
      return "the codes in hand, or the vectors to encode, are not laid out by an ordinal map";
    final ProductQuantization quantization = held.quantization();
    if (quantization.getSubspaceCount() != pqSubspaces || quantization.getClusterCount() != metadata.pqClusters
        || quantization.getOriginalDimension() != metadata.dimensions
        || (quantization.getGlobalCentroid() != null) != metadata.pqCenterGlobally)
      return "the PQ configuration changed";
    final float growth = getDatabase().getConfiguration().getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR);
    if (growth <= 0)
      return GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR.getKey() + " retrains on every rebuild";
    if (count > held.stats().trainedAtCount() * (double) growth)
      return "the index grew from " + held.stats().trainedAtCount() + " to " + count + " vectors, past the factor " + growth;
    if (!isAscending(held.ordinalMap()) || !isAscending(ordinalMap))
      return "an ordinal map is not in vector id order";
    return null;
  }

  /**
   * For each ordinal of {@code current}, the ordinal of {@code previous} holding the same vector id, or -1 when the vector
   * is new. Both maps list vector ids in ascending order (a dead id of a renumbered map is -1, and matches nothing), so one
   * merge pass answers, without a lookup structure.
   */
  static int[] previousOrdinalsOf(final int[] previous, final int[] current) {
    final int[] result = new int[current.length];
    int p = 0;
    for (int i = 0; i < current.length; i++) {
      final int id = current[i];
      while (p < previous.length && previous[p] < id)
        p++;
      result[i] = id >= 0 && p < previous.length && previous[p] == id ? p : -1;
    }
    return result;
  }

  private static boolean isAscending(final int[] map) {
    int last = Integer.MIN_VALUE;
    for (final int id : map) {
      // A dead entry of a renumbered map (-1) is skipped: it sorts nowhere and matches nothing
      if (id < 0)
        continue;
      if (id <= last)
        return false;
      last = id;
    }
    return true;
  }

  /**
   * Encodes one code per ordinal of {@code vectors} on {@code pool}, into contiguous chunks rather than one object per code.
   * An ordinal whose {@code previousOrdinals} entry names a code of {@code previousCodes} gets a copy of it; an unreadable
   * vector, or a deleted one, gets the all-zero code that means "no information here" (issue #5558); every other one is
   * encoded. A carried-over all-zero code is encoded again, since it may stand for a vector that could not be read then.
   *
   * @param reused set to the number of codes carried over
   */
  private static PQVectors encodeVectors(final ProductQuantization quantization, final RandomAccessVectorValues vectors,
      final int[] previousOrdinals, final PQVectors previousCodes, final ForkJoinPool pool, final int[] reused) {
    final int count = vectors.size();
    final int codeSize = quantization.compressedVectorSize();
    final int perChunk = Math.max(1, Math.min(count, PQ_CODES_CHUNK_BYTES / codeSize));
    final int chunkCount = (count + perChunk - 1) / perChunk;
    final ByteSequence<?>[] chunks = new ByteSequence<?>[chunkCount];
    for (int c = 0; c < chunkCount; c++)
      chunks[c] = vts.createByteSequence(Math.min(perChunk, count - c * perChunk) * codeSize);

    final Supplier<RandomAccessVectorValues> perThread = vectors.threadLocalSupplier();
    final LongAdder carried = new LongAdder();
    // The parallel stream runs on THIS pool only because it is started from one of its tasks: a stream started anywhere else
    // runs on the common pool, which engine code must not use (see QueryEngineManager). Keep the submit around it.
    // Each ordinal writes only its own codeSize bytes of its chunk, so the threads never touch the same bytes and need no lock
    pool.submit(() -> IntStream.range(0, count).parallel().forEach(ordinal -> {
      final ByteSequence<?> chunk = chunks[ordinal / perChunk];
      final int offset = (ordinal % perChunk) * codeSize;
      final int previous = previousOrdinals != null ? previousOrdinals[ordinal] : -1;
      if (previous >= 0 && copyNonZeroCode(previousCodes.get(previous), chunk, offset, codeSize)) {
        carried.increment();
        return;
      }
      final RandomAccessVectorValues values = perThread.get();
      final VectorFloat<?> vector = values.getVector(ordinal);
      if (vector == null || (values instanceof final ArcadePageVectorValues page && page.isDeletedSentinel(vector)))
        return; // THE CHUNK IS ZEROED: THE ALL-ZERO CODE
      quantization.encodeTo(vector, chunk.slice(offset, codeSize));
    })).join();

    reused[0] = carried.intValue();
    return new ImmutablePQVectors(quantization, chunks, count, perChunk);
  }

  /** Copies {@code code} into {@code chunk} at {@code offset} unless it is the all-zero code, and says whether it did. */
  private static boolean copyNonZeroCode(final ByteSequence<?> code, final ByteSequence<?> chunk, final int offset, final int codeSize) {
    boolean zero = true;
    for (int k = 0; k < codeSize && zero; k++)
      zero = code.get(k) == 0;
    if (zero)
      return false;
    // Element by element: a code read from the codes is a slice, which ByteSequence.copyFrom does not take as a source
    for (int k = 0; k < codeSize; k++)
      chunk.set(offset + k, code.get(k));
    return true;
  }

  /**
   * The mean relative reconstruction error of {@code quantization} on a sample of the vectors that are new since the
   * previous build ({@code previousOrdinals} -1), or {@code NaN} when there are too few of them to say anything.
   */
  private static double meanErrorOfNewVectors(final ProductQuantization quantization, final RandomAccessVectorValues vectors,
      final int[] previousOrdinals) {
    int added = 0;
    for (final int previous : previousOrdinals)
      if (previous < 0)
        added++;
    if (added < PQ_ERROR_MIN_NEW_VECTORS)
      return Double.NaN;

    // Every stride-th new vector, so the sample spans the whole id range rather than its head
    final int sample = Math.min(added, PQ_ERROR_SAMPLE_SIZE);
    final int stride = added / sample;
    final int[] ordinals = new int[sample];
    for (int ordinal = 0, seen = 0, taken = 0; ordinal < previousOrdinals.length && taken < sample; ordinal++)
      if (previousOrdinals[ordinal] < 0 && seen++ % stride == 0)
        ordinals[taken++] = ordinal;
    return meanRelativeError(quantization, vectors, ordinals);
  }

  /**
   * The mean of {@code |v - decode(encode(v))|^2 / |v|^2} over the vectors at {@code ordinals}: relative, so a codebook is
   * judged the same way whatever the magnitude of the vectors. Unreadable, deleted and zero vectors are not counted;
   * {@code NaN} when none is left.
   */
  static double meanRelativeError(final ProductQuantization quantization, final RandomAccessVectorValues vectors, final int[] ordinals) {
    final ArcadePageVectorValues page = vectors instanceof final ArcadePageVectorValues p ? p : null;
    double sum = 0;
    int counted = 0;
    for (final int ordinal : ordinals) {
      final VectorFloat<?> vector = vectors.getVector(ordinal);
      if (vector == null || (page != null && page.isDeletedSentinel(vector)))
        continue;
      final double norm = VectorUtil.dotProduct(vector, vector);
      if (!(norm > 0))
        continue;
      sum += quantization.reconstructionError(vector) / norm;
      counted++;
    }
    return counted > 0 ? sum / counted : Double.NaN;
  }

  /**
   * @return {@code sample} distinct ordinals out of {@code [0, total)}, ascending, the same ones for the same arguments. Floyd's algorithm: O(sample)
   *         memory however large {@code total} is, where shuffling an array of all ordinals costs 4 bytes per vector of the index to train on a few
   *         thousand of them. Membership is tested in a primitive open-addressing table, so no {@code Integer} is allocated per ordinal.
   */
  static int[] sampleOrdinals(final int total, final int sample) {
    final Random random = new Random(PQ_TRAINING_SAMPLE_SEED);
    // A power of two of at least twice the sample, so the load factor stays at or below one half; ordinals are never negative, so -1 marks a free slot
    final int capacity = Integer.highestOneBit(Math.max(sample, 1) * 2 - 1) << 1;
    final int mask = capacity - 1;
    final int[] table = new int[capacity];
    Arrays.fill(table, -1);
    for (int j = total - sample; j < total; j++) {
      int candidate = random.nextInt(j + 1);
      int slot = candidate & mask;
      boolean seen = false;
      while (table[slot] != -1) {
        if (table[slot] == candidate) {
          seen = true;
          break;
        }
        slot = (slot + 1) & mask;
      }
      if (seen) {
        // Floyd: the ordinal drawn was taken already, so j itself, which no earlier round could have drawn, takes its place
        candidate = j;
        slot = candidate & mask;
        while (table[slot] != -1)
          slot = (slot + 1) & mask;
      }
      table[slot] = candidate;
    }
    final int[] ordinals = new int[sample];
    int i = 0;
    for (final int ordinal : table)
      if (ordinal != -1)
        ordinals[i++] = ordinal;
    Arrays.sort(ordinals);
    return ordinals;
  }

  /** The vectors at the given ordinals of another source, numbered from 0. */
  private record SampledVectorValues(RandomAccessVectorValues delegate, int[] ordinals) implements RandomAccessVectorValues {
    @Override
    public int size() {
      return ordinals.length;
    }

    @Override
    public int dimension() {
      return delegate.dimension();
    }

    @Override
    public VectorFloat<?> getVector(final int ordinal) {
      return delegate.getVector(ordinals[ordinal]);
    }

    @Override
    public boolean isValueShared() {
      return delegate.isValueShared();
    }

    @Override
    public RandomAccessVectorValues copy() {
      return new SampledVectorValues(delegate.copy(), ordinals);
    }
  }

  /**
   * @return how many vectors the most recent PQ codebook of this index was trained on, or -1 when none was trained yet
   */
  int getLastPqTrainingSampleSize() {
    return lastPqTrainingSampleSize;
  }

  /**
   * @return how many PQ codes the most recent build of this index carried over from the previous one, 0 when it trained a
   * new codebook, -1 when no PQ was built yet (issue #10847)
   */
  int getLastPqReusedCodes() {
    return lastPqReusedCodes;
  }

  /**
   * PQ codes, the codebook that encoded them, and the ordinal map they are laid out by: the code of ordinal {@code i}
   * encodes the vector of {@code ordinalMap[i]} (issue #10786). {@code ordinalMap} is {@code null} for codes read from the
   * PQ file before a graph was chosen: those are bound to a map only when a reopen route has checked, against the
   * fingerprint the file records, that they were built for the graph it publishes.
   */
  record PQCodes(ProductQuantization quantization, PQVectors codes, int[] ordinalMap, LSMVectorIndexPQFile.CodebookStats stats) {
    PQCodes boundTo(final int[] map) {
      return new PQCodes(quantization, codes, map, stats);
    }
  }

  /**
   * The PQ codes a search may score the ordinals of {@code ordinalMap} with: the ones laid out by that very array, or
   * {@code null} (issue #10786). The only way a search reaches the codes, so pairing a graph with codes built for another
   * one cannot be written by forgetting to ask.
   * <p>
   * Identity, not content and not a count. Every publish of a new map is a new array, and codes are bound to the array
   * they were encoded with ({@link #persistProductQuantization}), adopted for by a reopen route that checked their
   * fingerprint, or carried over by the renumbering of a compaction that keeps every ordinal's vector. A count is what was
   * asked before, and a rebuild that keeps it while reassigning the ordinals (one delete and one insert) passed it, so the
   * new graph was walked through the previous one's codes for as long as the build took to persist its own. Comparing the
   * content would cost O(N) per search and still say nothing about a vector id reissued by a compaction.
   */
  private PQCodes pqCodesFor(final int[] ordinalMap) {
    final PQCodes held = pqCodes;
    return held != null && ordinalMap != null && held.ordinalMap() == ordinalMap ? held : null;
  }

  /**
   * The PQ codes in hand whatever map they are bound to, or {@code null}: for the reopen routes that decide whether to
   * adopt them, and for the statistics. Never for scoring a graph, which is {@link #pqCodesFor(int[])}.
   */
  private PQVectors heldPQCodes() {
    final PQCodes held = pqCodes;
    return held != null ? held.codes() : null;
  }

  /**
   * Binds the codes in hand to {@code ordinalMap}, the map of the graph a reopen route publishes, in the same write lock
   * as that publish. Only codes the route checked: {@code checked} is the snapshot it compared against the graph, and a
   * swap since then (which would hold codes it did not check) is left alone.
   */
  private void adoptPQCodesFor(final PQCodes checked, final int[] ordinalMap) {
    if (checked != null && pqCodes == checked)
      pqCodes = checked.boundTo(ordinalMap);
    else
      LogManager.instance().log(this, Level.FINE,
          "PQ codes of index %s not adopted for the graph a reopen published: %s, so searches stay exact until a build "
              + "publishes codes for its own map (issue #10786)", indexName,
          checked == null ? "there were none to check" : "they were replaced while the reopen checked them");
  }

  /**
   * Forget any Product Quantization data currently associated with this index, both in memory and on disk.
   */
  private void discardProductQuantization() {
    this.pqCodes = null;
    if (pqFile != null && pqFile.deletePQFile())
      persistedPQKnownStale = false;
  }

  /**
   * Whether {@code codes} can be paired with a graph of {@code graphOrdinals} ordinals whose ordinal map has the
   * fingerprint {@code graphFingerprint}: one code per ordinal, recorded as built for that very map (issues #10584,
   * #10698). A count says how many, not which, so codes that record no graph cannot vouch for this one either.
   * <p>
   * Only for a PRODUCT-quantized index: the caller has already established that {@link #pqFile} is not {@code null}.
   *
   * @return {@code null} when they can, otherwise why not, worded to follow "PQ codes of index X"
   */
  private String pqCodesMismatch(final PQVectors codes, final int graphOrdinals, final long graphFingerprint) {
    if (codes == null)
      return "are not available";
    if (codes.count() != graphOrdinals)
      return "number %d but the graph has %d ordinals".formatted(codes.count(), graphOrdinals);
    final Long builtFor = pqFile.graphFingerprintOf(codes);
    if (builtFor == null)
      return "record no graph they were built for";
    if (builtFor.longValue() != graphFingerprint)
      return "were built for another graph than the persisted one";
    return null;
  }

  /**
   * Stops searching with the PQ codes in hand because they were not built for the graph being published (issue #10698).
   * Memory only: the file is left for the PQ rebuild that follows to replace, so a rebuild that cannot run does not turn
   * a graph that is reusable into one the next open has to rebuild from scratch for want of a PQ file. Until it is
   * replaced the file describes another graph, which is what {@link #persistedPQKnownStale} says to a backup.
   */
  private void dropProductQuantizationCodes() {
    if (pqCodes != null)
      persistedPQKnownStale = true;
    this.pqCodes = null;
    pqFile.clearPQCache();
  }

  /**
   * Builds and persists PQ codes laid out by {@code ordinals}, recorded as built for {@code graphFingerprint}. For the
   * reopen paths that publish a persisted graph without codes for it; under {@link #graphBuildLock}, like every writer of
   * the PQ file. A failure leaves the index on exact scoring, which is correct, and is logged, never thrown.
   */
  private void rebuildProductQuantizationFor(final int[] ordinals, final String vectorProp, final Long graphFingerprint) {
    try {
      final RandomAccessVectorValues vectors = ArcadePageVectorValues.forGraphBuild(getDatabase(), metadata.dimensions,
          vectorProp, snapshotOf(vectorIndex(), ordinals), ordinals, this, computeGraphBuildCacheCapacity(ordinals.length));
      buildAndPersistPQ(vectors, ordinals, graphFingerprint);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Failed to build PQ after graph load for index %s: %s", indexName, e.getMessage());
    }
  }

  /**
   * Drops the PQ file before a graph persist rewrites the pages it was computed for (issue #9917), the way
   * {@link LSMVectorIndexGraphFile#writeGraph} drops the manifest. The PQ is written only AFTER the new graph is
   * certified ({@link #persistProductQuantization}), so without this the file on disk would keep describing the
   * previous graph's ordinals from the moment the pages start changing until the new PQ replaces it - across a crash
   * too. With it, a PQ file on disk was always written for the graph its index has certified since the last persist
   * began, which is what lets a full backup archive the PQ with the graph's pages without trying to order the two by
   * their modification times (see {@link LSMVectorIndexGraphSideFiles}). This session keeps searching with the codes it
   * holds in memory, which are not touched.
   * <p>
   * Not a durability cost: a persist that fails or is killed after this point leaves no certified graph either (the
   * manifest is dropped or marked unusable), so the next open rebuilds graph and PQ together whether or not the old PQ
   * is still there. Before this, a killed persist left the old PQ beside pages it no longer described.
   * <p>
   * Only on the rebuild-and-persist path, which is the one that also writes the PQ. The {@code build()} path re-writes
   * the pages of the graph that same rebuild has just persisted, and its PQ, so the file stays valid for them.
   */
  private void dropPersistedProductQuantizationBeforeGraphWrite() {
    final LSMVectorIndexPQFile pq = pqFile;
    if (pq == null || metadata.quantizationType != VectorQuantizationType.PRODUCT || !pq.exists())
      return;
    if (!pq.deletePQFile()) {
      // NOT A REASON TO FAIL THE PERSIST: the new PQ, written once the graph is certified, replaces the file by a rename
      // whether or not it could be deleted here. Until then the flag keeps a backup from pairing the two
      persistedPQKnownStale = true;
      LogManager.instance().log(this, Level.SEVERE,
          "The PQ file %s of index %s could not be deleted before its graph is rewritten: until the new PQ replaces it, it "
              + "describes the previous graph. Delete it by hand if the next open pairs it with the new one",
          pq.getFilePath(), indexName);
    }
  }

  /**
   * Writes the codebook and the codes next to the graph they were built for, and publishes them to searches.
   * <p>
   * {@link LSMVectorIndexPQFile#writePQ} never damages the file it replaces, so a failed write leaves the PREVIOUS file
   * on disk (issue #9796). That file describes the previous graph's ordinals, and this runs after the new graph was
   * certified: pairing the two on the next open would score the wrong vectors, or, when the old codes are smaller,
   * leave every query on the exact path with nothing ever rebuilding them (issue #5417). So a failed write drops the
   * old file, which the next open reads as "no PQ data" and answers by rebuilding graph and PQ together. The codes in
   * hand are right for the graph in memory, so they are published either way: a disk failure does not cost this
   * session its approximate search.
   * <p>
   * Both callers run under {@link #graphBuildLock} (the post-load PQ build inside
   * {@link #loadPersistedGraphOrDecidePrefix()}, and the persist at the end of a build), which is what keeps two
   * writers of the same PQ file from racing on its temporary and its rename.
   *
   * @param ordinalMap       the ordinal map the codes were encoded with, which they are published bound to (issue
   *                         #10786), or {@code null} when they are not laid out by one: searches then never use them
   * @param graphFingerprint the fingerprint certified for the ordinal map the codes were built with, or {@code null}
   * @param stats            what the codebook was trained on, which the next build judges it by (issue #10847)
   */
  private void persistProductQuantization(final ProductQuantization pq, final PQVectors codes, final int[] ordinalMap,
      final Long graphFingerprint, final LSMVectorIndexPQFile.CodebookStats stats) {
    // One code per ordinal, or the codes are not that map's: anything else is published bound to no map
    final int[] boundTo = ordinalMap != null && ordinalMap.length == codes.count() ? ordinalMap : null;
    if (boundTo == null)
      LogManager.instance().log(this, Level.FINE,
          "PQ codes of index %s (%d) are not one per ordinal of the map they were built with (%d): published bound to no graph, "
              + "so searches stay exact until a build publishes codes for its own map (issue #10786)", indexName, codes.count(),
          ordinalMap != null ? ordinalMap.length : -1);
    try {
      // Which graph these codes were built for, written into the file (issue #10584): the fingerprint certified for the
      // very ordinal map the caller encoded them with, handed over by the caller rather than re-read from the manifest
      // on disk, which would only say which graph is persisted NOW. Recorded only with exactly one code per ordinal: any
      // other pairing is not that graph's, and codes without an identity send the reopen down the walk.
      final Long builtFor = graphFingerprint != null && boundTo != null ? graphFingerprint : null;
      pqFile.writePQ(pq, codes, builtFor, stats);
      persistedPQKnownStale = false;
    } catch (final Throwable e) {
      // Throwable, not IndexException: writePQ wraps every Exception in it, but an Error (an OutOfMemoryError while
      // streaming) passes straight through, and the stale file must be gone whichever way the write failed. An Error
      // is not absorbed: it goes on to the build's own handler, which already takes Throwable.
      LogManager.instance().log(this, Level.WARNING,
          "PQ data of index %s could not be persisted (%s): the previous PQ file belongs to the previous graph and is "
              + "dropped, the next open rebuilds the graph and the PQ together. Approximate search stays available "
              + "until then",
          indexName, e.getMessage());
      if (pqFile.deletePQFile())
        persistedPQKnownStale = false;
      else {
        persistedPQKnownStale = true;
        LogManager.instance().log(this, Level.SEVERE,
            "The stale PQ file %s of index %s could not be deleted: it describes the previous graph and the next open will "
                + "pair it with the current one. Delete it by hand to force the PQ to be rebuilt",
            pqFile.getFilePath(), indexName);
      }
      if (e instanceof Error error)
        throw error;
    }
    // Bound to the map they were encoded with: a search pins the map beside the graph, so a graph published since (a
    // later build, or this build's own graph when the codes are a reopen's) is not walked through them (issue #10786)
    this.pqCodes = new PQCodes(pq, codes, boundTo, stats);
  }

  /**
   * Resolve the number of PQ subspaces (M), auto-calculating it when not configured and always making sure it divides the
   * vector dimensions evenly, as required by {@link ProductQuantization}.
   *
   * @return the number of subspaces to use
   */
  private int resolvePQSubspaces() {
    int pqSubspaces = metadata.pqSubspaces;
    if (pqSubspaces <= 0) {
      // Auto-calculate: dimensions/4, capped at 512 subspaces
      pqSubspaces = Math.min(metadata.dimensions / 4, 512);
      // Ensure at least 1 subspace and dimensions are divisible
      pqSubspaces = Math.max(1, pqSubspaces);
      // Ensure dimensions are divisible by subspaces
      while (metadata.dimensions % pqSubspaces != 0 && pqSubspaces > 1)
        pqSubspaces--;
    }

    if (metadata.dimensions % pqSubspaces != 0) {
      LogManager.instance().log(this, Level.WARNING,
          "PQ subspaces (%d) does not divide dimensions (%d) evenly for index %s. Adjusting...",
          pqSubspaces, metadata.dimensions, indexName);

      // Find the largest divisor <= pqSubspaces
      for (int m = pqSubspaces; m >= 1; m--) {
        if (metadata.dimensions % m == 0) {
          pqSubspaces = m;
          break;
        }
      }
    }

    return pqSubspaces;
  }

  /**
   * Build and persist Product Quantization (PQ) data for zero-disk-I/O search.
   * <p>
   * PQ compresses vectors by dividing them into M subspaces and quantizing each
   * subspace to K clusters. This enables approximate search using only in-memory
   * compressed vectors, achieving microsecond-level latency.
   *
   * @param vectors          The vector values to encode with PQ
   * @param ordinalMap       the ordinal map {@code vectors} is laid out by, which the codes are published bound to (issue
   *                         #10786); {@code null} when they are not laid out by one
   * @param graphFingerprint the fingerprint certified for the ordinal map {@code vectors} is laid out by, recorded with
   *                         the codes (issue #10584); {@code null} records none
   */
  private void buildAndPersistPQ(final RandomAccessVectorValues vectors, final int[] ordinalMap, final Long graphFingerprint) {
    try {
      final int vectorCount = vectors.size();
      if (vectorCount == 0) {
        LogManager.instance().log(this, Level.WARNING, "No vectors to build PQ for index: %s", indexName);
        return;
      }

      if (!isPQTrainable(vectorCount)) {
        // Drop any codebook left over from a previous, larger build: its ordinals no longer match the graph that was
        // just rebuilt, so keeping it would make approximate search score the wrong vectors (issue #5417).
        discardProductQuantization();
        LogManager.instance().log(this, Level.INFO,
            "Skipping PQ build for index %s: %d vectors are fewer than the %d configured PQ clusters. Searches use exact "
                + "scoring until the index grows and is rebuilt (issue #5417)",
            indexName, vectorCount, metadata.pqClusters);
        return;
      }

      LogManager.instance().log(this, Level.INFO,
          "Building Product Quantization for index %s: %d vectors, %d dimensions",
          indexName, vectorCount, metadata.dimensions);

      final long startTime = System.currentTimeMillis();

      LogManager.instance().log(this, Level.INFO,
          "PQ configuration: M=%d subspaces, K=%d clusters, globalCentering=%b",
          resolvePQSubspaces(), metadata.pqClusters, metadata.pqCenterGlobally);

      // The same encoding as the early PQ of a graph build: the codebook in hand is kept while it fits, and only the
      // vectors without a code are encoded (issue #10847). The placeholder of an unreadable vector gets the all-zero code,
      // "no information here", never a code carrying the placeholder's own direction (issue #5558).
      final PQEncoding encoding = encodeProductQuantization(vectors, ordinalMap);
      final ProductQuantization pq = encoding.quantization();
      final int pqSubspaces = pq.getSubspaceCount();

      LogManager.instance().log(this, Level.INFO,
          "PQ encoding completed in %d ms (%d vectors, %d encoded, %d codes carried over)",
          System.currentTimeMillis() - startTime, encoding.codes().count(), encoding.codes().count() - encoding.reused(),
          encoding.reused());

      // Persist PQ data to file and cache it in memory for immediate zero-disk-I/O search
      persistProductQuantization(pq, encoding.codes(), ordinalMap, graphFingerprint, encoding.stats());

      final long totalTime = System.currentTimeMillis() - startTime;
      LogManager.instance().log(this, Level.INFO,
          "Product Quantization built and persisted for index %s: %d vectors, %d subspaces, total time %d ms",
          indexName, vectorCount, pqSubspaces, totalTime);

    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error building PQ for index %s: %s", indexName, e.getMessage());
      // Don't throw - PQ is optional, index can still work with exact search
    }
  }


  /**
   * Minimum graph size to use async rebuild. Below this, synchronous rebuild is fast enough.
   * Above this threshold, a full rebuild can take seconds to minutes, so async is preferred.
   * <p>
   * Also the threshold {@link #flush()} uses to decide whether a close-time rebuild is cheap enough to run
   * synchronously or should be deferred to the next SEARCH on this index instead (issue #6067) - opening the
   * database alone never triggers it, only {@link #ensureGraphAvailable()}/{@link #rebuildGraphBeforeSearch()}
   * do, and that deferred rebuild is itself still synchronous on whichever search first reaches it, not async.
   */
  private static final int ASYNC_REBUILD_MIN_GRAPH_SIZE = 1000;

  /**
   * How many vectors' worth of PERMIT-EXEMPT graph building may be in flight across the JVM at once (issue #7930).
   * <p>
   * {@link #buildGraphFromScratchUnderRebuildPermit} lets a build below {@link #ASYNC_REBUILD_MIN_GRAPH_SIZE} past
   * the permit, and on its own terms that is right: queueing a millisecond of work behind a multi-minute rebuild is
   * the wrong trade, and a thousand vectors cannot threaten the heap. But it is a PER-BUILD test, and it therefore
   * says nothing about how many such builds run at once - a database of hundreds of small vector indexes reopening
   * together used to start one build per index, on one request thread each, bounded by nothing.
   * <p>
   * This is the aggregate the per-build test cannot express. Each exempt build charges its own scope for the
   * duration and the charge is refused once the total would exceed this budget, at which point the build stops
   * being negligible and goes through the permit (and the heap reclaim) like any other. Charging the SCOPE rather
   * than counting builds is what makes it self-scaling: a thousand one-vector indexes are still free, while two
   * near-threshold ones already look like the one large build the permit exists for.
   * <p>
   * Sized as the threshold itself, once per permit the JVM is willing to spend concurrently: the exemption's claim
   * is that {@link #ASYNC_REBUILD_MIN_GRAPH_SIZE} vectors are negligible, so that is exactly how much unbounded
   * work it can justify, and an operator who widens {@code maxConcurrentRebuilds} widens both together rather than
   * having to find a second knob. The floor of 1 keeps a configuration of zero permits - which parks every
   * permitted build - from also refusing every exempt one, which would deadlock a search that has nothing to
   * return without its graph.
   */
  private static final long       SMALL_REBUILD_BUDGET_VECTORS = (long) ASYNC_REBUILD_MIN_GRAPH_SIZE
      * Math.max(MAX_CONCURRENT_REBUILDS, 1);
  private static final AtomicLong SMALL_REBUILD_VECTORS_IN_FLIGHT = new AtomicLong();
  private static final int[] EMPTY_ORDINALS             = new int[0];

  /**
   * Check if the graph needs rebuilding before a search, and trigger the appropriate rebuild strategy.
   * <ul>
   *   <li>If graph was never built (graphIndex == null): synchronous build (no existing graph to search).
   *       {@link #ensureGraphAvailable()} runs immediately before this on every search path, so by the time this
   *       test is made a null graph really does mean "nothing was persisted either" - it no longer also means
   *       "a graph is on disk but this session wrote before it searched, so it was never loaded" (issue #6772).</li>
   *   <li>If threshold reached and graph is small (&lt; 1000 vectors): synchronous rebuild (fast enough). Not
   *       before: a resident small graph is searched through the delta buffer until then, so one write does not
   *       cost the next search a build under {@link #graphBuildLock} (issue #12342).</li>
   *   <li>If threshold reached and graph is large (&ge; 1000 vectors): async rebuild + search the current graph
   *       (valid but excludes the newest vectors not yet incorporated into the graph topology).</li>
   *   <li>Below threshold: no rebuild — search uses current graph.</li>
   * </ul>
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/3679">Issue #3679</a>
   */
  private void rebuildGraphBeforeSearch(final WorkGuard guard) {
    if (graphState != GraphState.MUTABLE || mutationsSinceSerialize.get() <= 0)
      return;

    final int mutations = mutationsSinceSerialize.get();
    final int threshold = getEffectiveMutationsBeforeRebuild();
    final boolean isSmallGraph = graphIndex == null || graphIndex.size() < ASYNC_REBUILD_MIN_GRAPH_SIZE;

    if (isSmallGraph) {
      // Small graph or first-ever build: synchronous rebuild (fast enough to not block noticeably).
      // buildGraphFromScratch() manages its own locking internally - do not wrap in an external
      // write lock, as that would prevent the internal lock release during graph build (issue #3722).
      //
      // "Small" here is the RESIDENT graph, and a null one reaches this arm too - which on a session that
      // ingested before it searched is not a small build at all but a first build over everything written so far
      // (issue #7814). Routed through the permit for that case; the permit is skipped below the same
      // ASYNC_REBUILD_MIN_GRAPH_SIZE threshold, so a genuinely small index still rebuilds inline and unqueued.
      //
      // And through the same one-owner protocol ensureGraphAvailable() uses, because this arm is reachable
      // without it: an index whose graph was already resolved once - an empty one searched before anything was
      // written to it - leaves graphIndex null with the latch cleared, so every later query walks straight past
      // ensureGraphAvailable() into this branch and would decide, independently and concurrently, to build the
      // same corpus. The javadoc on the parameter below reads "already resolved", and graphIndex == null is
      // precisely not that.
      if (smallGraphRebuildIsDue())
        buildGraphFromScratchAsSoleOwner(guard);
    } else if (!asyncRebuildInProgress && (mutations >= threshold || deltaScanOverBudget()))
      // Large graph (>= 1000 vectors): async rebuild once either trigger fires - enough mutations have piled up,
      // or the linear delta scan those mutations left behind has outgrown the graph walk it supplements
      // (issue #6797). Search uses the current graph (valid, just missing newest vectors) while rebuild runs in
      // background.
      startAsyncGraphRebuild();
  }

  /**
   * The delta-scan half of {@link #rebuildGraphBeforeSearch()}, for the approximate search path (issue #6797).
   * <p>
   * {@link #findNeighborsFromVectorApproximate} has never called {@code rebuildGraphBeforeSearch()} - only the
   * exact, grouped and {@code get()} paths do - so no search on it has ever triggered a rebuild of any kind. That
   * is survivable for the mutation-count thresholds, which the other paths and the inactivity timer reach anyway
   * on any index that sees more than one kind of query. It is not survivable for a bound whose entire subject is
   * the cost of a delta scan this path performs on every query: leaving it out would mean the one search mode
   * sold on microsecond latency is the one mode where the scan still grows without limit.
   * <p>
   * Only the new trigger is evaluated here, deliberately, and not by calling {@code rebuildGraphBeforeSearch()}
   * outright. That method's small-graph arm rebuilds <em>synchronously, on the calling thread</em>, and putting a
   * synchronous full rebuild into a path whose contract is zero disk I/O and microsecond latency is a change of
   * a different kind from the one this issue is about. Whether the count thresholds should reach this path too
   * is a real question, and a separate one.
   * <p>
   * <b>What the calling query can wait on, and what it cannot.</b> Not {@code graphBuildLock}: that is taken by
   * the spawned daemon thread, never by the thread that spawned it, so no query here ever waits on a build. The
   * only lock this can reach is the instance monitor {@link #startAsyncGraphRebuild()} holds while it starts that
   * thread, briefly, and only on the rare query that actually fires the trigger - the {@code asyncRebuildInProgress}
   * check above turns the common case away before it. That is the identical exposure the exact search path has
   * carried through {@code rebuildGraphBeforeSearch()} since issue #3679; it is new to this path, not to the class.
   */
  private void boundDeltaScanBeforeApproximateSearch() {
    if (graphState != GraphState.MUTABLE || asyncRebuildInProgress)
      return;

    final ImmutableGraphIndex graph = this.graphIndex;
    if (graph == null || graph.size() < ASYNC_REBUILD_MIN_GRAPH_SIZE)
      // Same gate the search path applies: below this size a rebuild is cheap, and the only thing that rebuilds
      // a small graph here is the synchronous arm this method exists to stay out of.
      return;

    if (deltaScanOverBudget())
      startAsyncGraphRebuild();
  }

  /**
   * The build step of an async graph rebuild (issue #6859). {@link #startAsyncGraphRebuild}'s daemon thread
   * calls this instead of {@link #buildGraphFromScratch()} directly.
   * <p>
   * When this session has never resolved what is on disk for this index ({@link #graphIndex} still {@code
   * null} - the large-but-unloaded case {@link #inactivityRebuildScopeSize()} already recognises, issue
   * #6798), the same persisted-graph decision {@link #ensureGraphAvailable()} makes on a search is made here
   * first: a fully up-to-date persisted graph is published outright, with no rebuild needed at all, and a
   * stale-but-verified prefix (issue #6655) is published and its gap queued into the delta buffer before the
   * full rebuild below runs. Either way {@link #graphIndex} becomes non-null - and searchable via the ordinary
   * delta-merge path - long before an O(current live set) {@code buildGraphFromScratch()} would otherwise
   * finish. That is the gap this closes: with {@link #graphIndex} still null a concurrent search runs its own
   * {@link #ensureGraphAvailable()}, which contends for {@link #graphBuildLock} - the same lock
   * {@code buildGraphFromScratch()} holds for the whole rebuild - and blocks for the full O(N) duration instead
   * of finding a graph already published and merging its delta scan against it, lock-free.
   * <p>
   * An already-resident session (a previous build or reuse already published a graph, or a racing thread just
   * did while this one waited for {@link #graphBuildLock}) skips straight to {@code buildGraphFromScratch()},
   * unchanged from before this issue: there is no persisted-graph decision left to make, and loading an older
   * on-disk graph over a newer in-memory one would throw away progress.
   * <p>
   * Deliberately NOT implemented by calling {@link #ensureGraphAvailable()} itself: that method's own
   * prefix-reuse branch calls {@link #startAsyncGraphRebuild()} at its tail to close the gap it just queued,
   * and this method already runs from inside that very rebuild's daemon thread - the recursive call would find
   * {@link #asyncRebuildInProgress} still {@code true} and no-op, leaving the gap queued but never folded into
   * a real graph, and the next inactivity cycle would repeat the same reuse forever without ever finishing one.
   * Calling {@link #loadPersistedGraphOrDecidePrefix()} and {@link #reuseStalePrefixGraph} directly, then
   * falling through to {@code buildGraphFromScratch()} in this same invocation, folds the gap in exactly once,
   * on this rebuild's own dime, the same way an async rebuild always has.
   */
  private void buildOrReuseGraphForAsyncRebuild() {
    // Deliberately does NOT consult searchRebuildPending, although it can reach the same "never loaded this
    // session" state a search thread may already have claimed (issue #6798). This method runs holding the
    // JVM-wide permit, and a search that claimed the build is at that moment waiting FOR that permit - so waiting
    // here for the search's build to finish would be each side holding what the other is blocked on. The
    // redundancy is settled on the search's side instead, by the stillNeeded recheck in
    // buildGraphFromScratchUnderRebuildPermit(): whichever of the two publishes first, the other asks again and
    // stands down (issue #7814).
    PersistedGraphCheck check = null;
    if (this.graphIndex == null) {
      graphBuildLock.lock();
      try {
        if (this.graphIndex == null)
          check = loadPersistedGraphOrDecidePrefix();
      } finally {
        graphBuildLock.unlock();
      }
    }

    if (check != null) {
      if (check.fullyLoaded()) {
        // graphIndex is already published by loadPersistedGraphOrDecidePrefix() at this point, so clearing the
        // latch here (unlike ensureGraphAvailable()'s prefix branch) cannot reopen the graphIndex-null-but-latch
        // -false race window (issue #6772) - there is nothing left for graphNotYetMaterialised() to answer wrong.
        persistedGraphUnresolved = false;
        return; // Published outright; nothing left to build.
      }
      if (check.prefix() != null)
        // Publishes the prefix and queues the gap. Its own tail call to startAsyncGraphRebuild() is expected to
        // no-op here - this method runs from inside that very rebuild's daemon thread, so asyncRebuildInProgress
        // is still true - not a bug: the fold-in happens via the explicit fall-through to buildGraphFromScratch()
        // below instead.
        reuseStalePrefixGraph(check.prefix(), WorkGuard.forCommandDeadline(null));
    }

    buildGraphFromScratch();
  }

  /**
   * Start an asynchronous graph rebuild in a background daemon thread (issue #3679).
   * The current graph remains available for searches while the rebuild is in progress.
   * When the rebuild completes, the new graph is hot-swapped atomically.
   * If a rebuild is already in progress, this method does nothing (the next search will check again).
   * <p>
   * A JVM-wide semaphore limits the number of concurrent rebuilds to prevent OOM kills
   * when multiple indexes trigger rebuilds simultaneously (issue #3868).
   */
  private synchronized void startAsyncGraphRebuild() {
    if (asyncRebuildInProgress)
      return; // Another rebuild is already running

    if (superseded)
      return; // Retired by a schema reload: its successor does this work (issue #8310)

    // Still cooling down from a rebuild that did not fit the heap (issue #6503). Checked HERE, before the thread
    // is spawned, rather than inside admitOnlineRebuild(): the point is to not pay for the attempt at all - no
    // daemon thread, no JVM-wide permit acquire and release, no O(allocated chunks) getActiveCount() - on a path
    // that a search reaches on every single query while the trigger condition stays true.
    if (isCoolingDownFromRebuildDeferral())
      return;

    asyncRebuildInProgress = true;
    final int mutations = mutationsSinceSerialize.get();

    LogManager.instance().log(this, Level.INFO,
        "Starting async graph rebuild (accumulated %d mutations, threshold: %d, index: %s)",
        mutations, getEffectiveMutationsBeforeRebuild(), indexName);

    asyncRebuildThread = new Thread(() -> {
      final boolean acquired;
      try {
        // Acquire a rebuild permit to limit concurrent rebuilds across all indexes (issue #3868).
        // This prevents multiple large graph rebuilds from running simultaneously and exhausting
        // heap memory. Bounded rather than a plain acquire(): REBUILD_SEMAPHORE is JVM-wide with a
        // default of a single permit, so one rebuild that never returns it (its ForkJoinPool workers
        // not responding to shutdownNow()'s interrupt inside a tight JVector compute loop - see
        // releaseBackgroundResources()) would otherwise starve every OTHER vector index's rebuild,
        // process-wide, until restart - not just this index's.
        acquired = REBUILD_SEMAPHORE.tryAcquire(
            GlobalConfiguration.VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS.getValueAsLong(), TimeUnit.MILLISECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        asyncRebuildInProgress = false;
        asyncRebuildThread = null;
        return;
      }
      if (!acquired) {
        // Give up this cycle rather than wait longer: the next mutation-threshold or inactivity trigger
        // (rebuildGraphBeforeSearch()) retries, so nothing is permanently lost, only delayed.
        LogManager.instance().log(this, Level.WARNING,
            "Timed out after %dms waiting for a vector index rebuild permit for index %s; skipping this rebuild "
                + "cycle. Another vector index has been holding the sole JVM-wide REBUILD_SEMAPHORE permit for at "
                + "least that long - if this recurs, that other index's rebuild is likely stuck",
            GlobalConfiguration.VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS.getValueAsLong(), indexName);
        asyncRebuildInProgress = false;
        asyncRebuildThread = null;
        return;
      }
      boolean completed = false;
      try {
        LogManager.instance().log(this, Level.INFO,
            "Acquired rebuild permit for index: %s (available permits: %d)",
            indexName, REBUILD_SEMAPHORE.availablePermits());
        // Measured here, holding the permit, rather than at scheduling time: this is the moment the memory is
        // actually about to be claimed, and any other index's rebuild has by now released whatever it held.
        if (!admitOnlineRebuild())
          return;
        buildOrReuseGraphForAsyncRebuild();
        completed = true;
        LogManager.instance().log(this, Level.INFO,
            "Async graph rebuild completed for index: %s", indexName);
      } catch (final Throwable e) {
        // Throwable, not just Exception|AssertionError: an OutOfMemoryError from a rebuild that no longer fits
        // (issue #6503) is an Error too, and an escaping one would kill this daemon thread past the point where
        // the in-progress flag is cleared, the same way an escaping AssertionError would.
        //
        // Checked by exception type first, not just isInterrupted(): releaseBackgroundResources() cancels
        // the build's ForkJoinTask directly (issue #5872), which unblocks this thread's join() with a
        // CancellationException without necessarily having interrupted it yet - its own rebuildThread.interrupt()
        // call is a separate, later step in that method, so isInterrupted() alone can race false here.
        if (e instanceof CancellationException || Thread.currentThread().isInterrupted()) {
          LogManager.instance().log(this, Level.INFO,
              "Async graph rebuild cancelled for index: %s", indexName);
        } else {
          LogManager.instance().log(this, Level.SEVERE,
              "Error during async graph rebuild for index %s: %s", indexName, e.getMessage());
        }
      } finally {
        REBUILD_SEMAPHORE.release();
        asyncRebuildInProgress = false;
        asyncRebuildThread = null;
      }

      // A rebuild only absorbs the vectors that were already persisted when it started; anything ingested
      // while it ran stays in the RAM-resident delta buffer. Waiting for the next search to notice leaves the
      // graph frozen under sustained ingestion - every new vector then piles up in the delta buffer and every
      // query degrades into a full brute-force scan over it (issue #5391). Chain straight into another rebuild
      // instead. Only a rebuild that ran to completion chains, so a failing one cannot spin, and each chained
      // rebuild subtracts the mutations it snapshotted, so the counter cannot be re-served indefinitely without
      // new writes actually arriving.
      //
      // Deliberately NOT also chained on deltaScanOverBudget() (issue #6797): the build that just completed reset
      // the scan-work counter its amortization half reads, so the condition could only be true here in the race
      // window between that reset and this line - and it SHOULD be false, because a rebuild whose residue nobody
      // has queried yet has not been paid for. The next search picks it up once it has been.
      if (completed && !Thread.currentThread().isInterrupted() && isValid()
          && mutationsSinceSerialize.get() >= getEffectiveMutationsBeforeRebuild())
        startAsyncGraphRebuild();
    }, "VectorIndex-AsyncRebuild-" + indexName);
    asyncRebuildThread.setDaemon(true);
    asyncRebuildThread.start();
  }

  /**
   * Whether {@link #rebuildGraphBeforeSearch()}'s synchronous arm still has a reason to build, re-asked after a
   * wait. The build this thread queued behind publishes a graph and subtracts the mutations it absorbed, so the
   * reason to build is routinely gone by the time this thread is let through.
   */
  private boolean smallGraphRebuildIsDue() {
    if (graphState != GraphState.MUTABLE)
      return false;
    final int mutations = mutationsSinceSerialize.get();
    if (mutations <= 0)
      return false;
    final ImmutableGraphIndex graph = this.graphIndex;
    if (graph == null)
      return true; // nothing to search yet: the first build cannot wait for a threshold
    // A resident graph is rebuilt on the calling thread only once the mutation threshold is reached, like a large one is in the
    // background. Before that the vectors written since the graph was built are searched through the delta buffer, exactly,
    // so a rebuild per search after every write bought nothing but a build under graphBuildLock that every other search of this
    // bucket queued behind. The size is that of the graph of ONE bucket, so a type with many buckets has many such graphs.
    return graph.size() < ASYNC_REBUILD_MIN_GRAPH_SIZE && mutations >= getEffectiveMutationsBeforeRebuild();
  }

  /**
   * Takes ownership of a from-scratch build so that concurrent searches produce one build between them rather
   * than one each, then runs it under the rebuild permit (issue #7814).
   * <p>
   * The ownership has to be explicit because the build cannot be performed under {@link #graphBuildLock}: it
   * queues for a permit, and the permit is always taken before that lock, never after. So the lock is released
   * while the owner queues, and a second search arriving in that window is held here instead of deciding the same
   * build over again. When it is finally let through, the reason to build is re-asked rather than assumed - the
   * build it waited out has usually removed it - which is the same recheck the owner performs once its permit is
   * in hand.
   */
  private void buildGraphFromScratchAsSoleOwner(final WorkGuard guard) {
    lockGraphBuild(guard);
    try {
      awaitPendingSearchRebuild(this::smallGraphRebuildIsDue, guard);
      if (!smallGraphRebuildIsDue())
        return; // the build this thread waited out did the work
      searchRebuildPending = true;
    } finally {
      graphBuildLock.unlock();
    }

    buildGraphForSearch(this::smallGraphRebuildIsDue, false, guard);
  }

  /**
   * Waits out a from-scratch build another search thread has taken ownership of, for as long as this thread would
   * still have a reason to start one of its own. Caller holds {@link #graphBuildLock}, which
   * {@link Condition#await()} releases for the duration.
   * <p>
   * An interrupted waiter must NOT fall through and decide to build: the build it would be deciding on is already
   * in flight on another thread, and at {@code maxConcurrentRebuilds} above 1 there is a second permit for it to
   * take, so both would build the same corpus at once - the doubled cost this protocol exists to prevent. Failing
   * loudly is what the permit wait itself already does for the same interrupt, and it is the only answer here
   * that is neither a duplicate build nor the empty result set a search with no graph returns.
   * <p>
   * A waiter whose statement is terminated or runs out of time fails the same way, for the same reason, and the build
   * it was waiting for runs on (issue #9896). The wait is cut in slices to notice it: a signal could not reach this
   * thread from a terminating one without taking {@link #graphBuildLock}, which a build can hold for minutes.
   */
  private void awaitPendingSearchRebuild(final BooleanSupplier stillNeeded, final WorkGuard guard) {
    while (searchRebuildPending && stillNeeded.getAsBoolean()) {
      try {
        searchRebuildPublished.awaitNanos(guardedWaitSliceNanos(guard));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IndexException(
            "Interrupted while waiting for the graph of vector index '" + indexName + "' to be built", e);
      }
    }
  }

  /**
   * Hands the ownership taken above back, whether the build ran, was abandoned as already done, or threw. The
   * only site that clears {@link #searchRebuildPending}, called by whichever thread performs the build the search
   * decided on: the search itself for an inline one, the thread it handed a large one to otherwise (issue #9896).
   *
   * @param alsoClearPersistedGraphLatch for {@link #ensureGraphAvailable(WorkGuard)}, which owns
   *                                     {@link #persistedGraphUnresolved} across the same span
   */
  private void endSearchRebuildOwnership(final boolean alsoClearPersistedGraphLatch) {
    graphBuildLock.lock();
    try {
      searchRebuildPending = false;
      if (alsoClearPersistedGraphLatch)
        persistedGraphUnresolved = false;
      searchRebuildPublished.signalAll();
    } finally {
      graphBuildLock.unlock();
    }
  }

  /**
   * Performs the from-scratch build a search took ownership of, and hands the ownership back however it ends - the
   * only caller of {@link #endSearchRebuildOwnership(boolean)} for a search-decided build.
   * <p>
   * <b>A build too small to matter runs inline</b> on the search thread, taking no permit (see
   * {@link #buildGraphFromScratchUnderRebuildPermit}): it costs milliseconds, and moving it would cost a thread.
   * <p>
   * <b>Any other build is handed to a thread of its own, and the search waits for it under its guard</b> (issue #9896).
   * The build has to outlive the search that decided on it. It is not that search's work: every search of the index
   * needs it, and the other ones are already waiting for it. And a build abandoned because its search was cancelled
   * would be decided again by the next search, which can be cancelled in its turn - an index whose build takes longer
   * than the command timeout would then never get a graph, each query paying for a slice of the build and throwing it
   * away. The search can only leave while the build runs on if it is not the thread running it, so a cancelled or
   * expired search stops waiting at once - for the permit (ten minutes by default) as much as for the build - while
   * the build completes for everyone else.
   * <p>
   * The search that is not cancelled gets exactly what it got when it built inline: the build's failure is rethrown to
   * it, and a build it no longer needed (the async rebuild published a graph first) is skipped by the same recheck.
   * <p>
   * <b>A thread of its own, not a pool</b> - the same choice {@link #startAsyncGraphRebuild()} makes. At most one is alive
   * per index, since only the search that set {@link #searchRebuildPending} starts one, and what makes a build heavy -
   * its heap - is bounded JVM-wide by the rebuild permit it queues for. A bounded pool would queue a build behind other
   * indexes' builds that are themselves only waiting for the permit, and its caller-runs fallback would put the build
   * back on the search thread, which is what this method exists to avoid. The thread carries no database context or
   * transaction of the search, and needs none: the build reads committed pages and records exactly as the async rebuild
   * does, so a search inside a transaction gets the graph of the committed index, which is the one the index serves.
   *
   * @param stillNeeded                  the search's own reason to build, see
   *                                     {@link #buildGraphFromScratchUnderRebuildPermit}
   * @param alsoClearPersistedGraphLatch see {@link #endSearchRebuildOwnership(boolean)}
   */
  private void buildGraphForSearch(final BooleanSupplier stillNeeded, final boolean alsoClearPersistedGraphLatch,
      final WorkGuard guard) {
    boolean handedOff = false;
    try {
      final int scope = rebuildScopeSize();
      if (scope < ASYNC_REBUILD_MIN_GRAPH_SIZE && chargeSmallRebuildBudget(scope)) {
        try {
          // Asked here too, not only after a permit wait. The caller decided under graphBuildLock and released it
          // before calling, and the async rebuild the inactivity timer dispatches for an index this session has never
          // loaded (issue #6798) can publish a graph inside that window - so the reason to build can be gone even
          // though this thread never waited for anything. One volatile read against a redundant build of the whole
          // corpus.
          if (stillNeeded.getAsBoolean())
            buildGraphFromScratch();
        } finally {
          releaseSmallRebuildBudget(scope);
        }
        return;
      }
      if (scope < ASYNC_REBUILD_MIN_GRAPH_SIZE)
        // Small, but the budget for small builds is already spent: N of them at once ARE the large build the permit
        // exists for (issue #7930), so this one takes the slow path with the rest. Counted separately from
        // searchRebuildsQueuedForPermit, which it is about to bump as well, because the cause is different and so is
        // the remedy: that one says some OTHER index is holding the permit, this one says this database has more
        // small indexes resolving their graphs at once than the budget covers.
        metrics.incrementSmallRebuildsOverBudget();

      final CountDownLatch built = new CountDownLatch(1);
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread builder = new Thread(() -> {
        try {
          buildGraphFromScratchUnderRebuildPermit(scope, stillNeeded);
        } catch (final Throwable t) {
          failure.set(t);
          // The search that started it may have stopped waiting: this is the one place sure to report it. Except for a
          // refusal by the heap gate (issue #11497), which reported itself, once per streak, with everything this line
          // would repeat: logged here as well it would be a WARNING per refused query on a server already short of heap
          if (!(t instanceof VectorGraphBuildRefusedException))
            LogManager.instance().log(this, Level.WARNING, "Graph build of vector index %s, started by a search, failed: %s",
                indexName, t.toString());
        } finally {
          try {
            // A refusal by the heap gate leaves persistedGraphUnresolved SET (issue #11497): the gate refused before the
            // build cleared it, so nothing about the on-disk graph was settled, and the question is still open for the next
            // search. Cleared, it would close the door on ensureGraphAvailable() for a session that wrote before it searched
            // (graphState already MUTABLE): the PQ path, which reaches the build through ensureGraphAvailable() alone, would
            // then answer from the delta buffer only - the incomplete result the refusal exists to avoid
            endSearchRebuildOwnership(alsoClearPersistedGraphLatch && !(failure.get() instanceof VectorGraphBuildRefusedException));
          } finally {
            if (searchBuildThread == Thread.currentThread())
              searchBuildThread = null;
            built.countDown();
          }
        }
      }, "VectorIndex-SearchBuild-" + indexName);
      builder.setDaemon(true);
      searchBuildThread = builder;
      try {
        builder.start();
      } catch (final Throwable e) {
        // No thread to hand the build to (an OutOfMemoryError "unable to create native thread"): the ownership is
        // handed back below, and the next search decides again
        searchBuildThread = null;
        throw e;
      }
      handedOff = true;

      awaitSearchBuild(built, guard);
      final Throwable t = failure.get();
      if (t != null) {
        // Rethrown as it is, so a caller still sees the type the build failed with (an OutOfMemoryError stays one), with
        // this thread's frames attached: the trace itself is the builder thread's
        t.addSuppressed(new IndexException("Rethrown to the search waiting for the graph of vector index '" + indexName + "'"));
        if (t instanceof RuntimeException e)
          throw e;
        if (t instanceof Error e)
          throw e;
        throw new IndexException("Error building the graph of vector index '" + indexName + "'", t);
      }
    } catch (final CancellationException e) {
      // A drop or a close cancels the build through releaseBackgroundResources(), which sets valid = false first (see the
      // catch in buildGraphFromScratchExclusively()): on an invalid index, the index went away under the search. Answered
      // as a search arriving just after the drop is, by the missing index, not as an internal error (issue #11849). Any
      // other cancellation (an interrupted read on an index that is still valid) keeps its type
      if (!isValid())
        throw new CommandSQLParsingException(
            "Vector index '" + indexName + "' was dropped or closed while the search was building its graph", e);
      throw e;
    } finally {
      if (!handedOff)
        endSearchRebuildOwnership(alsoClearPersistedGraphLatch);
    }
  }

  /**
   * Waits for the build {@link #buildGraphForSearch} handed off, in slices that check {@code guard}. Leaving early leaves
   * the build running: that is the point of having handed it off.
   */
  private void awaitSearchBuild(final CountDownLatch built, final WorkGuard guard) {
    try {
      while (!built.await(guardedWaitSliceNanos(guard), TimeUnit.NANOSECONDS)) {
        // the next slice checks the guard again
      }
    } catch (final QueryTerminatedException | TimeoutException | CommandExecutionException e) {
      LogManager.instance().log(this, Level.FINE,
          "A search on vector index %s stopped waiting for the graph build it started (%s); the build goes on in the background",
          indexName, e.getMessage());
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IndexException("Interrupted while waiting for the graph of vector index '" + indexName + "' to be built", e);
    }
  }

  /**
   * Takes {@link #graphBuildLock} for a thread that answers to a statement: a build can hold the lock for the whole
   * corpus, so the wait is cut in slices that check {@code guard} (issue #9896). Uncontended, it is one CAS.
   */
  private void lockGraphBuild(final WorkGuard guard) {
    if (graphBuildLock.tryLock())
      return;
    try {
      while (!graphBuildLock.tryLock(guardedWaitSliceNanos(guard), TimeUnit.NANOSECONDS)) {
        // the next slice checks the guard again
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IndexException("Interrupted while waiting for the graph build lock of vector index '" + indexName + "'", e);
    }
  }

  /**
   * Checks {@code guard}, then answers how long the next park of a guarded wait may last: {@link #GUARDED_WAIT_SLICE_MS},
   * cut to what is left of the deadline so it is never slept through.
   */
  private static long guardedWaitSliceNanos(final WorkGuard guard) {
    guard.check();
    return TimeUnit.MILLISECONDS.toNanos(Math.max(1L, Math.min(GUARDED_WAIT_SLICE_MS, guard.millisToDeadline())));
  }

  /**
   * Runs a from-scratch graph build reached from a SEARCH thread under the same JVM-wide concurrency bound an
   * async rebuild takes, instead of straight past it (issue #7814).
   * <p>
   * {@code VECTOR_INDEX_MAX_CONCURRENT_REBUILDS} exists because concurrent graph builds are what exhaust the heap
   * (issue #3868), but until this method the only builds that honoured it were the ones with a background thread
   * to honour it on: {@link #startAsyncGraphRebuild()} and the inactivity timer's small-graph arm. The build a
   * search falls through to when there is no usable graph on disk took no permit at all - and that is the build
   * that fires for EVERY index of a database at once, on the first query to reach each of them after a reopen.
   * Eight large indexes rebuilding concurrently on eight request threads is the reported failure: the heap pinned
   * at its ceiling, {@link OutOfMemoryError} surfacing in unrelated handlers, and the node restarted under it.
   * <p>
   * <b>It waits for a permit, and is refused only by the heap.</b> {@link #admitOnlineRebuild()}'s deferral is not
   * extended here: a search with no graph does not fail loudly, it answers from the delta buffer alone (see
   * {@code findNeighborsFromVector}'s {@code graphIndex == null} branch), which for a persisted corpus is an
   * incomplete result returned as a complete one, so this build is never quietly skipped. Serializing costs latency
   * and returns the right answer. What the heap gate does instead is {@link #fitSearchBuildToHeap(int)}: reclaim page
   * cache, then run with a smaller build cache, and only when the graph itself cannot fit, FAIL the search with a
   * retryable {@link VectorGraphBuildRefusedException} rather than build on a heap that full (issue #11497) - the
   * build it used to run "anyway" there is what ended in an {@link OutOfMemoryError} that stopped the server.
   * <p>
   * <b>A build too small to matter takes no permit</b>, and does not pay {@link #fitSearchBuildToHeap(int)} either:
   * {@link #buildGraphForSearch} runs it inline and never reaches here. Below {@link #ASYNC_REBUILD_MIN_GRAPH_SIZE} -
   * the same threshold this class already uses to separate a build cheap enough to run inline from one worth a
   * background thread - queueing would trade milliseconds of work for however long the permit holder's rebuild takes,
   * which is the wrong trade for an index that cannot threaten the heap in the first place.
   * <p>
   * <b>But the exemption is bounded in aggregate</b> (issue #7930). "Too small to matter" is a per-build test and
   * says nothing about how many such builds run at once, which is what a database of hundreds of small vector
   * indexes reopening together produces - one per index, on one request thread each. Each exempt build therefore
   * charges its scope against {@link #SMALL_REBUILD_BUDGET_VECTORS} for its duration, and one that no longer fits
   * comes here: N small builds together are the large build the permit exists for, and at that point the queueing
   * this exemption avoids is the right trade after all. Charging the scope rather than counting builds keeps a
   * thousand one-vector indexes free while two near-threshold ones already count.
   * <p>
   * Runs on the thread {@link #buildGraphForSearch} handed the build to, never on the search's own (issue #9896).
   * <p>
   * <b>On timeout it proceeds rather than fails.</b> The bound is
   * {@code VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS}, ten minutes by default, and it exists for a permit holder
   * that is stuck rather than slow - the async path documents the same case. Proceeding without the permit is
   * exactly the pre-issue-#7814 behaviour, so the degraded case is never worse than what it replaces, and it is
   * counted ({@code searchRebuildsWithoutPermit}) and logged at WARNING so it can be told apart from the
   * ordinary case, which is the whole point of bounding it.
   *
   * @param scope       the vectors the build walks, as {@link #rebuildScopeSize()} measured it when it was decided
   * @param stillNeeded the caller's own reason to build, re-asked once the permit is in hand. What the permit was
   *                    being held BY may well have been this index's own async rebuild - the inactivity timer
   *                    dispatches one for an index this session has never loaded (issue #6798) - and rebuilding
   *                    what it just published would pay for the same corpus twice.
   */
  private void buildGraphFromScratchUnderRebuildPermit(final int scope, final BooleanSupplier stillNeeded) {
    boolean acquired = REBUILD_SEMAPHORE.tryAcquire();
    // The wait this thread gave up on, or 0 if it never had to give up. Read past the recheck below, where
    // whether an unpermitted build actually happens is finally known.
    long timedOutMs = 0L;
    try {
      if (!acquired) {
        final long timeoutMs = GlobalConfiguration.VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS.getValueAsLong();
        metrics.incrementSearchRebuildsQueuedForPermit();
        LogManager.instance().log(this, Level.INFO,
            """
                Query on vector index %s needs a graph built over %d vectors and is waiting up to %d ms for one of \
                the %d JVM-wide rebuild permits that %s allows, so this build does not run alongside every other \
                index's rebuild""",
            indexName, scope, timeoutMs, MAX_CONCURRENT_REBUILDS,
            GlobalConfiguration.VECTOR_INDEX_MAX_CONCURRENT_REBUILDS.getKey());
        try {
          acquired = REBUILD_SEMAPHORE.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IndexException(
              "Interrupted while waiting for a rebuild permit for vector index '" + indexName + "'", e);
        }
        if (!acquired)
          timedOutMs = timeoutMs; // gave up; whether that means an unpermitted build is settled past the recheck
      }

      if (!stillNeeded.getAsBoolean())
        return; // Someone built it while this thread queued - most likely whoever was holding the permit.

      // Counted and warned HERE, past the recheck, rather than where the wait gave up. The two are not the same
      // moment: the likeliest holder of the permit this thread waited out is this index's own async rebuild, and
      // that rebuild publishing a graph just as the wait expires is precisely the case the recheck above catches.
      // Counting at the timeout would report an unpermitted build that never ran - and this counter is the signal
      // an operator is meant to read as "some other index has held a permit for at least the timeout", which
      // would send them chasing contention that did not happen.
      if (timedOutMs > 0) {
        metrics.incrementSearchRebuildsWithoutPermit();
        LogManager.instance().log(this, Level.WARNING,
            """
                Timed out after %d ms waiting for a rebuild permit for vector index %s, and a query cannot be \
                answered without the graph, so the build of %d vectors proceeds WITHOUT one. Another vector \
                index has held a permit for at least that long - if this recurs, that index's rebuild is likely \
                stuck, and until it is not, concurrent rebuilds are unbounded again (issue #7814)""",
            timedOutMs, indexName, scope);
      }

      // Measured here, holding the permit, for the reason the async path measures there: this is the moment the memory
      // is about to be claimed, and the build this thread may have queued behind has released what it held by now.
      // Throws when even the smallest build does not fit (issue #11497), with nothing built and the permit returned.
      buildGraphFromScratchWithRetry(null, false, false, fitSearchBuildToHeap(scope));
    } finally {
      if (acquired)
        REBUILD_SEMAPHORE.release();
    }
  }

  /**
   * How many vectors a from-scratch build would walk right now: the live persisted set plus whatever is still
   * only in the delta buffer.
   * <p>
   * Deliberately not {@link #inactivityRebuildScopeSize()}, which answers 0 whenever nothing is persisted next to
   * the index so that a first build is never gated by the "is a rebuild worth it" policy. The question here is
   * the opposite one - how much heap is about to be claimed - and a reopened index with half a million vectors
   * and no graph file beside them is the most expensive build there is, not a free one.
   * <p>
   * {@code size()} rather than {@code getActiveCount()}, for the reason {@link #inactivityRebuildScopeSize()}
   * gives: on this backend a resident location IS a live vector, and {@code size()} is O(1) where the popcount
   * walks every allocated chunk.
   * <p>
   * Summed as a {@code long} and saturated rather than added as two {@code int}s. Only an index of more than two
   * billion vectors could overflow, which is not reachable today, but the direction the overflow takes is what
   * makes the guard worth its two lines: a wrapped sum reads as negative, a negative scope reads as "too small to
   * bother queueing", and the build that skipped the permit would be the largest one this class can produce -
   * exactly the case the permit exists for.
   */
  private int rebuildScopeSize() {
    final long scope = (long) Math.max(vectorIndex().size(), 0) + Math.max(deltaVectors.size(), 0);
    return (int) Math.min(scope, Integer.MAX_VALUE);
  }

  /**
   * Reserves {@code vectors} of the process-wide budget for permit-exempt graph builds, or refuses when the total
   * already in flight would exceed {@link #SMALL_REBUILD_BUDGET_VECTORS} (issue #7930). Every successful charge is
   * paired with exactly one {@link #releaseSmallRebuildBudget(int)} in a {@code finally}.
   * <p>
   * A scope of 0 - an index with nothing to build - is always admitted: it consumes nothing, and sending it to
   * queue for a permit would be pure latency for no work.
   * <p>
   * Package-private, and static, because it is the bound itself rather than one index's view of it: the budget is
   * JVM-wide, exactly like {@code REBUILD_SEMAPHORE}, and a test that pins the admission rule has to be able to
   * spend it without contriving concurrent builds to do so.
   */
  static boolean chargeSmallRebuildBudget(final int vectors) {
    long current = SMALL_REBUILD_VECTORS_IN_FLIGHT.get();
    while (true) {
      final long next = current + vectors;
      if (next > SMALL_REBUILD_BUDGET_VECTORS)
        return false;
      final long witness = SMALL_REBUILD_VECTORS_IN_FLIGHT.compareAndExchange(current, next);
      if (witness == current)
        return true;
      current = witness;
    }
  }

  /** Returns a charge taken by {@link #chargeSmallRebuildBudget(int)}. Never called for a refused charge. */
  static void releaseSmallRebuildBudget(final int vectors) {
    SMALL_REBUILD_VECTORS_IN_FLIGHT.addAndGet(-vectors);
  }

  /** How much of the permit-exempt build budget is currently reserved, JVM-wide. */
  static long smallRebuildVectorsInFlight() {
    return SMALL_REBUILD_VECTORS_IN_FLIGHT.get();
  }

  /** The whole budget, so a test can spend exactly it without restating how it is derived. */
  static long smallRebuildBudgetVectors() {
    return SMALL_REBUILD_BUDGET_VECTORS;
  }

  /**
   * The heap gate of a from-scratch build a SEARCH decided on: fits the build to the heap that
   * {@code VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT} allows it, giving up evictable page cache and then build cache to get
   * there, and refuses it when even that is not enough (issue #11497).
   * <p>
   * The estimate is the OFFLINE one: the caller has no resident graph to keep alive while it builds - that is why it is
   * building - so charging the online path's extra term would ask for heap nobody is holding. In order:
   * <ol>
   *   <li><b>It fits as it is.</b> Built with the cache {@link #computeGraphBuildCacheCapacity(int)} sizes.</li>
   *   <li><b>It fits once page cache is given up</b> (issue #7814). Exactly as much is reclaimed as closes the gap,
   *   before the build allocates: the pages are strongly referenced, so no collection would take them on its behalf.</li>
   *   <li><b>It fits with a smaller build cache.</b> The cache is the one term of the estimate the build can do without:
   *   a vector it does not hold is read back from the pages it is stored in, which costs time, while the graph being built
   *   has to be held whole. So the cache is cut down to what fits beside the graph - never below the
   *   {@link ArcadePageVectorValues#DEFAULT_CACHE_SIZE} floor {@link #computeGraphBuildCacheCapacity(int)} itself applies,
   *   or the corpus if that is smaller - and the page cache gives up what that smaller build still needs. Counted
   *   ({@code searchRebuildsWithReducedCache}).</li>
   *   <li><b>Nothing fits: the search is refused</b> with a {@link VectorGraphBuildRefusedException}, and nothing is built
   *   or reclaimed. This used to log "It is built anyway" and build, and on a heap whose live set was at 95% of the
   *   ceiling that build ended in an {@link OutOfMemoryError}, thrown on whichever thread allocated next, that stopped every
   *   database of the server. The refusal costs this one query instead, with an error that says why and is retryable.
   *   Counted ({@code searchRebuildsRefusedForMemory}), and logged once per streak.</li>
   * </ol>
   * <b>Why a refusal and not the delta scan.</b> Issue #7814 decided this path must never decline, because the search
   * methods answer a missing graph from the delta buffer, which for a corpus already persisted is an incomplete result
   * returned as a complete one. That still holds, and it is why this throws rather than returning. What #7814 weighed the
   * refusal against was a slower answer; past the point where the gate says the build does not fit, the alternative is an
   * {@link OutOfMemoryError}, and a defined failure of one query is the better trade against that. The retry is the query
   * itself: no later trigger is needed, because the next search that reaches the missing graph asks the gate again.
   * <p>
   * Setting {@code VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT} to 0 disables the gate, as it does for the online path, and the
   * build then runs with its full cache whatever the heap reads.
   *
   * @param nodes how many vectors the build will walk, from {@link #rebuildScopeSize()}
   *
   * @return the most vectors the build cache may hold, for
   * {@link #buildGraphFromScratchWithRetry(GraphBuildCallback, boolean, boolean, int)}, or 0 for no cap
   *
   * @throws VectorGraphBuildRefusedException when the build does not fit even with the smallest cache it may run with
   */
  private int fitSearchBuildToHeap(final int nodes) {
    final long pinnedAvailable = pinnedAvailableHeapForTest;
    final long pinnedReclaimable = pinnedReclaimableCacheForTest;
    final PageManager pageManager = getDatabase().getPageManager();
    return fitSearchBuildToHeap(nodes, pinnedAvailable >= 0L ? pinnedAvailable : VectorHeapBudget.availableHeapBytes(),
        pinnedReclaimable >= 0L ? pinnedReclaimable : pageManager != null ? pageManager.getReadCacheRAM() : 0L);
  }

  /**
   * {@link #fitSearchBuildToHeap(int)} against supplied heap figures, so a test can drive the shapes of issue #11497 - a
   * build of 150,000 vectors at 768 dimensions against a few hundred MB of heap - without a heap that size. Nothing is
   * reclaimed from the page cache when {@code reclaimableCacheBytes} is 0.
   *
   * @param availableHeapReading  what {@link VectorHeapBudget#availableHeapBytes()} would have answered; the database's
   *                              search caches' plan is taken off it ({@link #availableHeapNetOfSearchCaches(long)})
   * @param reclaimableCacheBytes what {@code PageManager.getReadCacheRAM()} would have answered
   */
  int fitSearchBuildToHeap(final int nodes, final long availableHeapReading, final long reclaimableCacheBytes) {
    // The search caches' plan is not heap the build may take (issue #12511), here as in computeGraphBuildCacheCapacity()
    final long availableHeap = availableHeapNetOfSearchCaches(availableHeapReading);
    final int percent = getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT);
    // The nodes test is defence in depth rather than a live branch: the only caller reaches this after its own scope
    // check, so nothing under ASYNC_REBUILD_MIN_GRAPH_SIZE arrives here today. It stands because every term below is
    // derived from it, and a future caller passing 0 would otherwise be judged against an estimate of nothing.
    if (percent <= 0 || nodes <= 0)
      return admitSearchBuild(0); // gate disabled by configuration, or nothing to build: a build gets through all the same

    final int dimensions = metadata.dimensions;
    final int fullCache = computeGraphBuildCacheCapacity(nodes);
    final long fullEstimate = VectorHeapBudget.estimateRebuildHeapBytes(nodes, dimensions, fullCache, false);
    final long fullReclaimNeeded = VectorHeapBudget.reclaimNeededFor(fullEstimate, percent, availableHeap,
        reclaimableCacheBytes);
    if (fullReclaimNeeded == 0L)
      return admitSearchBuild(0); // it already fits

    // The smallest cache the build may run with: the floor computeGraphBuildCacheCapacity() applies whatever the heap
    // percent says, or the whole of what it asked for when that is less (a small corpus, an explicit cache size)
    final int floorCache = Math.min(fullCache, ArcadePageVectorValues.DEFAULT_CACHE_SIZE);
    final int cache = fullReclaimNeeded > 0L ? fullCache :
        (int) Math.min(fullCache, VectorHeapBudget.largestBuildCacheThatFits(nodes, dimensions, percent, availableHeap,
            reclaimableCacheBytes));
    if (cache < floorCache)
      throw refuseSearchBuild(nodes, floorCache, percent, availableHeap, reclaimableCacheBytes);

    final long estimate = cache == fullCache ? fullEstimate :
        VectorHeapBudget.estimateRebuildHeapBytes(nodes, dimensions, cache, false);
    final long reclaimNeeded = VectorHeapBudget.reclaimNeededFor(estimate, percent, availableHeap, reclaimableCacheBytes);
    final PageManager pageManager = getDatabase().getPageManager();
    int admittedCache = cache;
    long freed = 0L;
    if (reclaimNeeded > 0L && pageManager != null) {
      freed = pageManager.reclaimReadCacheRAM(reclaimNeeded);
      if (freed < reclaimNeeded) {
        // The cache was smaller by the time it was asked than when it was measured a moment earlier: it is a process-wide
        // LRU, and another database's build or plain eviction can take pages from it in between. The build is then judged
        // again against what the reclaim actually delivered, never run on heap it was not given (the WARNING that used to
        // say "proceeds anyway" here is gone with the build it announced)
        admittedCache = (int) Math.min(cache, VectorHeapBudget.largestBuildCacheThatFits(nodes, dimensions, percent,
            availableHeap, freed));
        if (admittedCache < floorCache)
          throw refuseSearchBuild(nodes, floorCache, percent, availableHeap, freed);
      }
    }

    final long admittedEstimate = admittedCache == fullCache ? fullEstimate :
        VectorHeapBudget.estimateRebuildHeapBytes(nodes, dimensions, admittedCache, false);
    if (freed > 0L)
      LogManager.instance().log(this, Level.INFO,
          """
              Freed %d MB of the %d MB page read cache so the graph build of vector index %s (about %d MB for %d \
              vectors) fits the %d MB of available heap that %s allows it. Those pages are read back from disk on \
              demand, and the cache is process-wide, so some of them may belong to another database""",
          freed / (1024 * 1024), reclaimableCacheBytes / (1024 * 1024), indexName, admittedEstimate / (1024 * 1024), nodes,
          availableHeap / (1024 * 1024), GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey());

    if (admittedCache >= fullCache)
      return admitSearchBuild(0);

    metrics.incrementSearchRebuildsWithReducedCache();
    LogManager.instance().log(this, Level.INFO,
        """
            The graph build of vector index %s over %d vectors does not fit the heap that %s allows it with a build \
            cache of %d vectors (about %d MB in all), so it runs with a cache of %d vectors (about %d MB in all) and \
            reads the rest of its vectors back from the pages: slower, with the same graph""",
        indexName, nodes, GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), fullCache,
        fullEstimate / (1024 * 1024), admittedCache, admittedEstimate / (1024 * 1024));
    return admitSearchBuild(admittedCache);
  }

  /** A search-decided build got through the heap gate: the next refusal starts a new streak, worth its own WARNING. */
  private int admitSearchBuild(final int buildCacheCapacityCap) {
    searchBuildRefusalLogged = false;
    return buildCacheCapacityCap;
  }

  /**
   * Counts and reports the refusal of a search-decided build that does not fit the heap (issue #11497), and builds the
   * exception the search fails with. The message names the estimate, the heap it was judged against and the setting
   * involved, since it is what the client of the refused query gets to read.
   *
   * @param reclaimableBytes the page cache the build was judged with: what could be given up, or what a short reclaim
   *                         actually gave up
   */
  private VectorGraphBuildRefusedException refuseSearchBuild(final int nodes, final int floorCache, final int percent,
      final long availableHeap, final long reclaimableBytes) {
    metrics.incrementSearchRebuildsRefusedForMemory();
    final long smallestEstimate = VectorHeapBudget.estimateRebuildHeapBytes(nodes, metadata.dimensions, floorCache, false);
    final long reclaimable = Math.max(0L, reclaimableBytes);
    final long budget = VectorHeapBudget.budgetBytes(percent, Math.max(0L, availableHeap) + reclaimable);
    final String message = String.format(Locale.ENGLISH, """
            The query needs the graph of vector index '%s' built over %d vectors, which needs about %d MB of heap even with \
            its build cache cut to %d vectors, and that does not fit the %d MB that %s=%d allows it of the %d MB of heap \
            currently available plus the %d MB of page cache that could be given up. The graph is not built, so that the \
            JVM does not run out of memory building it: retry once the heap has room, give the JVM more heap, or persist \
            the graph (REBUILD INDEX) so that no query has to build it""",
        indexName, nodes, smallestEstimate / (1024 * 1024), floorCache, budget / (1024 * 1024),
        GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), percent, availableHeap / (1024 * 1024),
        reclaimable / (1024 * 1024));
    final Level level = searchBuildRefusalLogged ? Level.FINE : Level.WARNING;
    searchBuildRefusalLogged = true;
    LogManager.instance().log(this, level,
        "%s (issue #11497: counted in searchRebuildsRefusedForMemory, further refusals are logged at FINE until a build gets "
            + "through)", message);
    return new VectorGraphBuildRefusedException(message);
  }

  /**
   * Decides whether an ONLINE rebuild - one that keeps the old graph resident so searches keep working - is going
   * to fit the heap that is actually available, and declines the cycle when it will not (issue #6503).
   * <p>
   * There was no such gate before: {@code REBUILD_SEMAPHORE} bounds how many rebuilds run at once, which is not
   * the same question, and nothing else consulted memory at all. A rebuild that did not fit was simply attempted,
   * and died with an {@link OutOfMemoryError}. Declining costs a longer delta scan per query until the next
   * trigger retries; dying costs the rebuild, and used to cost the manifest's integrity with it.
   * <p>
   * Only the online path is gated. A first build, a rebuild on close, {@code REBUILD INDEX} and
   * {@code COMPACT INDEX} are lifecycle- or operator-driven, have no later trigger to retry them, and in the
   * close case have already released the old graph - declining one of those would turn "slower" into "never".
   * That reasoning is why issue #7814 did NOT extend this deferral to the build a search falls through to, whose
   * caller answers an incomplete result from the delta buffer without a graph. That build has its own gate,
   * {@link #fitSearchBuildToHeap(int)}, under the concurrency bound of {@code REBUILD_SEMAPHORE}: it reclaims page
   * cache, then shrinks its build cache, and when the graph itself does not fit it fails the query loudly instead of
   * deferring quietly (issue #11497) - the query is its own retry.
   * <p>
   * <b>What issue #7184 changed, on both sides of the comparison.</b> A deferral costs every subsequent query a
   * linear scan of a delta buffer that keeps growing, and nothing else bounds that scan, so a gate that refuses a
   * rebuild which would in fact have fitted is not the conservative choice - it is the unbounded one. Two readings
   * were producing exactly that at 10M vectors in a 24 GB heap, at every attempt. The COST side charged a second
   * full on-heap graph for the graph kept resident, which a reopened session does not have: it serves an
   * {@code OnDiskGraphIndex} whose topology lives in pages, so that term is now measured
   * ({@code ramBytesUsed()}) instead of assumed. The HEAP side counted ArcadeDB's own page read cache as occupied -
   * true - without saying it is evictable; the gate now asks how much of it must be given up and gives that up
   * before admitting, rather than counting it as free and hoping.
   * <p>
   * <b>Two indexes do not normally race each other through this gate</b>, which is why the reclaimable figure can be
   * read as a plain snapshot: {@link #startAsyncGraphRebuild()}'s thread calls this while HOLDING the JVM-wide
   * {@code REBUILD_SEMAPHORE} permit, so at its default of one permit no other index is inside this method deciding
   * against the same process-wide page cache. Widen that semaphore and two rebuilds could each be admitted on bytes
   * only one of them gets - which is what the "did the cache actually give up what it was asked for" check below
   * exists for, and past that the {@link OutOfMemoryError} handler and the deferral cooldown.
   * <p>
   * Package-private so tests can drive the decision directly rather than through a background thread.
   *
   * @return true to proceed with the rebuild
   */
  boolean admitOnlineRebuild() {
    final PageManager pageManager = getDatabase().getPageManager();
    return admitOnlineRebuild(VectorHeapBudget.availableHeapBytes(),
        pageManager != null ? pageManager.getReadCacheRAM() : 0L,
        VectorHeapBudget.lastCollectionEndMillis() >= graphPublishedAtMs);
  }

  /**
   * {@link #admitOnlineRebuild()} against pinned heap figures, so a test can drive the 24 GB shape of issue #7260
   * without a 24 GB fixture. Nothing is reclaimed from the page cache when {@code reclaimableCacheBytes} is 0.
   *
   * @param availableHeapReading  what {@link VectorHeapBudget#availableHeapBytes()} would have answered; the database's
   *                              search caches' plan is taken off it ({@link #availableHeapNetOfSearchCaches(long)})
   * @param reclaimableCacheBytes what {@code PageManager.getReadCacheRAM()} would have answered
   * @param heapReadingCountsResident whether a tenured-pool collection ended after the resident graph was
   *                                  published, i.e. whether {@code availableHeap} can have counted it as live
   */
  boolean admitOnlineRebuild(final long availableHeapReading, final long reclaimableCacheBytes,
      final boolean heapReadingCountsResident) {
    // The search caches' plan is not heap the rebuild may take (issue #12511), here as in computeGraphBuildCacheCapacity()
    final long availableHeap = availableHeapNetOfSearchCaches(availableHeapReading);
    final int percent = getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT);
    if (percent <= 0)
      return true; // gate disabled by configuration

    final ImmutableGraphIndex resident = graphIndex;
    if (resident == null)
      return true; // nothing built yet: this is a first build in all but name, and must not be declined

    final long nodes = Math.max(resident.getIdUpperBound(), vectorIndex().getActiveCount());
    final long buildCacheCapacity = computeGraphBuildCacheCapacity((int) Math.min(nodes, Integer.MAX_VALUE / 2));

    // What the graph being kept resident actually costs, asked of the graph rather than assumed (issue #7184). A
    // reopened session serves an OnDiskGraphIndex, whose topology is in pages: charging it a second full on-heap
    // graph is how a rebuild the close path would run unconditionally came to be refused at every attempt.
    final long residentGraphBytes = residentGraphHeapBytes(resident);
    final long estimate = VectorHeapBudget.estimateOnlineRebuildHeapBytes(nodes, metadata.dimensions,
        buildCacheCapacity, residentGraphBytes, resident.getIdUpperBound(), resident instanceof OnHeapGraphIndex,
        metadata.neighborOverflowFactor);

    // The page read cache is heap the last collection counted as live and that the engine can hand back on demand,
    // so the gate asks how much of it has to go rather than pretending the heap is already free (issue #7184).
    final PageManager pageManager = getDatabase().getPageManager();
    final long reclaimable = reclaimableCacheBytes;
    final long reclaimNeeded = VectorHeapBudget.reclaimNeededFor(estimate, percent, availableHeap, reclaimable);

    if (reclaimNeeded == 0L)
      return true;

    if (reclaimNeeded > 0L) {
      // Admitted BECAUSE the cache counts as reclaimable, so reclaim it now, before the build allocates: the pages
      // are strongly referenced and no collection would have taken them on the build's behalf. They are read back
      // from disk as they are needed again, which is a cost paid in I/O by whoever touches them - against a rebuild
      // that stops every query paying a linear delta scan.
      final long freed = pageManager.reclaimReadCacheRAM(reclaimNeeded);
      if (freed >= reclaimNeeded) {
        LogManager.instance().log(this, Level.INFO,
            "Freed %d MB of the %d MB page read cache so the graph rebuild of vector index %s (about %d MB for %d "
                + "nodes) fits the %d MB of available heap that %s allows it. Those pages are read back from disk on "
                + "demand, and the cache is process-wide, so some of them may belong to another database",
            freed / (1024 * 1024), reclaimable / (1024 * 1024), indexName, estimate / (1024 * 1024), nodes,
            availableHeap / (1024 * 1024), GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey());
        return true;
      }

      // The cache was smaller by the time it was asked than when it was measured a moment earlier - it shrank on its
      // own, or something else reclaimed from the same process-wide LRU first. The admission was conditional on
      // getting those bytes, so not getting them means declining, not proceeding and relying on the
      // OutOfMemoryError handler this gate exists to keep out of the picture.
      LogManager.instance().log(this, Level.INFO,
          "The page read cache of index %s gave up %d MB of the %d MB the graph rebuild needed, so the rebuild is "
              + "not admitted as it stands rather than attempted on heap it was not actually given",
          indexName, freed / (1024 * 1024), reclaimNeeded / (1024 * 1024));
    }

    // Issue #7260: keeping the resident graph ON the heap is what does not fit, and the gate used to stop there.
    // Once the buffered writes of a long first rebuild outgrow what a heap of about twice the graph can hold
    // beside a second one, that refusal repeats at every later trigger, and the delta scan it was protecting
    // searches from grows without bound. The same graph is on disk: swap it in and price the build again.
    if (admitByDemotingResidentGraph(resident, nodes, buildCacheCapacity, availableHeap, reclaimableCacheBytes,
        percent, heapReadingCountsResident))
      return true;

    metrics.incrementRebuildsDeferredForMemory();
    // Start the cooldown BEFORE logging, so the timestamp is set no matter what the log call does.
    lastRebuildDeferralMs = System.currentTimeMillis();
    final Level deferralLevel = rebuildDeferralStreak.getAndIncrement() == 0 ? Level.WARNING : Level.FINE;
    LogManager.instance().log(this, deferralLevel,
        "Deferring the graph rebuild of vector index %s: it needs about %d MB (%d nodes, plus the %d MB the graph "
            + "it replaces costs to keep resident so searches keep working) against %d MB of the %d MB currently "
            + "available heap that %s allows it, and the %d MB of evictable page cache that could be given up does "
            + "not close the gap. The %d pending vectors stay searchable through the delta scan, and the next "
            + "mutation or inactivity trigger retries - but until one fits, every query pays that scan. Give the JVM "
            + "more heap, lower %s, or set %s to 0 to attempt the rebuild regardless",
        indexName, estimate / (1024 * 1024), nodes, residentGraphBytes / (1024 * 1024),
        VectorHeapBudget.budgetBytes(percent) / (1024 * 1024), availableHeap / (1024 * 1024),
        GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), reclaimable / (1024 * 1024),
        mutationsSinceSerialize.get(),
        GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT.getKey(),
        GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey());
    return false;
  }

  /**
   * The fallback admission of issue #7260: swaps the resident on-heap graph for its persisted on-disk twin and
   * admits the rebuild when it fits with only the twin kept, instead of deferring.
   * <p>
   * The twin is the graph a build persisted right after publishing it, so its ordinals are the ones
   * {@link #ordinalToVectorId} already describes and nothing else changes hands - the same swap the persist step
   * makes for {@code storeVectorsInGraph}, only later. {@link #persistedGraphSource} is what proves the resident
   * graph IS the persisted one; without it (the persist failed, or a later build replaced it) there is no
   * certified twin and the answer is no. Searches keep working throughout, reading the topology from pages at the
   * cost of a page access per visited node until the rebuild publishes its replacement, which is the latency price
   * of the "searches read the old graph from pages while the new one builds" mode the issue asks for.
   * <p>
   * Nothing is changed unless the rebuild is admitted: the twin is loaded and measured on the side, and a build
   * that would not fit even with it leaves the on-heap graph, and the searches that depend on it, alone.
   * <p>
   * The heap reading is a post-collection one and still counts the on-heap graph until a collection runs after the
   * swap, so the graph's own bytes are credited to it for this decision.
   */
  private boolean admitByDemotingResidentGraph(final ImmutableGraphIndex resident, final long nodes,
      final long buildCacheCapacity, final long availableHeap, final long reclaimableCacheBytes, final int percent,
      final boolean heapReadingCountsResident) {
    if (!(resident instanceof OnHeapGraphIndex) || resident != persistedGraphSource)
      return false;

    final LSMVectorIndexGraphFile gf = graphFile;
    if (gf == null || !gf.hasPersistedGraph())
      return false;
    if (graphIndex != resident)
      return false; // cheap early exit, before anything is loaded or reclaimed; re-checked under the lock below

    OnDiskGraphIndex twin = null;
    try {
      twin = gf.loadGraph();
      // A cheap sanity check only: that the twin IS this graph is guaranteed by persistedGraphSource's identity.
      if (twin == null || twin.getIdUpperBound() != resident.getIdUpperBound())
        return false;

      final long onHeapBytes = residentGraphHeapBytes(resident);
      final long twinBytes = residentGraphHeapBytes(twin);
      final long estimate = VectorHeapBudget.estimateOnlineRebuildHeapBytes(nodes, metadata.dimensions,
          buildCacheCapacity, onHeapBytes, resident.getIdUpperBound(), true, metadata.neighborOverflowFactor,
          twinBytes);
      // The post-collection reading counts the on-heap graph only if a collection ended after it was published.
      // When none did, crediting its bytes would count them twice and admit a build that may not fit, so no credit
      // is given: the estimate then has to fit on its own, which only the twin's smaller footprint can change. The
      // credit is also capped at the heap ceiling, so it can never promise more than -Xmx holds.
      final long creditedHeap = heapReadingCountsResident ?
          Math.min(availableHeap + onHeapBytes, VectorHeapBudget.maxHeapBytes()) : availableHeap;
      final long reclaimNeeded = VectorHeapBudget.reclaimNeededFor(estimate, percent, creditedHeap,
          reclaimableCacheBytes);
      if (reclaimNeeded < 0L)
        return false;

      if (reclaimNeeded > 0L) {
        final PageManager pageManager = getDatabase().getPageManager();
        if (pageManager == null || pageManager.reclaimReadCacheRAM(reclaimNeeded) < reclaimNeeded)
          return false;
      }

      lock.writeLock().lock();
      try {
        if (graphIndex != resident)
          return false; // a build published another graph meanwhile: this decision was about the one it replaced
        // Nothing mutates a published graph in place (graphIndex is only ever assigned a whole new graph, and
        // deletes are answered by LiveVectorBitsFilter and the orphan set, not by editing the graph), so the twin
        // is the same graph and ordinalToVectorId and graphUnreachableOrdinals stay valid untouched. Searchers
        // already checked out keep the old graph until they return and are then dropped by the pool's identity
        // check, exactly as when a build publishes.
        // The twin is never closed on replacement, like every OnDiskGraphIndex this index has published (a
        // reopened session, the storeVectorsInGraph reload): it reads through the page manager and holds no file
        // handle or other resource that outlives the garbage collector's reach.
        graphIndex = twin;
        persistedGraphSource = null;
        demotionFailureLogged = false;
        rebuildDeferralStreak.set(0); // admitted: a later deferral is a new problem, worth its own WARNING
        releasePooledSearchers();
      } finally {
        lock.writeLock().unlock();
      }
      twin = null; // published: owned by the index now

      metrics.incrementResidentGraphDemotions();
      LogManager.instance().log(this, Level.INFO,
          "Vector index %s keeps its graph on disk while it rebuilds: %d nodes did not fit beside the %d MB "
              + "the on-heap graph occupies, and with that graph counted as freed (%d MB of heap that %s allows "
              + "it) the build fits next to the persisted copy (%d MB on the heap), with about %d MB for the "
              + "build. Searches read the topology from pages until a "
              + "rebuild publishes its replacement; if this one fails the next trigger retries it against the "
              + "much smaller on-disk graph (issue #7260)",
          indexName, nodes, onHeapBytes / (1024 * 1024), VectorHeapBudget.budgetBytes(percent, creditedHeap) / (1024 * 1024),
          GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), twinBytes / (1024 * 1024),
          estimate / (1024 * 1024));
      return true;
    } catch (final Exception e) {
      // One WARNING per index: a persistent load failure would otherwise repeat at every trigger.
      final Level level = demotionFailureLogged ? Level.FINE : Level.WARNING;
      demotionFailureLogged = true;
      LogManager.instance().log(this, level,
          "Could not swap the graph of vector index %s for its persisted copy to make room for a rebuild: %s",
          indexName, e.getMessage());
      return false;
    } finally {
      if (twin != null)
        try {
          twin.close();
        } catch (final Exception e) {
          // already declining; a close failure of a never-published graph changes nothing
        }
    }
  }

  /**
   * What the resident graph costs to keep on the heap, from the graph itself. Every {@code ImmutableGraphIndex} is
   * {@code Accountable}; a future implementation that refuses the question falls back to the flat per-node estimate
   * this method exists to replace, so a throwing {@code ramBytesUsed()} costs accuracy rather than a rebuild.
   */
  private long residentGraphHeapBytes(final ImmutableGraphIndex resident) {
    try {
      return Math.max(0L, resident.ramBytesUsed());
    } catch (final Exception | LinkageError e) {
      LogManager.instance().log(this, Level.FINE,
          "Could not measure the resident graph of index %s (%s): falling back to the per-node estimate", indexName,
          e.getMessage());
      return VectorHeapBudget.estimateGraphBytes(resident.getIdUpperBound());
    }
  }

  /**
   * Whether an online rebuild declined for lack of heap is still within its retry cooldown (issue #6503).
   * <p>
   * The cooldown exists because a deferral leaves its own trigger intact: {@code mutationsSinceSerialize} is only
   * decremented by a build that actually ran, so the moment the deferred cycle ends the condition
   * {@link #rebuildGraphBeforeSearch()} tests is true again - and that method runs on every query. Without a
   * cooldown a large, heap-constrained index spawns a rebuild thread, acquires and releases the JVM-wide permit
   * and logs a WARNING once per search, adding thread churn and contention exactly when memory is already tight.
   * <p>
   * Nothing is lost by waiting: the pending vectors stay searchable through the delta scan throughout, which is
   * what a deferral costs in the first place.
   *
   * @return true when another attempt must be skipped for now
   */
  private boolean isCoolingDownFromRebuildDeferral() {
    final long deferredAt = lastRebuildDeferralMs;
    if (deferredAt == 0L)
      return false; // nothing has been deferred yet

    final long cooldownMs = getDatabase().getConfiguration()
        .getValueAsLong(GlobalConfiguration.VECTOR_INDEX_REBUILD_DEFERRAL_COOLDOWN_MS);
    if (cooldownMs <= 0)
      return false; // cooldown disabled: retry on the next trigger, as before

    final long elapsed = System.currentTimeMillis() - deferredAt;
    // A backwards clock step would otherwise park the index for as long as the step lasted: treat any negative
    // elapsed time as "the cooldown is over" rather than trusting the arithmetic.
    if (elapsed < 0 || elapsed >= cooldownMs)
      return false;

    LogManager.instance().log(this, Level.FINE,
        "Skipping the rebuild trigger for vector index %s: still %d ms into the %d ms cooldown from the last "
            + "rebuild deferred for lack of heap", indexName, elapsed, cooldownMs);
    return true;
  }

  /**
   * Load vector location metadata from LSM-style pages.
   * Only reads metadata (page location, RID, deleted flag), NOT the actual vector data.
   * This dramatically reduces memory usage and speeds up loading.
   * Reads from all pages, later entries override earlier ones (LSM merge-on-read).
   */
  private void loadVectorsFromPages() {
    try {
      // NOTE: All metadata (dimensions, similarityFunction, maxConnections, beamWidth) comes from schema JSON
      // via applyMetadataFromSchema(). Pages contain only vector data, no metadata.

      LogManager.instance()
          .log(this, Level.FINE, "loadVectorsFromPages START: index=%s, totalPages=%d, vectorIndexSizeBefore=%d",
              null, indexName,
              getTotalPages(), residentLocations.size());

      int entriesRead = 0;

      // Load from compacted sub-index first (if it exists)
      if (compactedSubIndex != null) {
        final int compactedEntries = loadVectorsFromFile(compactedSubIndex.getFileId(),
            compactedSubIndex.getTotalPages(), true);
        entriesRead += compactedEntries;
        LogManager.instance()
            .log(this, Level.INFO, "Loaded %d entries from compacted sub-index (fileId=%d)", null, compactedEntries,
                compactedSubIndex.getFileId());
      }

      // Load from mutable index (always present)
      final int mutableEntries = loadVectorsFromFile(getFileId(), getTotalPages(), false);
      entriesRead += mutableEntries;

      // Compute nextId from the maximum vector ID found across both files. Tombstoned ids are not resident
      // (issue #5516) but they were still handed out, so the location index's own high-water mark - which every
      // addOrUpdate advances, tombstones included - is what guarantees an id is never reused.
      syncNextIdWithResidentLocations();

      LogManager.instance().log(this, Level.FINE,
          "loadVectorsFromPages DONE: Loaded " + residentLocations.size() + " vector locations (" + entriesRead
              + " total entries) for index: " + indexName + ", nextId=" + nextId.get() + ", fileId=" + getFileId() +
              ", totalPages="
              + getTotalPages() + (compactedSubIndex != null ?
              ", compactedFileId=" + compactedSubIndex.getFileId() + ", compactedPages=" + compactedSubIndex.getTotalPages() :
              ""));

      // Reset page tracking after loading from disk
      currentInsertPageNum = -1;

      // NOTE: Do NOT call initializeGraphIndex() here - it would cause infinite recursion
      // because buildGraphFromScratch() calls loadVectorsFromPages()
      // Graph initialization is handled separately by the constructor and ensureGraphAvailable()

    } catch (final Exception e) {
      // A parse that threw partway may already have inserted entries, and materializeLocations() swallows this
      // failure while still marking the (one-attempt) materialisation done. Leaving nextId at 0 on top of those
      // entries is exactly what allocateVectorId() exists to prevent: the next put() would hand out 0, 1, 2... and
      // addOrUpdate would supersede live vectors. Advance the allocator over whatever was actually read before
      // propagating the failure (issue #6762).
      syncNextIdWithResidentLocations();
      LogManager.instance().log(this, Level.SEVERE, "Error loading vectors from pages", e);
      throw new IndexException("Error loading vectors from pages", e);
    }
  }

  /**
   * Points {@link #nextId} past every id the location index has ever handed out.
   * <p>
   * Tombstoned ids are not resident (issue #5516) but they were still allocated, so the location index's own
   * high-water mark - which every {@code addOrUpdate} advances, tombstones included - is the other half of the
   * bound.
   */
  private void syncNextIdWithResidentLocations() {
    final int maxVectorId = residentLocations.getAllVectorIds().max().orElse(-1);
    nextId.set(Math.max(maxVectorId + 1, residentLocations.getNextId()));
  }

  /**
   * Load vector location metadata from a specific file's pages.
   * Uses LSMVectorIndexPageParser to parse page entries.
   *
   * @param fileId      The file ID to load from
   * @param totalPages  The number of pages in that file
   * @param isCompacted True if loading from compacted file, false if from mutable file
   *
   * @return Number of entries read
   */
  private int loadVectorsFromFile(final int fileId, final int totalPages, final boolean isCompacted) {
    LogManager.instance().log(this, Level.FINE,
        "loadVectorsFromFile: fileId=%d, totalPages=%d, isCompacted=%s", fileId, totalPages, isCompacted);

    final int[] pagesCutShort = { 0 };
    final int entriesRead = LSMVectorIndexPageParser.parsePages(getDatabase(), fileId, totalPages, getPageSize(),
        isCompacted, false,
        entry -> residentLocations.addOrUpdate(entry.vectorId, entry.isCompacted, entry.absoluteFileOffset, entry.rid,
            entry.deleted), pagesCutShort);
    if (pagesCutShort[0] > 0)
      markLocationLoadIncomplete(pagesCutShort[0] + " page(s) of file " + fileId + " could not be read to the end");

    LogManager.instance().log(this, Level.FINE,
        "loadVectorsFromFile DONE: fileId=%d, entriesRead=%d", fileId, entriesRead);

    return entriesRead;
  }

  /**
   * Persist a single vector and add its location to the vectorIndex.
   * Used during put() operations.
   */
  private void persistVectorWithLocation(final int id, final RID rid, final float[] vector) {
    try {
      // Quantize vector if quantization is enabled
      final VectorQuantizationMetadata qmeta = (VectorQuantizationMetadata) quantizeVector(vector);

      // Calculate variable entry size for this specific entry
      final int vectorIdSize = Binary.getNumberSpace(id);
      final int bucketIdSize = Binary.getNumberSpace(rid.getBucketId());
      final int positionSize = Binary.getNumberSpace(rid.getPosition());
      int entrySize = vectorIdSize + positionSize + bucketIdSize + 1; // +1 for deleted byte
      entrySize += 1; // +1 for quantization type flag (ALWAYS written, even if NONE)

      // Add size for quantized vector data if quantization is enabled
      if (qmeta != null) {
        if (qmeta.getType() == VectorQuantizationType.INT8) {
          final VectorQuantizationMetadata.Int8QuantizationMetadata int8meta =
              (VectorQuantizationMetadata.Int8QuantizationMetadata) qmeta;
          entrySize += 4; // vector length (int)
          entrySize += int8meta.quantized.length; // quantized bytes
          entrySize += 8; // min + max (2 floats)
        } else if (qmeta.getType() == VectorQuantizationType.BINARY) {
          final VectorQuantizationMetadata.BinaryQuantizationMetadata binmeta =
              (VectorQuantizationMetadata.BinaryQuantizationMetadata) qmeta;
          entrySize += 4; // original length (int)
          entrySize += binmeta.packed.length; // packed bytes
          entrySize += 4; // median (float)
        }
      }

      // CRITICAL FIX: Use tracked page number to handle transaction-local pages correctly
      // Initialize from persisted pages only if not set (-1)
      int lastPageNum = currentInsertPageNum;
      if (lastPageNum < 0) {
        // First insert in this session - initialize from persisted pages
        lastPageNum = getTotalPages() - 1;
        if (lastPageNum < 0) {
          lastPageNum = 0;
          createNewVectorDataPage(lastPageNum);
        }
        currentInsertPageNum = lastPageNum;
      }

      // Get current page
      MutablePage currentPage = getDatabase().getTransaction()
          .getPageToModify(new PageId(getDatabase(), getFileId(), lastPageNum), getPageSize(), false);

      // Read page header using MutablePage methods (accounts for PAGE_HEADER_SIZE automatically)
      int offsetFreeContent = currentPage.readInt(OFFSET_FREE_CONTENT);
      int numberOfEntries = currentPage.readInt(OFFSET_NUM_ENTRIES);

      // Validate offsetFreeContent is sane (detect old-format or corrupted pages)
      if (offsetFreeContent < HEADER_BASE_SIZE || offsetFreeContent > currentPage.getMaxContentSize()) {
        // Old format page or corrupted, create new page
        LogManager.instance()
            .log(this, Level.WARNING, "Invalid offsetFreeContent=%d in page %d (expected range: %d-%d), creating new page",
                offsetFreeContent, lastPageNum, HEADER_BASE_SIZE, currentPage.getMaxContentSize());
        currentPage.writeByte(OFFSET_MUTABLE, (byte) 0);
        lastPageNum++;
        currentInsertPageNum = lastPageNum; // Track the new page number
        currentPage = createNewVectorDataPage(lastPageNum);
        offsetFreeContent = currentPage.readInt(OFFSET_FREE_CONTENT);
        numberOfEntries = 0;
      }

      // Calculate space needed (no pointer table - just header + sequential entries)
      final int availableSpace = currentPage.getMaxContentSize() - offsetFreeContent;

      if (availableSpace < entrySize) {
        // Page is full, mark it as immutable before creating a new page
        currentPage.writeByte(OFFSET_MUTABLE, (byte) 0); // mutable = 0

        lastPageNum++;
        currentInsertPageNum = lastPageNum; // Track the new page number
        currentPage = createNewVectorDataPage(lastPageNum);
        offsetFreeContent = currentPage.readInt(OFFSET_FREE_CONTENT);
        numberOfEntries = 0;
      }

      // Calculate absolute file offset for this entry
      final long pageStartOffset = (long) lastPageNum * getPageSize();
      final long entryFileOffset = pageStartOffset + BasePage.PAGE_HEADER_SIZE + offsetFreeContent;

      // Write entry sequentially using variable-sized encoding
      int bytesWritten = 0;
      bytesWritten += currentPage.writeNumber(offsetFreeContent + bytesWritten, id);
      bytesWritten += currentPage.writeNumber(offsetFreeContent + bytesWritten, rid.getBucketId());
      bytesWritten += currentPage.writeNumber(offsetFreeContent + bytesWritten, rid.getPosition());
      bytesWritten += currentPage.writeByte(offsetFreeContent + bytesWritten, (byte) 0); // not deleted

      // CRITICAL FIX: Always write quantization type byte, even if NONE
      // This ensures readVectorFromOffset() can always read a consistent format
      final VectorQuantizationType quantType = qmeta != null ? qmeta.getType() : VectorQuantizationType.NONE;
      final byte quantOrdinal = (byte) quantType.ordinal();
      bytesWritten += currentPage.writeByte(offsetFreeContent + bytesWritten, quantOrdinal);

      // Write quantized vector data if quantization is enabled
      if (qmeta != null) {

        if (qmeta.getType() == VectorQuantizationType.INT8) {
          final VectorQuantizationMetadata.Int8QuantizationMetadata int8meta =
              (VectorQuantizationMetadata.Int8QuantizationMetadata) qmeta;

          // Write vector length
          bytesWritten += currentPage.writeInt(offsetFreeContent + bytesWritten, int8meta.quantized.length);

          // Write quantized bytes (bulk array write for performance)
          currentPage.writeByteArray(offsetFreeContent + bytesWritten, int8meta.quantized);
          bytesWritten += int8meta.quantized.length;

          // Write min and max
          bytesWritten += currentPage.writeInt(offsetFreeContent + bytesWritten, Float.floatToIntBits(int8meta.min));
          bytesWritten += currentPage.writeInt(offsetFreeContent + bytesWritten, Float.floatToIntBits(int8meta.max));

        } else if (qmeta.getType() == VectorQuantizationType.BINARY) {
          final VectorQuantizationMetadata.BinaryQuantizationMetadata binmeta =
              (VectorQuantizationMetadata.BinaryQuantizationMetadata) qmeta;

          // Write original length
          bytesWritten += currentPage.writeInt(offsetFreeContent + bytesWritten, binmeta.originalLength);

          // Write packed bytes (bulk array write for performance)
          currentPage.writeByteArray(offsetFreeContent + bytesWritten, binmeta.packed);
          bytesWritten += binmeta.packed.length;

          // Write median
          bytesWritten += currentPage.writeInt(offsetFreeContent + bytesWritten, Float.floatToIntBits(binmeta.median));
        }
      }

      // Update page header
      numberOfEntries++;
      offsetFreeContent += bytesWritten;
      currentPage.writeInt(OFFSET_FREE_CONTENT, offsetFreeContent);
      currentPage.writeInt(OFFSET_NUM_ENTRIES, numberOfEntries);

      // Add location to vectorIndex with absolute file offset (isCompacted=false for mutable file)
      vectorIndex().addOrUpdate(id, false, entryFileOffset, rid, false);

    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error persisting vector with location", e);
      throw new IndexException("Error persisting vector with location", e);
    }
  }

  /**
   * Persist deletion tombstones for deleted vectors.
   * Writes deleted entries to pages so they persist across restarts (LSM style).
   *
   * @param deletedIds The ids just tombstoned, all belonging to {@code rid}
   * @param rid        The RID the tombstoned ids point to. Passed in because the locations are released as soon as
   *                   they are tombstoned (issue #5516), so it can no longer be read back from the location index.
   */
  private void persistDeletionTombstones(final List<Integer> deletedIds, final RID rid) {
    try {
      if (deletedIds.isEmpty())
        return;

      // Use tracked page number to handle transaction-local pages correctly
      int lastPageNum = currentInsertPageNum;
      if (lastPageNum < 0) {
        // First operation in this session - initialize from persisted pages
        lastPageNum = getTotalPages() - 1;
        if (lastPageNum < 0) {
          lastPageNum = 0;
          createNewVectorDataPage(lastPageNum);
        }
        currentInsertPageNum = lastPageNum;
      }

      // Append deletion tombstones to pages
      for (final Integer vectorId : deletedIds) {
        // Calculate variable entry size for this specific entry
        final int vectorIdSize = Binary.getNumberSpace(vectorId);
        final int bucketIdSize = Binary.getNumberSpace(rid.getBucketId());
        final int positionSize = Binary.getNumberSpace(rid.getPosition());
        // FIX #3722: Include +1 for quantization type byte to match the format expected by
        // LSMVectorIndexPageParser.parsePages() which always calls skipQuantizationData()
        final int entrySize = vectorIdSize + positionSize + bucketIdSize + 1 + 1; // +1 deleted byte +1 quantType byte

        // Get current page
        MutablePage currentPage = getDatabase().getTransaction()
            .getPageToModify(new PageId(getDatabase(), getFileId(), lastPageNum), getPageSize(), false);

        // Read page header (accounts for PAGE_HEADER_SIZE automatically)
        int offsetFreeContent = currentPage.readInt(OFFSET_FREE_CONTENT);
        int numberOfEntries = currentPage.readInt(OFFSET_NUM_ENTRIES);

        // Validate offsetFreeContent is sane (detect old-format or corrupted pages)
        if (offsetFreeContent < HEADER_BASE_SIZE || offsetFreeContent > currentPage.getMaxContentSize()) {
          // Old format page or corrupted, create new page
          LogManager.instance()
              .log(this, Level.WARNING, "Invalid offsetFreeContent=%d in page %d (expected range: %d-%d), creating new page",
                  offsetFreeContent, lastPageNum, HEADER_BASE_SIZE, currentPage.getMaxContentSize());
          currentPage.writeByte(OFFSET_MUTABLE, (byte) 0);
          lastPageNum++;
          currentInsertPageNum = lastPageNum; // Track the new page number
          currentPage = createNewVectorDataPage(lastPageNum);
          offsetFreeContent = currentPage.readInt(OFFSET_FREE_CONTENT);
          numberOfEntries = 0;
        }

        // Calculate space needed (no pointer table - just header + sequential entries)
        final int availableSpace = currentPage.getMaxContentSize() - offsetFreeContent;

        if (availableSpace < entrySize) {
          // Page is full, mark it as immutable before creating a new page
          currentPage.writeByte(OFFSET_MUTABLE, (byte) 0);

          lastPageNum++;
          currentInsertPageNum = lastPageNum; // Track the new page number
          currentPage = createNewVectorDataPage(lastPageNum);
          offsetFreeContent = currentPage.readInt(OFFSET_FREE_CONTENT);
          numberOfEntries = 0;
        }

        // Write deletion tombstone sequentially using variable-sized encoding
        int bytesWritten = 0;
        bytesWritten += currentPage.writeNumber(offsetFreeContent + bytesWritten, vectorId);
        bytesWritten += currentPage.writeNumber(offsetFreeContent + bytesWritten, rid.getBucketId());
        bytesWritten += currentPage.writeNumber(offsetFreeContent + bytesWritten, rid.getPosition());
        bytesWritten += currentPage.writeByte(offsetFreeContent + bytesWritten, (byte) 1); // Mark as deleted
        // FIX #3722: Write quantization type byte (NONE for tombstones) to match the entry format
        // expected by LSMVectorIndexPageParser.skipQuantizationData(). Without this byte, the parser
        // reads into the next entry's data, corrupting all subsequent entries on the same page.
        bytesWritten += currentPage.writeByte(offsetFreeContent + bytesWritten, (byte) VectorQuantizationType.NONE.ordinal());

        // Update page header
        numberOfEntries++;
        offsetFreeContent += bytesWritten;

        currentPage.writeInt(OFFSET_FREE_CONTENT, offsetFreeContent);
        currentPage.writeInt(OFFSET_NUM_ENTRIES, numberOfEntries);
      }

    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error persisting deletion tombstones", e);
      throw new IndexException("Error persisting deletion tombstones", e);
    }
  }

  // ========== QUANTIZATION HELPER METHODS ==========

  /**
   * Quantizes a float vector according to the index's quantization type.
   * Returns a QuantizationResult containing the quantized data and metadata needed for dequantization.
   *
   * @param vector The float vector to quantize
   *
   * @return Quantization result with quantized bytes and metadata, or null if quantization is NONE
   */
  private Object quantizeVector(final float[] vector) {
    if (metadata.quantizationType == VectorQuantizationType.NONE)
      return null; // No quantization

    if (metadata.quantizationType == VectorQuantizationType.PRODUCT)
      return null; // PQ is handled separately via LSMVectorIndexPQFile, not in page storage

    if (metadata.quantizationType == VectorQuantizationType.INT8)
      return quantizeToInt8(vector);

    if (metadata.quantizationType == VectorQuantizationType.BINARY)
      return quantizeToBinary(vector);

    throw new IndexException("Unsupported quantization type: " + metadata.quantizationType);
  }

  /**
   * Quantizes a float vector to INT8 using min-max scaling.
   * Algorithm extracted from SQLFunctionVectorQuantizeInt8.
   *
   * @param vector The float vector to quantize
   *
   * @return Int8QuantizationMetadata containing quantized bytes and min/max values
   */
  private VectorQuantizationMetadata.Int8QuantizationMetadata quantizeToInt8(final float[] vector) {
    // Find min and max
    float min = vector[0];
    float max = vector[0];
    for (final float value : vector) {
      if (value < min)
        min = value;
      if (value > max)
        max = value;
    }

    // Quantize to int8 [-128, 127]
    final byte[] quantized = new byte[vector.length];
    if (min == max) {
      // All values are the same
      for (int i = 0; i < vector.length; i++) {
        quantized[i] = 0;
      }
    } else {
      final float range = max - min;
      for (int i = 0; i < vector.length; i++) {
        final float normalized = (vector[i] - min) / range; // [0, 1]
        final int scaled = Math.round(normalized * 255.0f); // [0, 255]
        final byte shifted = (byte) (scaled - 128); // [-128, 127]
        quantized[i] = shifted;
      }
    }

    return new VectorQuantizationMetadata.Int8QuantizationMetadata(quantized, min, max);
  }

  /**
   * Quantizes a float vector to BINARY using median threshold.
   * Algorithm extracted from SQLFunctionVectorQuantizeBinary.
   *
   * @param vector The float vector to quantize
   *
   * @return BinaryQuantizationMetadata containing packed bits and median value
   */
  private VectorQuantizationMetadata.BinaryQuantizationMetadata quantizeToBinary(final float[] vector) {
    // Calculate median
    final float median = VectorUtils.median(vector);

    // Quantize to binary
    final int byteCount = (vector.length + 7) / 8; // Round up to nearest byte
    final byte[] packed = new byte[byteCount];

    for (int i = 0; i < vector.length; i++) {
      if (vector[i] >= median) {
        // Set bit to 1
        final int byteIndex = i / 8;
        final int bitIndex = i % 8;
        packed[byteIndex] |= 1 << bitIndex;
      }
    }

    // All bits set is how a CONSTANT vector (the all-zero one included) is stored. A vector that is not constant but
    // sits on its minimum for at least half of its components (median == minimum, e.g. [0, 0, 0, 5]) would collide with
    // it and read back as the origin, so its minimum components are put below the median instead.
    float min = vector[0];
    float max = vector[0];
    for (final float v : vector) {
      min = Math.min(min, v);
      max = Math.max(max, v);
    }
    if (min != max && median == min) {
      for (int i = 0; i < vector.length; i++)
        if (vector[i] == min)
          packed[i / 8] &= ~(1 << (i % 8));
    }

    return new VectorQuantizationMetadata.BinaryQuantizationMetadata(packed, median, vector.length);
  }

  /**
   * Dequantizes a quantized vector back to float array.
   * Algorithm extracted from SQLFunctionVectorDequantizeInt8 and similar.
   *
   * @param quantized The quantized byte array
   * @param qmeta     The quantization metadata containing min/max or median
   *
   * @return The dequantized float vector
   */
  private float[] dequantizeVector(final byte[] quantized, final VectorQuantizationMetadata qmeta) {
    if (qmeta == null || qmeta.getType() == VectorQuantizationType.NONE)
      throw new IndexException("Cannot dequantize: no quantization metadata");

    if (qmeta.getType() == VectorQuantizationType.INT8)
      return dequantizeFromInt8(quantized, (VectorQuantizationMetadata.Int8QuantizationMetadata) qmeta);

    if (qmeta.getType() == VectorQuantizationType.BINARY)
      return dequantizeFromBinary(quantized, (VectorQuantizationMetadata.BinaryQuantizationMetadata) qmeta);

    throw new IndexException("Unsupported quantization type: " + qmeta.getType());
  }

  /**
   * Dequantizes an INT8 quantized vector back to float array.
   * Algorithm extracted from SQLFunctionVectorDequantizeInt8.
   *
   * @param quantized The quantized byte array
   * @param qmeta     The INT8 quantization metadata with min/max
   *
   * @return The dequantized float vector
   */
  private float[] dequantizeFromInt8(final byte[] quantized,
      final VectorQuantizationMetadata.Int8QuantizationMetadata qmeta) {
    final float[] result = new float[quantized.length];
    // The one definition of the reconstruction, shared with the graph build's quantized rows (issue #10543)
    QuantizedBuildVectors.dequantizeInt8(quantized, 0, quantized.length, qmeta.min, qmeta.max, result);
    return result;
  }

  /**
   * Dequantizes a BINARY quantized vector back to float array.
   * Unpacks bits and converts back to float values using the median threshold.
   *
   * @param packed The packed binary data
   * @param qmeta  The BINARY quantization metadata with median
   *
   * @return The dequantized float vector
   */
  private float[] dequantizeFromBinary(final byte[] packed,
      final VectorQuantizationMetadata.BinaryQuantizationMetadata qmeta) {
    final float[] result = new float[qmeta.originalLength];
    // One bit per dimension says "at or above the vector's own median" or "below it", i.e. the SIGN of the component
    // once the vector is centred on its median. The reconstruction is that sign at unit norm, so scoring it with
    // COSINE is a Hamming distance over the bits (cos = 1 - 2 * hamming / dimensions) and with EUCLIDEAN or DOT_PRODUCT
    // it ranks the same way. Reconstructing as `bit ? median : 0` instead lost the sign of any data centred on zero
    // and placed a record on the far side of the sphere from its own vector (issue #8960). The one definition of it is
    // shared with the graph build's quantized rows (issue #10543).
    QuantizedBuildVectors.dequantizeBinary(packed, 0, qmeta.originalLength, qmeta.median, result);
    return result;
  }

  /**
   * Appends one entry to the delta buffer, dropping its payload when the buffer's heap budget cannot afford to
   * keep it (issue #7357), and charging the accounting for what it actually kept.
   * <b>The caller must hold {@link #lock}'s write lock</b>, which is what makes the read-then-increment below
   * safe: every path that queues an entry already holds it, and every path that drains the buffer takes it too.
   * <p>
   * The single door in, and the single place the budget is applied. It was briefly two - a {@code
   * retainDeltaPayload()} consulted by {@code put()}/{@code putBatch()} before constructing the entry, plus this
   * counting the result - and the split had a hole in it (PR #7360 review): {@link #readDeltaEntriesFor} builds
   * entries with full payloads for the two paths that RE-QUEUE vectors rather than write them, the stale prefix's
   * gap ({@link #reuseStalePrefixGraph}) and the unreachable-ordinal re-queue, and neither went past the gate. The
   * gap is "everything written since the persisted graph was built", which on a session reopened after an
   * interrupted load is the whole load - so the one arrival that most needed the bound was the one exempt from it.
   * A budget enforced at the door cannot be walked around by a producer added later.
   * <p>
   * Declining is always safe and never loses a vector: every entry reaching here has its vector on disk already -
   * {@code put()} persists before it queues, and a re-queued entry was read off the pages to begin with - so
   * {@link #deltaVectorOf} can read it again. The cost of declining is a page read per scored entry per query,
   * which is why the budget is heap-relative rather than a flat count: an index whose whole buffer fits keeps
   * behaving exactly as it did before this existed.
   *
   * @param entry the entry to append
   */
  private void queueDeltaEntry(final DeltaVectorEntry entry) {
    // Asserted rather than merely documented: the invariant is invisible from the call site, and a future caller
    // that appends without the lock would not fail here - it would corrupt the accounting quietly, which is the
    // kind of bug this counter exists to prevent (PR #7360 review).
    //
    // An assertion and not a hard check because this runs once per written record, and because the audience for it
    // is the test suite rather than production: Surefire sets enableAssertions by default, so every `mvn test` run
    // of this repository executes with -ea and a caller added without the lock trips here before it can ship. A
    // production JVM without -ea would not, which is the accepted trade - the alternative is a lock-state read on
    // the hot path of every insert, to guard against a mistake that only a code change can introduce.
    assert lock.isWriteLockedByCurrentThread() : "queueDeltaEntry() without the write lock";

    // A vector this index cannot score stays out of the buffer as the graph build leaves it out of the graph (issue #11635): the
    // float cosine scores a squared norm below 2^-63 as -Infinity, so the vector would be the nearest to every query
    if (entry.vector != null && isUnscorable(entry.vector))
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
   * <b>The caller must hold {@link #lock}'s write lock.</b>
   */
  private boolean admitDeltaPayload() {
    final DeltaPayloadBudget budget = deltaPayloadBudget();
    if (deltaResidentPayloads.get() >= budget.ownLimit)
      return false;
    return deltaPayloadAccount.tryCharge(deltaPayloadLedger(), VectorHeapBudget.bytesPerCachedVector(metadata.dimensions),
        budget.sharedBytes);
  }

  /**
   * Records that {@code payloads} buffered payloads were added (positive) or left (negative) without going through
   * {@link #queueDeltaEntry}, and charges the shared ledger accordingly. Unconditional: an entry put back was
   * admitted before, and one that left frees its room. <b>The caller must hold {@link #lock}'s write lock.</b>
   */
  private void deltaResidentPayloadsChanged(final int payloads) {
    chargeDeltaResidentPayloads(deltaResidentPayloads.addAndGet(payloads));
  }

  /**
   * Recomputes {@link #deltaResidentPayloads} from the buffer, after a rebuild has replaced it wholesale.
   * <b>The caller must hold {@link #lock}'s write lock.</b>
   */
  private void recountDeltaResidentPayloads() {
    assert lock.isWriteLockedByCurrentThread() : "recountDeltaResidentPayloads() without the write lock";
    int resident = 0;
    for (final DeltaVectorEntry e : deltaVectors)
      if (e.vector != null)
        resident++;
    deltaResidentPayloads.set(resident);
    chargeDeltaResidentPayloads(resident);
  }

  private void chargeDeltaResidentPayloads(final int resident) {
    deltaPayloadAccount.set(deltaPayloadLedger(), resident * VectorHeapBudget.bytesPerCachedVector(metadata.dimensions));
  }

  /** The ledger the vector indexes of this index's database charge their buffered payloads to (issue #12379). */
  private VectorDeltaPayloadLedger deltaPayloadLedger() {
    // Not through getSchema(), which refuses a closed or fenced database: a rebuild that finishes while the database
    // closes still recounts its buffer, and the statistics are read after the close
    return ((LocalDatabase) mutable.getDatabase().getEmbedded()).getVectorDeltaPayloadLedger();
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
      return Math.max(0L, availableHeap - searchCachesPlannedBytes() - graphBuildCachesPlannedBytes(true));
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
   * denominator {@link #computeGraphBuildCacheCapacity} uses.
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
    final ContextConfiguration configuration = mutable.getDatabase().getConfiguration();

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
  private int deltaPayloadCapacity() {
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
        / VectorHeapBudget.bytesPerCachedVector(metadata.dimensions);
    return (int) Math.min(affordable, Math.min(budget.ownLimit, Integer.MAX_VALUE / 2));
  }

  /**
   * The vector of a buffered entry: the payload it carries, or a read of the pages it was persisted to when the
   * heap budget declined to keep one (issue #7357).
   *
   * @param entry the buffered entry to resolve
   *
   * @return the vector, or {@code null} when it can no longer be read back - the entry must then be skipped
   */
  private VectorFloat<?> deltaVectorOf(final DeltaVectorEntry entry) {
    final VectorFloat<?> cached = entry.vector;
    if (cached != null)
      return cached;

    // A row of the caller's own transaction whose payload the overlay's budget declined (issue #7967). It has no
    // vector id yet - one is minted at commit replay - so there is nothing on the pages to read: the vector is in
    // the record this transaction saved, which is where readRecordVectorArray goes and where the row's key came
    // from in the first place.
    final float[] raw = entry.vectorId == TransactionVectorOverlay.PENDING_VECTOR_ID ?
        readRecordVectorArray(entry.rid) :
        readPersistedVectorArray(entry.vectorId);
    return raw == null ? null : vts.createFloatVector(raw);
  }

  /**
   * Reads a record's indexed vector straight from the record, by RID (issue #7967).
   * <p>
   * The document branch of {@link #readPersistedVectorArray}, reached by RID instead of by vector id, for the one
   * caller that has a RID and no id to resolve it from: a row this transaction has queued but not yet committed.
   * Inside that transaction the lookup answers with the value the transaction wrote, which is the value its queued
   * key carries - that is what makes the read-back exact rather than merely close.
   *
   * @return the vector, or {@code null} when the record is gone, carries no vector, or carries an unusable one
   */
  private float[] readRecordVectorArray(final RID rid) {
    if (rid == null)
      return null;
    final StoredVectorReader reader = storedVectorReader();
    return getDatabase().executeInReadLock(() -> readRecordVectorArray(reader, rid, null));
  }

  /**
   * {@link #readRecordVectorArray(RID)} through {@code reader}, for a caller that reads many records under the database read
   * lock it already holds: the rerank of a quantized search (issue #11298).
   *
   * @param scratch receives the vector when it is read in place, so a caller that scores one vector at a time allocates nothing
   *                per record; {@code null} for a new array
   *
   * @return the vector, which may be {@code scratch} or an array the record owns (never to be modified), or {@code null}
   * when the record is gone, carries no vector, or carries an unusable one
   */
  private float[] readRecordVectorArray(final StoredVectorReader reader, final RID rid, final float[] scratch) {
    try {
      // Same validity rule as readPersistedVectorArray: a vector of the wrong arity, or an all-zero one, is not
      // something this index can score against and must be skipped rather than scored as if it were at the origin.
      return reader.read(rid, scratch);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE,
          "Could not read back the stored vector of %s for index '%s': %s", rid, indexName, e.getMessage());
    }
    return null;
  }

  /**
   * A reader of the vectors this index's records store under {@code propertyName}, for the calling thread (issue #11298): one
   * per search or build, reused for every vector it reads.
   */
  StoredVectorReader storedVectorReader(final String propertyName, final int dimensions) {
    return new StoredVectorReader(getDatabase(), propertyName, dimensions, metadata.encoding,
        metadata.similarityFunction != VectorSimilarityFunction.EUCLIDEAN);
  }

  /**
   * The vector the record at {@code rid} stores, read by {@code reader} where the record lies on its page, or {@code null}
   * when it cannot be read there and the caller must read the record (issue #11298): see
   * {@link StoredVectorReader#readInPlaceOnly(RID)}. Never the calling transaction's own write, which is left to the record
   * layer.
   */
  float[] readStoredVectorInPlace(final StoredVectorReader reader, final RID rid) {
    return getDatabase().executeInReadLock(() -> reader.readInPlaceOnly(rid));
  }

  /** A reader of the vectors this index's records store, for one thread (issue #11298). */
  private StoredVectorReader storedVectorReader() {
    return storedVectorReader(vectorPropertyName(), metadata.dimensions);
  }

  /**
   * The name of the property these vectors are indexed on.
   * <p>
   * Six places resolved this inline with the same expression, and the seventh - {@link #readPersistedVectorArray}
   * as first written - defaulted to {@code null} instead of {@code "vector"} and so gave up on the document lookup
   * for an index whose metadata carries no property names (PR #7360 review). That is not a hypothetical state:
   * indexes migrated from older metadata reach here with an empty list, and for those the new shared read-back
   * would have dropped from search results a vector every other path in this class still finds. One expression,
   * one default.
   *
   * @return the property name, never {@code null}
   */
  private String vectorPropertyName() {
    return metadata.propertyNames != null && !metadata.propertyNames.isEmpty() ?
        metadata.propertyNames.getFirst() : "vector";
  }

  /**
   * Reads a live vector back from where it was persisted, by vector id rather than by file offset.
   * <p>
   * The vector of every indexed record is on disk before anything on the heap is allowed to forget it: an
   * inline-quantized index holds it in its own pages, and a document-backed one in the source record. This is the
   * single place that knows both, so a caller that dropped an on-heap copy has one way to get it back rather than
   * two nearly-identical ones - {@link ArcadePageVectorValues} re-reads an evicted ordinal through it (issue
   * #3144) and the delta scan reads back an entry whose payload the buffer's heap budget declined to keep (issue
   * #7357).
   * <p>
   * Validated here rather than by each caller, because an unusable read has exactly one right answer everywhere:
   * a vector of the wrong arity, or an all-zero one (which is what a torn or never-written region reads back as),
   * is not a vector this index can score against and must be skipped, not scored as if it were at the origin.
   *
   * @param vectorId the live vector id to read
   *
   * @return the vector, or {@code null} when the id is no longer live or the payload cannot be read back
   */
  float[] readPersistedVectorArray(final int vectorId) {
    final VectorLocationIndex locations = vectorIndex();
    if (locations == null)
      return null;

    // One lookup, one word: nothing is materialized for an id that turns out not to be live (issue #5588).
    final long offsetAndFlag = locations.getOffsetAndFlag(vectorId);
    if (offsetAndFlag == VectorLocationIndex.ABSENT)
      return null;

    try {
      // Quantized pages first (INT8/BINARY); returns null when the index stores no vector of its own.
      float[] vector = readVectorFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag),
          VectorLocationIndex.isCompactedOf(offsetAndFlag));

      if (vector == null) {
        final RID rid = locations.getRid(vectorId);
        if (rid == null)
          return null;
        // Read where the record lies on its page when it can be (issue #11298), through the record layer otherwise
        final StoredVectorReader reader = storedVectorReader();
        try {
          vector = getDatabase().executeInReadLock(() -> reader.read(rid, null));
        } catch (final IllegalArgumentException e) {
          // WARNING, not FINE: an index whose vectors cannot be read back is silently losing rows from searches.
          LogManager.instance().log(this, Level.WARNING,
              "Vector property '%s' has an unsupported type (RID=%s, vectorId=%d): %s",
              vectorPropertyName(), rid, vectorId, e.getMessage());
          return null;
        }
      }

      if (vector != null && vector.length == metadata.dimensions && !isUnscorable(vector))
        return vector;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE,
          "Could not read back vector id=%d of index '%s': %s", vectorId, indexName, e.getMessage());
    }
    return null;
  }

  /**
   * Reads a quantized vector from a file offset and dequantizes it.
   * This method reads the quantized vector data stored in index pages and converts it back to float[].
   *
   * @param fileOffset  The absolute file offset where the vector entry starts
   * @param isCompacted Whether to read from compacted or mutable file
   *
   * @return The dequantized float vector, or null if quantization is disabled or vector not found
   */
  protected float[] readVectorFromOffset(final long fileOffset, final boolean isCompacted) {
    try {
      // If no quantization is enabled, return null (caller should fetch from document)
      if (metadata.quantizationType == VectorQuantizationType.NONE)
        return null;

      // Calculate page number and offset within page
      final int pageSize = getPageSize();
      final int pageNum = (int) (fileOffset / pageSize);
      // NOTE: BasePage read methods automatically add PAGE_HEADER_SIZE, so we don't subtract it here
      final int offsetInPage = (int) (fileOffset % pageSize);

      // CRITICAL: BasePage.read methods automatically add PAGE_HEADER_SIZE to the index,
      // so we need to pass the offset relative to the start of the page CONTENT (after header)
      final int contentOffset = offsetInPage - BasePage.PAGE_HEADER_SIZE;

      // Get the appropriate file ID
      final int fileId = isCompacted ? compactedSubIndex.getFileId() : getFileId();

      // Read the page
      final BasePage page = getDatabase().getPageManager()
          .getImmutablePage(new PageId(getDatabase(), fileId, pageNum), getPageSize(), false, false);

      try {
        // Skip over the entry header (vectorId, bucketId, position, deleted flag)
        // These are variable-sized, so we need to read and skip them
        // NOTE: All positions here are relative to page content (after PAGE_HEADER_SIZE)
        int pos = contentOffset;

        // Read and skip vectorId
        pos += page.readNumberSize(pos);
        // Read and skip bucketId
        pos += page.readNumberSize(pos);
        // Read and skip position
        pos += page.readNumberSize(pos);
        // Skip deleted flag
        pos += 1;

        // Read quantization type flag
        final byte quantTypeOrdinal = page.readByte(pos);
        pos += 1;

        // Validate quantization type ordinal before converting to enum
        if (quantTypeOrdinal < 0 || quantTypeOrdinal >= VectorQuantizationType.values().length)
          return null;

        final VectorQuantizationType quantType = VectorQuantizationType.values()[quantTypeOrdinal];

        if (quantType == VectorQuantizationType.INT8) {
          // Read vector length
          final int vectorLength = page.readInt(pos);
          pos += 4;

          // Read quantized bytes (bulk array read for performance)
          final byte[] quantized = new byte[vectorLength];
          page.readByteArray(pos, quantized, 0, vectorLength);
          pos += vectorLength;

          // Read min and max
          final float min = Float.intBitsToFloat(page.readInt(pos));
          pos += 4;
          final float max = Float.intBitsToFloat(page.readInt(pos));

          // Dequantize
          final VectorQuantizationMetadata.Int8QuantizationMetadata qmeta =
              new VectorQuantizationMetadata.Int8QuantizationMetadata(
                  quantized, min, max);
          return dequantizeFromInt8(quantized, qmeta);

        } else if (quantType == VectorQuantizationType.BINARY) {
          // Read original length
          final int originalLength = page.readInt(pos);
          pos += 4;

          // Read packed bytes (bulk array read for performance)
          final int byteCount = (originalLength + 7) / 8;
          final byte[] packed = new byte[byteCount];
          page.readByteArray(pos, packed, 0, byteCount);
          pos += byteCount;

          // Read median
          final float median = Float.intBitsToFloat(page.readInt(pos));

          // Dequantize
          final VectorQuantizationMetadata.BinaryQuantizationMetadata qmeta =
              new VectorQuantizationMetadata.BinaryQuantizationMetadata(
                  packed, median, originalLength);
          return dequantizeFromBinary(packed, qmeta);
        }

        // quantType is NONE - return null (caller should fetch from document)
        return null;

      } finally {
        // BasePage is managed by PageManager, no explicit close needed
      }

    } catch (final Exception e) {
      // An interrupted thread has been told to stop, not handed a bad vector (issue #7432): see
      // ArcadePageVectorValues.abortIfInterrupted() for why this must not be logged and swallowed like one.
      ArcadePageVectorValues.abortIfInterrupted(e, -1);
      LogManager.instance().log(this, Level.WARNING, "Error reading vector from offset %d: %s", fileOffset,
          e.getMessage());
      return null;
    }
  }

  /** {@link #readQuantizedRowFromOffset}: the row was copied. */
  static final int ROW_OK               = 0;
  /** {@link #readQuantizedRowFromOffset}: the page, the entry or its quantization could not be read. */
  static final int ROW_UNREADABLE       = 1;
  /** {@link #readQuantizedRowFromOffset}: the entry holds a vector of another width than the index's. */
  static final int ROW_WRONG_DIMENSIONS = 2;

  /**
   * Copies the quantized row stored at {@code fileOffset} as it is, into {@code destination}, with no dequantization
   * and no allocation besides the page view (issue #10543). {@link #readVectorFromOffset} returns the same entry as
   * a new {@code float[]}: three kilobytes of garbage for a 768-dimension vector, which the graph build used to pay
   * and then publish into its cache, once for every distance it evaluated against a vector the cache had dropped.
   *
   * @param fileOffset  where the entry starts, as the location index records it
   * @param isCompacted whether that offset is in the compacted file
   * @param destination receives {@link QuantizedBuildVectors#rowBytes} bytes at {@code destinationOffset}
   * @param scales      receives the floats that scale the row: [minimum, maximum] for INT8, [median] for BINARY
   *
   * @return {@link #ROW_OK}, {@link #ROW_UNREADABLE} or {@link #ROW_WRONG_DIMENSIONS}
   */
  int readQuantizedRowFromOffset(final long fileOffset, final boolean isCompacted, final byte[] destination,
      final int destinationOffset, final float[] scales) {
    final VectorQuantizationType expected = metadata.quantizationType;
    if (expected != VectorQuantizationType.INT8 && expected != VectorQuantizationType.BINARY)
      return ROW_UNREADABLE;

    try {
      final int pageSize = getPageSize();
      final int pageNum = (int) (fileOffset / pageSize);
      // Page reads add the page header themselves, so positions here are relative to the page content
      int pos = (int) (fileOffset % pageSize) - BasePage.PAGE_HEADER_SIZE;

      final int fileId = isCompacted ? compactedSubIndex.getFileId() : getFileId();
      final BasePage page = getDatabase().getPageManager()
          .getImmutablePage(new PageId(getDatabase(), fileId, pageNum), pageSize, false, false);

      // Step over the entry header - vector id, bucket id, position (variable length) and the deleted flag - without
      // decoding it: readNumberAndSize() would allocate an array for each of the three
      pos = skipVariableLengthNumber(page, pos);
      pos = skipVariableLengthNumber(page, pos);
      pos = skipVariableLengthNumber(page, pos);
      pos += 1;

      if (page.readByte(pos) != expected.ordinal())
        return ROW_UNREADABLE;
      pos += 1;

      // INT8 stores the number of bytes, BINARY the number of bits, ahead of the row
      final int length = page.readInt(pos);
      pos += 4;
      if (length != metadata.dimensions)
        return ROW_WRONG_DIMENSIONS;

      if (expected == VectorQuantizationType.INT8) {
        page.readByteArray(pos, destination, destinationOffset, length);
        pos += length;
        scales[0] = Float.intBitsToFloat(page.readInt(pos));
        scales[1] = Float.intBitsToFloat(page.readInt(pos + 4));
      } else {
        final int byteCount = (length + 7) / 8;
        page.readByteArray(pos, destination, destinationOffset, byteCount);
        pos += byteCount;
        scales[0] = Float.intBitsToFloat(page.readInt(pos));
      }
      return ROW_OK;

    } catch (final Exception e) {
      // An interrupted thread has been told to stop, not handed a bad vector (issue #7432)
      ArcadePageVectorValues.abortIfInterrupted(e, -1);
      LogManager.instance().log(this, Level.WARNING, "Error reading vector from offset %d: %s", fileOffset, e.getMessage());
      return ROW_UNREADABLE;
    }
  }

  /** @return the position just after the variable-length number that starts at {@code pos}. */
  private static int skipVariableLengthNumber(final BasePage page, final int pos) {
    // A number longer than 10 bytes cannot be valid: bounded so a corrupt page cannot run away
    for (int i = 0; i < 10; i++)
      if ((page.readByte(pos + i) & 0x80) == 0)
        return pos + i + 1;
    throw new IllegalStateException("Variable length quantity is too long at position " + pos);
  }

  /**
   * How many vectors a graph build can keep as quantized rows for the same heap it would have spent on its float cache
   * (issue #10543): an INT8 row is a quarter of the float vector it stands for, a BINARY one a thirty-second.
   *
   * @param floatCacheCapacity the float vectors the build's budget pays for, see {@link #computeGraphBuildCacheCapacity}
   * @param expectedSize       the vectors the build will walk
   *
   * @return the capacity of the quantized store, never more than the corpus
   */
  int quantizedBuildCapacity(final int floatCacheCapacity, final int expectedSize) {
    final long budget = (long) Math.max(0, floatCacheCapacity) * VectorHeapBudget.bytesPerCachedVector(metadata.dimensions);
    final long affordable = budget / QuantizedBuildVectors.bytesPerVector(metadata.quantizationType, metadata.dimensions);
    return (int) Math.min(Math.min(affordable, Math.max(0, expectedSize)), Integer.MAX_VALUE / 2);
  }

  /**
   * The heap a graph build's cache plans on (issue #12544), as the build allocates it: the float cache of
   * {@code floatCacheCapacity} vectors, or, when the build keeps quantized rows, those rows and the small float cache the
   * persistence reads through. A float cache holds no more vectors than the build walks, so a capacity past the corpus is not
   * charged.
   *
   * @param floatCacheCapacity the float vectors the build cache was sized to, see {@link #computeGraphBuildCacheCapacity}
   * @param quantizedCapacity  the rows of the quantized store, 0 when the build keeps none
   * @param expectedSize       the vectors the build will walk
   *
   * @return the bytes, never negative
   */
  long graphBuildCachePlannedBytes(final int floatCacheCapacity, final int quantizedCapacity, final int expectedSize) {
    final long bytesPerVector = VectorHeapBudget.bytesPerCachedVector(metadata.dimensions);
    if (quantizedCapacity > 0)
      return quantizedCapacity * QuantizedBuildVectors.bytesPerVector(metadata.quantizationType, metadata.dimensions)
          + SMALL_BUILD_CACHE_SIZE * bytesPerVector;
    final int capacity = floatCacheCapacity <= 0 ? ArcadePageVectorValues.DEFAULT_CACHE_SIZE : floatCacheCapacity;
    return Math.min(capacity, Math.max(0, expectedSize)) * bytesPerVector;
  }

  /** The ledger the graph builds of this index's database charge their caches to (issue #12544). */
  private VectorGraphBuildCacheLedger graphBuildCacheLedger() {
    // Not through getSchema(), which refuses a closed or fenced database: a build that ends while the database closes still
    // gives its charge back
    return ((LocalDatabase) mutable.getDatabase().getEmbedded()).getVectorGraphBuildCacheLedger();
  }

  /** Charges the cache of the build running on this index to the database's ledger, until {@link #releaseGraphBuildCacheCharge()}. */
  private void chargeGraphBuildCache(final long plannedBytes) {
    // A build that charged already (none does today) gives that back first, so the ledger never holds more than one charge
    // per index
    releaseGraphBuildCacheCharge();
    graphBuildCachePlannedBytes = plannedBytes;
    graphBuildCacheLedger().charge(plannedBytes);
  }

  /** Gives back what the build of this index charged, once: called when the build ends, whether it succeeded or not. */
  private void releaseGraphBuildCacheCharge() {
    final long charged = graphBuildCachePlannedBytes;
    if (charged == 0L)
      return;
    graphBuildCachePlannedBytes = 0L;
    graphBuildCacheLedger().release(charged);
  }

  /**
   * Whether a quantized row reconstructs to a vector this index cannot score against, which is what
   * {@link #isUnscorable(float[])} asks of the float vector the old build produced for it.
   *
   * @param scratch a float array of the index's width to reconstruct into
   */
  private boolean isUnscorableRow(final byte[] row, final int offset, final float[] scales, final float[] scratch) {
    if (metadata.similarityFunction == VectorSimilarityFunction.EUCLIDEAN)
      return false; // the origin is a regular point there
    if (metadata.quantizationType == VectorQuantizationType.INT8)
      QuantizedBuildVectors.dequantizeInt8(row, offset, metadata.dimensions, scales[0], scales[1], scratch);
    else
      QuantizedBuildVectors.dequantizeBinary(row, offset, metadata.dimensions, scales[0], scratch);
    return isUnscorable(scratch);
  }

  /**
   * Says what a build over quantized rows holds in memory, and, when that is not the whole corpus, what holding all of
   * it would take: the rest is read from the pages, which is slower and is the one thing an operator can change.
   */
  private void logQuantizedBuildStore(final QuantizedBuildVectors store, final int vectors, final String vectorProp) {
    final long bytesPerVector = QuantizedBuildVectors.bytesPerVector(metadata.quantizationType, metadata.dimensions);
    final long residentMB = store.ramBytes() / (1024 * 1024);

    if (store.size() >= vectors) {
      LogManager.instance().log(this, Level.INFO,
          "Building graph with %d vectors using property '%s' (all kept as %s rows in memory: %d MB, read from the heap "
              + "and not from the index pages)", vectors, vectorProp, metadata.quantizationType, residentMB);
      return;
    }

    final long neededMB = vectors * bytesPerVector / (1024 * 1024);
    final long maxHeap = Math.max(1L, VectorHeapBudget.maxHeapBytes());
    final long percentNeeded = Math.min(90L, (vectors * bytesPerVector * 100 + maxHeap - 1) / maxHeap);
    final String knob = getGraphBuildCacheSize() > 0 ? GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_SIZE.getKey()
        : GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT.getKey();
    LogManager.instance().log(this, Level.INFO,
        "Building graph with %d vectors using property '%s' (%d of them kept as %s rows in memory: %d MB; the other %d are "
            + "read from the index pages, which is slower). Keeping all of them needs about %d MB: raise %s%s",
        vectors, vectorProp, store.size(), metadata.quantizationType, residentMB, vectors - store.size(), neededMB, knob,
        getGraphBuildCacheSize() > 0 ? "" : " to at least " + percentNeeded + " (percent of the heap ceiling)");
  }

  /** Reads, for a graph build, the ordinals its {@link QuantizedBuildVectors} did not have the room for. */
  private QuantizedBuildVectorValues.NonResidentRows nonResidentRows(final VectorLocationIndex snapshot,
      final int[] ordinalToVectorId) {
    return (ordinal, row, scales) -> {
      final long offsetAndFlag = snapshot.getOffsetAndFlag(ordinalToVectorId[ordinal]);
      if (offsetAndFlag == VectorLocationIndex.ABSENT)
        return false;
      if (readQuantizedRowFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag), VectorLocationIndex.isCompactedOf(offsetAndFlag),
          row, 0, scales) != ROW_OK)
        return false;
      metrics.incrementVectorFetchFromQuantized();
      return true;
    };
  }

  // ========== END QUANTIZATION HELPER METHODS ==========

  /**
   * Create a new vector data page with LSM-style header.
   * Page layout: [offsetFreeContent(4)][numberOfEntries(4)][mutable(1)][entries grow forward sequentially]
   */
  private MutablePage createNewVectorDataPage(final int pageNum) {
    final PageId pageId = new PageId(getDatabase(), getFileId(), pageNum);
    final MutablePage page = getDatabase().getTransaction().addPage(pageId, getPageSize());

    int pos = 0;
    // offsetFreeContent starts right after header (entries grow forward sequentially)
    pos += page.writeInt(pos, HEADER_BASE_SIZE);
    pos += page.writeInt(pos, 0);              // numberOfEntries = 0
    page.writeByte(pos, (byte) 1);         // mutable = 1 (page is actively being written to)

    // Track mutable pages for compaction trigger
    currentMutablePages.incrementAndGet();

    // #7931: this page is transaction-local until the commit publishes it, so an abort has to take the count back
    // with it. Looked up rather than opened: the replay entry point that got here already opened the journal, and
    // opening one HERE would capture an insert cursor this call has already moved.
    final VectorIndexReplayUndo undo = replayUndoIfOpen();
    if (undo != null)
      ++undo.mutablePagesCreated;

    return page;
  }

  /** Map JVector similarity (larger = closer) back to a distance so ascending sort returns nearest first. */
  static float scoreToDistance(final VectorSimilarityFunction similarityFunction, final float score) {
    return switch (similarityFunction) {
      case COSINE -> 2.0f * (1.0f - score);
      case EUCLIDEAN -> score > 0 ? (1.0f / score) - 1.0f : Float.MAX_VALUE;
      case DOT_PRODUCT -> -score;
    };
  }

  /**
   * Refuses a query vector COSINE cannot score: the all-zero one (the similarity is undefined) and, under the same rule
   * {@link #isUnscorable(float[])} applies to the indexed vectors, one whose squared norm the float cosine cannot hold
   * (issue #11635).
   */
  private void checkCosineQueryVector(final float[] queryVector) {
    if (metadata.similarityFunction != VectorSimilarityFunction.COSINE || VectorUtils.hasCosineScorableNorm(queryVector))
      return;
    if (VectorUtils.isZeroVector(queryVector))
      throw new IllegalArgumentException(
          "Query vector cannot be a zero vector when using COSINE similarity (causes undefined similarity)");
    throw new IllegalArgumentException("Query vector magnitude is outside the range COSINE similarity can score: its squared "
        + "norm must be between 2^-63 and 2^63");
  }

  /**
   * True for a vector this index cannot score against: an all-zero one under COSINE (the similarity is undefined) and
   * DOT_PRODUCT (which requires unit vectors). Under EUCLIDEAN the origin is a regular point with a well-defined
   * distance, so it is indexed and returned like any other (issue #8962). Under COSINE, a vector whose squared norm the
   * float cosine cannot hold either, which scored -Infinity or NaN against every other (issue #11635).
   */
  boolean isUnscorable(final float[] vector) {
    return switch (metadata.similarityFunction) {
      case COSINE -> !VectorUtils.hasCosineScorableNorm(vector);
      case DOT_PRODUCT -> VectorUtils.isZeroVector(vector);
      case EUCLIDEAN -> false;
    };
  }

  boolean isUnscorable(final VectorFloat<?> vector) {
    return switch (metadata.similarityFunction) {
      case COSINE -> !VectorUtils.hasCosineScorableNorm(vector);
      case DOT_PRODUCT -> VectorUtils.isZeroVector(vector);
      case EUCLIDEAN -> false;
    };
  }

  /**
   * The similarity handed to a graph node whose vector can no longer be read. Every JVector similarity function has
   * {@code 0} as its floor: {@code (1 + cosine) / 2} bottoms out there at {@code cosine = -1}, {@code 1 / (1 + d^2)}
   * approaches it from above, and {@code (1 + dot) / 2} bottoms out there for the unit-length vectors JVector
   * documents as the precondition for using {@code DOT_PRODUCT} at all. A node scored this way therefore sorts at or
   * behind every real candidate.
   */
  private static final float UNREADABLE_NODE_SCORE = 0.0f;

  /**
   * How much a BINARY search widens its candidates when its rerank came up short (issue #9396), and how many groups and
   * members per group the grouped one fetches per requested one (issue #9633). The ungrouped search starts from
   * {@code k * rerankOversample} candidates (issue #10968).
   */
  private static final int   BINARY_RERANK_OVERSAMPLE = 4;

  /**
   * Capacity of the float cache a graph build keeps beside its quantized rows (issue #10543). Only the few vectors read
   * by name rather than by the graph walk - the unreachable-node scan, the DOT_PRODUCT sample - go through it.
   */
  private static final int   SMALL_BUILD_CACHE_SIZE = 64;

  /**
   * The candidates per requested neighbour that an approximate (PQ) search re-ranks on the stored vectors when it is asked to
   * re-rank without saying how many (issue #10514). On SIFT-1M with 32 subspaces, recall@10 of the PQ scores alone is 0.72
   * at any beam, and 0.99 once 100 candidates are re-ranked.
   */
  public static final int DEFAULT_APPROXIMATE_RERANK_OVERSAMPLE = 10;

  /** How many times a BINARY search whose rerank came up short of k widens its candidate budget and asks again. */
  private static final int   BINARY_RERANK_MAX_ATTEMPTS = 6;

  /**
   * The scoring function used to walk the graph: the configured similarity for a vector that can be read, and
   * {@link #UNREADABLE_NODE_SCORE} for one that cannot.
   * <p>
   * A deleted vector stays in the graph until the next rebuild and its pages are released as soon as it is
   * tombstoned, so {@link ArcadePageVectorValues} hands back a placeholder rather than null (issue #3715).
   * Scoring that placeholder is meaningless, and for
   * {@code COSINE} it is worse than meaningless: the placeholder's squared magnitude underflows to zero in float,
   * so the similarity comes back {@code Infinity}. That made every tombstone the <i>best</i> candidate in the beam -
   * it displaced the real neighbours a query near deleted data was looking for, and tripped JVector's own
   * {@code 0 <= score <= 1} assertion when they were enabled (issue #5558).
   */
  ScoreFunction.ExactScoreFunction liveOnlyScoreFunction(final VectorFloat<?> queryVector,
      final RandomAccessVectorValues vectors) {
    final VectorSimilarityFunction function = metadata.similarityFunction;
    if (vectors instanceof final ArcadePageVectorValues pageValues)
      // Scored where the vector lies, without materializing it (issue #11003)
      return node -> {
        final float similarity = pageValues.similarity(node, queryVector, function);
        return Float.isNaN(similarity) ? UNREADABLE_NODE_SCORE : similarity;
      };
    return node -> {
      final VectorFloat<?> vector = vectors.getVector(node);
      if (vector == null)
        return UNREADABLE_NODE_SCORE;
      return function.compare(queryVector, vector);
    };
  }

  /**
   * How a search scores the candidates it ranks against each other before it answers: a graph ordinal (the brute-force
   * completion, the pre-filter plan) and a row of the delta buffer. Every candidate of one search goes through the same
   * scorer, so the rows a graph walk, a scan and the delta buffer contribute are ranked on one scale (issue #10968).
   */
  private interface CandidateScorer {
    /** @return the similarity of the vector at {@code ordinal}, or {@code NaN} when it cannot be read. */
    float ordinal(int ordinal);

    /** @return the similarity of the vector of {@code entry}, or {@code NaN} when it cannot be read. */
    float delta(DeltaVectorEntry entry);
  }

  /** The scorer of every search but a BINARY one: the configured similarity against the vectors {@code vectors} reads. */
  private CandidateScorer exactScorer(final VectorFloat<?> queryVector, final RandomAccessVectorValues vectors) {
    final ArcadePageVectorValues pageValues = vectors instanceof final ArcadePageVectorValues p ? p : null;
    return new CandidateScorer() {
      @Override
      public float ordinal(final int ordinal) {
        // The location says the vector is live, but the read can still fail - a document whose vector property was
        // removed or has the wrong type comes back as the placeholder, not as a vector. Scoring it would pair a real
        // RID with a meaningless distance, and under COSINE with a distance of minus infinity, i.e. first place.
        if (pageValues != null)
          return pageValues.similarity(ordinal, queryVector, metadata.similarityFunction);
        final VectorFloat<?> vector = vectors != null ? vectors.getVector(ordinal) : null;
        if (vector == null)
          return Float.NaN;
        return metadata.similarityFunction.compare(queryVector, vector);
      }

      @Override
      public float delta(final DeltaVectorEntry entry) {
        // Read back when the buffer declined to keep the payload (issue #7357), skipped when even that fails
        final VectorFloat<?> vector = deltaVectorOf(entry);
        return vector == null ? Float.NaN : metadata.similarityFunction.compare(queryVector, vector);
      }
    };
  }

  /**
   * The scorer of a search: the BINARY one for a BINARY index, else {@link #exactScorer}.
   *
   * @param ordinalMap the ordinals the scorer resolves, the snapshot the search pins with its graph
   */
  private CandidateScorer candidateScorer(final float[] queryVector, final VectorFloat<?> queryVectorFloat,
      final RandomAccessVectorValues vectors, final int[] ordinalMap) {
    return metadata.quantizationType == VectorQuantizationType.BINARY ?
        new BinaryQueryScorer(queryVector, ordinalMap) :
        exactScorer(queryVectorFloat, vectors);
  }

  /**
   * Scores a BINARY search on the one-bit codes the index pages store, as a Hamming distance between the code of the
   * query and the code of each candidate (issue #10968), where the search used to rebuild every candidate as a float
   * vector and score that.
   * <p>
   * The query is quantized by the same rule as the rows, so the number is exactly what the configured similarity gives
   * the two reconstructions ({@link BinaryCodeCache#similarity}): every path that still scores reconstructions (a delta
   * row read back from its page, {@link #scoreOrdinalForTest}) agrees with it, and the graph walk, the scans and the delta
   * buffer rank their rows on one scale. The scale is the codes', not the vectors': {@link #findNeighborsFromVector}
   * reranks what this scorer selected on the stored vectors, and that rerank is the answer.
   * <p>
   * Codes come from the index-scoped {@link BinaryCodeCache}, and a miss reads the row from its page into a scratch this
   * scorer owns, so a search allocates nothing per candidate. One instance per search, used by one thread.
   */
  private final class BinaryQueryScorer implements CandidateScorer, ScoreFunction.ExactScoreFunction {
    private final long[]              query;
    private final int[]               ordinalMap;
    private final VectorLocationIndex locations;
    private final BinaryCodeCache     cache;
    private final int                 words;
    private final long[]              code;
    private final byte[]              row;
    private final float[]             scales = new float[2];

    private BinaryQueryScorer(final float[] queryVector, final int[] ordinalMap) {
      this.words = BinaryCodeCache.wordsFor(metadata.dimensions);
      this.query = new long[words];
      this.code = new long[words];
      this.row = new byte[QuantizedBuildVectors.rowBytes(VectorQuantizationType.BINARY, metadata.dimensions)];
      this.ordinalMap = ordinalMap;
      this.locations = vectorIndex();
      this.cache = getSearchBinaryCodes();
      encode(queryVector, query);
    }

    /** The graph walk: an unreadable node scores {@link #UNREADABLE_NODE_SCORE}, as {@link #liveOnlyScoreFunction} has it. */
    @Override
    public float similarityTo(final int node) {
      final float similarity = ordinal(node);
      return Float.isNaN(similarity) ? UNREADABLE_NODE_SCORE : similarity;
    }

    @Override
    public float ordinal(final int ordinal) {
      if (ordinalMap == null || ordinal < 0 || ordinal >= ordinalMap.length)
        return Float.NaN;
      return similarity(distanceTo(ordinalMap[ordinal]));
    }

    @Override
    public float delta(final DeltaVectorEntry entry) {
      // A committed row has its code on its page; one of the calling transaction's own rows has none yet (issue #7378),
      // so its vector is quantized here exactly as the page will store it
      if (entry.vectorId != TransactionVectorOverlay.PENDING_VECTOR_ID)
        return similarity(distanceTo(entry.vectorId));
      final VectorFloat<?> vector = deltaVectorOf(entry);
      if (vector == null)
        return Float.NaN;
      final float[] components = new float[vector.length()];
      for (int i = 0; i < components.length; i++)
        components[i] = vector.get(i);
      encode(components, code);
      return similarity(BinaryCodeCache.hammingDistance(query, code, words));
    }

    /** @return the Hamming distance to the code of {@code vectorId}, or {@code -1} when it cannot be read. */
    private int distanceTo(final int vectorId) {
      // A map a renumbering compaction translated holds -1 for the vectors that are gone (issue #9241)
      if (vectorId < 0)
        return -1;
      if (cache != null) {
        final int distance = cache.hammingDistance(vectorId, query);
        if (distance >= 0)
          return distance;
      }
      final long offsetAndFlag = locations.getOffsetAndFlag(vectorId);
      if (offsetAndFlag == VectorLocationIndex.ABSENT)
        return -1;
      if (readQuantizedRowFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag), VectorLocationIndex.isCompactedOf(offsetAndFlag),
          row, 0, scales) != ROW_OK)
        return -1;
      BinaryCodeCache.pack(row, 0, metadata.dimensions, scales[0], code, 0);
      if (cache != null)
        cache.put(vectorId, code, 0);
      return BinaryCodeCache.hammingDistance(query, code, words);
    }

    private float similarity(final int distance) {
      return distance < 0 ? Float.NaN : BinaryCodeCache.similarity(metadata.similarityFunction, distance, metadata.dimensions);
    }

    /** The code of a float vector: {@link #quantizeToBinary}, the rule the pages are written with, packed. */
    private void encode(final float[] vector, final long[] destination) {
      final VectorQuantizationMetadata.BinaryQuantizationMetadata quantized = quantizeToBinary(vector);
      BinaryCodeCache.pack(quantized.packed, 0, metadata.dimensions, quantized.median, destination, 0);
    }
  }

  /**
   * The vector values a search scores against: the page-backed reader, handed the index-scoped cache so a working
   * set survives across queries (issue #5412).
   * <p>
   * There is only one source, and that is what the callers rely on: {@code graphIndex} is only ever assigned a graph
   * loaded from disk or one built by a from-scratch build, and both publish the {@code ordinalMap} that describes
   * them in the same write lock - so the map a caller passes always means what the graph it scores against means,
   * the pairing issue #4581 exists to keep intact.
   */
  private RandomAccessVectorValues searchVectorValues(final int[] ordinalMap) {
    final String vectorProp =
        vectorPropertyName();
    return ArcadePageVectorValues.forSearch(getDatabase(), metadata.dimensions, vectorProp, vectorIndex(), ordinalMap,
        this, getSearchVectorCache());
  }

  /** Visible for tests: the ordinal-to-vector-id map the next search would capture. */
  int[] getOrdinalToVectorIdForTest() {
    return ordinalToVectorId;
  }

  /**
   * Which record holds each vector id after a replay of the pages, in primitives.
   * <p>
   * Ids are dense in the usual case, so they index arrays directly; the arrays only grow while the id stays within
   * twice the number of entries seen, and a stray larger id goes to an open-addressing table. Memory therefore
   * follows the entries replayed, never the largest id: 12 bytes per slot, so about 12-24 bytes per entry when ids
   * are dense and up to about 48 in the worst case, against the ~100 bytes per record of the RID map held beside it.
   */
  static final class IdOwners {
    /** The bucket value of an id whose last page entry is a tombstone. */
    static final int DELETED = -1;

    private int[]  denseBucket    = new int[1024];
    private long[] densePosition  = new long[1024];
    private int    entries;
    /** Open addressing, keys stored as id + 1 so 0 means empty. */
    private int[]  keys           = new int[64];
    private int[]  sparseBucket   = new int[64];
    private long[] sparsePosition = new long[64];
    private int    sparseSize;

    /** Bucket id + 1 of the record that holds the id, {@link #DELETED}, or 0 when no page entry named it. */
    int bucket(final int id) {
      if (id < denseBucket.length)
        return denseBucket[id];
      final int slot = find(id);
      return keys[slot] != 0 ? sparseBucket[slot] : 0;
    }

    long position(final int id) {
      if (id < denseBucket.length)
        return densePosition[id];
      final int slot = find(id);
      return keys[slot] != 0 ? sparsePosition[slot] : 0L;
    }

    void put(final int id, final int bucket, final long position) {
      ++entries;
      if (id >= denseBucket.length && id <= 2L * entries + 1024) {
        final int grown = (int) Math.max(id + 1L, denseBucket.length * 2L);
        denseBucket = Arrays.copyOf(denseBucket, grown);
        densePosition = Arrays.copyOf(densePosition, grown);
        migrateSparseIntoDense();
      }
      if (id < denseBucket.length) {
        denseBucket[id] = bucket;
        densePosition[id] = position;
        return;
      }
      if (2 * (sparseSize + 1) > keys.length)
        growSparse();
      final int slot = find(id);
      if (keys[slot] == 0) {
        keys[slot] = id + 1;
        ++sparseSize;
      }
      sparseBucket[slot] = bucket;
      sparsePosition[slot] = position;
    }

    private int find(final int id) {
      final int mask = keys.length - 1;
      int slot = (id * 0x9E3779B9) >>> (32 - Integer.numberOfTrailingZeros(keys.length));
      while (keys[slot] != 0 && keys[slot] != id + 1)
        slot = slot + 1 & mask;
      return slot;
    }

    /** Ids stored sparse before the dense arrays grew past them now belong in the arrays, which are read first. */
    private void migrateSparseIntoDense() {
      if (sparseSize == 0)
        return;
      final int[] oldKeys = keys;
      final int[] oldBucket = sparseBucket;
      final long[] oldPosition = sparsePosition;
      keys = new int[oldKeys.length];
      sparseBucket = new int[keys.length];
      sparsePosition = new long[keys.length];
      sparseSize = 0;
      for (int i = 0; i < oldKeys.length; i++) {
        if (oldKeys[i] == 0)
          continue;
        final int id = oldKeys[i] - 1;
        if (id < denseBucket.length) {
          denseBucket[id] = oldBucket[i];
          densePosition[id] = oldPosition[i];
        } else {
          final int slot = find(id);
          keys[slot] = oldKeys[i];
          sparseBucket[slot] = oldBucket[i];
          sparsePosition[slot] = oldPosition[i];
          ++sparseSize;
        }
      }
    }

    private void growSparse() {
      final int[] oldKeys = keys;
      final int[] oldBucket = sparseBucket;
      final long[] oldPosition = sparsePosition;
      keys = new int[oldKeys.length * 2];
      sparseBucket = new int[keys.length];
      sparsePosition = new long[keys.length];
      for (int i = 0; i < oldKeys.length; i++)
        if (oldKeys[i] != 0) {
          final int slot = find(oldKeys[i] - 1);
          keys[slot] = oldKeys[i];
          sparseBucket[slot] = oldBucket[i];
          sparsePosition[slot] = oldPosition[i];
        }
    }
  }

  /**
   * The live set of a page replay in the two shapes a build and a load disagree on: {@link #byRid} keeps one entry
   * per record (what a build wants), {@link #owners} is the id-keyed state a load ends up with. A tombstone deletes
   * the id whoever holds it, so a stale one for record A also removes record B holding the same id. The opposite
   * mismatch, one record with two live ids and no tombstone, is not judged: a build counts it once and a load twice.
   */
  private static final class LiveSetReplay {
    final Map<RID, VectorEntryForGraphBuild> byRid;
    private final IdOwners                   owners = new IdOwners();

    LiveSetReplay(final int expectedSize) {
      byRid = new HashMap<>(expectedSize);
    }

    void accept(final LSMVectorIndexPageParser.VectorEntry entry, final boolean isCompacted) {
      mergeEntryIntoLiveSet(byRid, entry, isCompacted);
      if (entry.vectorId >= 0)
        owners.put(entry.vectorId, entry.deleted ? IdOwners.DELETED : entry.rid.getBucketId() + 1,
            entry.deleted ? 0L : entry.rid.getPosition());
    }

    /** The entries in {@link #byRid} whose id belongs to another record or a tombstone, ordered by (bucket, position). */
    List<VectorEntryForGraphBuild> losers() {
      List<VectorEntryForGraphBuild> losers = null;
      for (final VectorEntryForGraphBuild entry : byRid.values()) {
        final int id = entry.vectorId;
        final int bucket = id >= 0 ? owners.bucket(id) : 0;
        // Not judged: an id no page entry named (recovered from memory or a document scan).
        if (bucket == 0)
          continue;
        if (bucket == IdOwners.DELETED || bucket != entry.rid.getBucketId() + 1
            || owners.position(id) != entry.rid.getPosition()) {
          if (losers == null)
            losers = new ArrayList<>();
          losers.add(entry);
        }
      }
      if (losers == null)
        return Collections.emptyList();
      losers.sort(Comparator.comparingInt((VectorEntryForGraphBuild e) -> e.rid.getBucketId())
          .thenComparingLong(e -> e.rid.getPosition()));
      return losers;
    }

    /** The first few losers with the record that took their id, so a later run has the pairing directly. */
    String describeFirst(final List<VectorEntryForGraphBuild> losers) {
      final StringBuilder detail = new StringBuilder();
      for (int i = 0; i < Math.min(5, losers.size()); i++) {
        final VectorEntryForGraphBuild loser = losers.get(i);
        final int owner = owners.bucket(loser.vectorId);
        detail.append(i > 0 ? ", " : "").append(loser.rid).append(loser.isCompacted ? " (compacted" : " (mutable")
            .append(", id ").append(loser.vectorId).append(owner == IdOwners.DELETED ? ", tombstoned)" :
                " lost to #" + (owner - 1) + ":" + owners.position(loser.vectorId) + ")");
      }
      return detail.toString();
    }
  }

  /**
   * Drops the records a load of the same pages would not keep (same id given to another record, or tombstoned), or
   * the graph is larger than the load's live set and is rejected and rebuilt on every query. The losers are logged,
   * not repaired: a build also runs on followers and must not write, so CHECK DATABASE FIX does that. The caller
   * skips compaction in such a pass, which would erase the pages' evidence.
   *
   * @return whether any record was left out
   */
  private boolean collapseToWhatALoadKeeps(final LiveSetReplay replay) {
    final List<VectorEntryForGraphBuild> losers = replay.losers();
    if (losers.isEmpty()) {
      // A clean pass proves the condition cleared (the losers were deleted or the index was repaired in place).
      recordsLeftOutBySharedIds = 0;
      compactionBlockedBySharedIds = false;
      return false;
    }

    for (final VectorEntryForGraphBuild loser : losers)
      replay.byRid.remove(loser.rid);
    compactionBlockedBySharedIds = true;
    recordsLeftOutBySharedIds = losers.size();
    LogManager.instance().log(this, Level.WARNING,
        "Graph build for index %s left out %d records whose vector id a load of the same pages gives to another record or "
            + "deletes: they are not in the graph until the index is rebuilt (CHECK DATABASE FIX or REBUILD INDEX), and the "
            + "data file is not compacted in this pass. First: %s",
        indexName, losers.size(), replay.describeFirst(losers));
    return true;
  }

  /** Reports records whose vector id a load gives to another record or deletes; CHECK DATABASE FIX rebuilds the index. */
  @Override
  public List<String> checkIntegrity() {
    final LiveSetReplay replay;
    // Under the read lock end to end, like LSMTreeIndex.checkIntegrity: a compaction swapping the files must not
    // land between the page count and the read, and a write must not raise a finding that is not there (under FIX
    // that is a full rebuild). Writers to this index wait for the duration of the parse.
    lock.readLock().lock();
    try {
      // Pass 1 keeps only the owner of each id: does any id carry two different records? A record and the
      // tombstone that deletes it name the same one, so a healthy index never fires, and without it there is
      // nothing for a load to give to another record.
      final int[] pagesCutShort = { 0 };
      final boolean shared = anyVectorIdWrittenByTwoRecords(pagesCutShort);

      // Entries that cannot be read are missing from search, and a location load that missed them refuses new
      // vectors (their ids are unknown): both need the rebuild FIX performs.
      // Returned before the shared-id replay below: FIX answers either finding with the same full rebuild, which leaves
      // nothing for the replay to report.
      final String incomplete = locationLoadIncomplete;
      if (incomplete != null || pagesCutShort[0] > 0)
        return List.of(("vector entries cannot be read (%s), so they are missing from search and the index cannot "
            + "allocate vector ids safely. Rebuild the index (CHECK DATABASE FIX)").formatted(
            incomplete != null ? incomplete : pagesCutShort[0] + " page(s) could not be read to the end"));

      if (!shared)
        return Collections.emptyList();

      replay = new LiveSetReplay(16);
      replayPages(getDatabase(), replay);
    } finally {
      lock.readLock().unlock();
    }

    final List<VectorEntryForGraphBuild> losers = replay.losers();
    if (losers.isEmpty())
      return Collections.emptyList();

    return List.of(("%d records have a vector id that a load gives to another record or deletes, so a persisted graph "
        + "is rejected on every load and these records are missing from search (first: %s). "
        + "Rebuild the index (CHECK DATABASE FIX)").formatted(losers.size(), replay.describeFirst(losers)));
  }

  private void replayPages(final DatabaseInternal database, final LiveSetReplay replay) {
    if (compactedSubIndex != null)
      LSMVectorIndexPageParser.parsePages(database, compactedSubIndex.getFileId(), compactedSubIndex.getTotalPages(),
          getPageSize(), true, false, entry -> replay.accept(entry, true));
    LSMVectorIndexPageParser.parsePages(database, getFileId(), getTotalPages(), getPageSize(), false, false,
        entry -> replay.accept(entry, false));
  }

  private boolean anyVectorIdWrittenByTwoRecords(final int[] pagesCutShort) {
    final IdOwners owners = new IdOwners();
    final boolean[] shared = { false };
    final Consumer<LSMVectorIndexPageParser.VectorEntry> consumer = entry -> {
      final int id = entry.vectorId;
      if (shared[0] || id < 0)
        return;
      final int bucket = entry.rid.getBucketId() + 1;
      final int previous = owners.bucket(id);
      if (previous == 0)
        owners.put(id, bucket, entry.rid.getPosition());
      else
        shared[0] = previous != bucket || owners.position(id) != entry.rid.getPosition();
    };
    final DatabaseInternal database = getDatabase();
    if (compactedSubIndex != null)
      LSMVectorIndexPageParser.parsePages(database, compactedSubIndex.getFileId(), compactedSubIndex.getTotalPages(),
          getPageSize(), true, false, consumer, pagesCutShort);
    LSMVectorIndexPageParser.parsePages(database, getFileId(), getTotalPages(), getPageSize(), false, false, consumer,
        pagesCutShort);
    return shared[0];
  }

  /**
   * Visible for tests, never to be called from production code: appends one page entry carrying an explicit vector id,
   * which can create exactly the damage CHECK DATABASE repairs. Runs inside the caller's transaction, exactly
   * as a commit replay does. Lets a test place two different records on the SAME vector id, the page state the
   * RID-keyed graph build and the id-keyed location load read differently.
   */
  public void persistEntryForTest(final int id, final RID rid, final float[] vector) {
    persistVectorWithLocation(id, rid, vector);
  }

  /** Visible for tests: whether a build left records out, which stops the compaction trigger. */
  boolean compactionBlockedBySharedIdsForTest() {
    return compactionBlockedBySharedIds;
  }

  /** Visible for tests: appends a tombstone for an explicit vector id, inside the caller's transaction. */
  void persistTombstoneForTest(final int id, final RID rid) {
    persistDeletionTombstones(List.of(id), rid);
  }

  /**
   * Visible for tests: whether the exact-cover reopen of the persisted graph (issue #8852, PRODUCT included) would answer
   * now. Call it only where the answer is expected to be {@code false}: an answer of {@code true} has already adopted
   * the persisted graph, as a reopen does.
   */
  boolean exactCoverReopenAnswersForTest() {
    final LSMVectorIndexGraphFile gf = graphFile;
    return gf != null && reusePersistedGraphDespiteDeletions(gf, true) != null;
  }

  /**
   * Visible for tests: the graph fingerprint recorded for the PQ codes this index searches with now, or {@code null} when
   * it has none or they record no graph (issue #10698).
   */
  Long pqCodesGraphFingerprintForTest() {
    final LSMVectorIndexPQFile pq = pqFile;
    return pq != null ? pq.graphFingerprintOf(heldPQCodes()) : null;
  }

  /** Visible for tests: the PQ codes in hand with the codebook and the ordinal map they are bound to (issue #10786). */
  PQCodes pqCodesForTest() {
    return pqCodes;
  }

  /** Visible for tests: installs PQ codes as a build or a reopen would publish them (issue #10786). */
  void setPqCodesForTest(final PQCodes codes) {
    this.pqCodes = codes;
  }

  /**
   * Visible for tests: the PQ codes a search starting now would score the published graph with, or {@code null} when it
   * would take the exact path for want of codes laid out by that graph's ordinal map (issue #10786).
   */
  PQVectors pqCodesForPublishedGraphForTest() {
    final PQCodes codes = pqCodesFor(ordinalToVectorId);
    return codes != null ? codes.codes() : null;
  }

  /** Visible for tests: where this index's persisted graph lives, for a test that has to tamper with its sidecars. */
  Path getGraphFilePathForTest() {
    final LSMVectorIndexGraphFile gf = graphFile;
    return gf != null ? gf.getOSFile().toPath() : null;
  }

  /**
   * Visible for tests: re-queues a graph ordinal's vector into the delta buffer, exactly as
   * {@link #buildGraphFromScratch()} does for a vector its build left unreachable - same vector id, same RID, same
   * {@link VectorFloat} - while the node itself stays in the graph.
   * <p>
   * That state is the only one in which the grouped search's cap is offered the same RID twice, once by the graph
   * walk and once by the delta merge, and it is what {@code GroupedSearchState}'s dedup set exists for (issue
   * #6501). There is no way to reach it from the public API on demand: it takes a build that happens to orphan a
   * node, which the data and JVector's own diversity heuristic decide between them. So a test that wants to pin the
   * dedup - rather than have it hold by accident because no fixture ever produced an overlap - has to put the index
   * into the state directly.
   *
   * @param rid the record to re-queue; it must already be in the graph
   *
   * @return the graph ordinal that was re-queued, or {@code -1} if the RID carries no live graph node
   */
  int requeueIntoDeltaBufferForTest(final RID rid) {
    lock.writeLock().lock();
    try {
      final int[] ordinalMap = ordinalToVectorId;
      final RandomAccessVectorValues values = searchVectorValues(ordinalMap);
      for (int ordinal = 0; ordinal < ordinalMap.length; ordinal++) {
        final int vectorId = ordinalMap[ordinal];
        if (!rid.equals(vectorIndex().getRid(vectorId)))
          continue;
        final VectorFloat<?> vector = values.getVector(ordinal);
        if (vector == null)
          return -1;
        queueDeltaEntry(new DeltaVectorEntry(vectorId, rid, vector));
        return ordinal;
      }
      return -1;
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Visible for tests: the similarity a search would compute for one graph ordinal, through the same vector values and
   * the same score function the query path builds. Lets a test assert what a node whose vector cannot be read scores,
   * which end-to-end search results cannot show - the {@link LiveVectorBitsFilter} keeps such a node out of the answer
   * whatever it scored.
   */
  float scoreOrdinalForTest(final float[] queryVector, final int ordinal) {
    return liveOnlyScoreFunction(vts.createFloatVector(queryVector), searchVectorValues(ordinalToVectorId))
        .similarityTo(ordinal);
  }

  /**
   * Whether {@code vectorId} is a tombstoned id of the committed index.
   * <p>
   * A row the calling transaction has queued but not yet committed carries {@code PENDING_VECTOR_ID}: ids are
   * minted by {@code allocateVectorId()} during commit replay, so it has none, and asking the tombstone set about
   * a placeholder would be asking the committed index about a row it has never seen (issue #7378).
   */
  private static boolean isTombstoned(final int vectorId, final VectorLocationIndex locations) {
    return vectorId != TransactionVectorOverlay.PENDING_VECTOR_ID && locations.isDeleted(vectorId);
  }

  /**
   * Brute-force scan of delta vectors (inserted since last graph rebuild) and merge with graph search results.
   * <p>
   * The delta buffer holds every vector ingested since the last graph rebuild, so under sustained ingestion it
   * can grow to hundreds of thousands of entries. The scan therefore keeps a bounded top-k heap and prunes on
   * the current k-th distance instead of appending every candidate and sorting the whole list: allocation is
   * O(k) per query rather than O(delta), and the sort is O(delta log k) rather than O(delta log delta)
   * (issue #5391). Scoring an entry that still carries its payload allocates nothing at all; one whose payload
   * the buffer's heap budget declined costs a page read and one conversion here instead (issue #7357).
   * <p>
   * The scan honours the search's {@code guard} (issue #11110), as the graph walk does through
   * {@link LiveVectorBitsFilter}: it tests the allow-list once per buffered entry, and the buffer is not only the
   * vectors written since the last build but also every vector a build left unreachable, so a walk that ends early
   * hands the rest of the search to this loop. {@code null} for a scan nothing can stop.
   */
  private void mergeWithDeltaScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    // The buffer as the calling transaction sees it: its own uncommitted rows appended, the rows it superseded
    // dropped (issue #7378). Without an overlay this is the plain volatile snapshot and costs nothing extra.
    mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, mergedDelta(overlay), guard);
  }

  /** {@link #mergeWithDeltaScan} scoring the buffer with {@code scorer}, the scorer of the search it merges into. */
  private void mergeWithDeltaScan(final CandidateScorer scorer, final int k, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final TransactionVectorOverlay overlay, final WorkGuard guard) {
    mergeWithDeltaScan(scorer, k, allowedRIDs, results, mergedDelta(overlay), guard);
  }

  /**
   * {@link #mergeWithDeltaScan}'s body, over a buffer view the caller has already merged. Separate so a caller
   * that needs the merged list for itself - {@link #mergeWithDeltaScanApproximate}, which walks it again to resolve
   * the rows this scan admitted - does not pay for {@code augment()} twice per search: it is a pass over the whole
   * committed buffer plus an allocation sized to it, on the path whose contract is microseconds.
   */
  private void mergeWithDeltaScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final List<DeltaVectorEntry> currentDelta,
      final WorkGuard guard) {
    mergeWithDeltaScan(exactScorer(queryVectorFloat, null), k, allowedRIDs, results, currentDelta, guard);
  }

  private void mergeWithDeltaScan(final CandidateScorer scorer, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final List<DeltaVectorEntry> currentDelta,
      final WorkGuard guard) {
    if (currentDelta.isEmpty() || k <= 0)
      return;

    // Collect already-seen RIDs from graph results to avoid duplicates
    final RidHashSet seenRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> r : results)
      seenRIDs.add(r.getFirst());

    // Max-heap on distance: the head is the current worst kept candidate, so the k-th best distance is O(1)
    // to read and the worst entry is O(log k) to evict.
    final PriorityQueue<Pair<RID, Float>> best = new PriorityQueue<>(Math.max(1, k),
        (a, b) -> Float.compare(b.getSecond(), a.getSecond()));
    best.addAll(results);
    while (best.size() > k)
      best.poll();

    // Hoisted out of the loop, all three of them, because this loop runs once per buffered vector per query and
    // the buffer reaches tens of thousands of entries (issue #6797):
    //  - vectorIndex() is a volatile read behind a materialization check, and one snapshot is also more correct
    //    than one read per entry - the tombstone question has to be asked of a single generation;
    //  - an index with no tombstones at all cannot answer isDeleted() true for anything, so the per-entry hash
    //    lookup can be skipped outright rather than performed and discarded;
    //  - the allow-list test is two branches when there is no allow-list, which is the common case.
    final VectorLocationIndex locations = vectorIndex();
    final boolean anyDeleted = locations.getDeletedCount() > 0;
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    final VectorSimilarityFunction similarity = metadata.similarityFunction;

    // The k-th best distance, kept unboxed. Reading it off the heap head per entry costs a pointer chase into a
    // Pair plus a Float unbox, which on a scan this long is not free.
    boolean heapFull = best.size() >= k;
    float worst = heapFull ? best.peek().getSecond() : Float.POSITIVE_INFINITY;

    boolean added = false;
    int compared = 0;
    int scanned = 0;
    for (final DeltaVectorEntry delta : currentDelta) {
      if (guard != null)
        guard.checkPeriodically(++scanned);
      if (filtered && !allowedRIDs.contains(delta.rid))
        continue;

      // An entry that still carries its payload takes exactly the path it always did. One whose payload the heap
      // budget declined costs a page read to score (issue #7357), which inverts the ordering argument below: a
      // read is orders of magnitude dearer than the two hash lookups, so for THAT entry they are worth asking
      // first even though they cannot change the admitted set. An entry that cannot be read back at all is
      // skipped like a tombstoned one, rather than scored against a vector that is not its own.
      if (delta.vector == null && (seenRIDs.contains(delta.rid) || (anyDeleted && isTombstoned(delta.vectorId, locations))))
        continue;
      final float score = scorer.delta(delta);
      if (Float.isNaN(score))
        continue;

      compared++;
      final float distance = scoreToDistance(similarity, score);

      // Prune before allocating: a candidate no better than the current k-th best cannot make the result set.
      // This is also why the two hash lookups below sit AFTER the prune rather than before it, where they used to
      // be: they are per-entry random memory accesses that only matter for a candidate that is actually going to
      // be admitted, and the prune rejects all but a handful of entries. The admitted set is identical either way
      // - the heap only advances when an entry is added, and neither check can make an entry admissible.
      if (heapFull && distance >= worst)
        continue;

      // Already returned by the graph walk. Reachable: a rebuild that leaves a node unreachable re-queues its
      // vector into the buffer while the node itself stays in the graph (see buildGraphFromScratch), so the same
      // RID can be offered by both sides of this merge.
      if (seenRIDs.contains(delta.rid))
        continue;

      // Check if deleted after being added to delta.
      //
      // Asked of the tombstone set, because a resident location cannot answer it: since issue #5516 a tombstoned
      // id keeps no location at all, so the `getLocation(id) != null && loc.deleted` this replaces was
      // permanently false and this guard did nothing at all.
      //
      // It is unreachable today for a second, better reason: remove() purges the delta buffer of every entry for
      // the RID it deletes, so no delta entry survives its own deletion on any path a test can drive - forcing a
      // tombstone in behind the buffer only makes the next rebuild republish the live entry the pages still
      // carry. It stays anyway, at the price of one bit, because it is what the line above says it does and
      // because the buffer and the tombstone set are maintained by different code paths.
      if (anyDeleted && isTombstoned(delta.vectorId, locations))
        continue;

      best.add(new Pair<>(bindRid(delta.rid), distance));
      if (best.size() > k)
        best.poll();
      heapFull = best.size() >= k;
      if (heapFull)
        worst = best.peek().getSecond();
      added = true;
    }

    // Counted, not assumed to be the buffer size: an allow-list rejects entries before they are ever compared,
    // and charging the amortization guard for work no core performed would make it rebuild sooner than the CPU
    // it is trading against justifies. The prune above is not subtracted - it skips the allocation, not the
    // comparison, which is the expensive half.
    recordDeltaScanWork(compared);

    if (added) {
      results.clear();
      results.addAll(best);
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
    }
  }

  /**
   * The {@link #findNeighborsFromVectorApproximate} counterpart of {@link #mergeWithDeltaScan}: same merge, but the
   * rows it contributes are scored on the <em>same PQ scale</em> as the graph rows they are ranked against (issue
   * #6559 item 2).
   * <p>
   * <b>The defect.</b> The PQ path scores every graph candidate from the in-memory PQ codes - approximately, by
   * design, that being the whole point of a search that never touches a page. {@code mergeWithDeltaScan} scores the
   * delta buffer <em>exactly</em>. Merging the two and sorting them against each other ranked two different
   * measurements in one list: a delta row and a graph row at the same true distance did not get the same number, and
   * which of them won was decided by the graph row's quantization error rather than by the data - systematically,
   * since PQ error has structure, not as random noise that averages out. A caller thresholding on distance
   * ({@code maxDistance}, or its own cut-off) was applying one bar to two scales.
   * <p>
   * <b>The fix, and why it is shaped this way.</b> Both sides must carry the same error, and only the delta side can
   * be moved: making the graph side exact means reading the real vectors, which is precisely the disk I/O this path
   * exists to avoid. So a delta row is quantized with the index's own codebooks and then scored through the
   * <em>same</em> {@link PQVectors#precomputedScoreFunctionFor} decoder the graph rows were scored by, over a
   * scratch store holding just those rows. Going through that decoder rather than reconstructing the vector and
   * comparing it directly is deliberate: the two are the same quantity in exact arithmetic, but the decoder
   * assembles it from a partial-sums table in a different order and - for {@code COSINE}, against the global
   * centroid - so a hand-rolled equivalent lands a few parts in ten thousand away and puts the two sides back on
   * measurably different scales, which is the whole defect.
   * <p>
   * <b>Why the exact scan still runs first.</b> Encoding costs a comparison against all {@code clusterCount}
   * centroids of every subspace - order 256x one exact comparison - so quantizing the whole buffer would cost more
   * than the search it feeds, on the one path whose contract is microseconds, and would scale with a buffer that
   * runs to hundreds of thousands of entries under sustained ingestion. The cheap exact scan is therefore kept as a
   * <em>pruner</em> - it already ran here before this fix, at the same cost - and only the at-most-{@code k}
   * survivors are re-scored on the PQ scale.
   * <p>
   * <b>What that costs.</b> The <em>quantization</em> - the expensive part - is bounded by {@code k} and does not
   * grow with the buffer. Resolving those survivors back to their buffer entries adds one more walk of the buffer,
   * so the stage as a whole is O(buffer + k) on top of the O(buffer) scan stage 1 already performed; it is
   * emphatically not a buffer search per row, which would be O(k * buffer) and would reintroduce exactly the
   * scaling this design exists to avoid. The whole method returns before allocating anything when the buffer is
   * empty, which is the steady state this path is built for.
   * <p>
   * <b>The residue.</b> Selecting the head exactly and then ranking it approximately can admit a row that the PQ
   * scale would have placed just outside {@code k}, or drop one it would have placed just inside. That window is
   * bounded by the PQ error already present in every graph candidate on this path, and it moves rows between
   * adjacent ranks rather than between right and wrong - which is the trade an approximate search is, by contract.
   * The alternative - quantizing every candidate to remove it - costs the buffer scan described above.
   */
  private void mergeWithDeltaScanApproximate(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final TransactionVectorOverlay overlay,
      final ProductQuantization pq, final WorkGuard guard) {
    // pq is the codebook of the codes the caller's graph beam is scored with, pinned with them (issue #10786): every row
    // below has to be scored through the same codebook, and re-reading it here could pick up a rebuild's.
    if (pq == null) {
      // Not reached from the PQ search, which always has a codebook beside its codes. Exact scoring is the honest
      // fallback: it is what the graph side degrades to as well once PQ is gone, so the two stay on one scale.
      mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, mergedDelta(overlay), guard);
      return;
    }

    // Nothing in the buffer means nothing to rescore, and this has to be checked before anything is allocated: on
    // the pre-filter branch `results` arrives empty and every structure below would be built only to be thrown
    // away. mergeWithDeltaScan makes the same early return on the same condition, so skipping it changes nothing.
    //
    // One snapshot, used for both the guard and the resolve pass below. mergeWithDeltaScan takes its own, so a
    // rebuild landing between the two can leave it merging rows this one no longer holds; that is the case the
    // unresolved-row branch below already covers, and it degrades to an exact score rather than a wrong one.
    // Same view of the buffer stage 1 will scan, so the resolve pass below can find every row it admitted -
    // including the calling transaction's own pending rows (issue #7378). Built once and handed to stage 1 rather
    // than letting it build its own, which used to run augment() twice per search on this path.
    final List<DeltaVectorEntry> currentDelta = mergedDelta(overlay);
    if (currentDelta.isEmpty())
      return;

    // The graph rows, captured BEFORE the merge: mergeWithDeltaScan rebuilds `results` from its own heap, so a
    // position - or a prefix length - taken now means nothing afterwards. Identity by RID is what survives it.
    final RidHashSet graphRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> row : results)
      graphRIDs.add(row.getFirst());

    // Stage 1 - the cheap exact prune, unchanged. Whatever it contributes is a superset of the rows that can matter.
    mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, currentDelta, guard);
    if (results.isEmpty())
      return;

    // Stage 2 - re-score, on the PQ scale, only the rows stage 1 admitted from the buffer. The graph rows already
    // carry PQ scores and must be left exactly as they are.
    //
    // Resolved by walking the buffer ONCE against a map of the rows that still need an entry, rather than searching
    // the buffer per row. The buffer has no index by RID, so a per-row search is a full scan of it, and doing that
    // for each of up-to-k rows would cost O(k * buffer) - which under the sustained ingestion this method's javadoc
    // describes is precisely the scaling the "prune first, quantize only the survivors" design exists to avoid.
    // One pass keeps the whole stage O(buffer + k), on top of the O(buffer) scan stage 1 already paid.
    //
    // Keyed on RID across the two forms deliberately: `results` holds bound RIDs and the buffer holds raw ones, and
    // RID's equals/hashCode are decided on bucket and offset alone, which binding does not change.
    final Map<RID, Integer> unresolved = new HashMap<>();
    for (int i = 0; i < results.size(); i++) {
      final RID rid = results.get(i).getFirst();
      if (!graphRIDs.contains(rid))
        unresolved.put(rid, i);
    }
    if (unresolved.isEmpty())
      return;

    // Parallel primitive/reference arrays rather than a list of holder objects: this runs on the microsecond path,
    // and both are at most `unresolved.size()` long.
    final int[] positions = new int[unresolved.size()];
    int rescored = 0;

    // The vectors, not the entries: an entry whose payload the buffer declined is read back here (issue #7357),
    // once, rather than at the encode loop below where the array index no longer says which entry it came from.
    // One that cannot be read back keeps the exact score the first stage gave it - see the note above on why a
    // row missing from the buffer is better left mis-scaled than dropped.
    final VectorFloat<?>[] vectors = new VectorFloat<?>[unresolved.size()];
    for (final DeltaVectorEntry entry : currentDelta) {
      final Integer position = unresolved.remove(entry.rid);
      if (position == null)
        continue;
      final VectorFloat<?> vector = deltaVectorOf(entry);
      if (vector == null)
        continue;
      positions[rescored] = position;
      vectors[rescored] = vector;
      rescored++;
      if (unresolved.isEmpty())
        break;
    }

    // Anything still unresolved is a row the buffer no longer holds - a rebuild drained it between the two stages.
    // Its exact score is the best information left and it is still a live row, so it keeps that score rather than
    // being dropped; only its scale is off, which is strictly better than losing the row.
    if (rescored == 0)
      return;

    // A scratch PQ store holding exactly these rows, so the decoder below is the same class, over the same
    // codebooks, assembling the same partial sums as the one that scored the graph beam - which is what makes the
    // two sides genuinely one scale rather than merely two similar ones. Sized to `rescored`, with every row in a
    // single chunk, so the allocation is `rescored * compressedVectorSize()` bytes: the MutablePQVectors used on
    // the build path (see buildAndPersistPQ) is the higher-level way to do this, but it rounds its backing store up
    // to 1024 vectors per chunk, which for the handful of rows here is the larger cost by far.
    final ByteSequence<?>[] chunk = { vts.createByteSequence(rescored * pq.compressedVectorSize()) };
    final PQVectors scratch = new ImmutablePQVectors(pq, chunk, rescored, rescored);
    for (int j = 0; j < rescored; j++)
      pq.encodeTo(vectors[j], scratch.get(j));

    final ScoreFunction.ApproximateScoreFunction pqScore =
        scratch.precomputedScoreFunctionFor(queryVectorFloat, metadata.similarityFunction);
    for (int j = 0; j < rescored; j++) {
      final int position = positions[j];
      results.set(position, new Pair<>(results.get(position).getFirst(),
          scoreToDistance(metadata.similarityFunction, pqScore.similarityTo(j))));
    }

    // Re-sort: rescoring moved rows on the axis the list is ordered by, so the ascending-distance contract this
    // method inherits from mergeWithDeltaScan has to be re-established before the caller sees it.
    results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
  }

  /**
   * Brute-force scan of all indexed vectors to supplement graph search results.
   * Called as a fallback when graph search returns too few results (issue #3722),
   * e.g., after a rebuild with corrupted pages produced a poorly connected graph.
   */
  /**
   * The scan with no transaction overlay to account for - every candidate the committed index holds is eligible.
   * This is the signature the method had before issue #7378 added the overlay, kept because it is the meaningful
   * "nothing uncommitted" call and because {@code VectorPrefilterTest.AllowListBruteForceScan} and
   * {@code LSMVectorIndexBruteForceScanTest} reach the scan reflectively by it.
   */
  private void bruteForceScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results,
      final RandomAccessVectorValues vectors, final int[] ordinalMap) {
    bruteForceScan(queryVectorFloat, k, allowedRIDs, results, vectors, ordinalMap, null, WorkGuard.forCommandDeadline(null));
  }

  /**
   * @param guard checked every 1024 ordinals: the scan reads one vector per ordinal, so it is O(index) reads long
   *              (issue #9896)
   */
  private void bruteForceScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results,
      final RandomAccessVectorValues vectors, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    bruteForceScan(exactScorer(queryVectorFloat, vectors), k, allowedRIDs, results, ordinalMap, overlay, guard);
  }

  /** The scan scoring every candidate with {@code scorer}, the scorer of the search it completes. */
  private void bruteForceScan(final CandidateScorer scorer, final int k, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    // Collect already-seen RIDs to avoid duplicates
    final RidHashSet seenRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> r : results)
      seenRIDs.add(r.getFirst());

    // Use the ordinal->vectorId snapshot captured together with the vectors snapshot by the caller.
    // Re-reading the volatile this.ordinalToVectorId here would risk indexing into an array that was
    // reassigned by a concurrent rebuild, pairing each ordinal's RID with a vector from a different
    // mapping (issue #4581).
    boolean added = false;

    if (allowedRIDs != null && !allowedRIDs.isEmpty() && allowedRIDs.size() < ordinalMap.length) {
      // Walk the allow-list instead of every ordinal (issue #5748). An allow-list narrower than k never meets the
      // caller's expected-result threshold, so the fallback fires on every query and the full ordinal walk costs
      // O(index) each time. Resolving each allowed RID to its ordinals costs O(allow-list * log index) and reads
      // only the vectors that can actually make the result set, which is where the time goes.
      // The guard on size() is the crossover: an allow-list wider than the index would pay more reverse lookups
      // than the plain scan pays ordinal steps, for the same answer.
      final int[] candidates = collectAllowedOrdinals(allowedRIDs, ordinalMap);
      for (int i = 0; i < candidates.length; i++) {
        guard.checkPeriodically(i);
        added |= scoreOrdinal(candidates[i], scorer, allowedRIDs, results, ordinalMap, seenRIDs, overlay);
      }
    } else {
      for (int ordinal = 0; ordinal < ordinalMap.length; ordinal++) {
        guard.checkPeriodically(ordinal);
        added |= scoreOrdinal(ordinal, scorer, allowedRIDs, results, ordinalMap, seenRIDs, overlay);
      }
    }

    if (added) {
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
      if (results.size() > k)
        results.subList(k, results.size()).clear();
    }
  }

  /**
   * Resolve an allow-list to the ordinals it occupies in {@code ordinalMap}, ascending.
   * <p>
   * {@code ordinalMap} is sorted ascending - every producer of {@code ordinalToVectorId} builds it with
   * {@code sorted()} because the ordinal order has to match the order the graph was persisted in - so the reverse
   * lookup is a binary search and needs no per-query map. The exception is the map a renumbering compaction translated
   * while the old graph is resident, which holds -1 entries: it is resolved through its {@link OrdinalLookup}
   * (issue #9241). A RID with no live vector id, or one whose vector was
   * ingested after the last rebuild and is therefore only in the delta buffer, simply contributes no ordinal.
   * <p>
   * The result is sorted so the caller scores in ordinal order, exactly the order the full scan uses. Distance ties
   * would otherwise be broken by the allow-list's iteration order and the two paths could truncate to different
   * RIDs at k.
   */
  private int[] collectAllowedOrdinals(final Set<RID> allowedRIDs, final int[] ordinalMap) {
    // Start small and grow: the allow-list can be much larger than the number of RIDs actually resident in this
    // index, and sizing the array for it up front would allocate for entries that never materialize.
    int[] ordinals = new int[Math.min(allowedRIDs.size(), 256)];
    int count = 0;
    final VectorLocationIndex locations = vectorIndex();
    // A map translated by a renumbering compaction holds -1 for the vectors that are gone and is not sorted: it is resolved
    // through its lookup for as long as that graph is the resident one
    final OrdinalLookup lookup = renumberedLookups.get(ordinalMap);
    // A member of another bucket has no vector in this sub-index (issue #11765)
    final int bucketId = metadata.associatedBucketId;
    for (final RID rid : allowedRIDs) {
      if (bucketId >= 0 && rid.getBucketId() != bucketId)
        continue;
      for (final int vectorId : locations.getVectorIdsForRid(rid)) {
        final int ordinal =
            lookup != null ? lookup.ordinalOf(vectorId) : Arrays.binarySearch(ordinalMap, vectorId);
        if (ordinal < 0)
          continue;
        if (count == ordinals.length)
          ordinals = Arrays.copyOf(ordinals, count * 2);
        ordinals[count++] = ordinal;
      }
    }
    if (count < ordinals.length)
      ordinals = Arrays.copyOf(ordinals, count);
    Arrays.sort(ordinals);
    return ordinals;
  }

  /**
   * Score one ordinal into {@code results}, returning whether it was added. Both brute-force paths funnel through
   * here so the allow-list walk and the full scan cannot drift apart on the deleted, duplicate and unreadable-vector
   * guards.
   */
  private boolean scoreOrdinal(final int ordinal, final CandidateScorer scorer, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final int[] ordinalMap, final RidHashSet seenRIDs,
      final TransactionVectorOverlay overlay) {
    final int vectorId = ordinalMap[ordinal];
    final RID rid = vectorIndex().getRid(vectorId);
    if (rid == null)
      return false;
    if (seenRIDs.contains(rid))
      return false;
    // The committed vector of a row the calling transaction has removed or re-embedded (issue #7378). The overlay
    // contributes the pending version, if there is one, through the delta merge instead.
    if (overlay != null && overlay.supersedes(rid))
      return false;
    // Redundant on the allow-list walk, which only ever resolves allowed RIDs, but it is what keeps the full scan
    // filtered when the crossover guard sends a wide allow-list here, and it is the single place the membership rule
    // lives for both paths.
    if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
      return false;

    // An unreadable vector (see exactScorer) is skipped rather than scored
    final float score = scorer.ordinal(ordinal);
    if (Float.isNaN(score))
      return false;

    results.add(new Pair<>(bindRid(rid), scoreToDistance(metadata.similarityFunction, score)));
    return true;
  }

  /**
   * The {@link ScoreFunction.ApproximateScoreFunction}-scored counterpart of {@link #scoreOrdinal}, for
   * {@link #preFilterApproximate} (issue #6514). Scores an ordinal via the caller's precomputed PQ score function
   * instead of {@link #metadata}'s exact similarity function, and so needs no {@link RandomAccessVectorValues} - the
   * whole point of the PQ approximate path is answering without reading a single vector from disk or document, and a
   * pre-filter plan that fell back to exact per-candidate scoring here would quietly defeat that.
   */
  private boolean scoreOrdinalApproximate(final int ordinal, final ScoreFunction.ApproximateScoreFunction scoreFunction,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final int[] ordinalMap, final RidHashSet seenRIDs,
      final TransactionVectorOverlay overlay) {
    final int vectorId = ordinalMap[ordinal];
    final RID rid = vectorIndex().getRid(vectorId);
    if (rid == null)
      return false;
    if (seenRIDs.contains(rid))
      return false;
    // See scoreOrdinal (issue #7378).
    if (overlay != null && overlay.supersedes(rid))
      return false;
    if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
      return false;

    final float score = scoreFunction.similarityTo(ordinal);
    results.add(new Pair<>(bindRid(rid), scoreToDistance(metadata.similarityFunction, score)));
    return true;
  }

  /**
   * Pre-filter plan for {@link #findNeighborsFromVectorApproximate} (issue #6514), the PQ-scored counterpart of the
   * issue #6502 plan in {@link #findNeighborsFromVector}: below the same selectivity threshold, resolve the
   * allow-list to its ordinals and score them directly instead of paying for a {@code Bits}-filtered HNSW walk that
   * gets more expensive, not less, as the allow-list narrows.
   * <p>
   * Not a call to {@link #bruteForceScan}: that method scores through {@link #scoreOrdinal}, which reads the real
   * vector (from the graph file, a quantized page, or the document) to compute an exact score - exactly the
   * disk/document I/O this search path exists to avoid. {@link #scoreOrdinalApproximate} scores from the
   * already-in-memory PQ codes instead, the same way the caller's graph-walk beam does, so a query routed to this
   * plan by a narrow allow-list pays the same zero-I/O cost per candidate the graph walk would have, not the exact
   * path's.
   */
  private void preFilterApproximate(final ScoreFunction.ApproximateScoreFunction scoreFunction, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final int[] ordinalMap,
      final TransactionVectorOverlay overlay, final WorkGuard guard) {
    final RidHashSet seenRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> r : results)
      seenRIDs.add(r.getFirst());

    final int[] candidates = collectAllowedOrdinals(allowedRIDs, ordinalMap);
    boolean added = false;
    // Checked as bruteForceScan checks its own candidates (issue #11110)
    for (int i = 0; i < candidates.length; i++) {
      guard.checkPeriodically(i);
      added |= scoreOrdinalApproximate(candidates[i], scoreFunction, allowedRIDs, results, ordinalMap, seenRIDs, overlay);
    }

    if (added) {
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
      if (results.size() > k)
        results.subList(k, results.size()).clear();
    }
  }

  /**
   * The pre-filter plan of {@code allowedRIDs} when it is narrow enough, relative to {@code selectivitySetting}, to take
   * one instead of paying for a {@code Bits}-filtered HNSW walk (issue #6502, extended to the groupBy and
   * PQ-approximate paths by issue #6514), or null for the walk. Shared by all three call sites - {@link #findNeighborsFromVector},
   * {@link #findNeighborsFromVectorGrouped} and {@link #findNeighborsFromVectorApproximate} - each gated on its own
   * {@code selectivitySetting}, so the clamp-to-1.0 and persisted-vectors-only reasoning below only has to be
   * right once instead of three times in step.
   * <p>
   * A {@link PredicateRidSet} (the {@code where} option) has no size of its own (issue #10921). One restricted by a short
   * {@code filter} lists the filter, so its members are scored before they are tested. Any other one is listed only when the
   * caller passes a {@code listingCap}: the walk found the predicate selective (see {@link LiveVectorBitsFilter}), and an index
   * lists no more than that many candidates of it. It is not listed up front, because an index lookup of a key reads every
   * value the key holds on a page before it applies a limit: a probe of a broad key costs as much as the walk it would decide.
   */
  private PreFilterPlan preFilterPlan(final Set<RID> allowedRIDs, final int[] ordinalMap,
      final GlobalConfiguration selectivitySetting, final int listingCap) {
    if (allowedRIDs == null || allowedRIDs.isEmpty())
      return null;
    // Clamped to 1.0: the setting is documented as a fraction of the index, and an operator-supplied value above
    // that would route every allow-list query - however wide - through the ordinal-resolution walk instead of the
    // graph, which is exactly the pathology this plan exists to avoid on the OTHER side of the crossover.
    final float maxSelectivity = Math.min(1f, getDatabase().getConfiguration().getValueAsFloat(selectivitySetting));
    if (maxSelectivity <= 0f)
      return null;
    // Persisted/graph vectors only, same as findNeighborsFromVector's issue #3722 shortfall-budget calculation -
    // the delta buffer is not in this count. Under a large buffer relative to the graph this can overstate the
    // allow-list's selectivity against the true live set and bias toward the graph walk; per that calculation's
    // own reasoning, that only ever costs a missed optimization, never a wrong answer.
    final int availableVectors = Math.min(ordinalMap.length, vectorIndex().size());
    final float maxCandidates = availableVectors * maxSelectivity;
    if (allowedRIDs instanceof PredicateRidSet predicate) {
      final int cap = allowedRIDs.size() <= maxCandidates ? (int) maxCandidates : (int) Math.min(maxCandidates, listingCap);
      if (cap > 0) {
        final PredicateRidSet.Candidates candidates = predicate.listCandidates(getAssociatedBucketId(), cap);
        if (candidates != null)
          return new PreFilterPlan(candidates.rids(), candidates.exact() ? candidates.rids() : allowedRIDs);
      }
    }
    return allowedRIDs.size() <= maxCandidates ? new PreFilterPlan(allowedRIDs, allowedRIDs) : null;
  }

  /**
   * The allow-list this sub-index answers for (issue #11765): the members of {@code allowedRIDs} in its own bucket, or
   * {@code allowedRIDs} itself. A type's vector index has one sub-index per bucket, and each is searched with the type's whole
   * list, so the list's size overstated what one sub-index can answer with by the number of buckets the list is spread over:
   * a filter selective in every bucket walked every graph instead of taking the pre-filter plan, came up short of the rows
   * in the other buckets, and scanned every bucket after the walk.
   * <p>
   * Taken once per search, before the read lock, and the walk over the list checks {@code guard}: the list can be much
   * longer than this bucket's share of it. A list with more members here than any plan of the search can use (the
   * pre-filter plan's {@code selectivitySetting} share of the index, or the {@code rows} asked for) is kept as it is, so the
   * copy stays that small. A predicate decides its members one candidate at a time and is kept as it is too.
   */
  private Set<RID> allowListShare(final Set<RID> allowedRIDs, final int rows, final GlobalConfiguration selectivitySetting,
      final WorkGuard guard) {
    final int bucketId = metadata.associatedBucketId;
    if (bucketId < 0 || allowedRIDs == null || allowedRIDs.isEmpty() || allowedRIDs instanceof PredicateRidSet)
      return allowedRIDs;
    final float maxSelectivity = Math.max(0f, Math.min(1f, getDatabase().getConfiguration().getValueAsFloat(selectivitySetting)));
    final int availableVectors = Math.min(ordinalToVectorId.length, vectorIndex().size());
    final int cap = Math.max(rows, (int) (availableVectors * maxSelectivity));

    // COUNTED FIRST: A LIST WHOSE EVERY MEMBER IS IN THIS BUCKET (A TYPE WITH ONE BUCKET, THE COMMON CASE) IS USED AS IT IS, AND A COPY
    // OF IT BUILT ON THE WAY AND THEN DISCARDED COST A HASH NODE PER RID PER SEARCH
    int examined = 0;
    int inBucket = 0;
    for (final RID rid : allowedRIDs) {
      guard.checkPeriodically(++examined);
      if (rid.getBucketId() == bucketId && ++inBucket > cap)
        return allowedRIDs;
    }
    if (inBucket == allowedRIDs.size())
      return allowedRIDs;
    if (inBucket == 0)
      return Collections.emptySet();

    final Set<RID> share = new HashSet<>((int) (inBucket / 0.75f) + 1);
    for (final RID rid : allowedRIDs) {
      guard.checkPeriodically(++examined);
      if (rid.getBucketId() == bucketId)
        share.add(rid);
    }
    return share;
  }

  /**
   * The filter of a walk restricted by {@code allowedRIDs} with a beam of {@code beam}: live vectors of the allow-list. The walk
   * of a predicate an index of this bucket can list is given up for the listing once it proves the predicate selective enough
   * for the pre-filter plan of {@code selectivitySetting} (issue #10921).
   */
  private LiveVectorBitsFilter walkFilter(final Set<RID> allowedRIDs, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard, final int beam, final GlobalConfiguration selectivitySetting) {
    final int availableVectors = Math.min(ordinalMap.length, vectorIndex().size());
    int maxCandidates = 0;
    if (allowedRIDs instanceof PredicateRidSet predicate && predicate.listsCandidates(getAssociatedBucketId()))
      maxCandidates = (int) (availableVectors * Math.min(1f, getDatabase().getConfiguration().getValueAsFloat(selectivitySetting)));
    return new LiveVectorBitsFilter(allowedRIDs, ordinalMap, vectorIndex(), supersededRIDs(overlay), guard, beam, availableVectors,
        maxCandidates);
  }

  /**
   * The beam of a walk for {@code k} neighbours: {@code efSearch} when the query or the index sets one, else sized to the
   * graph (issue #3722).
   */
  private int searchBeam(final int k, final int efSearch, final int graphSize) {
    if (efSearch > 0)
      return Math.max(k, efSearch);
    if (metadata.efSearchConfigured)
      return Math.max(k, metadata.efSearch);
    return graphSize < 10_000 ? Math.max(k, DEFAULT_SEARCH_BEAM_FLOOR) : Math.max(k * 2, DEFAULT_SEARCH_BEAM_FLOOR);
  }

  /**
   * Answers a plain k-NN search by its pre-filter plan: the allow-list scored directly, merged with the delta buffer.
   */
  private List<Pair<RID, Float>> answerByPreFilter(final PreFilterPlan preFilter, final CandidateScorer scorer, final int k,
      final int[] ordinalMap, final TransactionVectorOverlay overlay, final WorkGuard guard) {
    metrics.incrementPreFilterSearches();
    if (preFilter.scored().isEmpty())
      return new ArrayList<>(0);
    final int scoredRows = preFilter.scoredRows(k);
    final List<Pair<RID, Float>> results = new ArrayList<>(Math.min(scoredRows, preFilter.scored().size() + 1));
    mergeWithDeltaScan(scorer, scoredRows, preFilter.scored(), results, overlay, guard);
    bruteForceScan(scorer, scoredRows, preFilter.scored(), results, ordinalMap, overlay, guard);
    return preFilter.nearestMembers(results, k);
  }

  /**
   * Answers a grouped search by its pre-filter plan (issue #6514).
   */
  private List<Pair<RID, Float>> answerGroupedByPreFilter(final PreFilterPlan preFilter, final CandidateScorer scorer,
      final int limit, final int groupSize, final Set<Object> onlyGroups, final float maxDistance, final int maxRows,
      final Function<RID, Object> groupKeyResolver, final int[] ordinalMap,
      final List<DeltaVectorEntry> deltaSnapshot, final TransactionVectorOverlay overlay, final GroupedCandidates candidates,
      final WorkGuard guard) {
    metrics.incrementPreFilterSearches();
    if (preFilter.scored().isEmpty())
      return Collections.emptyList();
    return preFilterGrouped(scorer, limit, groupSize, onlyGroups, maxDistance, maxRows, preFilter, groupKeyResolver,
        ordinalMap, deltaSnapshot, overlay, candidates, guard);
  }

  /**
   * Answers a PQ search by its pre-filter plan: re-ranked, the exact path's (the PQ-scaled one returns PQ distances, issue
   * #6502); otherwise the PQ-scored one of issue #6514.
   */
  private List<Pair<RID, Float>> answerApproximateByPreFilter(final PreFilterPlan preFilter, final boolean rerank,
      final VectorFloat<?> queryVectorFloat, final int k, final ScoreFunction.ApproximateScoreFunction scoreFunction,
      final RandomAccessVectorValues exactVectors, final int[] ordinalMap, final PQCodes codes, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    if (rerank)
      return answerByPreFilter(preFilter, exactScorer(queryVectorFloat, exactVectors), k, ordinalMap, overlay, guard);
    metrics.incrementPreFilterSearches();
    if (preFilter.scored().isEmpty())
      return new ArrayList<>(0);
    final int scoredRows = preFilter.scoredRows(k);
    final List<Pair<RID, Float>> results = new ArrayList<>(Math.min(scoredRows, preFilter.scored().size() + 1));
    // PQ-scaled, not exact (issue #6559 item 2): preFilterApproximate scores its ordinals from the PQ codes, so delta rows
    // merged here are ranked against - and returned alongside - approximate scores.
    mergeWithDeltaScanApproximate(queryVectorFloat, scoredRows, preFilter.scored(), results, overlay, codes.quantization(), guard);
    preFilterApproximate(scoreFunction, scoredRows, preFilter.scored(), results, ordinalMap, overlay, guard);
    return preFilter.nearestMembers(results, k);
  }

  /**
   * One walk of the PQ graph, on a searcher borrowed from the index-scoped pool and discarded rather than handed to the next
   * query when the walk stops halfway (issue #9896). A graph file written with the fusedPQ setting is walked on the codes
   * fused into its nodes, through the view of this searcher; any other graph on the memory-resident codes. The reranker is the
   * same either way (issue #10713).
   */
  private SearchResult walkApproximateGraph(final ImmutableGraphIndex pinnedGraph, final VectorFloat<?> queryVectorFloat,
      final ScoreFunction.ApproximateScoreFunction scoreFunction, final ScoreFunction.ExactScoreFunction reranker, final int k,
      final int rerankK, final boolean wideBeam, final Bits bitsFilter) {
    final GraphSearcherPool pool = getSearcherPool();
    final long poolEpoch = searcherPoolEpoch();
    final GraphSearcher searcher = pool.borrow(pinnedGraph, poolEpoch);
    boolean walked = false;
    try {
      final DefaultSearchScoreProvider ssp = scoreProviderFor(searcher, pinnedGraph, queryVectorFloat, scoreFunction, reranker);
      // JVector 4.0's search method uses (scoreProvider, topK, Bits) signature
      final SearchResult searchResult = wideBeam ?
          searcher.search(ssp, k, rerankK, 0.0f, 0.0f, bitsFilter) :
          searcher.search(ssp, k, bitsFilter);
      walked = true;
      return searchResult;
    } finally {
      if (walked)
        pool.release(searcher, pinnedGraph, poolEpoch);
      else
        pool.discard(searcher);
    }
  }

  /**
   * One walk of the graph for {@code k} neighbours with a beam of {@code beam}, on a searcher borrowed from the index-scoped
   * pool so its scratch state survives across queries (issue #5413). A walk {@code bitsFilter} or the guard stopped halfway
   * leaves the searcher mid-search, so it is discarded rather than handed to the next query (issue #9896).
   */
  private SearchResult walkGraph(final VectorFloat<?> queryVectorFloat, final ScoreFunction.ExactScoreFunction scoreFunction,
      final int k, final int beam, final Bits bitsFilter) {
    final GraphSearcherPool pool = getSearcherPool();
    final long poolEpoch = searcherPoolEpoch();
    // Pin the graph reference: a concurrent rebuild may swap the volatile field, and borrow/release must agree on which
    // graph the searcher belongs to.
    final ImmutableGraphIndex pooledGraph = graphIndex;
    final GraphSearcher searcher = pool.borrow(pooledGraph, poolEpoch);
    boolean walked = false;
    try {
      // A graph that carries the FusedPQ feature is walked on the PQ codes stored beside its nodes, and the best candidates
      // are scored again on the stored vectors; any other graph is walked on the stored vectors (issue #10514), or on the
      // one-bit codes of a BINARY index (issue #10968)
      final DefaultSearchScoreProvider ssp = scoreProviderFor(searcher, pooledGraph, queryVectorFloat, scoreFunction);
      final SearchResult searchResult = searcher.search(ssp, k, beam, 0.0f, 0.0f, bitsFilter);
      walked = true;
      return searchResult;
    } finally {
      if (walked)
        pool.release(searcher, pooledGraph, poolEpoch);
      else
        pool.discard(searcher);
    }
  }

  /**
   * The allow-list a pre-filter plan scores, and the one its answer must belong to (issue #10921). They are the same set but
   * for the candidates an index listed for a predicate it does not answer whole: those are all scored, which reads no
   * record, and then tested nearest first until the plan holds enough members, so a record is loaded only for a candidate
   * that could make the answer. An empty {@code scored} set has no member: the plan answers nothing.
   */
  private record PreFilterPlan(Set<RID> scored, Set<RID> members) {
    boolean testsMembers() {
      return members != scored;
    }

    /** How many rows the scan keeps: every candidate when they are tested afterwards, else {@code k}. */
    int scoredRows(final int k) {
      return testsMembers() ? (int) Math.min(Integer.MAX_VALUE, (long) scored.size() + k) : k;
    }

    /** The nearest {@code k} members of {@code ranked}, which is sorted nearest first. */
    List<Pair<RID, Float>> nearestMembers(final List<Pair<RID, Float>> ranked, final int k) {
      if (!testsMembers())
        return ranked;
      final List<Pair<RID, Float>> kept = new ArrayList<>(Math.min(k, ranked.size()));
      for (final Pair<RID, Float> candidate : ranked) {
        if (kept.size() >= k)
          break;
        if (members.contains(candidate.getFirst()))
          kept.add(candidate);
      }
      return kept;
    }
  }

  /**
   * Search for k nearest neighbors to the given vector and return results with their distances.
   * This method is similar to HnswVectorIndex.findNeighborsFromVector and avoids the need to
   * recalculate distances after the search.
   *
   * @param queryVector The query vector to search for
   * @param k           The number of neighbors to return
   *
   * @return List of pairs containing the RID and its <b>distance</b> from the query vector - not a similarity:
   *         smaller is closer, the list is already sorted ascending, and the nearest neighbour is first. The
   *         value is what {@code scoreToDistance()} makes of the engine's similarity score, so it can be
   *         negative (DOT_PRODUCT) or {@code Float.MAX_VALUE} (a EUCLIDEAN score at or below zero), and
   *         sorting it descending returns the furthest neighbours first (issue #7140).
   */
  public List<Pair<RID, Float>> findNeighborsFromVector(final float[] queryVector, final int k) {
    return findNeighborsFromVector(queryVector, k, -1, null);
  }

  public List<Pair<RID, Float>> findNeighborsFromVector(final float[] queryVector, final int k, final int efSearch) {
    return findNeighborsFromVector(queryVector, k, efSearch, null);
  }

  /**
   * Search for k nearest neighbors to the given vector within a filtered set of RIDs.
   * This method allows restricting the search space to specific records, useful for
   * filtering by user ID, category, or other criteria during graph traversal.
   *
   * @param queryVector The query vector to search for
   * @param k           The number of neighbors to return
   * @param allowedRIDs Optional set of RIDs to restrict search to (null means no filtering)
   *
   * @return List of pairs containing the RID and its <b>distance</b> from the query vector - not a similarity:
   *         smaller is closer, the list is already sorted ascending, and the nearest neighbour is first. The
   *         value is what {@code scoreToDistance()} makes of the engine's similarity score, so it can be
   *         negative (DOT_PRODUCT) or {@code Float.MAX_VALUE} (a EUCLIDEAN score at or below zero), and
   *         sorting it descending returns the furthest neighbours first (issue #7140).
   */
  public List<Pair<RID, Float>> findNeighborsFromVector(final float[] queryVector, final int k,
      final Set<RID> allowedRIDs) {
    return findNeighborsFromVector(queryVector, k, -1, allowedRIDs);
  }

  /**
   * Search for k nearest neighbors with configurable efSearch for recall tuning.
   *
   * @param queryVector The query vector to search for
   * @param k           The number of neighbors to return
   * @param efSearch    Search beam width (-1 uses index default). Higher values improve recall at cost of latency.
   * @param allowedRIDs Optional set of RIDs to restrict search to (null means no filtering)
   *
   * @return List of pairs containing the RID and its <b>distance</b> from the query vector - not a similarity:
   *         smaller is closer, the list is already sorted ascending, and the nearest neighbour is first. The
   *         value is what {@code scoreToDistance()} makes of the engine's similarity score, so it can be
   *         negative (DOT_PRODUCT) or {@code Float.MAX_VALUE} (a EUCLIDEAN score at or below zero), and
   *         sorting it descending returns the furthest neighbours first (issue #7140).
   */
  public List<Pair<RID, Float>> findNeighborsFromVector(final float[] queryVector, final int k, final int efSearch,
      final Set<RID> allowedRIDs) {
    return findNeighborsFromVector(queryVector, k, efSearch, allowedRIDs, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #findNeighborsFromVector(float[], int, int, Set)} bounded by the deadline and the termination of the statement
   * that runs it (issue #9896). The guard is checked in every loop of the search whose length is data - the graph walk,
   * the brute-force fallback, the BINARY rerank - and between the slices of every wait for a graph build, so a search
   * that is cancelled or runs out of time throws {@link QueryTerminatedException} or
   * {@link TimeoutException} promptly instead of running, or waiting, to the end. A graph build
   * this search was waiting for is NOT abandoned with it: other searches need it too.
   *
   * @param guard the bound to honour; the other overloads use the termination of the statement registered on the
   *              calling thread, if any, and no deadline
   */
  public List<Pair<RID, Float>> findNeighborsFromVector(final float[] queryVector, final int k, final int efSearch,
      final Set<RID> allowedRIDs, final WorkGuard guard) {
    checkIsValid();
    if (metadata.quantizationType != VectorQuantizationType.BINARY || k <= 0 || queryVector == null)
      return searchNeighbors(queryVector, k, efSearch, allowedRIDs, guard);
    return rerankedBinarySearch(queryVector, k, efSearch, metadata.rerankOversample, allowedRIDs, guard);
  }

  /**
   * The search of a BINARY index: the graph walk, scored on the one-bit codes (issue #10968), selects the candidates and
   * their stored vectors put them in order.
   *
   * @param rerankOversample candidates per requested neighbour to rerank; at least one per neighbour is always reranked,
   *                         since a BINARY index never answers with the distances of its codes
   */
  private List<Pair<RID, Float>> rerankedBinarySearch(final float[] queryVector, final int k, final int efSearch,
      final int rerankOversample, final Set<RID> allowedRIDs, final WorkGuard guard) {
    // BINARY keeps one bit per dimension, which cannot tell apart two vectors that share their bits (a record queried
    // by its own vector ties with every other record of the same signs). The graph answers with the oversampled
    // candidates and the stored float vectors put them in order, which is the "approximate search with reranking"
    // the quantization promises (issue #8960).
    //
    // A candidate whose record is gone by the time it is reranked is dropped, and a commit landing between the search
    // and the rerank deletes exactly the nearest records, which are the ones the candidate list is made of. So a
    // rerank that comes up short of k while candidates were dropped asks again with a larger budget, against the
    // state committed by then, instead of answering with fewer than k although the index holds them (issue #9396).
    //
    // How many candidates (issue #10968): k * rerankOversample, the knob a PRODUCT index reranks by too, and the whole beam
    // when an efSearch asks for more. The walk is scored on one-bit codes, and a wider beam only buys recall if what it
    // finds is reranked: the budget used to be a fixed k * BINARY_RERANK_OVERSAMPLE, so a beam past it was walked and then
    // cut back, and efSearch moved the cost of a BINARY search and never its recall.
    int candidatesToFetch = (int) Math.min(Integer.MAX_VALUE, Math.max((long) k * Math.max(1, rerankOversample),
        efSearch > 0 ? efSearch : metadata.efSearchConfigured ? metadata.efSearch : 0));
    List<Pair<RID, Float>> reranked = List.of();
    for (int attempt = 0; attempt < BINARY_RERANK_MAX_ATTEMPTS; attempt++) {
      final List<Pair<RID, Float>> candidates = searchNeighbors(queryVector, candidatesToFetch, efSearch, allowedRIDs, guard);
      reranked = rerankOnStoredVectors(queryVector, candidates, k, guard);

      final boolean answeredK = reranked.size() >= k;
      // The graph had fewer than the budget and none of them was dropped: the index simply holds fewer than k.
      final boolean indexExhausted = candidates.size() < candidatesToFetch && reranked.size() == candidates.size();
      if (answeredK || indexExhausted || candidatesToFetch > Integer.MAX_VALUE / BINARY_RERANK_OVERSAMPLE)
        break;
      // A budget that already covers every vector of the index cannot be widened into more candidates. Evaluated only
      // once the answer is known to be short. searchNeighbors sizes its beam to max(k, efSearch), so a wider budget
      // is always searched with at least that beam.
      if (candidatesToFetch >= vectorIndex().size() + deltaVectors.size())
        break;
      // Short of k because candidates were dropped (record gone). A commit removes the records before their index
      // entries, so the stale stretch is as wide as the commit's deletes: the budget grows geometrically to step over it.
      candidatesToFetch *= BINARY_RERANK_OVERSAMPLE;
    }
    return reranked;
  }

  /**
   * Re-scores {@code candidates} with the similarity function against the vectors the records store, nearest first,
   * truncated to {@code k}. A candidate whose record is gone or carries no usable vector is dropped: its approximate
   * distance is on another scale and cannot be ordered against the exact ones.
   * <p>
   * Each stored vector is read where its record lies on its page, into one array reused for every candidate, under one
   * acquisition of the database read lock (issue #11298): a read through the record layer cost two lookups, a copy of the
   * whole record and a new array per candidate, for the {@code k * rerankOversample} candidates of every search.
   */
  private List<Pair<RID, Float>> rerankOnStoredVectors(final float[] queryVector, final List<Pair<RID, Float>> candidates, final int k,
      final WorkGuard guard) {
    if (candidates.isEmpty())
      return candidates;

    final VectorFloat<?> query = vts.createFloatVector(queryVector);
    final StoredVectorReader reader = storedVectorReader();
    final float[] scratch = new float[metadata.dimensions];
    final List<Pair<RID, Float>> reranked = new ArrayList<>(candidates.size());
    getDatabase().executeInReadLock(() -> {
      int checked = 0;
      for (final Pair<RID, Float> candidate : candidates) {
        // One stored-vector read per candidate, and the candidates are k * oversample of them
        guard.checkPeriodically(++checked);
        final float[] stored = readRecordVectorArray(reader, candidate.getFirst(), scratch);
        // A BINARY graph keeps one bit per dimension, so the build cannot see a vector whose norm the float cosine cannot hold
        // (issue #11635): it is dropped here, where the stored vector is first scored as it is
        if (stored == null || isUnscorable(stored))
          continue;
        reranked.add(new Pair<>(candidate.getFirst(),
            scoreToDistance(metadata.similarityFunction, metadata.similarityFunction.compare(query, vts.createFloatVector(stored)))));
      }
      return null;
    });
    reranked.sort(Comparator.comparingDouble(Pair::getSecond));
    return reranked.size() > k ? new ArrayList<>(reranked.subList(0, k)) : reranked;
  }

  /**
   * The score provider for a walk of {@code graph} by {@code searcher}: the PQ codes fused into the nodes of an on-disk graph that has them score the walk
   * and {@code exact} re-ranks what it finds; every other graph scores both on {@code exact}.
   */
  private DefaultSearchScoreProvider scoreProviderFor(final GraphSearcher searcher, final ImmutableGraphIndex graph,
      final VectorFloat<?> queryVector, final ScoreFunction.ExactScoreFunction exact) {
    return scoreProviderFor(searcher, graph, queryVector, exact, exact);
  }

  /**
   * The score provider for a walk of {@code graph} by {@code searcher}: the PQ codes fused into the nodes of an on-disk graph that has them score the walk
   * and {@code reranker} scores what it finds; every other graph is walked on {@code walk}.
   * <p>
   * Both the exact walk ({@code walk} and {@code reranker} are the stored vectors) and the PQ walk of a PRODUCT index ({@code walk} is the
   * memory-resident PQ codes, {@code reranker} the stored vectors or those same codes) take it, so a graph file written with the {@code fusedPQ}
   * setting is read by the ungrouped SQL {@code vector.neighbors} and {@code db.index.vector.queryNodes} too, not only by the Java exact walk
   * (issue #10713). The grouped search ({@code groupBy}) keeps its exact walk and does not come here. The fused codes are encoded with the same
   * codebook as the memory-resident ones and sit beside the neighbour list of a node, in the page the walk loads anyway; jvector decodes them
   * with its own scorer, so the order of the walk can differ slightly from a walk on the memory-resident codes. The reranker is the same either way.
   * <p>
   * The fused score function reads the packed codes of a node through a graph view and leaves them, with the node's neighbour list, in <b>that view</b>,
   * while the walk takes the neighbour list from <b>its own</b> view. So it has to be handed the view of the searcher, as jvector's
   * {@code FusedPQ.approximateScoreFunctionFor} documents. Any graph file that has the feature is read through it, whatever the {@code fusedPQ} option
   * says, so files written by releases that wrote it keep working. The reader that was switched off for returning one result passed
   * {@code graph.getView()}, a fresh view the walk never looks at: the walk saw no neighbours of the entry node and stopped there (issue #10514).
   */
  private DefaultSearchScoreProvider scoreProviderFor(final GraphSearcher searcher, final ImmutableGraphIndex graph,
      final VectorFloat<?> queryVector, final ScoreFunction walk, final ScoreFunction.ExactScoreFunction reranker) {
    if (graph instanceof OnDiskGraphIndex diskGraph
        && diskGraph.getFeatureSet().contains(FeatureId.FUSED_PQ) && searcher.getView() instanceof OnDiskGraphIndex.View view) {
      final FusedPQ fusedPQ = (FusedPQ) diskGraph.getFeatures().get(FeatureId.FUSED_PQ);
      // jvector 4.0.2's FusedPQDecoder keeps the exact function it is handed but never calls it: the walk is scored on the fused
      // codes only, and the reranker reaches the answer through the provider's re-rank step alone, so walk is not needed here
      final DefaultSearchScoreProvider fused = new DefaultSearchScoreProvider(
          fusedPQ.approximateScoreFunctionFor(queryVector, metadata.similarityFunction, view, reranker), reranker);
      metrics.incrementFusedPQWalks();
      return fused;
    }
    return new DefaultSearchScoreProvider(walk, reranker);
  }

  /**
   * Runs a search under the database read lock and this index's read lock, taken in that order (issue #11836).
   * <p>
   * A search reads the vectors it scores through the database ({@code readStoredVectorInPlace}, the record fallback of
   * {@link ArcadePageVectorValues}), which takes the database read lock, while it holds this index's lock. Every writer of the
   * index takes the two the other way round: a commit applies its index changes under the database read lock, and a schema
   * change holds the database write lock. Taking the index lock first deadlocked a search with a DROP INDEX of its index (the
   * drop held the database lock and waited for the index lock, the search the opposite), and with a schema change of any
   * other type too: the database lock is fair, so a new reader waits behind a queued writer, the schema change waited for a
   * commit to leave the database read lock, and the commit waited for the index lock the search held. Taken first, the
   * database read lock is held for the whole search, so every read of the walk re-enters it and none of them waits.
   * <p>
   * Not around the graph build a search may wait for ({@code ensureGraphAvailable}, {@code rebuildGraphBeforeSearch}): a
   * build reads through the database while it holds {@code graphBuildLock}, so a search waiting for that lock under the
   * database read lock would deadlock with it behind a queued schema change.
   *
   * @param failure    what a failure of the search is reported as
   * @param fromMemory the graph the search could answer from memory when it started, see {@link #graphAnsweringFromMemory()}
   */
  private <T> T underSearchLocks(final String failure, final ImmutableGraphIndex fromMemory, final Callable<T> search) {
    failIfFileRetired(fromMemory);
    final T answered = getDatabase().executeInReadLock(() -> {
      lock.readLock().lock();
      try {
        return search.call();
      } catch (final QueryTerminatedException | TimeoutException | CommandExecutionException | NeedRetryException e) {
        // The guard stopped the search (issue #9896), or the engine reported a conflict its caller retries, such as a page of a file
        // dropped under the read (issue #12139): the statement's own answer, not a failure of the index. Wrapped, it would reach the
        // client as an IndexException, which no retry loop retries
        throw e;
      } catch (final Exception e) {
        // Whatever a search reads from a file a schema change has just retired fails in a way that says nothing about the index:
        // the caller retries, as for the check before it (issue #13296)
        final int fileId = getFileId();
        if (isFileRetired(fileId))
          throw retiredBySchemaChange(fileId, e);
        LogManager.instance().log(this, Level.SEVERE, failure, e);
        throw new IndexException(failure, e);
      } finally {
        lock.readLock().unlock();
      }
    });
    // Also afterwards: a search that had to load or build the graph, or the locations, from a file retired while it ran has what it
    // could read of it, which is nothing
    failIfFileRetired(fromMemory);
    return answered;
  }

  /**
   * The graph a search started now can answer from memory: the locations are resident and complete and a graph is resident, so
   * nothing it needs is read from a file; null when it has to load or build one of them.
   * <p>
   * Never for a BINARY index: its scorer reads the code of every candidate the code cache does not hold from the pages, with no
   * record to fall back on, and drops a candidate it cannot read. The cache can be absent (disabled, or refused by the heap
   * budget) or miss (an id evicted, a lost race on a slot), so a warm BINARY search over a retired file answered short.
   */
  private ImmutableGraphIndex graphAnsweringFromMemory() {
    return locationsMaterialized && locationLoadIncomplete == null && metadata.quantizationType != VectorQuantizationType.BINARY ?
        graphIndex :
        null;
  }

  /**
   * Refuses a search that reads the data file of its index, which a schema change has retired (issue #13296). A Raft follower applies
   * a replicated {@code COMPACT INDEX} by deleting the superseded files (the data file and the graph file of each sub-index) and only
   * then reloading the schema, which publishes the new index objects, so a search that resolved the previous generation in between
   * reads files that are gone. Those index objects were made by the previous entry of the same statement, so they are cold: the
   * location load logs the failure and carries on with no entries, or, with the locations loaded, the graph, whose persisted file is
   * gone too, is rebuilt from the pages of the data file, which cannot be read, and the search answered normally without the rows of
   * that sub-index. An exhaustive search lacked whole buckets for the 1 to 2 seconds the apply takes. The
   * caller retries, as for any other conflict with a schema change.
   * <p>
   * Only a search that reads the files is refused. One that started with the locations resident and complete and the graph resident
   * answers from memory, and reads the vectors it scores from the records when a page is not there, so its answer is complete and
   * refusing it would turn a correct answer into an error. It is refused all the same when the graph it used is not the one it
   * started with (a rebuild replaced it, and a rebuild reads the files), and when the location load failed. A graph that is not
   * resident is not "warm": with its persisted graph and its data file gone it is rebuilt from nothing.
   * <p>
   * The leader's own compaction is not affected: it swaps {@code mutable}, and so {@link #getFileId()}, before it drops the old file,
   * which {@link #isFileRetired(int)} takes into account.
   *
   * @param fromMemory the graph the search could answer from memory when it started, or null if it could not
   */
  private void failIfFileRetired(final ImmutableGraphIndex fromMemory) {
    if (fromMemory != null && fromMemory == graphIndex && locationsMaterialized && locationLoadIncomplete == null)
      return;
    final int fileId = getFileId();
    if (isFileRetired(fileId))
      throw retiredBySchemaChange(fileId, null);
  }

  /**
   * Whether the file {@code seenFileId}, which this index owned when the caller read {@link #getFileId()}, is gone and is still the
   * one it owns. Two reads cannot be atomic, so the id is read again once the file is found missing: a compaction swaps {@code mutable}
   * and only then drops the file it replaced (that is what a leader does to a healthy index), so an id that is no longer the index's
   * is a swap and not a retirement. The drop the first read observes follows the swap, and the file manager's map orders the two, so
   * the second read sees the new id.
   */
  boolean isFileRetired(final int seenFileId) {
    return !getDatabase().getFileManager().existsFile(seenFileId) && seenFileId == getFileId();
  }

  private ConcurrentModificationException retiredBySchemaChange(final int fileId, final Throwable cause) {
    final String message =
        "Vector index '" + indexName + "' was retired by a schema change (its file " + fileId + " is gone): retry the search";
    return cause == null ? new ConcurrentModificationException(message) : new ConcurrentModificationException(message, cause);
  }

  private List<Pair<RID, Float>> searchNeighbors(final float[] queryVector, final int requestedK, final int efSearch,
      final Set<RID> allowList, final WorkGuard guard) {
    // Track search metrics
    final long startTime = System.currentTimeMillis();
    metrics.incrementSearchOperations();

    try {
      // What this search can answer from memory, before it loads or builds anything (issue #13296)
      final ImmutableGraphIndex fromMemory = graphAnsweringFromMemory();
      failIfFileRetired(fromMemory);
      if (queryVector == null)
        throw new IllegalArgumentException("Query vector cannot be null");
      if (requestedK < 0)
        throw new IllegalArgumentException("k must be >= 0, got " + requestedK);

      if (queryVector.length != dimensionsForQuery(queryVector.length))
        throw new IllegalArgumentException(
            "Query vector dimension " + queryVector.length + " does not match index dimension " + metadata.dimensions);

      for (final float component : queryVector)
        if (!Float.isFinite(component))
          throw new IllegalArgumentException("Query vector components must be finite numbers: got " + component);

      // Check if query vector is all zeros (would cause NaN with cosine similarity)
      checkCosineQueryVector(queryVector);

      // Issue #6531 follow-up: k == 0 is a valid "no results wanted" request, but letting it reach
      // GraphSearcher.search() with topK == 0 throws a NullPointerException deep inside JVector's
      // reranking (NodeQueue.rerank), not an ArcadeDB exception. Short-circuit here, matching the
      // limit <= 0 behavior SQLFunctionVectorNeighbors already applies before ever calling in, and
      // skip the graph build/lock entirely since there is nothing left to search for.
      if (requestedK == 0)
        return Collections.emptyList();

      // A statement already terminated, or already past its deadline, gets no search at all (issue #9896)
      guard.check();

      // Ensure graph is available (lazy-load from disk if needed, or build if not persisted)
      ensureGraphAvailable(guard);

      // Issue #3679: rebuild graph if needed (sync for first build or small graphs, async for large graphs)
      rebuildGraphBeforeSearch(guard);

      // What the calling transaction has written to this index and not yet committed (issue #7378). Null - and
      // free - on every search that is not inside a transaction that has written here, which is every read-only
      // query. Resolved before the read lock because it reads the caller's own thread-confined transaction state,
      // not this index's.
      final TransactionVectorOverlay overlay = transactionOverlay();

      // Issue #5924: clamp k against the total addressable candidate count (persisted + delta) instead
      // of trusting the caller's raw value. Several call sites below treat k as an eager allocation size
      // - the ArrayList results buffers, and mergeWithDeltaScan's own `new PriorityQueue<>(k, ...)` - so a
      // caller-controlled k near Integer.MAX_VALUE (reachable once an overflowing Cypher/SQL argument
      // saturates instead of wrapping) would otherwise attempt a multi-GB allocation. A stale read of
      // vectorIndex.size()/deltaVectors.size() here only makes the clamp slightly conservative, never
      // unsafe, so it deliberately isn't taken under the read lock below.
      // The overlay's rows count toward the addressable candidates too: without them a search inside a transaction
      // that wrote the only rows there are would clamp k to zero and return nothing.
      //
      // Added, not netted: the rows the overlay supersedes are still counted by vectorIndex().size() and by the
      // buffer, so a transaction that rewrites rows makes this an over-estimate. That is deliberate and matches
      // what the clamp is for - it bounds an eager allocation, and the issue #5924 hazard it closes is a k near
      // Integer.MAX_VALUE, not a k one larger than the live count. Subtracting would cost a pass over the
      // superseded set on every search to tighten an allocation by a handful of entries, and an under-estimate
      // here would drop rows the caller asked for.
      final int k = Math.min(requestedK, Math.max(vectorIndex().size(), 0) + deltaVectors.size() + pendingCount(overlay));

      // The members of the allow-list in this bucket (issue #11765), taken before the read lock: a list with none answers here
      // with nothing, where an empty one would be no filter at all
      final Set<RID> allowedRIDs = allowListShare(allowList, k, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, guard);
      if (allowedRIDs != null && allowedRIDs.isEmpty() && !allowList.isEmpty())
        return Collections.emptyList();

      return underSearchLocks("Error performing vector search", fromMemory, () -> {
        if (graphIndex == null || vectorIndex().size() == 0) {
          // No graph yet — still return delta-only results if available, and the calling transaction's own
          // uncommitted rows are such results too (issue #7378): an empty index written to inside one transaction
          // has nothing anywhere else.
          if (!deltaVectors.isEmpty() || pendingCount(overlay) > 0) {
            final VectorFloat<?> qvf = vts.createFloatVector(queryVector);
            final List<Pair<RID, Float>> results = new ArrayList<>(k);
            mergeWithDeltaScan(qvf, k, allowedRIDs, results, overlay, guard);
            return results;
          }
          return Collections.emptyList();
        }

        // Convert query vector to VectorFloat
        final VectorFloat<?> queryVectorFloat = vts.createFloatVector(queryVector);

        // Snapshot the volatile ordinal->vectorId map once and use the same reference everywhere
        // below (filter, result extraction and brute-force fallback). The field can be reassigned
        // by a graph rebuild; reading it more than once would risk pairing an ordinal mapped through
        // a different array than the one captured by the vectors snapshot, returning RIDs scored
        // against the wrong vector (issue #4581).
        final int[] ordinalMap = this.ordinalToVectorId;

        final RandomAccessVectorValues vectors = searchVectorValues(ordinalMap);
        // Scores every candidate of this search, whichever plan it takes: a BINARY index on its one-bit codes, so the
        // walk, the scans and the delta buffer rank their rows on one scale (issue #10968)
        final CandidateScorer scorer = candidateScorer(queryVector, queryVectorFloat, vectors, ordinalMap);
        final ScoreFunction.ExactScoreFunction walkScore = scorer instanceof final BinaryQueryScorer binary ?
            binary :
            liveOnlyScoreFunction(queryVectorFloat, vectors);

        // The beam: an explicit efSearch (the query's or the index's), else sized to the graph (issue #3722). A short walk
        // is kept as it is: there used to be a second pass here - `if (firstPass.getNodes().length < k) searchResult =
        // searcher.resume(...)` - meant to widen the beam when the search came up short. It could only ever make things
        // worse, and issue #5873 is what it cost. A short first pass means the result queue never reached rerankK, and
        // JVector's searchOneLayer breaks early *only* once the queue is that full, so the loop must instead have run its
        // candidate queue dry - having expanded every node reachable from the entry point. resume() pushes the (empty)
        // evicted pile back onto that same empty queue and returns zero nodes, so the assignment threw the first pass away
        // and handed the caller nothing. Width was never what ran out either, so a wider fresh search would have visited
        // exactly the same nodes. What is actually left unreached at that point is whatever the graph cannot walk to, and
        // the only thing that finds it is the brute-force scan below - which is already there, already gated on the
        // shortfall, and now starts from the rows the graph did find instead of from nothing.
        final int beam = searchBeam(k, efSearch, graphIndex.size());

        // Issue #6502 pre-filter plan: below VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY (see its javadoc for why the
        // graph walk gets more expensive, not less, as the allow-list narrows), score the allow-list directly via
        // collectAllowedOrdinals/scoreOrdinal/bruteForceScan - the same walk the issue #3722 shortfall fallback
        // already uses - instead of duplicating it.
        final PreFilterPlan preFilter = preFilterPlan(allowedRIDs, ordinalMap, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0);
        if (preFilter != null)
          return answerByPreFilter(preFilter, scorer, k, ordinalMap, overlay, guard);

        // Only live vectors may enter the result heap. Accepting tombstones lets a query aimed at a deleted
        // neighbourhood fill its beam with them and stop, which is what returned an empty list (issue #5558).
        // The walk of a predicate an index can list is given up for the listing once it proves the predicate selective
        // (issue #10921)
        SearchResult searchResult;
        try {
          searchResult = walkGraph(queryVectorFloat, walkScore, k, beam,
              walkFilter(allowedRIDs, ordinalMap, overlay, guard, beam, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY));
        } catch (final LiveVectorBitsFilter.SelectiveWalkException e) {
          final PreFilterPlan listed = preFilterPlan(allowedRIDs, ordinalMap, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
              e.listingCap);
          if (listed != null)
            return answerByPreFilter(listed, scorer, k, ordinalMap, overlay, guard);
          // The predicate keeps more records than the walk met where it went: the walk answers after all, unbounded
          searchResult = walkGraph(queryVectorFloat, walkScore, k, beam,
              new LiveVectorBitsFilter(allowedRIDs, ordinalMap, vectorIndex(), supersededRIDs(overlay), guard));
        }

        recordGraphWalkCost(searchResult.getVisitedCount());

        LogManager.instance()
            .log(this, Level.FINE, "GraphSearcher returned %d nodes, graphSize=%d, vectorsSize=%d, ordinalToVectorIdLength=%d",
                searchResult.getNodes().length, graphIndex.size(), vectors.size(), ordinalMap.length);

        // Extract RIDs and scores from search results using ordinal mapping
        final List<Pair<RID, Float>> results = new ArrayList<>(k);
        int skippedOutOfBounds = 0;
        int skippedDeletedOrNull = 0;
        for (final SearchResult.NodeScore nodeScore : searchResult.getNodes()) {
          final int ordinal = nodeScore.node;
          if (ordinal >= 0 && ordinal < ordinalMap.length) {
            final int vectorId = ordinalMap[ordinal];
            final RID rid = vectorIndex().getRid(vectorId);
            if (rid != null) {
              // Post-filter by allowed RIDs (JVector may include entry node despite Bits filter)
              if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
                continue;

              // The same parity re-check, for the rows the calling transaction superseded (issue #7378).
              if (overlay != null && overlay.supersedes(rid))
                continue;

              results.add(new Pair<>(bindRid(rid), scoreToDistance(metadata.similarityFunction, nodeScore.score)));
            } else {
              skippedDeletedOrNull++;
            }
          } else {
            skippedOutOfBounds++;
          }
        }

        // Merge with delta vectors inserted since last graph rebuild. The buffer is taken once: the shortfall check below
        // counts its rows again, and has to count the ones this merge saw
        final List<DeltaVectorEntry> deltaView = mergedDelta(overlay);
        mergeWithDeltaScan(scorer, k, allowedRIDs, results, deltaView, guard);

        // Issue #3722: if graph search + delta merge could not fill the request, fall back to a brute-force scan.
        // This handles degraded graph quality after rebuilds with corrupted pages.
        // The budget is the LIVE vector count, not the ordinal map length: a tombstone-heavy graph carries ordinals
        // no query can ever return, and sizing the expectation on them asked for results that do not exist. It also
        // closes the case of a single surviving vector, where the old "less than 80% of what is available" guard
        // evaluated to `0 < 0` and suppressed the fallback that was the only thing left to answer the query.
        // VectorLocationIndex.size() is the live count only while the map does not evict, which since #5568 it never
        // does. On a bounded backend it is a lower bound, so this would under-estimate the budget and could leave the
        // fallback unfired when it should run - acceptable, since an evicting location map already makes the whole
        // index approximate, and the same assumption is what the auto-compaction ratio rests on.
        //
        // Issue #8057: the rows the calling transaction removed or rewrote are still in vectorIndex().size() - the
        // tombstones are written only when commit() replays the queued REMOVEs - but the walk, the loop above and the
        // scan below all exclude them, so counting them expected rows no search can return, and every search of the
        // transaction paid a full scan that found nothing and logged a WARNING about a healthy graph. They are netted
        // out only once a shortfall is seen, so a search that is not short never pays for resolving them. The rows the
        // transaction wrote are added to the budget in the same step: the merge above returns them, so leaving them out
        // lets each one hide a row of the graph the walk did not reach.
        //
        // Issue #13128: the live count also holds the vectors still in the delta buffer that no graph build has absorbed
        // (no ordinal), which the scan below cannot reach - it walks graph ordinals, and the merge above has already
        // covered the buffer. The budget used to be capped by the number of ordinals to keep a search left short only by
        // delta vectors from paying for a scan that finds nothing new, but the cap also let each delta-only row, which the
        // answer does count, hide a node of the graph the walk had not reached: an exhaustive search answered one record
        // short after one insert. The cap is now the ordinals plus the delta-only rows the search can return, which is
        // what the answer can hold when the graph is complete, and it is worked out only once the answer is short of
        // the live count, so a search that is not short pays nothing for it.
        final int live = vectorIndex().size();
        final int pending = pendingCount(overlay);
        int availableVectors = live + pending;
        int requested = Math.min(k, availableVectors);
        int expectedResults = capByAllowList(requested, allowedRIDs);
        if (results.size() < expectedResults && overlay != null) {
          // Counting stops at the rows the answer is short of: past that the netted budget can no longer exceed it
          availableVectors = live + pending - countSupersededLive(overlay, live + pending - results.size());
          requested = Math.min(k, availableVectors);
          expectedResults = capByAllowList(requested, allowedRIDs);
        }
        if (results.size() < expectedResults) {
          // Still short of the rows the index holds: the scan can complete only the nodes of the graph, so the budget
          // is what the graph and the buffer can hold between them
          availableVectors = Math.min(availableVectors, ordinalMap.length + countDeltaOnlyRows(deltaView, ordinalMap, guard));
          requested = Math.min(k, availableVectors);
          expectedResults = capByAllowList(requested, allowedRIDs);
        }
        // Issue #13149: a member of a plain allow-list that has no vector here (a sparse property, which only some records carry)
        // can never be answered, so the list's size is a budget no complete answer meets. Still short, the budget is capped by the
        // members the index can answer, counted only up to the budget itself
        int answerableMembers = -1;
        if (results.size() < expectedResults && isPlainAllowList(allowedRIDs)) {
          answerableMembers = countAnswerableMembers(allowedRIDs, overlay, expectedResults, guard);
          expectedResults = Math.min(expectedResults, answerableMembers);
        }
        if (results.size() < expectedResults) {
          logShortfallCompletion(results.size(), expectedResults, availableVectors, allowedRIDs, requested, answerableMembers);
          metrics.incrementBruteForceScans();
          bruteForceScan(scorer, k, allowedRIDs, results, ordinalMap, overlay, guard);
        }

        LogManager.instance()
            .log(this, Level.FINE, "Vector search returned %d results (skipped: %d out of bounds, %d deleted/null)",
                results.size(),
                skippedOutOfBounds, skippedDeletedOrNull);
        return results;
      });
    } finally {
      // Track search latency
      final long elapsed = System.currentTimeMillis() - startTime;
      metrics.addSearchLatency(elapsed);
    }
  }

  /**
   * The log line of the issue #3722 shortfall fallback, before the scan that completes the answer. Issue #6502: see
   * {@link #shortfallIsAllowListDriven}'s javadoc for why it is split. {@code requested} is the rows asked of this index
   * before the allow-list's size capped them (issue #11765). {@code answerableMembers} is how many members of a plain allow-list
   * this index can answer, counted up to the budget, or -1 when they were not counted (issue #13149): a list whose members with a
   * vector here are fewer than requested is as narrow as a list that short, whatever its size.
   */
  private void logShortfallCompletion(final int found, final int expectedResults, final int availableVectors,
      final Set<RID> allowedRIDs, final int requested, final int answerableMembers) {
    if (allowedRIDs instanceof PredicateRidSet)
      LogManager.instance().log(this, Level.FINE, """
              Graph search returned only %d results (expected %d, available %d) for index %s - the allow-list is a \
              predicate the walk met too few matches of, so completing the answer with a brute-force scan is the \
              expected cost of a selective predicate, not a sign the graph needs rebuilding""", found, expectedResults,
          availableVectors, indexName);
    else if (shortfallIsAllowListDriven(allowedRIDs, requested))
      LogManager.instance().log(this, Level.FINE, """
              Graph search returned only %d results (expected %d, available %d) for index %s - the RID \
              allow-list has only %d entries for this index, which is fewer than requested, so completing the answer \
              with a brute-force scan of the allow-list is expected, not a sign the graph needs rebuilding""", found,
          expectedResults, availableVectors, indexName, allowedRIDs.size());
    else if (answerableMembers >= 0 && answerableMembers < requested)
      LogManager.instance().log(this, Level.FINE, """
              Graph search returned only %d results (expected %d, available %d) for index %s - only %d of the %d \
              entries of the RID allow-list have a vector in this index, which is fewer than requested, so completing the \
              answer with a brute-force scan of the allow-list is expected, not a sign the graph needs rebuilding""", found,
          expectedResults, availableVectors, indexName, answerableMembers, allowedRIDs.size());
    else
      LogManager.instance().log(this, Level.WARNING, """
              Graph search returned only %d results (expected %d, available %d) for index %s - \
              falling back to brute-force scan (graph may need rebuilding)""", found, expectedResults, availableVectors,
          indexName);
  }

  /**
   * Issue #6502: tells apart the two reasons the issue #3722 shortfall fallback can fire, so the log line does not
   * blame the graph for a shortfall the allow-list itself made unavoidable. An allow-list narrower than
   * {@code expectedResults} can never be filled from the graph regardless of graph quality - that is a property of
   * the filter, and expected. Anything else reaching the fallback (no allow-list, or one wide enough to skip the
   * pre-filter plan and still come up short) is a genuine sign the graph search underperformed.
   * <p>
   * Extracted to a pure, testable predicate rather than left inline: a logic inversion here would silently swap
   * which condition gets the (rare, expected) FINE line and which keeps the WARNING an operator watches for.
   */
  static boolean shortfallIsAllowListDriven(final Set<RID> allowedRIDs, final int expectedResults) {
    // A predicate decides its members one candidate at a time, and its size says nothing about how many it accepts: a
    // selective one leaves every walk short whatever the graph's quality (issues #10169, #10782)
    return allowedRIDs != null && !allowedRIDs.isEmpty() && (allowedRIDs instanceof PredicateRidSet
        || allowedRIDs.size() < expectedResults);
  }

  /**
   * Search for k nearest neighbors with {@code groupBy} (issues #5761, #4071). Runs the HNSW traversal
   * with a liveness-only {@link LiveVectorBitsFilter}, applies the per-group cap to the score-ordered
   * output, and {@linkplain GraphSearcher#resume(int, int) resumes} the same walk while the answer is
   * still short of {@code limit} distinct groups.
   * <p>
   * <b>Why the cap is not in the traversal.</b> The first implementation pushed it into a group-aware
   * {@code Bits} filter. {@code Bits} is score-blind - JVector calls it on each popped candidate,
   * before any score is available to the caller - so groups were admitted in HNSW visit order. The
   * layer-0 walk starts wherever the greedy descent through the upper layers landed, which on a
   * sparse upper layer can be an entirely different cluster, and the {@code limit} distinct-group
   * slots were handed out there. The nearest group could be locked out of its own answer (#5761).
   * A score-aware variant cannot fix that either: once JVector has admitted a node into its result
   * heap, no filter can take it back, so a later better group has nothing to evict.
   * <p>
   * <b>Why one beam is not enough.</b> Reading the cap off a single fixed-width beam is score-exact
   * but under-answers: a group dense enough to fill the beam on its own leaves no room for the next
   * one, and a query aimed at a 100-member cluster comes back with one group where {@code limit}
   * were asked for. That is not a corner case, it is what {@code groupBy} exists for.
   * <p>
   * <b>Resume is what closes the gap.</b> {@code GraphSearcher.resume} continues the <em>same</em>
   * walk: the visited set and the candidate queue survive, so each pass yields strictly new nodes
   * further from the query, and the group state accumulates across passes. The search therefore
   * costs one beam in the common case and pays for more ground only when the groups are genuinely
   * short. It stops at the first of: all {@code limit} groups filled, the graph exhausted (a pass
   * that could not fill its beam), or the candidate budget below.
   * <p>
   * <b>The budget, and the one case that still under-answers.</b> Finding the {@code limit}-th
   * nearest group costs however many candidates separate the query from it, which the data decides -
   * a group with a million members closer than anything else needs a million candidates. The pool is
   * therefore capped at {@link #GROUPED_SEARCH_CANDIDATE_BUDGET_FACTOR} times the beam; hitting that
   * cap returns fewer than {@code limit} groups and increments {@code groupedSearchesShortOfLimit} in
   * {@link #getStats()}. Raise {@code efSearch} when that counter moves.
   * <p>
   * <b>A short answer is not always that case</b> (issue #6559). Coming back with fewer than {@code limit} groups
   * also happens when the walk simply ran out of graph to visit: the corpus holds fewer than {@code limit} distinct
   * group keys, the allow-list cannot reach that many, or the graph is degraded. No beam width conjures a group that
   * is not there, so those queries increment {@code groupedSearchesGroupsUnavailable} instead - which keeps
   * {@code groupedSearchesShortOfLimit} a counter an operator can act on, rather than one pinned high on every
   * query forever by ordinary low-cardinality {@code groupBy} data.
   * <p>
   * <b>The delta buffer is merged into the stream, not appended to the answer</b> (issue #6501). Every
   * vector written since the graph was last built lives in the delta buffer and is invisible to the
   * walk above, so a grouped query that ignored it answered from the corpus as of the last rebuild -
   * a full, exception-free, plausible answer over stale data, while the same query without
   * {@code groupBy} returned the newer rows. On stock knobs that window is up to
   * {@code min(rebuildGraphRatio * graphSize, maxPendingMutations)} rows wide and stays open for as
   * long as writes keep arriving, so it is the steady state under ingestion rather than a corner case.
   * <p>
   * Merging is the only way to add them: {@link GroupAdmissionState} hands out its slots
   * first-come-first-served, so a delta row offered after the walk would take a group its distance
   * never earned, and one offered before it would lock the walk out of groups it should have won. The
   * buffer is therefore scored once into a {@link ScoredCandidateCursor} and drained into the same
   * rank-ordered stream the walk feeds: before each graph candidate, every delta candidate at least as
   * near as it. A row offered by both sides - a vector left unreachable by a rebuild is re-queued into
   * the buffer while its graph node survives - is admitted once.
   * <p>
   * <b>The issue #3722 brute-force fallback is still skipped.</b> That one walks every vector in the
   * index whenever the graph search came up short, which for a grouped search is not evidence of a
   * degraded graph at all - it is the ordinary outcome of a cap that stops admitting. Callers that
   * want it should use {@link #findNeighborsFromVector} and apply the group admission post-filter at
   * the SQL layer.
   *
   * @param queryVector      query embedding
   * @param limit            max number of distinct groups to return; must be {@code > 0}
   * @param groupSize        max members per group; must be {@code > 0}
   * @param efSearch         search beam width override; {@code -1} uses the index default
   * @param allowedRIDs      optional RID whitelist
   * @param groupKeyResolver maps a candidate RID to its group key, or {@link GroupAdmissionState#UNRESOLVED} for a candidate
   *                         whose record it cannot read, which is skipped like a deleted one (issue #10002)
   *
   * @return list of (RID, distance) pairs sorted ascending by distance, capped at {@code limit *
   *         groupSize} entries with each distinct group key appearing at most {@code groupSize}
   *         times.
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorGrouped(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver) {
    return findNeighborsFromVectorGrouped(queryVector, limit, groupSize, efSearch, allowedRIDs, groupKeyResolver,
        WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #findNeighborsFromVectorGrouped(float[], int, int, int, Set, Function)} bounded by {@code guard}, as
   * {@link #findNeighborsFromVector(float[], int, int, Set, WorkGuard)} is (issue #9896).
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorGrouped(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver, final WorkGuard guard) {
    checkIsValid();
    if (limit <= 0 || groupSize <= 0)
      return Collections.emptyList();
    return groupedSearch(queryVector, limit, groupSize, efSearch, allowedRIDs, groupKeyResolver, null,
        Float.POSITIVE_INFINITY, guard);
  }

  /**
   * The nearest {@code groupSize} members of each of a FIXED set of groups (issue #8002), nearer than
   * {@code maxDistance}. No group outside {@code groupKeys} is admitted.
   * <p>
   * The second phase of a grouped search merged from several indexes (one per bucket): each index answers with its own
   * nearest {@code limit} groups, which settles the winners overall but not their members - an index that ranked a
   * winner outside its local top {@code limit} may still hold members of it. The caller asks such an index for exactly
   * those groups, and passes as {@code maxDistance} the distance beyond which nothing could displace a member it
   * already holds, so the walk stops as soon as it is past that point.
   *
   * @param groupKeys   the groups to fill; a key with no member here simply comes back absent
   * @param maxDistance only rows strictly nearer than this are returned; {@link Float#POSITIVE_INFINITY} for no bound
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorForGroups(final float[] queryVector, final Set<Object> groupKeys,
      final int groupSize, final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final float maxDistance) {
    return findNeighborsFromVectorForGroups(queryVector, groupKeys, groupSize, efSearch, allowedRIDs, groupKeyResolver,
        maxDistance, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #findNeighborsFromVectorForGroups(float[], Set, int, int, Set, Function, float)} bounded by {@code guard}, as
   * {@link #findNeighborsFromVector(float[], int, int, Set, WorkGuard)} is (issue #9896).
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorForGroups(final float[] queryVector, final Set<Object> groupKeys,
      final int groupSize, final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final float maxDistance, final WorkGuard guard) {
    checkIsValid();
    if (groupKeys == null || groupKeys.isEmpty() || groupSize <= 0)
      return Collections.emptyList();
    return groupedSearch(queryVector, groupKeys.size(), groupSize, efSearch, allowedRIDs, groupKeyResolver, groupKeys,
        maxDistance, guard);
  }

  /**
   * Both grouped searches: {@code onlyGroups == null} is {@link #findNeighborsFromVectorGrouped}, anything else is
   * {@link #findNeighborsFromVectorForGroups} with {@code limit == onlyGroups.size()}.
   */
  private List<Pair<RID, Float>> groupedSearch(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final Set<Object> onlyGroups, final float maxDistance, final WorkGuard guard) {
    if (metadata.quantizationType == VectorQuantizationType.BINARY && queryVector != null && groupKeyResolver != null)
      return rerankedGroupedSearch(queryVector, limit, groupSize, efSearch, allowedRIDs, groupKeyResolver, onlyGroups,
          maxDistance, guard);
    return groupedSearch(queryVector, limit, groupSize, efSearch, allowedRIDs, groupKeyResolver, onlyGroups, maxDistance,
        null, guard);
  }

  /**
   * The grouped twin of the BINARY rerank in {@link #findNeighborsFromVector} (issue #9633). The graph scores the
   * one-bit codes of the vectors (issue #10968), so its distances can neither order the candidates nor be
   * reported: a record queried by its own vector comes back at a non-zero distance, and a {@code maxDistance} bound
   * applied to that number drops the exact match.
   * <p>
   * Reranking what the cap already admitted would fix the reported distance but not the answer, because the cap is
   * first-come-first-served and the wrong members would already hold the slots. So the walk runs with both caps
   * widened - more members per group by {@link #BINARY_RERANK_OVERSAMPLE}, and enough groups to hold at least the rows the
   * ungrouped search would rerank for {@code limit * groupSize} neighbours ({@code rerankOversample} per neighbour, or the
   * efSearch beam), and never fewer than {@code limit * BINARY_RERANK_OVERSAMPLE} - and with no distance bound, since an
   * approximate distance cannot be compared with an exact one. Every candidate is then rescored on its stored float vector, and
   * the real cap and the real bound are applied to that rank-ordered list. The group key of each candidate is the one
   * the walk already resolved, so no record is resolved twice for it, and the exact distances are ranked in primitive
   * arrays through a {@link ScoredCandidateCursor}, which allocates nothing per candidate.
   * <p>
   * A restricted search (issue #8002) is asked to fill a fixed set of groups, so there is no group count to widen: only
   * the members per group are.
   * <p>
   * Cost: one stored-vector read per candidate, at most {@code BINARY_RERANK_OVERSAMPLE} times the rows the ungrouped search
   * reranks, and {@code limit * groupSize * BINARY_RERANK_OVERSAMPLE^2} at the least, on the first attempt (the walk clamps its
   * rows to the vectors the index holds): both caps can pick the wrong rows, so both are widened.
   * <p>
   * A candidate whose record is gone by the time it is rescored is dropped, and when that leaves the answer short of
   * its groups while the widened walk stopped before it had seen everything it could reach (see
   * {@link GroupedCandidates#truncated}), the walk is asked again with a wider budget, for the reason issue #9396 gives
   * in {@link #findNeighborsFromVector}.
   */
  private List<Pair<RID, Float>> rerankedGroupedSearch(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final Set<Object> onlyGroups, final float maxDistance, final WorkGuard guard) {
    final VectorFloat<?> query = vts.createFloatVector(queryVector);
    // The rows the ungrouped search would rerank for limit * groupSize neighbours, held at groupSize rows a group
    final long rows = Math.max((long) limit * groupSize * Math.max(1, metadata.rerankOversample),
        efSearch > 0 ? efSearch : metadata.efSearchConfigured ? metadata.efSearch : 0);
    final long groupsForRows = Math.max((long) limit * BINARY_RERANK_OVERSAMPLE, (rows + groupSize - 1) / groupSize);
    long oversample = BINARY_RERANK_OVERSAMPLE;
    List<Pair<RID, Float>> answer = Collections.emptyList();
    for (int attempt = 0; attempt < BINARY_RERANK_MAX_ATTEMPTS; attempt++) {
      // A restricted search (issue #8002) fills a fixed set of groups: only the members per group can be widened.
      final long widening = oversample / BINARY_RERANK_OVERSAMPLE;
      final int candidateGroups = onlyGroups != null ? limit :
          (int) Math.min(Integer.MAX_VALUE, groupsForRows > Long.MAX_VALUE / widening ? Long.MAX_VALUE : groupsForRows * widening);
      final int candidateGroupSize = (int) Math.min(Integer.MAX_VALUE, groupSize * oversample);

      final GroupedCandidates candidates = new GroupedCandidates(limit);
      // In admission order, aligned with candidates.groupKeys: the walk leaves them unsorted for this caller
      final List<Pair<RID, Float>> approximate = groupedSearch(queryVector, candidateGroups, candidateGroupSize, efSearch,
          allowedRIDs, groupKeyResolver, onlyGroups, Float.POSITIVE_INFINITY, candidates, guard);

      final int total = approximate.size();
      final float[] distances = new float[total];
      final int[] positions = new int[total];
      // Read in place into one reused array, under one acquisition of the read lock, as the ungrouped rerank (issue #11298)
      final StoredVectorReader reader = storedVectorReader();
      final float[] scratch = new float[metadata.dimensions];
      final int rescored = getDatabase().executeInReadLock(() -> {
        int scored = 0;
        for (int i = 0; i < total; i++) {
          guard.checkPeriodically(i);
          final float[] stored = readRecordVectorArray(reader, approximate.get(i).getFirst(), scratch);
          // the record is gone, or its vector is one the index never scores (see rerankOnStoredVectors): its approximate distance
          // cannot be ranked against the exact ones
          if (stored == null || isUnscorable(stored))
            continue;
          distances[scored] = scoreToDistance(metadata.similarityFunction,
              metadata.similarityFunction.compare(query, vts.createFloatVector(stored)));
          positions[scored] = i;
          scored++;
        }
        return scored;
      });

      final GroupAdmissionState groups =
          onlyGroups == null ? new GroupAdmissionState(limit, groupSize) : new GroupAdmissionState(onlyGroups, groupSize);
      answer = new ArrayList<>((int) Math.min(rescored, (long) limit * groupSize));
      final ScoredCandidateCursor exact = new ScoredCandidateCursor(distances, positions, rescored);
      while (!exact.isEmpty() && !groups.isFull()) {
        final float distance = exact.peekDistance();
        if (distance >= maxDistance)
          break;
        final int position = exact.poll();
        if (groups.admit(candidates.groupKeys.get(position)))
          answer.add(new Pair<>(approximate.get(position).getFirst(), distance));
      }

      // Short only because rescoring dropped records the widened walk had found: ask again past them. A walk that saw
      // everything it could reach already gave every candidate there is, and a wider cap would not add one.
      final boolean dropped = rescored < total;
      if (groups.isFull() || !candidates.truncated || !dropped || oversample > Integer.MAX_VALUE / BINARY_RERANK_OVERSAMPLE)
        break;
      // Caps that already cover every vector of the index cannot be widened into more candidates, as in findNeighborsFromVector
      if ((long) candidateGroups * candidateGroupSize >= (long) vectorIndex().size() + deltaVectors.size())
        break;
      oversample *= BINARY_RERANK_OVERSAMPLE;
    }
    return answer;
  }

  /**
   * What the widened walk of {@link #rerankedGroupedSearch} hands back besides its rows. {@code requestedGroups} is the
   * caller's own {@code limit}, the one the "short of limit" metrics are about, not the widened cap the walk ran with.
   */
  private static final class GroupedCandidates {
    private final int          requestedGroups;
    /** The group key of each row the walk admitted, in admission order: the walk's rows are left in that order too. */
    private final List<Object> groupKeys = new ArrayList<>();
    /**
     * Whether the walk stopped before it had seen every candidate it could reach: a widened cap turned away a candidate
     * of a group it could have held, the caps filled, or the candidate budget ended the walk. Only then can a wider walk
     * find candidates this one did not offer. Not set by a cap alone that is not the reason: a key outside the groups of a
     * restricted search is refused whatever the cap.
     */
    private       boolean      truncated;

    private GroupedCandidates(final int requestedGroups) {
      this.requestedGroups = requestedGroups;
    }
  }

  /**
   * The grouped walk itself. {@code candidates} is null for an ordinary search; the BINARY rerank passes one to collect
   * the group keys and the fill state of a walk it ran with widened caps.
   */
  private List<Pair<RID, Float>> groupedSearch(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowList, final Function<RID, Object> groupKeyResolver,
      final Set<Object> onlyGroups, final float maxDistance, final GroupedCandidates candidates, final WorkGuard guard) {
    if (groupKeyResolver == null)
      throw new IllegalArgumentException("groupKeyResolver must not be null");

    final long startTime = System.currentTimeMillis();
    metrics.incrementSearchOperations();

    try {
      if (queryVector == null)
        throw new IllegalArgumentException("Query vector cannot be null");

      if (queryVector.length != dimensionsForQuery(queryVector.length))
        throw new IllegalArgumentException(
            "Query vector dimension " + queryVector.length + " does not match index dimension " + metadata.dimensions);

      checkCosineQueryVector(queryVector);

      // What this search can answer from memory, before it loads or builds anything (issue #13296)
      final ImmutableGraphIndex fromMemory = graphAnsweringFromMemory();

      // A statement already terminated, or already past its deadline, gets no search at all (issue #9896)
      guard.check();
      ensureGraphAvailable(guard);
      rebuildGraphBeforeSearch(guard);

      // Rows the caller can receive at most: limit groups of groupSize each. Used as the floor on the
      // beam exactly the way the ungrouped path uses k, so the two efSearch policies stay in step.
      //
      // Issue #6066: the product is taken in long and clamped to the candidates this index can address, for
      // the same reason the ungrouped path clamps k (issue #5924). Neither factor is bounded anywhere on the
      // way in - this method is public API and the SQL layer's over-fetch cap only guards the
      // `vector.neighbors` entry point - and maxRows is an eager allocation size (`new ArrayList<>(maxRows)`
      // below). A plain int multiplication fails in both directions: limit=groupSize=50_000 is 2.5e9, which
      // wraps to a negative capacity and kills the search with an "Illegal Capacity" that names neither
      // input, and a product that does not wrap is still a capacity no heap can serve. The clamp cannot cost
      // a row - a grouped search cannot return more rows than the index holds vectors, and a beam wider than
      // the graph has nothing extra to look at. A stale read of vectorIndex.size()/deltaVectors.size() here
      // only makes it slightly conservative, never unsafe, which is why it is taken outside the read lock
      // below exactly as the ungrouped clamp is.
      // What the calling transaction has written to this index and not yet committed (issue #7378); see
      // findNeighborsFromVector for why it is resolved here rather than under the read lock, and why its rows
      // count toward the clamp below.
      final TransactionVectorOverlay overlay = transactionOverlay();

      final int maxRows = (int) Math.min((long) limit * groupSize,
          Math.max(vectorIndex().size(), 0) + (long) deltaVectors.size() + pendingCount(overlay));
      // The members of the allow-list in this bucket (issue #11765); see searchNeighbors
      final Set<RID> allowedRIDs = allowListShare(allowList, maxRows, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
          guard);
      if (allowedRIDs != null && allowedRIDs.isEmpty() && !allowList.isEmpty())
        return Collections.emptyList();
      return underSearchLocks("Error performing grouped vector search", fromMemory, () -> {
        final VectorFloat<?> queryVectorFloat = vts.createFloatVector(queryVector);

        // Volatile read pinned for the whole query, taken under the read lock because writers mutate this list in
        // place under the write lock. Every candidate the cursor built below points back into it by position.
        // The buffer as this transaction sees it, taken once and used by every plan below: the cursors the
        // GroupedSearchState builds point back into it by position, so the two must be the same list.
        final List<DeltaVectorEntry> deltaSnapshot = overlay == null ? deltaVectors : overlay.augment(deltaVectors);

        if (graphIndex == null || vectorIndex().size() == 0) {
          // No graph to walk yet - but the delta buffer can still answer, which is the same courtesy
          // findNeighborsFromVector extends. Before issue #6501 this returned an empty list even when every vector
          // in the index was sitting in the buffer.
          final GroupedSearchState deltaOnly = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows,
              allowedRIDs, groupKeyResolver, candidateScorer(queryVector, queryVectorFloat, null, null), deltaSnapshot, candidates, guard);
          if (!deltaOnly.mergesDelta())
            return Collections.emptyList();
          deltaOnly.drainDelta();
          if (deltaOnly.mergedFromDelta() > 0)
            metrics.incrementGroupedSearchesMergingDelta();
          return deltaOnly.finish();
        }

        // Snapshotted once and reused for the prefilter check, the vectors accessor and the Bits filter below, for
        // the same issue #4581 reason findNeighborsFromVector snapshots it: a concurrent rebuild must not pair an
        // ordinal from one mapping with a vector read through another.
        final int[] ordinalMap = ordinalToVectorId;

        final RandomAccessVectorValues vectors = searchVectorValues(ordinalMap);
        // One scorer for the walk, the pre-filter plan and the delta buffer, as on the ungrouped path (issue #10968)
        final CandidateScorer scorer = candidateScorer(queryVector, queryVectorFloat, vectors, ordinalMap);

        // Issue #6514 pre-filter plan: the grouped counterpart of the issue #6502 plan in findNeighborsFromVector -
        // see preFilterGrouped's javadoc for why it cannot simply call bruteForceScan.
        final int graphSize = graphIndex.size();
        // Beam width is chosen exactly the way the ungrouped path chooses it, with maxRows in place of k.
        final int effectiveEfSearch;
        if (efSearch > 0)
          effectiveEfSearch = Math.max(maxRows, efSearch);
        else if (metadata.efSearchConfigured)
          effectiveEfSearch = Math.max(maxRows, metadata.efSearch);
        else
          // The doubling is the second multiplication issue #6066 covers. maxRows is already clamped to the
          // index's own vector count, so it can only overflow on an index past ~1.07e9 vectors in one
          // bucket, but the long is free and the alternative is a negative beam width.
          effectiveEfSearch = graphSize < 10_000 ?
              Math.max(maxRows, DEFAULT_SEARCH_BEAM_FLOOR) :
              (int) Math.min(Integer.MAX_VALUE, Math.max((long) maxRows * 2, DEFAULT_SEARCH_BEAM_FLOOR));

        final PreFilterPlan preFilter = preFilterPlan(allowedRIDs, ordinalMap, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0);
        if (preFilter != null)
          return answerGroupedByPreFilter(preFilter, scorer, limit, groupSize, onlyGroups, maxDistance, maxRows,
              groupKeyResolver, ordinalMap, deltaSnapshot, overlay, candidates, guard);

        // Liveness-only Bits filter. Unlike the first grouped implementation, we do NOT apply
        // group-aware filtering during traversal: Bits is score-blind, so doing so lets the HNSW walk
        // hand the per-group budget to whatever cluster the entry-point descent happened to land in
        // (issue #5761). The group cap is applied to the score-ordered output below instead.
        // The first pass of a predicate an index can list is given up for the listing once it proves the predicate selective,
        // as on the ungrouped path (issue #10921)
        LiveVectorBitsFilter bitsFilter = walkFilter(allowedRIDs, ordinalMap, overlay, guard, effectiveEfSearch,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY);

        final ScoreFunction.ExactScoreFunction exactScoreFunction = scorer instanceof final BinaryQueryScorer binary ?
            binary :
            liveOnlyScoreFunction(queryVectorFloat, vectors);
        final DefaultSearchScoreProvider ssp = new DefaultSearchScoreProvider(exactScoreFunction, exactScoreFunction);

        final GraphSearcherPool pool = getSearcherPool();
        final long poolEpoch = searcherPoolEpoch();
        // Pin the graph reference: a concurrent rebuild may swap the volatile field, and borrow/release must
        // agree on which graph the searcher belongs to.
        final ImmutableGraphIndex pooledGraph = graphIndex;
        GraphSearcher searcher = pool.borrow(pooledGraph, poolEpoch);

        // topK is the whole beam, not maxRows: it is candidates, not rows, that the group cap consumes, and a
        // narrower topK would throw away scored candidates the cap still has a use for. It costs nothing to keep
        // them - topK never reaches the layer-0 traversal (searchLayer0 passes only rerankK to searchOneLayer) and
        // reranking is driven by rerankK too, so every one of these was already scored and reranked.
        SearchResult firstPass = null;
        if (bitsFilter.givesUpForTheListing()) {
          // Only the first pass may be given up: it has admitted nothing yet, and the passes that resume it walk a predicate
          // the first pass found broad enough
          try {
            firstPass = searcher.search(ssp, effectiveEfSearch, effectiveEfSearch, 0.0f, 0.0f, bitsFilter);
            bitsFilter.disarm();
          } catch (final LiveVectorBitsFilter.SelectiveWalkException e) {
            pool.discard(searcher);
            final PreFilterPlan listed = preFilterPlan(allowedRIDs, ordinalMap,
                GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, e.listingCap);
            if (listed != null)
              return answerGroupedByPreFilter(listed, scorer, limit, groupSize, onlyGroups, maxDistance, maxRows,
                  groupKeyResolver, ordinalMap, deltaSnapshot, overlay, candidates, guard);
            // The predicate keeps more records than the walk met where it went: the walk answers after all, unbounded
            bitsFilter = new LiveVectorBitsFilter(allowedRIDs, ordinalMap, vectorIndex(), supersededRIDs(overlay), guard);
            searcher = pool.borrow(pooledGraph, poolEpoch);
          } catch (final RuntimeException | Error e) {
            pool.discard(searcher);
            throw e;
          }
        }

        final GroupedSearchState state;
        int passes = 1;
        // Issue #6559 item 1: whether a short answer is actionable depends on whether the candidate budget cut the
        // walk short while the graph still had more to give - the case raising efSearch actually fixes - or the
        // walk simply ran out of graph to visit, whether because the corpus genuinely holds fewer than `limit`
        // distinct groupBy values (the common, expected case) or because the graph is degraded (issue #3722's case,
        // for which the plain k-NN path self-heals via bruteForceScan but the grouped path deliberately does not -
        // see this method's javadoc for why). Either way "raise efSearch" is the wrong advice there.
        //
        // Two independent signals feed that, both needed:
        //  - a pass that came back short of the beam (returned < effectiveEfSearch) means the walk hit dead ends -
        //    true even with plenty of candidateBudget left, e.g. a graph with unreachable islands (issue #3722);
        //  - examined >= graphSize after the loop, because candidateBudget is capped at graphSize (Math.min below):
        //    whenever the corpus is small enough that graphSize is the binding constraint, hitting the budget and
        //    exhausting the graph are the same event, and the last pass can still return a full beam if graphSize
        //    happens to be an exact multiple of the beam width - so a short final pass is not reliable on its own.
        boolean walkRanDry = false;
        int examined = 0;
        int visited = 0;
        boolean walked = false;
        try {
          state = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows, allowedRIDs, groupKeyResolver,
              scorer, deltaSnapshot, candidates, guard);

          final int candidateBudget = Math.min(graphSize,
              (int) Math.min(Integer.MAX_VALUE, (long) effectiveEfSearch * GROUPED_SEARCH_CANDIDATE_BUDGET_FACTOR));

          SearchResult searchResult = firstPass != null ?
              firstPass :
              searcher.search(ssp, effectiveEfSearch, effectiveEfSearch, 0.0f, 0.0f, bitsFilter);
          while (true) {
            final int returned = searchResult.getNodes().length;
            examined += returned;
            // Summed over the passes, not read off the last one: resume() continues the same walk, and it is the
            // whole walk this query paid for that the delta budget is measured against (issue #6797).
            visited += searchResult.getVisitedCount();
            admitGroupedCandidates(searchResult, ordinalMap, state, overlay);

            if (state.isFull())
              break;
            // A restricted search (issue #8002) has nothing to gain past its distance bound. Tested on the NEAREST
            // candidate of the pass, not its farthest: a resumed pass mostly moves outward, but it expands nodes the
            // previous one left on the frontier and can surface a candidate nearer than that pass's tail (see
            // finish()). Once even a pass's best is past the bound, the walk has moved beyond it.
            if (returned > 0 && maxDistance != Float.POSITIVE_INFINITY
                && scoreToDistance(metadata.similarityFunction, searchResult.getNodes()[0].score) >= maxDistance)
              break;
            // A pass that could not fill its beam ran the candidate queue dry: the reachable graph is
            // exhausted and no further pass can add anything. This is also what makes the loop terminate -
            // every pass that does not break here grew `examined` by a full beam.
            if (returned < effectiveEfSearch) {
              walkRanDry = true;
              break;
            }
            if (examined >= candidateBudget)
              break;

            // Each pass resolves the group key of a whole beam, one record read per candidate (issue #9896)
            guard.check();

            // resume() continues this same walk - the visited set and the candidate queue survive - so the
            // next pass returns strictly new nodes, further from the query than everything already seen.
            searchResult = searcher.resume(effectiveEfSearch, effectiveEfSearch);
            passes++;
          }
          walked = true;
        } finally {
          // Not handed to the next query when the guard stopped the walk halfway, see searchNeighbors
          if (walked)
            pool.release(searcher, pooledGraph, poolEpoch);
          else
            pool.discard(searcher);
        }
        recordGraphWalkCost(visited);
        // examined can never exceed graphSize - every pass contributes only nodes resume() had not already visited -
        // so reaching it here means every reachable node was walked, whichever break fired.
        final boolean graphExhausted = walkRanDry || examined >= graphSize;

        // The walk is over - the groups filled, the reachable graph ran out, or the candidate budget did. Whatever
        // is left in the cursor is further from the query than every graph candidate examined, so it is exactly what
        // a merged stream would offer next, and it takes whatever the cap still has free (issue #6501).
        state.drainDelta();
        if (state.mergedFromDelta() > 0)
          metrics.incrementGroupedSearchesMergingDelta();

        final List<Pair<RID, Float>> results = state.finish();
        if (candidates != null && !graphExhausted)
          candidates.truncated = true;

        // A restricted search is asked about groups this index may not hold at all, so coming back short is its normal
        // outcome and says nothing about efSearch. A walk widened for the BINARY rerank is measured against the groups
        // the caller asked for, not against its widened cap.
        final int requestedGroups = candidates == null ? limit : candidates.requestedGroups;
        if (onlyGroups == null && state.distinctGroups() < requestedGroups) {
          if (graphExhausted) {
            // Issue #6559 item 1/4: the walk ran the reachable graph dry rather than hitting the candidate budget -
            // raising efSearch cannot add candidates that do not exist. Counted separately so it does not pin the
            // actionable counter high on ordinary low-cardinality groupBy data, and so a degraded graph (issue
            // #3722) that quietly starves a grouped query leaves a trace instead of none at all.
            metrics.incrementGroupedSearchesGroupsUnavailable();
            LogManager.instance()
                .log(this, Level.FINE,
                    "Vector grouped search on index %s filled only %d of %d groups after %d pass(es) - the reachable graph ran out of candidates rather than the candidate budget, so raising efSearch will not help; either the corpus/allow-list has fewer than %d distinct groups, or REBUILD INDEX if that is unexpected",
                    indexName, state.distinctGroups(), requestedGroups, passes, requestedGroups);
          } else {
            metrics.incrementGroupedSearchesShortOfLimit();
            LogManager.instance()
                .log(this, Level.FINE,
                    "Vector grouped search on index %s filled only %d of %d groups after %d pass(es) - raise efSearch for wider group coverage",
                    indexName, state.distinctGroups(), requestedGroups, passes);
          }
        }

        LogManager.instance()
            .log(this, Level.FINE,
                """
                Vector grouped search returned %d results in %d group(s) over %d pass(es) (graphSize=%d, limit=%d, \
                groupSize=%d, %d row(s) merged from a %d-entry delta buffer, skipped: %d out of bounds, \
                %d deleted/null, %d group full, %d unresolved group, %d duplicate)""",
                results.size(), state.distinctGroups(), passes, graphSize, limit, groupSize, state.mergedFromDelta(),
                deltaSnapshot.size(), state.outOfBounds, state.deletedOrNull, state.groupFull, state.unresolvedGroup,
                state.duplicates);
        return results;
      });
    } finally {
      final long elapsed = System.currentTimeMillis() - startTime;
      metrics.addSearchLatency(elapsed);
    }
  }

  /**
   * Offers one pass of {@link #findNeighborsFromVectorGrouped}'s search output to the group cap, interleaved with
   * whatever the delta buffer has that is at least as near (issue #6501). The nodes arrive in descending score order
   * and every pass is strictly worse than the one before it, so feeding successive passes into the same
   * {@link GroupedSearchState} keeps the whole walk in rank order: the {@code groupSize} members admitted for a group
   * really are its best, and the {@code limit} groups admitted really are the nearest.
   */
  private void admitGroupedCandidates(final SearchResult searchResult, final int[] ordinalToVectorId,
      final GroupedSearchState state, final TransactionVectorOverlay overlay) {
    for (final SearchResult.NodeScore nodeScore : searchResult.getNodes()) {
      if (state.isFull())
        return;
      final int ordinal = nodeScore.node;
      if (ordinal < 0 || ordinal >= ordinalToVectorId.length) {
        state.outOfBounds++;
        continue;
      }
      final int vectorId = ordinalToVectorId[ordinal];
      final RID rid = vectorIndex().getRid(vectorId);
      if (rid == null) {
        state.deletedOrNull++;
        continue;
      }
      // The committed vector of a row the calling transaction superseded (issue #7378). Counted with the deleted
      // rows because that is what it is from this walk's point of view: a node whose row the answer must not carry.
      if (overlay != null && overlay.supersedes(rid)) {
        state.deletedOrNull++;
        continue;
      }
      final float distance = scoreToDistance(metadata.similarityFunction, nodeScore.score);

      // Everything in the delta buffer at least as near as this graph candidate outranks it, so it goes first. Ties
      // go to the buffer, which is also what makes the duplicate check inside admit() see the pair adjacently.
      state.drainDeltaUpTo(distance);
      if (state.isFull())
        return;

      // Defensive post-filter: JVector may include the entry node despite Bits, and the LiveVectorBitsFilter has
      // already enforced the liveness + RID-whitelist contract, so we only need to re-check the RID whitelist here
      // for parity with findNeighborsFromVector.
      state.admit(rid, distance);
    }
  }

  /**
   * Pre-filter plan for {@link #findNeighborsFromVectorGrouped} (issue #6514), the group-aware counterpart of the
   * issue #6502 plan in {@link #findNeighborsFromVector}: below the same selectivity threshold, resolve the
   * allow-list to its ordinals and score them directly instead of paying for a {@code Bits}-filtered HNSW walk that
   * gets more expensive, not less, as the allow-list narrows.
   * <p>
   * This cannot be a call to {@link #bruteForceScan} - that method is exact-score/ungrouped-only, and truncates to
   * {@code k} before the caller ever sees which group a row belongs to, which is exactly the information the group
   * cap needs. So every allow-listed candidate is scored and dedup'd through {@link #scoreOrdinal} (unbounded, no
   * {@code k} truncation), sorted once, and then walked in rank order through the same
   * {@link GroupedSearchState#admit} bookkeeping {@link #admitGroupedCandidates} applies to graph-walk output - the
   * two plans can therefore never disagree about which candidates the group cap keeps.
   * <p>
   * Like the graph-walk path it merges the delta buffer into the same rank-ordered stream (issue #6501) and skips
   * the issue #3722 brute-force fallback; see {@link #findNeighborsFromVectorGrouped}'s javadoc for why the two are
   * decided differently. Merging matters more here, not less: an allow-list is usually a set of records the caller
   * just wrote, so "narrow enough to reach this plan" and "still in the delta buffer" are the same query, and this
   * plan used to answer it empty.
   * <p>
   * The candidates an index listed for a predicate it does not answer whole are scored without a test, and admitted as
   * members only: {@link GroupedSearchState#admit} tests each in rank order, so a record is loaded only for a candidate the
   * walk reaches (issue #10921).
   */
  private List<Pair<RID, Float>> preFilterGrouped(final CandidateScorer scorer, final int limit, final int groupSize,
      final Set<Object> onlyGroups, final float maxDistance, final int maxRows, final PreFilterPlan preFilter,
      final Function<RID, Object> groupKeyResolver, final int[] ordinalMap, final List<DeltaVectorEntry> deltaSnapshot,
      final TransactionVectorOverlay overlay, final GroupedCandidates rerankCandidates, final WorkGuard guard) {
    final int[] candidates = collectAllowedOrdinals(preFilter.scored(), ordinalMap);
    final RidHashSet seenRIDs = new RidHashSet(candidates.length);
    final List<Pair<RID, Float>> scored = new ArrayList<>(candidates.length);
    for (int i = 0; i < candidates.length; i++) {
      guard.checkPeriodically(i);
      scoreOrdinal(candidates[i], scorer, preFilter.scored(), scored, ordinalMap, seenRIDs, overlay);
    }
    scored.sort(Comparator.comparing(Pair::getSecond));

    final GroupedSearchState state = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows,
        preFilter.members(), groupKeyResolver, scorer, deltaSnapshot, rerankCandidates, guard);
    for (final Pair<RID, Float> candidate : scored) {
      if (state.isFull() || candidate.getSecond() >= maxDistance)
        break;
      state.drainDeltaUpTo(candidate.getSecond());
      if (state.isFull())
        break;
      state.admit(candidate.getFirst(), candidate.getSecond());
    }
    // Whatever the allow-list still has in the delta buffer is further away than every ordinal scored above, so it
    // comes last - the same place the graph-walk plan puts it.
    state.drainDelta();
    if (state.mergedFromDelta() > 0)
      metrics.incrementGroupedSearchesMergingDelta();

    final int requestedGroups = rerankCandidates == null ? limit : rerankCandidates.requestedGroups;
    if (onlyGroups == null && state.distinctGroups() < requestedGroups) {
      // Issue #6559 item 1: this plan has no efSearch/candidate-budget concept at all - every allow-listed candidate
      // is scored up front - so a shortfall here is never the "raise efSearch" case groupedSearchesShortOfLimit
      // means on the graph-walk plan. It counts under groupedSearchesGroupsUnavailable instead, alongside that
      // plan's own non-actionable exhaustion case.
      metrics.incrementGroupedSearchesGroupsUnavailable();
      // Deliberately not claiming this is "expected": that is only true when the scored set itself is under limit.
      // An allow-list wide enough to clear limit can still land here if its candidates cluster into fewer than
      // limit distinct groups, or enough of them fail group-key resolution - the summary log line below breaks the
      // candidate count out against groupFull/unresolvedGroup, which is what actually tells the two apart.
      LogManager.instance()
          .log(this, Level.FINE,
              """
              Vector grouped pre-filter search on index %s filled only %d of %d groups from %d allow-listed \
              candidate(s) (%d scored from the graph, %d from the delta buffer) - either the allow-list itself is \
              narrower than %d distinct groups, or its candidates cluster into fewer than %d groups; see the result \
              summary below for which""",
              indexName, state.distinctGroups(), requestedGroups, scored.size() + state.deltaCandidates(), scored.size(),
              state.deltaCandidates(), requestedGroups, requestedGroups);
    }

    LogManager.instance()
        .log(this, Level.FINE,
            """
            Vector grouped pre-filter search returned %d results in %d group(s) over %d graph candidate(s) and \
            %d delta candidate(s) (limit=%d, groupSize=%d, %d row(s) merged from the delta buffer, skipped: \
            %d group full, %d unresolved group, %d duplicate)""",
            state.results().size(), state.distinctGroups(), scored.size(), state.deltaCandidates(), limit, groupSize,
            state.mergedFromDelta(), state.groupFull, state.unresolvedGroup, state.duplicates);
    return state.finish();
  }

  /**
   * Everything one grouped query accumulates: the per-group cap, the rows admitted so far, the delta buffer merged
   * into the candidate stream (issue #6501), and the per-query skip counters.
   * <p>
   * One object rather than eight parameters because the two plans that can answer a grouped query - the graph walk
   * of {@link #findNeighborsFromVectorGrouped} and the narrow-allow-list plan of {@link #preFilterGrouped} - have to
   * agree on every one of them, and while they travelled positionally the two call sites could drift apart in
   * silence. The only thing a plan now chooses is the order it offers candidates in; what "admit" means is here, and
   * is the same for both.
   * <p>
   * Candidates must be offered in ascending distance order, for the reason {@link GroupAdmissionState} documents:
   * the cap is first-come-first-served, so only a rank-ordered stream makes "first" mean "nearest".
   * <p>
   * Query-scoped, never shared, never thread-safe.
   */
  private final class GroupedSearchState {
    private final Set<RID>               allowedRIDs;
    private final Function<RID, Object>  groupKeyResolver;
    private final GroupAdmissionState    groups;
    private final Set<Object>            onlyGroups;
    /** Rows at or beyond this distance are never admitted (issue #8002); positive infinity for no bound. */
    private final float                  maxDistance;
    private final List<Pair<RID, Float>> results;

    // The delta buffer, scored once and drained in rank order. The cursor's payloads are positions in the snapshot,
    // which is pinned for the life of the query. Null when the buffer held nothing this query could use.
    private final List<DeltaVectorEntry> deltaSnapshot;
    private final ScoredCandidateCursor  deltaCursor;
    private final int                    deltaCandidates;

    // Only allocated when a delta merge is actually running. The merge is the one thing that can offer the same RID
    // twice - a vector left unreachable by a rebuild is re-queued into the buffer while its graph node survives (see
    // buildGraphFromScratch) - and a query with nothing to merge should not pay for a set that can never fire.
    private final RidHashSet admitted;

    // Null unless the walk feeds the BINARY rerank (issue #9633), which needs the group key of every admitted row.
    private final GroupedCandidates rerankCandidates;

    private int outOfBounds;
    private int deletedOrNull;
    private int groupFull;
    private int unresolvedGroup;
    private int duplicates;
    private int fromDelta;

    private GroupedSearchState(final int limit, final int groupSize, final Set<Object> onlyGroups, final float maxDistance,
        final int maxRows, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
        final CandidateScorer scorer, final List<DeltaVectorEntry> deltaSnapshot, final GroupedCandidates rerankCandidates,
        final WorkGuard guard) {
      this.allowedRIDs = allowedRIDs;
      this.onlyGroups = onlyGroups;
      this.rerankCandidates = rerankCandidates;
      this.groupKeyResolver = groupKeyResolver;
      this.groups = onlyGroups == null ? new GroupAdmissionState(limit, groupSize) : new GroupAdmissionState(onlyGroups, groupSize);
      this.maxDistance = maxDistance;
      // maxRows, not limit * groupSize: the caller has already clamped that product in long and to what the index
      // can address (issue #6066) - recomputing it here in int would reopen the same overflow the caller closed.
      this.results = new ArrayList<>(maxRows);
      this.deltaSnapshot = deltaSnapshot;
      this.deltaCursor = scoreDeltaCandidates(scorer, allowedRIDs, deltaSnapshot, guard);
      this.deltaCandidates = deltaCursor == null ? 0 : deltaCursor.size();
      this.admitted = deltaCursor == null ? null : new RidHashSet(maxRows);
    }

    private boolean isFull() {
      return groups.isFull();
    }

    private int distinctGroups() {
      return groups.distinctGroups();
    }

    private boolean mergesDelta() {
      return deltaCursor != null;
    }

    /** Delta candidates this query could have used, before the cap decided how many of them it actually wanted. */
    private int deltaCandidates() {
      return deltaCandidates;
    }

    /** Rows of the answer that came out of the delta buffer rather than the graph. */
    private int mergedFromDelta() {
      return fromDelta;
    }

    private List<Pair<RID, Float>> results() {
      return results;
    }

    /**
     * Offers one candidate to the cap. Both plans reach the cap through here - the RID-whitelist re-check, the
     * duplicate check, the group-key resolution and its failure handling, and the cap itself - so the graph-walk and
     * pre-filter plans cannot answer the same grouped query differently depending only on which one a narrow
     * allow-list happened to route to.
     */
    private void admit(final RID rid, final float distance) {
      if (distance >= maxDistance)
        return;
      // Redundant for two of the three sources - scoreDeltaCandidates filters the cursor on the way in, and
      // preFilterGrouped's scoreOrdinal filtered before it sorted - and kept anyway, at one hash lookup per
      // candidate. Making it conditional on where the candidate came from is how the whitelist ends up enforced on
      // some paths and not others, which is the class of divergence this whole object exists to prevent.
      if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
        return;

      // Caught before the cap sees it, so a row offered by both sides of the merge never spends two group slots. A
      // candidate the cap REJECTED is deliberately not remembered: the cap only ever gets fuller, so a second offer
      // of it is rejected again anyway, and remembering it would cost a set entry per skipped row.
      if (admitted != null && admitted.contains(rid)) {
        duplicates++;
        return;
      }

      final Object groupKey;
      try {
        groupKey = groupKeyResolver.apply(rid);
      } catch (final RuntimeException e) {
        // Same verdict the traversal-integrated filter gave an unresolvable candidate: drop it. Counted apart from
        // the cap hits so the log does not read a resolver fault as a full group.
        unresolvedGroup++;
        return;
      }
      // A record the resolver could not read right now (issue #10002) gets the same verdict, and must not reach the cap
      // below: it would read there as a full group and mark a BINARY rerank walk truncated for nothing.
      if (groupKey == GroupAdmissionState.UNRESOLVED) {
        unresolvedGroup++;
        return;
      }
      if (!groups.admit(groupKey)) {
        groupFull++;
        // A cap, not the restriction to a group set, turned the candidate away: a wider cap would have kept it
        if (rerankCandidates != null && (onlyGroups == null || onlyGroups.contains(groupKey)))
          rerankCandidates.truncated = true;
        return;
      }

      if (admitted != null)
        admitted.add(rid);
      results.add(new Pair<>(bindRid(rid), distance));
      if (rerankCandidates != null)
        rerankCandidates.groupKeys.add(groupKey);
    }

    /**
     * Offers every delta candidate at least as near as {@code distance} to the cap, in rank order. Called just
     * before each graph candidate, so the two streams interleave by distance rather than one being appended to the
     * other - which is the whole point: the cap is first-come-first-served, so appending in either direction hands
     * a group slot to a row that did not earn it.
     */
    private void drainDeltaUpTo(final float distance) {
      if (deltaCursor == null)
        return;
      while (!deltaCursor.isEmpty() && deltaCursor.peekDistance() <= distance) {
        if (groups.isFull())
          return;
        final float candidateDistance = deltaCursor.peekDistance();
        final int before = results.size();
        admit(deltaSnapshot.get(deltaCursor.poll()).rid, candidateDistance);
        if (results.size() > before)
          fromDelta++;
      }
    }

    /** Drains the rest of the buffer, for the point at which no graph candidate can outrank what is left. */
    private void drainDelta() {
      drainDeltaUpTo(Float.POSITIVE_INFINITY);
    }

    /**
     * Sorts the admitted rows and hands them over. The passes of a resumed walk are each score-ordered and start
     * below where the previous one stopped, so the rows are collected in rank order already - with one exception: a
     * resumed pass expands nodes the previous one left on the frontier, and a neighbour of a mediocre node can
     * outrank the worst row already admitted. That is the same greedy-stop approximation the ungrouped path lives
     * with, and it is far too rare to justify buffering every candidate and sorting before the cap; but the return
     * contract says "ascending by distance", so make it true. At most {@code limit * groupSize} entries, so the sort
     * is free.
     */
    private List<Pair<RID, Float>> finish() {
      if (rerankCandidates != null) {
        if (groups.isFull())
          rerankCandidates.truncated = true;
        // Left in admission order, aligned with rerankCandidates.groupKeys: the rerank orders them on exact distances
        return results;
      }
      results.sort(Comparator.comparing(Pair::getSecond));
      return results;
    }
  }

  /**
   * Scores the delta buffer for one grouped query and returns it as a rank-ordered cursor, or {@code null} when
   * there is nothing in it this query can use (issue #6501).
   * <p>
   * The whole buffer is scored, not a top-k slice of it: see {@link ScoredCandidateCursor}'s javadoc for why the
   * group cap makes a bounded heap lose rows the answer needs. Scoring an entry that still carries its payload
   * allocates nothing - delta entries are stored already converted to {@link VectorFloat} for exactly this reason
   * (issue #5391) - and the two arrays handed to the cursor are the only per-query allocation, at 8 bytes per
   * buffered vector. An entry whose payload the heap budget declined costs a page read and one conversion of its
   * own (issue #7357).
   */
  private ScoredCandidateCursor scoreDeltaCandidates(final CandidateScorer scorer, final Set<RID> allowedRIDs,
      final List<DeltaVectorEntry> deltaSnapshot, final WorkGuard guard) {
    // No overlay parameter here on purpose: `deltaSnapshot` is already the merged view. The grouped search takes it
    // once, at the top of findNeighborsFromVectorGrouped, and hands the same list to every plan and to the
    // GroupedSearchState that indexes back into it by position - so the calling transaction's own pending rows
    // arrive here as ordinary entries (issue #7378), carrying PENDING_VECTOR_ID, which is what the isTombstoned()
    // guard below is for.
    final int buffered = deltaSnapshot.size();
    if (buffered == 0)
      return null;

    final float[] distances = new float[buffered];
    final int[] positions = new int[buffered];
    // Hoisted for the same reason mergeWithDeltaScan hoists them (issue #6797): this loop runs once per buffered
    // vector per grouped query, and vectorIndex() is a volatile read behind a materialization check while
    // isDeleted() is a hash lookup that an index carrying no tombstones can never answer true.
    final VectorLocationIndex locations = vectorIndex();
    final boolean anyDeleted = locations.getDeletedCount() > 0;
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    final VectorSimilarityFunction similarity = metadata.similarityFunction;
    int kept = 0;
    for (int i = 0; i < buffered; i++) {
      // The search's bound, as in mergeWithDeltaScan (issue #11110)
      if (guard != null)
        guard.checkPeriodically(i + 1);
      final DeltaVectorEntry entry = deltaSnapshot.get(i);
      if (filtered && !allowedRIDs.contains(entry.rid))
        continue;
      // The same tombstone check mergeWithDeltaScan applies, asked of the tombstone set for the same reason - see
      // its javadoc for why a resident location cannot answer it and why it stays despite being unreachable today.
      if (anyDeleted && isTombstoned(entry.vectorId, locations))
        continue;
      // Read back when the buffer declined to keep the payload, skipped when even that fails - the same answer
      // mergeWithDeltaScan gives, for the same reason (issue #7357).
      final float score = scorer.delta(entry);
      if (Float.isNaN(score))
        continue;
      distances[kept] = scoreToDistance(similarity, score);
      positions[kept] = i;
      kept++;
    }
    // `kept`, not `buffered`: the entries an allow-list or a tombstone rejected were never compared, and the
    // amortization guard has to be charged for comparisons actually performed - see mergeWithDeltaScan.
    recordDeltaScanWork(kept);
    return kept == 0 ? null : new ScoredCandidateCursor(distances, positions, kept);
  }

  /**
   * Search for k nearest neighbors using zero-disk-I/O approximate search with Product Quantization.
   * <p>
   * This method uses pre-computed PQ vectors in memory for both HNSW navigation AND scoring,
   * completely bypassing disk I/O for the vector data. This enables microsecond-level latency
   * at the cost of slightly lower recall compared to exact search.
   * <p>
   * Requirements:
   * - Index must be configured with quantizationType=PRODUCT
   * - PQ data must be built and loaded (happens automatically during graph build)
   * <p>
   * If PQ is not available, falls back to the regular findNeighborsFromVector method.
   *
   * @param queryVector The query vector to search for
   * @param k           The number of neighbors to return
   *
   * @return List of pairs containing the RID and its approximate <b>distance</b> from the query vector - not a similarity:
   *         smaller is closer, the list is already sorted ascending, and the nearest neighbour is first. The
   *         value is what {@code scoreToDistance()} makes of the engine's similarity score, so it can be
   *         negative (DOT_PRODUCT) or {@code Float.MAX_VALUE} (a EUCLIDEAN score at or below zero), and
   *         sorting it descending returns the furthest neighbours first (issue #7140).
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorApproximate(final float[] queryVector, final int k) {
    return findNeighborsFromVectorApproximate(queryVector, k, null);
  }

  /**
   * Search for k nearest neighbors using zero-disk-I/O approximate search with Product Quantization,
   * optionally filtering to a specific set of RIDs.
   * <p>
   * This method uses pre-computed PQ vectors in memory for both HNSW navigation AND scoring,
   * completely bypassing disk I/O for the vector data. This enables microsecond-level latency
   * at the cost of lower recall compared to exact search: the PQ scores are not re-ranked, so the recall stops improving
   * at any beam. See {@link #findNeighborsFromVectorApproximate(float[], int, int, int, Set, WorkGuard)} to re-rank the
   * candidates on the stored vectors (issue #10514).
   *
   * @param queryVector The query vector to search for
   * @param k           The number of neighbors to return
   * @param allowedRIDs Optional set of RIDs to restrict search to (null means no filtering)
   *
   * @return List of pairs containing the RID and its approximate <b>distance</b> from the query vector - not a similarity:
   *         smaller is closer, the list is already sorted ascending, and the nearest neighbour is first. The
   *         value is what {@code scoreToDistance()} makes of the engine's similarity score, so it can be
   *         negative (DOT_PRODUCT) or {@code Float.MAX_VALUE} (a EUCLIDEAN score at or below zero), and
   *         sorting it descending returns the furthest neighbours first (issue #7140).
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorApproximate(final float[] queryVector, final int k,
      final Set<RID> allowedRIDs) {
    return findNeighborsFromVectorApproximate(queryVector, k, allowedRIDs, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #findNeighborsFromVectorApproximate(float[], int, int, int, Set, WorkGuard)} without an allow-list, bounded only
   * by the deadline of the statement running on the calling thread, if any.
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorApproximate(final float[] queryVector, final int k, final int efSearch,
      final int rerankOversample) {
    return findNeighborsFromVectorApproximate(queryVector, k, efSearch, rerankOversample, null,
        WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #findNeighborsFromVectorApproximate(float[], int, Set)} bounded by {@code guard} (issue #9896). The PQ walk
   * itself is microseconds and is left alone; what the guard bounds is the wait for a graph build in front of it and the
   * exact search it falls back to.
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorApproximate(final float[] queryVector, final int k,
      final Set<RID> allowedRIDs, final WorkGuard guard) {
    return findNeighborsFromVectorApproximate(queryVector, k, -1, 0, allowedRIDs, guard);
  }

  /**
   * The search every caller that does not choose a path asks for (issue #10514): SQL {@code vector.neighbors}, the openCypher
   * procedure {@code db.index.vector.queryNodes} and the fluent select share it, so one index answers the same way whichever
   * door a query comes in by.
   * <p>
   * A PRODUCT index walks its graph on the PQ codes and scores the best {@code k * rerankOversample} candidates on the stored
   * vectors ({@link #findNeighborsFromVectorApproximate(float[], int, int, int, Set, WorkGuard)}), and a BINARY index does the
   * same on its one-bit codes (issue #10968); every other quantization takes the exact walk of
   * {@link #findNeighborsFromVector(float[], int, int, Set, WorkGuard)}.
   *
   * @param rerankOversample candidates per requested neighbour to re-rank on the stored vectors; {@code 0} for the PQ scores
   *                         alone (a BINARY index reranks at least one per neighbour); negative for the index's own
   *                         {@link LSMVectorIndexMetadata#rerankOversample}. Ignored when the index is neither PRODUCT nor BINARY
   */
  public List<Pair<RID, Float>> findNeighbors(final float[] queryVector, final int k, final int efSearch,
      final int rerankOversample, final Set<RID> allowedRIDs, final WorkGuard guard) {
    if (metadata.quantizationType == VectorQuantizationType.BINARY && k > 0 && queryVector != null) {
      checkIsValid();
      return rerankedBinarySearch(queryVector, k, efSearch, rerankOversample >= 0 ? rerankOversample : metadata.rerankOversample,
          allowedRIDs, guard);
    }
    if (metadata.quantizationType != VectorQuantizationType.PRODUCT)
      return findNeighborsFromVector(queryVector, k, efSearch, allowedRIDs, guard);
    return findNeighborsFromVectorApproximate(queryVector, k, efSearch,
        rerankOversample >= 0 ? rerankOversample : metadata.rerankOversample, allowedRIDs, guard);
  }

  /**
   * The PQ search with a real beam and, optionally, a re-rank on the stored vectors (issue #10514).
   * <p>
   * Without a re-rank the answer is what the in-memory PQ codes say, and PQ cannot tell apart neighbours that share most
   * of their codes: recall@10 stops improving at any beam (0.72 on SIFT-1M with 32 subspaces). With
   * {@code rerankOversample > 0} the walk keeps {@code max(k * rerankOversample, efSearch)} candidates scored by the PQ
   * codes, then scores exactly those on the stored vectors, as the BINARY quantization does, and returns the nearest
   * {@code k} with their <b>exact</b> distances. The cost is one stored-vector read per candidate. The delta buffer and the
   * allow-list pre-filter plan are then answered exactly too, so every row of the answer is on one scale. Which plan an
   * allow-list takes therefore depends on this argument: re-ranked, it is the exact plan, gated by
   * {@code VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY}; PQ scores alone, the PQ-scaled one, gated by the lower
   * {@code VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY}. Tune the two knobs separately. The pre-filter plan scores
   * every allow-listed vector exactly, so {@code rerankOversample} only sizes the candidates of the graph walk; the plan
   * itself has no candidates to widen.
   *
   * @param efSearch        the beam, in candidates, when it is larger than {@code k * rerankOversample}; zero or negative
   *                        for none
   * @param rerankOversample candidates per requested neighbour to re-rank exactly; {@code 0} for the PQ scores alone, which
   *                        needs no record read. {@link #DEFAULT_APPROXIMATE_RERANK_OVERSAMPLE} is a good start
   */
  public List<Pair<RID, Float>> findNeighborsFromVectorApproximate(final float[] queryVector, final int requestedK,
      final int efSearch, final int rerankOversample, final Set<RID> allowList, final WorkGuard guard) {
    checkIsValid();
    if (rerankOversample < 0)
      throw new IllegalArgumentException("rerankOversample must be >= 0, got " + rerankOversample);
    final boolean rerank = rerankOversample > 0;
    // What this search can answer from memory, before it loads anything (issue #13296): the PQ check below materialises the
    // locations, from a retired file too
    final ImmutableGraphIndex fromMemory = graphAnsweringFromMemory();
    // Check if PQ is available. Through isPQSearchAvailable(), not the two fields directly: the codebooks are
    // loaded with the locations and both are deferred to first use (issue #6722), so reading the fields here -
    // ahead of the ensureGraphAvailable() below that would have materialised them - would see null on the first
    // approximate search after a reopen and silently downgrade it to an exact one.
    if (!isPQSearchAvailable()) {
      // The exact search takes its own snapshot after the locations were loaded just above
      failIfFileRetired(fromMemory);
      // Fall back to exact search
      LogManager.instance().log(this, Level.FINE,
          "PQ not available for index %s, falling back to exact search", indexName);
      return findNeighborsFromVector(queryVector, requestedK, efSearch, allowList, guard);
    }

    // Track search metrics. Both halves are recorded together in the finally below rather than the count here and
    // the latency there, because one exit from this method must record NEITHER: when the guard further down refuses
    // the graph/PQ pair, this call hands the whole search to findNeighborsFromVector, which counts and times itself.
    // Counting here as well would charge one caller-facing search twice - and worse, the two latencies do not even
    // measure the same thing, since this method's clock spans the exact search it delegates to on top of its own
    // guard overhead, so the summed latency would grow faster than the operation count it is divided by.
    final long startTime = System.nanoTime(); // Use nanos for microsecond precision
    boolean handedOffToExactSearch = false;

    try {
      if (queryVector == null)
        throw new IllegalArgumentException("Query vector cannot be null");
      if (requestedK < 0)
        throw new IllegalArgumentException("k must be >= 0, got " + requestedK);

      if (queryVector.length != dimensionsForQuery(queryVector.length))
        throw new IllegalArgumentException(
            "Query vector dimension " + queryVector.length + " does not match index dimension " + metadata.dimensions);

      // Check if query vector is all zeros (would cause NaN with cosine similarity)
      checkCosineQueryVector(queryVector);

      // Issue #6531 follow-up: see findNeighborsFromVector's matching short-circuit - k == 0 must not
      // reach GraphSearcher.search() with topK == 0, which NPEs inside JVector's reranking.
      if (requestedK == 0)
        return Collections.emptyList();

      // A statement already terminated, or already past its deadline, gets no search at all (issue #9896)
      guard.check();

      // Ensure graph is available (lazy-load from disk if needed)
      ensureGraphAvailable(guard);

      // This path scans the delta buffer too - mergeWithDeltaScanApproximate delegates the scan itself to
      // mergeWithDeltaScan - so the bound on that scan has to apply here as well, or the one search mode sold on
      // microsecond latency is the one mode where the linear scan still grows without limit (issue #6797).
      boundDeltaScanBeforeApproximateSearch();

      // What the calling transaction has written to this index and not yet committed (issue #7378); see
      // findNeighborsFromVector for why it is resolved here and why its rows count toward the clamp below.
      final TransactionVectorOverlay overlay = transactionOverlay();

      // Issue #5924: see findNeighborsFromVector's matching clamp - k drives the same eager
      // ArrayList/PriorityQueue allocation sizes below, so it needs the same bound.
      final int k = Math.min(requestedK, Math.max(vectorIndex().size(), 0) + deltaVectors.size() + pendingCount(overlay));

      // The members of the allow-list in this bucket (issue #11765); see searchNeighbors. The setting is the one the pre-filter
      // plan below is gated by
      final Set<RID> allowedRIDs = allowListShare(allowList, k, rerank ?
          GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY :
          GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY, guard);
      if (allowedRIDs != null && allowedRIDs.isEmpty() && !allowList.isEmpty())
        return Collections.emptyList();

      final List<Pair<RID, Float>> answered = underSearchLocks("Error performing PQ approximate search", fromMemory, () -> {
        if (graphIndex == null || vectorIndex().size() == 0) {
          // No graph yet - still return delta-only results if available.
          //
          // Scored exactly, and deliberately not through mergeWithDeltaScanApproximate (issue #6559 item 2): there
          // is no graph here, so every row in this answer comes from the buffer and is already on one scale. The
          // reason to quantize a delta row is to make it comparable to a PQ-scored graph row, and there are none to
          // be comparable to - degrading these scores would lose accuracy to buy a consistency that already holds.
          if (!deltaVectors.isEmpty() || pendingCount(overlay) > 0) {
            final VectorFloat<?> qvf = vts.createFloatVector(queryVector);
            final List<Pair<RID, Float>> results = new ArrayList<>(k);
            mergeWithDeltaScan(qvf, k, allowedRIDs, results, overlay, guard);
            return results;
          }
          return Collections.emptyList();
        }

        // Pin BOTH halves of the pair the beam walks, and refuse the pair if they disagree. graphIndex is
        // published under the write lock this read lock excludes, so it cannot move underneath us - but the codes
        // are republished LATER and outside that lock (see buildAndPersistPQ), so a rebuild that has already
        // installed its new graph but not yet its new codes leaves the two describing different ordinals. Walking a
        // larger graph through the old codes asks PQVectors for an ordinal it was never sized for, and JVector throws
        // IndexOutOfBoundsException from inside GraphSearcher.initializeInternal - before any Bits filter can
        // exclude the entry point, so a filter cannot close this. Walking one of the same size scores every ordinal
        // with another vector's code, silently (issue #10786): the codes are therefore asked for by the ordinal map
        // pinned with the graph, and answer only for the very array they were encoded with (pqCodesFor).
        //
        // getIdUpperBound(), not size(): the question here is the ordinal SPACE the beam can hand back, and JVector
        // defines that as "highest node id seen + 1" while size() is merely how many nodes are in it. The two are
        // equal for every graph this index publishes today, because a deletion rebuilds the graph rather than
        // punching a hole in its id space (loadPersistedGraphOrDecidePrefix refuses a persisted graph outright once
        // getDeletedCount() is non-zero, issue #3135) - but a graph that ever did carry a hole would pass a
        // size() check and still walk an ordinal past the codes' end, which is the exception this whole guard
        // exists to prevent. The rest of the file already asks the question this way: findUnreachableOrdinals sizes
        // its BFS arrays off getIdUpperBound(), and getStats reports it as graphNodeCount.
        //
        // Any state where this fires is a state the PQ path cannot serve at all, so nothing that works today is
        // being turned off: in the steady state the codes cover exactly the graph they were built from. The exact
        // path needs no codes, so it answers correctly throughout the window, and the fast path resumes by itself
        // on the next query once the codes are republished. Falling back has to happen after this lock is
        // released - findNeighborsFromVector can take the WRITE lock to rebuild, and this thread holds the read
        // lock, which ReentrantReadWriteLock cannot upgrade.
        //
        // pinnedOrdinalMap is also the ONE snapshot the filter and the result loop below both resolve through, the
        // way the exact path takes one: reading the volatile field at each use instead would let a rebuild land
        // between two of them and pair an ordinal's RID with a vector from a different mapping (issue #4581). The
        // guard has to check that same array for the same reason - checking one snapshot and walking another says
        // nothing.
        final ImmutableGraphIndex pinnedGraph      = graphIndex;
        final int[]               pinnedOrdinalMap = this.ordinalToVectorId;
        final PQCodes             pinnedCodes      = pqCodesFor(pinnedOrdinalMap);
        final PQVectors           pinnedPq         = pinnedCodes != null ? pinnedCodes.codes() : null;
        // The codes are one per ordinal of the map they are bound to; the graph's id space is asked as well, since a graph
        // and its map are published together but nothing but that publish ties their sizes
        if (pinnedPq != null && pinnedGraph.getIdUpperBound() <= pinnedPq.count()) {
          // Convert query vector to VectorFloat
          final VectorFloat<?> queryVectorFloat = vts.createFloatVector(queryVector);

          // Build the memory-resident PQ score function (uses SIMD/Panama if available). It scores the walk unless the graph file
          // carries the fused codes (scoreProviderFor below), and it is what the PQ-scores-only reranker and the pre-filter plan read
          final ScoreFunction.ApproximateScoreFunction scoreFunction =
              pinnedPq.precomputedScoreFunctionFor(queryVectorFloat, metadata.similarityFunction);

          // Without a re-rank, a ReRanker that does NOT pull from disk - just returns PQ similarity. With one (issue
          // #10514) the walk is still steered by the PQ codes, and JVector scores the best rerankK of them with the
          // stored vectors, the way the exact path does, and keeps the nearest k of those.
          final RandomAccessVectorValues exactVectors = rerank ? searchVectorValues(pinnedOrdinalMap) : null;
          final ScoreFunction.ExactScoreFunction reranker = rerank ?
              liveOnlyScoreFunction(queryVectorFloat, exactVectors) :
              ordinal -> scoreFunction.similarityTo(ordinal);

          // The beam: JVector keeps rerankK candidates and returns the best k of them after the reranker has scored them
          final long wanted = Math.max((long) k * rerankOversample, (long) efSearch);
          final int rerankK = (int) Math.min(Math.max(wanted, k), Math.max(k, pinnedGraph.size()));

          // Re-ranked: the exact path's pre-filter plan, since the PQ-scaled one returns PQ distances (issue #6502). Not
          // re-ranked: the issue #6514 pre-filter plan, the PQ-scored counterpart of the issue #6502 plan in
          // findNeighborsFromVector - see preFilterApproximate's javadoc for why it cannot simply call bruteForceScan. Gated by
          // its own selectivity threshold, not VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY: VectorPrefilterBenchmark.ApproximatePrefilter
          // measured this path's crossover at roughly 6-7% selectivity, well below the exact path's 20% default - see
          // VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY's javadoc for why the two cannot share one knob.
          final GlobalConfiguration selectivitySetting = rerank ?
              GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY :
              GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY;

          final PreFilterPlan preFilter = preFilterPlan(allowedRIDs, pinnedOrdinalMap, selectivitySetting, 0);
          if (preFilter != null)
            return answerApproximateByPreFilter(preFilter, rerank, queryVectorFloat, k, scoreFunction, exactVectors, pinnedOrdinalMap,
                pinnedCodes, overlay, guard);

          // Live-only (plus the optional RID allow-list): PQ scores a tombstone as happily as a live vector, so
          // without this the beam fills with nodes the post-filter below then drops (issue #5558).
          // The guard as on the exact path (issue #9896): a selective allow-list keeps this walk going over most of the
          // graph, testing a record per candidate, and the filter is the one place inside it ArcadeDB code runs (#10782).
          // The walk of a predicate an index can list is given up for the listing once it proves the predicate selective,
          // as on the exact path (issue #10921)
          SearchResult searchResult;
          try {
            searchResult = walkApproximateGraph(pinnedGraph, queryVectorFloat, scoreFunction, reranker, k, rerankK,
                rerank || efSearch > k,
                walkFilter(allowedRIDs, pinnedOrdinalMap, overlay, guard, rerank || efSearch > k ? rerankK : k, selectivitySetting));
          } catch (final LiveVectorBitsFilter.SelectiveWalkException e) {
            final PreFilterPlan listed = preFilterPlan(allowedRIDs, pinnedOrdinalMap, selectivitySetting, e.listingCap);
            if (listed != null)
              return answerApproximateByPreFilter(listed, rerank, queryVectorFloat, k, scoreFunction, exactVectors, pinnedOrdinalMap,
                  pinnedCodes, overlay, guard);
            // The predicate keeps more records than the walk met where it went: the walk answers after all, unbounded
            searchResult = walkApproximateGraph(pinnedGraph, queryVectorFloat, scoreFunction, reranker, k, rerankK,
                rerank || efSearch > k, new LiveVectorBitsFilter(allowedRIDs, pinnedOrdinalMap, vectorIndex(), supersededRIDs(overlay),
                    guard));
          }

          recordGraphWalkCost(searchResult.getVisitedCount());

          // Extract RIDs and scores from search results
          final List<Pair<RID, Float>> results = new ArrayList<>(k);
          int skippedOutOfBounds = 0;
          int skippedDeletedOrNull = 0;
          for (final SearchResult.NodeScore nodeScore : searchResult.getNodes()) {
            final int ordinal = nodeScore.node;
            if (ordinal >= 0 && ordinal < pinnedOrdinalMap.length) {
              final int vectorId = pinnedOrdinalMap[ordinal];
              final RID rid = vectorIndex().getRid(vectorId);
              if (rid != null) {
                // The same parity re-check the exact path applies, for the rows the calling transaction
                // superseded (issue #7378).
                if (overlay != null && overlay.supersedes(rid)) {
                  skippedDeletedOrNull++;
                  continue;
                }
                final float distance = scoreToDistance(metadata.similarityFunction, nodeScore.score);
                results.add(new Pair<>(bindRid(rid), distance));
              } else {
                skippedDeletedOrNull++;
              }
            } else {
              skippedOutOfBounds++;
            }
          }

          // Merge with delta vectors inserted since last graph rebuild, scored on the same PQ scale as the graph rows
          // above rather than exactly (issue #6559 item 2) - see mergeWithDeltaScanApproximate for why ranking the two
          // against each other on different scales let quantization error, not the data, decide which row won.
          if (rerank)
            mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, overlay, guard);
          else
            mergeWithDeltaScanApproximate(queryVectorFloat, k, allowedRIDs, results, overlay, pinnedCodes.quantization(), guard);

          // Log performance metrics. FINE, not INFO (issue #6559 item 3): this path's entire reason to exist is
          // microsecond latency, so an unconditional per-query INFO line - on the query rate this path is built for -
          // costs more to format and write than the search itself reports, and floods the log. Every comparable
          // per-query summary on the neighbouring search paths is already FINE.
          final long elapsedNanos = System.nanoTime() - startTime;
          LogManager.instance().log(this, Level.FINE,
              "Zero-disk-I/O PQ search returned %d results in %.2f µs (skipped: %d out of bounds, %d deleted/null)",
              results.size(), elapsedNanos / 1000.0, skippedOutOfBounds, skippedDeletedOrNull);

          return results;
        }

        // No answer: the guard refused the graph/PQ pair, and the exact search below answers instead
        return null;
      });
      if (answered != null)
        return answered;

      // The guard refused the graph/PQ pair. Nothing was searched, so this attempt is not an operation of its
      // own: the exact search below is the search, and it keeps its own books.
      handedOffToExactSearch = true;

      // Reached only when the guard above refused the graph/PQ pair - every other path returns from inside the
      // block. Outside the locks on purpose: this can rebuild, which takes the write lock.
      return findNeighborsFromVector(queryVector, k, efSearch, allowedRIDs, guard);
    } finally {
      if (!handedOffToExactSearch) {
        // Track search latency (convert nanos to ms for consistency)
        final long elapsedMs = (System.nanoTime() - startTime) / 1_000_000;
        metrics.incrementSearchOperations();
        metrics.addSearchLatency(elapsedMs);
      }
    }
  }

  /**
   * Check if Product Quantization is available for approximate search.
   *
   * @return true if PQ data is loaded and ready for zero-disk-I/O search
   */
  public boolean isPQSearchAvailable() {
    vectorIndex(); // the PQ codebooks are loaded with the locations (issue #6722)
    final PQCodes held = pqCodes;
    return held != null && held.quantization() != null;
  }

  /**
   * Get the number of vectors encoded in the PQ index.
   *
   * @return Number of PQ-encoded vectors, or 0 if PQ is not available
   */
  public int getPQVectorCount() {
    vectorIndex(); // the PQ codebooks are loaded with the locations (issue #6722)
    final PQVectors held = heldPQCodes();
    return held != null ? held.count() : 0;
  }

  @Override
  public IndexCursor get(final Object[] keys) {
    return get(keys, -1);
  }

  @Override
  public IndexCursor get(final Object[] keys, final int limit) {
    checkIsValid();
    if (keys == null || keys.length == 0 || keys[0] == null)
      throw new IllegalArgumentException("Expected float array, byte array (INT8), or supported vector type as key for vector search");

    final float[] queryVector;
    try {
      queryVector = VectorUtils.toFloatArray(keys[0], metadata.encoding);
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Expected float array, byte array (INT8), or supported vector type as key for vector search, got " + keys[0].getClass(), e);
    }

    if (queryVector.length != dimensionsForQuery(queryVector.length))
      throw new IllegalArgumentException(
          "Query vector dimension " + queryVector.length + " does not match index dimension " + metadata.dimensions);

    // Ensure index is ready (not BUILDING or INVALID)
    ensureIndexReady();

    final int k = limit > 0 ? limit : 10; // Default to top 10 results

    // The index-level get() carries no statement context: only a termination of the statement registered on this
    // thread bounds it (issue #9896)
    final WorkGuard guard = WorkGuard.forCommandDeadline(null);

    // What this search can answer from memory, taken before the graph is loaded or built below (issue #13296): the search this
    // delegates to takes its own only after that, when a graph built from retired files would already look resident
    final ImmutableGraphIndex fromMemory = graphAnsweringFromMemory();
    failIfFileRetired(fromMemory);

    // Ensure graph is available (lazy-load from disk if needed)
    ensureGraphAvailable(guard);

    // Issue #3679: rebuild graph if needed (sync for first build or small graphs, async for large graphs)
    rebuildGraphBeforeSearch(guard);

    // Not under this index's lock: findNeighborsFromVector takes the database lock and then this one around its walk (issue
    // #11836), and held across the call this lock would be held while the search takes the database lock and while it waits
    // for a graph build. The emptiness check is the same unlocked read the clamp of every search makes.
    try {
      // Perform scored search via findNeighborsFromVector (includes delta scan)
      final List<RID> resultRIDs;
      if (graphIndex == null && deltaVectors.isEmpty()) {
        resultRIDs = Collections.emptyList();
      } else {
        final List<Pair<RID, Float>> scoredResults = findNeighborsFromVector(queryVector, k, -1, null, guard);
        resultRIDs = new ArrayList<>(scoredResults.size());
        for (final Pair<RID, Float> p : scoredResults)
          resultRIDs.add(p.getFirst());
      }
      // A graph loaded or built from a file retired while this ran holds what could be read of it
      failIfFileRetired(fromMemory);

      return new IndexCursor() {
        private int position = 0;

        @Override
        public boolean hasNext() {
          return position < resultRIDs.size();
        }

        @Override
        public Identifiable next() {
          if (!hasNext())
            // #5635: an exhausted IndexCursor throws, it does not hand the caller a null element
            throw new NoSuchElementException();
          return resultRIDs.get(position++);
        }

        @Override
        public Identifiable getRecord() {
          if (position > 0 && position <= resultRIDs.size())
            return resultRIDs.get(position - 1);
          return null;
        }

        @Override
        public Object[] getKeys() {
          return new Object[] { queryVector };
        }

        @Override
        public byte[] getBinaryKeyTypes() {
          return new byte[0];
        }

        @Override
        public BinaryComparator getComparator() {
          return null;
        }

        @Override
        public long estimateSize() {
          return resultRIDs.size();
        }

        /**
         * #5662: a cursor iterates ITSELF, like every other {@link IndexCursor}. Handing back the backing list's own
         * iterator gave a for-each a second, independent traversal that left {@code position} untouched, so
         * {@link #getRecord()} reported nothing during the loop and mixing {@code next()} with a for-each read some
         * RIDs twice.
         */
        @Override
        public Iterator<Identifiable> iterator() {
          return this;
        }
      };
    } catch (final NeedRetryException e) {
      // A conflict the caller retries (a retired file, issue #13296), not a failure of the index: wrapped, no retry loop retries it
      throw e;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error performing vector search", e);
      throw new IndexException("Error performing vector search", e);
    }
  }

  /**
   * The calling transaction's uncommitted writes to this index, or {@code null} when there are none to resolve
   * (issue #7378). See {@link TransactionVectorOverlay} for what it contributes and why.
   */
  private TransactionVectorOverlay transactionOverlay() {
    // The same budget the committed buffer's own payloads answer to (issue #7967): what is at stake is the same
    // heap, and a pending row is one more resident `dimensions * 4` byte copy exactly like a buffered one. Whole,
    // not halved: the two populations are charged separately and an overlay is bounded by the transaction's write
    // set, while the buffer is bounded by nothing - so the buffer is where the pressure actually comes from.
    return TransactionVectorOverlay.open(getDatabase(), this, vts, deltaPayloadCapacity());
  }

  /**
   * Whether the calling transaction has written to this index and not committed yet (issue #10973). Its own rows are then
   * answered from what it queued, which the committed locations behind {@link #hasLiveVector(RID)} do not hold.
   */
  public boolean isWrittenByCurrentTransaction() {
    return transactionOverlay() != null;
  }

  /**
   * Whether the committed index still holds a live vector of {@code rid} (issue #10973): the in-memory answer, from the reverse
   * index of the locations, to "is this search result still there?". A delete removes the location in the commit that deletes
   * the record, so a caller that hands a search result on without reading its record asks this instead, and reads no page for
   * it. It cannot see a record removed from its bucket behind the index's back (a crash, a restore): only reading the record
   * notices that one, and {@code REBUILD INDEX} repairs it.
   * <p>
   * A "no" is checked again under the read lock: the replay of an update tombstones the old vector and adds the new one while it
   * holds the write lock ({@link #replayRemovalsAndBatch}), and the first read is lock-free, so it can land between the two and a record
   * that is in the index before and after the commit would be dropped from a search result as stale.
   */
  public boolean hasLiveVector(final RID rid) {
    if (vectorIndex().getVectorIdsForRid(rid).length > 0)
      return true;
    lock.readLock().lock();
    try {
      return vectorIndex().getVectorIdsForRid(rid).length > 0;
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Whether a replicated entry that carries pages of this index is being applied on this node (issue #13369): the entry's pages reach
   * the read cache one by one and the index learns of each vector page as it is applied, so a vector it answers can be of a record
   * whose page the entry has not written yet (an insert), or already removed (a delete). Only reading the record tells that from a
   * record that is there, so a caller that hands a search result on without reading its record (issue #10973) reads it while this
   * holds. An entry that concluded published all its pages first.
   */
  public boolean hasReplicatedApplyInFlight() {
    return replicatedAppliesInFlight.get() > 0;
  }

  /**
   * Marks the start of the apply of a replicated entry that carries pages of this index, before its first page is written. Every
   * call must be paired with one {@link #replicatedApplyConcluded()} in a finally: a mark left open keeps
   * {@link #hasReplicatedApplyInFlight()} true for the life of the process.
   */
  public void replicatedApplyStarted() {
    replicatedAppliesInFlight.incrementAndGet();
  }

  /**
   * Ends the mark of {@link #replicatedApplyStarted()}, once the last page of the entry is published or the apply failed. Called from
   * the finally that pairs it with the start.
   */
  public void replicatedApplyConcluded() {
    replicatedAppliesInFlight.decrementAndGet();
  }

  /**
   * Whether a commit that has not concluded yet put the vector of {@code rid} in this index (issue #13323): the vector is answered
   * by a search, the record page is published only once that commit concludes, so the record may not be readable yet. A caller
   * that hands a search result on without reading its record (issue #10973) reads this one now, and drops it when the read finds
   * nothing. Ask it before {@link #hasLiveVector}: a "no" here means the commit has concluded, with its pages published or its
   * vector taken back, so a vector that is still live is of a record that can be read.
   */
  public boolean isPutByCommitInFlight(final RID rid) {
    return bulkPutsInFlight.get() > 0 || putsInFlight.containsKey(rid);
  }

  /**
   * Whether a read of the record {@code rid}, about to be made by the calling thread, reads the state of the record a vector id
   * of it stands for, so that what it reads may be kept in the index-scoped search cache under that id (issue #13396). Asked
   * BEFORE the read, by a caller that has just seen the id live. Two reads do not:
   * <ul>
   * <li>one of a record whose vector a commit that has not concluded put: the id is live from the commit's first phase, the
   * record page is published in its second, so the read can find the version before. Concluded, its pages are published (or its
   * vector taken back, the id with it), and a read that starts after that finds the version the id stands for, or a later one
   * whose commit has already tombstoned the id;</li>
   * <li>one through a transaction that holds the record's page or a copy of the record: the page a transaction wrote, or pinned
   * under {@code REPEATABLE_READ}, is its own image, which hides what other transactions commit there afterwards (issue #12644),
   * so a search inside a transaction that wrote a record of its own next to the record reads the record as it was then.</li>
   * </ul>
   * The read still answers the search that makes it: only the cache, shared by every later search, is denied it.
   */
  boolean readsCommittedStateOf(final RID rid) {
    if (isPutByCommitInFlight(rid))
      return false;
    final DatabaseInternal database = getDatabase();
    final TransactionContext transaction = database.getTransactionIfExists();
    if (transaction == null || !transaction.isActive())
      return true;
    if (transaction.holdsRecordCopy(rid))
      return false;
    if (!(database.getSchema().getBucketByIdIfExists(rid.getBucketId()) instanceof LocalBucket bucket))
      return false;
    return transaction.getPinnedPage(new PageId(database, bucket.getFileId(), (int) (rid.getPosition() / bucket.getMaxRecordsInPage())))
        == null;
  }

  /** Marks {@code rid} as put by a commit in flight, before its vector becomes visible. See {@link #isPutByCommitInFlight}. */
  void putInFlight(final RID rid) {
    putsInFlight.merge(rid, 1, Integer::sum);
  }

  /** Marks every record as put by a commit in flight, for a replay that puts more records than it tracks. */
  void bulkPutInFlight() {
    bulkPutsInFlight.incrementAndGet();
  }

  /**
   * Ends the in-flight marks of one journal, once: the first {@code count} RIDs of {@code rids}, and the index-wide mark when
   * {@code bulk}. After the publication or the rollback.
   */
  void putsConcluded(final RID[] rids, final int count, final boolean bulk) {
    for (int i = 0; i < count; i++)
      putsInFlight.computeIfPresent(rids[i], (rid, replays) -> replays > 1 ? replays - 1 : null);
    if (bulk)
      bulkPutsInFlight.decrementAndGet();
  }

  /**
   * The delta buffer as the calling transaction sees it: the volatile snapshot when there is no overlay, and the
   * snapshot with this transaction's superseded rows dropped and its pending rows appended when there is one.
   * The result is read-only to the caller - see {@code TransactionVectorOverlay.augment}.
   */
  private List<DeltaVectorEntry> mergedDelta(final TransactionVectorOverlay overlay) {
    final List<DeltaVectorEntry> committed = deltaVectors; // volatile snapshot
    return overlay == null ? committed : overlay.augment(committed);
  }

  /** {@code overlay.pendingCount()}, or 0 when there is no overlay. */
  private static int pendingCount(final TransactionVectorOverlay overlay) {
    return overlay == null ? 0 : overlay.pendingCount();
  }

  /**
   * How many live vectors of the committed index the calling transaction supersedes (issue #8057): the rows
   * {@code vectorIndex().size()} still counts that no search inside the transaction may return. A superseded RID the
   * committed index does not hold - a row inserted and removed by the same transaction - contributes nothing.
   * <p>
   * Stops once {@code cap} is reached: the only question the caller asks is whether the answer is still short once they
   * are netted out, and that is settled as soon as the count reaches the gap. A transaction that superseded many rows
   * therefore pays for at most the gap per short search, not for its whole write set.
   */
  private int countSupersededLive(final TransactionVectorOverlay overlay, final int cap) {
    int count = 0;
    for (final RID rid : overlay.supersededRIDs()) {
      if (count >= cap)
        break;
      count += vectorIndex().getVectorIdsForRid(rid).length;
    }
    return count;
  }

  /**
   * Issue #13128: how many rows of {@code delta}, the buffer as a search merged it, the search can return although the graph
   * {@code ordinalMap} describes has no node for them - the rows the delta merge contributes and the brute-force completion
   * cannot, because it walks graph ordinals only. Together with the ordinals they are the most the graph and the buffer can
   * answer between them, which is the budget the shortfall fallback has to be judged against.
   * <p>
   * Not counted: a row with an ordinal (a node of the graph, which a build left unreachable queued again in the buffer), a row
   * tombstoned since it was queued, and a row whose vector the similarity cannot score (the all-zero one under COSINE), which no
   * search returns, so the answer is not short of it. A row whose payload the buffer declined is counted: reading it back to ask
   * would cost a page per row. A pending row of the calling transaction has no id and no ordinal, and counts like any other.
   * <p>
   * Linear in the buffer, with a binary search per row, so the caller asks only once the answer is short of the live count.
   *
   * @param guard the bound of the search, or {@code null}
   */
  int countDeltaOnlyRows(final List<DeltaVectorEntry> delta, final int[] ordinalMap, final WorkGuard guard) {
    final VectorLocationIndex locations = vectorIndex();
    final OrdinalLookup lookup = renumberedLookups.get(ordinalMap);
    final boolean anyDeleted = locations.getDeletedCount() > 0;
    int count = 0;
    int scanned = 0;
    for (final DeltaVectorEntry entry : delta) {
      if (guard != null)
        guard.checkPeriodically(++scanned);
      if (entry.vectorId != TransactionVectorOverlay.PENDING_VECTOR_ID && ((anyDeleted && locations.isDeleted(entry.vectorId))
          || ordinalMapHolds(ordinalMap, lookup, entry.vectorId)))
        continue;
      if (entry.vector != null && isUnscorable(entry.vector))
        continue;
      count++;
    }
    return count;
  }

  /**
   * A plain allow-list answers with no more rows than it holds (issue #11765). The search narrowed it to the members in this
   * bucket (allowListShare), so a filter spread over a type's buckets no longer leaves every sub-index short of the rows that are
   * in the other buckets, with a scan of every bucket after its walk and a WARNING about a healthy graph. A predicate says
   * nothing about how many rows it accepts, so it caps nothing.
   */
  private static int capByAllowList(final int expectedResults, final Set<RID> allowedRIDs) {
    if (isPlainAllowList(allowedRIDs))
      return Math.min(expectedResults, allowedRIDs.size());
    return expectedResults;
  }

  /** An allow-list that names its members, which a predicate does not: the only kind whose members can be counted. */
  private static boolean isPlainAllowList(final Set<RID> allowedRIDs) {
    return allowedRIDs != null && !allowedRIDs.isEmpty() && !(allowedRIDs instanceof PredicateRidSet);
  }

  /**
   * Issue #13149: how many rows a search restricted to the plain allow-list {@code allowedRIDs} can return from this index,
   * counted up to {@code cap}: the live vectors of its members, without the ones the calling transaction superseded, plus the rows
   * of its members the transaction wrote. A member with no vector here (a sparse property: the record does not carry it) is never
   * answered, so a list mostly made of such members left every search short of the list's size, paying a completion scan that
   * found nothing and logging a WARNING about a healthy graph.
   * <p>
   * The pending rows are counted, not left out: the answer holds them, so a budget without them would let each one hide a
   * committed member the walk did not reach (the issue #13128 trap). Linear in the list, and asked only of a search already
   * short, whose completion scan is linear in the list as well. Called under the search's read lock.
   *
   * @param guard the bound of the search
   */
  private int countAnswerableMembers(final Set<RID> allowedRIDs, final TransactionVectorOverlay overlay, final int cap,
      final WorkGuard guard) {
    int count = overlay == null ? 0 : overlay.pendingCountIn(allowedRIDs, cap);
    final VectorLocationIndex locations = vectorIndex();
    int examined = 0;
    for (final RID rid : allowedRIDs) {
      if (count >= cap)
        break;
      if (guard != null)
        guard.checkPeriodically(++examined);
      if (overlay != null && overlay.supersedes(rid))
        continue;
      count += locations.getVectorIdsForRid(rid).length;
    }
    return count;
  }

  /** {@code overlay.supersededRIDs()}, or {@code null} when there is no overlay. */
  private static Set<RID> supersededRIDs(final TransactionVectorOverlay overlay) {
    return overlay == null ? null : overlay.supersededRIDs();
  }

  /**
   * Commit replay of one transaction's entries for this index: tombstones the vectors of {@code removedRids}, then adds the
   * winners of the batch, in ONE section under the write lock, so that the removal of a record's old vector and the add of its new
   * one are a single step for searches (issue #13229). Replayed apart, each under the lock on its own, a search taking the read
   * lock between the two saw neither vector, and a record that is in the index before and after the commit was missing from it.
   * <p>
   * Only this index's own removals and adds are inside the section: the replay of the transaction's other indexes does not hold
   * it, and a transaction that only adds, or only removes, takes the lock as it always did. Everything that must not run under the
   * index lock is done before it, as {@link #putBatch} does: the locations are materialised (issue #6722) and the dimensions of an
   * index sized on its first vector are derived from its records (issue #11141).
   *
   * @param removedRids the RIDs whose vectors this transaction retires, replayed first
   * @param keysList    the key arrays of the vectors to add, as for {@link #putBatch}
   * @param ridsList    the RIDs of the vectors to add
   */
  public void replayRemovalsAndBatch(final List<RID> removedRids, final List<Object[]> keysList, final List<RID> ridsList) {
    if (removedRids.isEmpty()) {
      putBatch(keysList, ridsList);
      return;
    }
    if (keysList.isEmpty()) {
      for (int i = 0; i < removedRids.size(); i++)
        remove(null, removedRids.get(i), true);
      return;
    }

    final long startTime = System.currentTimeMillis();
    checkIdAllocatorIsComplete();
    if (metadata.dimensions < 1)
      deriveDimensionsFromData();

    lock.writeLock().lock();
    try {
      // the write lock is reentrant: each removal takes it again, and finds the locations materialised above
      for (int i = 0; i < removedRids.size(); i++)
        remove(null, removedRids.get(i), true);
      putBatchUnderLock(keysList, ridsList);
    } finally {
      lock.writeLock().unlock();
    }

    scheduleInactivityRebuild();
    metrics.addInsertLatency(System.currentTimeMillis() - startTime);
  }

  @Override
  public void put(final Object[] keys, final RID[] values) {
    put(keys, values, false);
  }

  /**
   * Replay entry point: the operation was already queued on the transaction, apply it to the index now.
   */
  @Override
  public void putReplay(final Object[] keys, final RID[] rids) {
    put(keys, rids, true);
  }

  private void put(final Object[] keys, final RID[] values, final boolean replay) {
    // Track insert metrics
    final long startTime = System.currentTimeMillis();
    metrics.incrementInsertOperations();

    try {
      if (keys == null || keys.length == 0)
        throw new IllegalArgumentException("Keys cannot be null or empty");

      // Handle null keys according to null strategy
      if (keys[0] == null) {
        // Vector indexes always use SKIP strategy - silently skip null values
        return;
      }

      if (values == null || values.length == 0)
        throw new IllegalArgumentException("Values cannot be null or empty");

      // ComparableVector (transaction replay), float[] (FLOAT32), or byte[] (INT8 only; rejected
      // for non-INT8 indexes by the encoding-aware overload).
      final float[] vector;
      if (keys[0] instanceof ComparableVector c)
        vector = c.vector;
      else {
        try {
          vector = VectorUtils.toFloatArray(keys[0], metadata.encoding);
        } catch (final IllegalArgumentException e) {
          throw new IllegalArgumentException(
              "Expected float array, byte array (INT8), or ComparableVector as key for vector index, got " + keys[0].getClass(), e);
        }
      }

      if (metadata.dimensions < 1) {
        // A node that did not see the size decided - a follower promoted by a failover, a database reopened before the schema
        // was saved - holds vectors that already fix it, and a vector of another length must be refused as by any sized
        // index, not size the index a second time (issue #10993). Outside the decision lock: it reads records
        deriveDimensionsFromData();
        if (metadata.dimensions < 1)
          sizeOnVector(vector.length, !replay);
      }

      if (vector.length != metadata.dimensions)
        throw new IllegalArgumentException(
            "Vector dimension does not match index dimension " + metadata.dimensions + ": got "
                + keys[0].getClass().getSimpleName() + " of length " + vector.length);

      // No similarity can rank a NaN or an Infinity: it would be indexed and returned with a NaN or infinite distance, and
      // under DOT_PRODUCT ahead of every finite record (issue #8962). Not checked on replay, so that a vector accepted before
      // this check existed cannot block recovery, rebuild or compaction.
      if (!replay)
        for (final float component : vector)
          if (!Float.isFinite(component))
            throw new IllegalArgumentException("Vector components must be finite numbers: got " + component);

      final RID rid = values[0];

      if (!replay && isTransactionalCall()) {
        // Refused here, when the record is saved, and not only when the commit applies it below: at commit the other
        // indexes of the transaction may already have been applied, while here the transaction fails before anything of
        // it reaches a page (issue #9892). The check at commit stays, for a write that reaches it some other way.
        checkIdAllocatorIsComplete();

        // Queue on TransactionIndexContext for file locking and transaction tracking.
        // Wrap vector in ComparableVector for TransactionIndexContext's TreeMap.
        // TransactionIndexContext will replay this operation during commit, which will hit the else branch below.
        getDatabase().getTransaction()
            .addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.ADD,
                new Object[] { new ComparableVector(vector) }, rid);

      } else {
        // Materialise the locations BEFORE taking the write lock (issue #6722; PR #6731 review). The deferred parse
        // is O(index size) page reads, and the first write against a freshly reopened index is what triggers it, so
        // running it inside the exclusive section would block every other reader and writer of this index for the
        // whole scan - the stall the dedicated load lock exists to avoid, and the one #5391 moved the graph-build
        // validation off this same lock for. Once materialised the flag never goes back, so this single call is
        // what makes every allocateVectorId() below a plain volatile read.
        checkIdAllocatorIsComplete();

        // No transaction OR during commit replay: apply immediately
        // During commit phases, TransactionIndexContext.commit() calls this method directly
        lock.writeLock().lock();
        try {
          // Opened BEFORE anything is written, so it captures the insert cursor the rollback has to put back
          // (issue #7931). Null whenever there is no transaction that could still abort.
          final VectorIndexReplayUndo undo = openReplayUndo();

          final int id = allocateVectorId();
          // Recorded as soon as the id is minted, not after the writes below succeed: forgetting an id that never
          // reached the location index is a no-op, while missing one that did is the leak this exists to close.
          if (undo != null) {
            undo.recordAllocated(id);
            // Before the vector is visible: a search that finds it finds it marked (issue #13323)
            undo.recordPut(rid);
          }

          // Persist vector to page (will be added to vectorIndex inside persistVectorWithLocation)
          persistVectorWithLocation(id, rid, vector);

          final VectorFloat<?> vf = vts.createFloatVector(vector);

          // Add to delta buffer so the vector is visible in search via mergeWithDeltaScan.
          // Skipping expensive O(log n) HNSW graph inserts during commit replay (issue #3864):
          // the inactivity rebuild timer will incorporate delta vectors into the graph.
          // The already-converted VectorFloat is reused so the search path never re-converts (issue #5391).
          queueDeltaEntry(new DeltaVectorEntry(id, rid, vf));

          if (graphState == GraphState.IMMUTABLE || graphState == GraphState.LOADING) {
            if (undo != null)
              undo.recordGraphFlip(graphState);
            this.graphState = GraphState.MUTABLE;
          }

          // Increment mutation counter (used for periodic graph persistence)
          mutationsSinceSerialize.incrementAndGet();
          if (undo != null)
            ++undo.mutationsCharged;
        } finally {
          lock.writeLock().unlock();
        }

        // Schedule inactivity rebuild timer outside the lock (issue #3737)
        scheduleInactivityRebuild();
      }
    } finally {
      // Track insert latency (only for actual writes, not transaction registration)
      if (replay || !isTransactionalCall()) {
        final long elapsed = System.currentTimeMillis() - startTime;
        metrics.addInsertLatency(elapsed);
      }
    }
  }

  /**
   * Fixes the dimensions of an index created to take them from its first vector (issue #10915), to the length of the vector
   * being put. Decided once, under a lock of its own: of several threads putting their first vector together the first one
   * decides and the others compare their vector with its answer, so a vector of another length is refused as it is by any
   * sized index. The decision outlives the transaction that made it - a rollback does not give the size back, which the
   * other transactions may already have relied on - and is persisted with the next save of the schema. Another node does not
   * learn it from this call, nor from a schema the leader ships (a commit of records ships none, only a schema change does): it
   * learns it from the vectors it replicates ({@link #deriveDimensionsFromData}), before its first search, graph build or put.
   *
   * <p>
   * A first vector wider than {@code arcadedb.vectorIndex.maxDimensions} is refused like the same number declared when the
   * index is created (issue #12822), and the index goes on waiting for its size. Only where the vector is first offered: a
   * replayed one was accepted already, here or on another node, and {@link #deriveDimensionsFromData} takes whatever the
   * records hold, so an index that got its size before the bound existed, or while it was higher, keeps it.
   *
   * @param length       the length of the vector being put
   * @param checkedBound whether the length is held to the bound: false on a replay
   */
  private void sizeOnVector(final int length, final boolean checkedBound) {
    synchronized (dimensionsDecisionLock()) {
      if (metadata.dimensions > 0 || !metadata.sizeOnFirstVector)
        return;
      if (length < 1)
        throw new IllegalArgumentException("A vector must have at least one component to size index '" + indexName + "'");
      if (checkedBound)
        LSMVectorIndexMetadata.checkDimensionsBound(length, getDatabase().getConfiguration());
      decideDimensions(length);
    }
  }

  /**
   * What the decision of the dimensions is serialized on: the type index, so that the bucket indexes of one type - which a
   * sized index would hold to the same length - decide once between them, or this index alone when it has no type index.
   * No other code synchronizes on a {@link TypeIndex}, and nothing is called while holding it that waits for an index lock
   * ({@code decideDimensions} only writes metadata and marks the schema dirty), so it cannot take part in a lock cycle.
   */
  private Object dimensionsDecisionLock() {
    final TypeIndex typeIndex = getTypeIndex();
    return typeIndex != null ? typeIndex : dimensionsDecision;
  }

  /**
   * Publishes {@code length} as the dimensions of this index and of its siblings on the other buckets of the type, all of
   * which wait for it. The caller holds {@link #dimensionsDecisionLock()}.
   */
  private void decideDimensions(final int length) {
    final TypeIndex typeIndex = getTypeIndex();
    if (typeIndex != null)
      for (final IndexInternal sibling : typeIndex.getIndexesOnBuckets())
        if (sibling != this && sibling instanceof LSMVectorIndex other && other.metadata.dimensions < 1)
          other.publishDimensions(length);
    publishDimensions(length);
    LogManager.instance().log(this, Level.INFO, "Vector index '%s' took its dimensions from its first vector: %d", indexName, length);
    // Saved by the next schema save - the commit of the transaction that decided it, on the node that decided it; the other
    // nodes of a cluster derive it from the vectors they hold - and not here: this runs while a record is saved, under the lock
    // that a schema change takes exclusively
    getDatabase().getSchema().getEmbedded().markDirty();
  }

  private void publishDimensions(final int length) {
    metadata.dimensions = length;
    metadata.sizeOnFirstVector = false;
  }

  /**
   * The dimensions a query vector of {@code queryLength} components is compared with. Those of the index, or, for an index
   * that takes them from its first vector and has none yet, the ones of a vector it already holds when this node did not see
   * it arrive (a follower, a restart after the schema was saved); an index that holds no vector yet has nothing to compare
   * with, and answers like an empty one.
   */
  private int dimensionsForQuery(final int queryLength) {
    final int dimensions = metadata.dimensions;
    if (dimensions > 0 || !metadata.sizeOnFirstVector)
      return dimensions;
    final int derived = deriveDimensionsFromData();
    return derived > 0 ? derived : queryLength;
  }

  /**
   * Takes the dimensions of an index still waiting for them from the first vector its records hold, or the records of its
   * siblings on the other buckets of the type, and returns them, or 0 when none of them holds one. A node that did not run the
   * put (a follower applying replicated pages, a database reopened after a crash before the schema was saved) sees entries for
   * vectors that lie in records, and needs the size to search or to build.
   */
  private int deriveDimensionsFromData() {
    if (metadata.dimensions > 0 || !metadata.sizeOnFirstVector)
      return metadata.dimensions;

    // The size is one for the whole type, and the vectors that fix it may all lie in the buckets of the siblings: a bucket that
    // holds none (empty, or only tombstones) must take it from them, or the first vector written into it sizes every sibling,
    // the ones whose records hold vectors of another length included (issue #13214). This materialises the locations of every
    // bucket index of the type, which the deferral of issue #6722 otherwise leaves to the first use of each: it is paid only
    // while the size is undecided, once per bucket index, and it is what knowing whether the type holds a vector costs
    final TypeIndex typeIndex = getTypeIndex();
    final IndexInternal[] lookedAt = typeIndex != null ? typeIndex.getIndexesOnBuckets() : new IndexInternal[] { this };
    for (final IndexInternal index : lookedAt)
      if (index != this && index instanceof LSMVectorIndex other && other.metadata.dimensions > 0)
        return takeDimensions(other.metadata.dimensions);

    // Nothing was added since the last look that found no vector: the answer is the same, and a search must not read the records
    // again to be told so. One id counter per index, not their sum: a compaction hands the ids of an index out again from 0
    // Materialised first: the id counter is only meaningful once the deferred load has run
    final int[] idsAtThisLook = new int[lookedAt.length];
    boolean anyId = false;
    for (int i = 0; i < lookedAt.length; i++)
      if (lookedAt[i] instanceof LSMVectorIndex index) {
        idsAtThisLook[i] = index.idsSeenByTheDerivation();
        anyId |= idsAtThisLook[i] > 0;
      }
    final DerivationMiss lastMiss = derivationMiss;
    if (lastMiss != null && lastMiss.isSameLook(lookedAt, idsAtThisLook))
      return 0;

    // Read BEFORE the decision lock is taken, and decided under it alone: the records are read through the location index and
    // the database, which a thread holding the lock of this index may be waiting on while it waits for the decision (putBatch)
    int length = lengthOfAHeldVector();
    for (int i = 0; length < 1 && i < lookedAt.length; i++)
      if (lookedAt[i] != this && lookedAt[i] instanceof LSMVectorIndex other)
        length = other.lengthOfAHeldVector();

    if (length < 1) {
      // said once: a search against an index that holds entries but no vector to size it on answers as an empty one
      if (lastMiss == null && anyId)
        LogManager.instance().log(this, Level.WARNING,
            "Vector index '%s' waits for its dimensions and none of the first %d entries of its buckets leads to a vector: "
                + "searches return no result until a vector is written", indexName, DIMENSIONS_DERIVATION_LIMIT);
      derivationMiss = new DerivationMiss(lookedAt, idsAtThisLook);
      return 0;
    }

    return takeDimensions(length);
  }

  /** The bucket indexes a look for the dimensions that found no vector read, and the id counter of each at that look. */
  private record DerivationMiss(IndexInternal[] indexes, int[] ids) {
    boolean isSameLook(final IndexInternal[] otherIndexes, final int[] otherIds) {
      if (indexes.length != otherIndexes.length)
        return false;
      for (int i = 0; i < indexes.length; i++)
        if (indexes[i] != otherIndexes[i] || ids[i] != otherIds[i])
          return false;
      return true;
    }
  }

  /** Decides {@code length} unless a put decided in the meantime, whose answer wins, and returns the dimensions. */
  private int takeDimensions(final int length) {
    synchronized (dimensionsDecisionLock()) {
      if (metadata.dimensions < 1 && metadata.sizeOnFirstVector)
        decideDimensions(length);
      return metadata.dimensions;
    }
  }

  /** The vector ids this index handed out so far, once its locations are materialised: what a derivation that found nothing saw. */
  private int idsSeenByTheDerivation() {
    vectorIndex();
    return nextId.get();
  }

  /**
   * The length of the first vector a record of this index holds, among its first {@link #DIMENSIONS_DERIVATION_LIMIT} live
   * entries, or 0. Decides nothing, and takes no lock but the one that materialises the locations.
   */
  private int lengthOfAHeldVector() {
    final VectorLocationIndex locations = vectorIndex();
    final String vectorProperty = vectorPropertyName();
    final PrimitiveIterator.OfInt ids = locations.getAllVectorIds().filter(locations::isLive).iterator();
    int length = 0;
    for (int examined = 0; length < 1 && ids.hasNext() && examined < DIMENSIONS_DERIVATION_LIMIT; examined++) {
      try {
        final RID rid = locations.getRid(ids.nextInt());
        if (rid == null || !(getDatabase().lookupByRID(rid, false) instanceof Document doc))
          continue;
        final Object value = doc.get(vectorProperty);
        if (value != null)
          length = VectorUtils.toFloatArray(value, metadata.encoding).length;
      } catch (final RuntimeException e) {
        // a record that is gone or holds no vector says nothing about the size: the next one is asked
        LogManager.instance().log(this, Level.FINE, "Vector index '%s' cannot take its dimensions from a record: %s", indexName,
            e.getMessage());
      }
    }
    return length;
  }

  /**
   * Whether this call must be queued on the transaction instead of being applied to the index right away.
   * <p>
   * Every index entry of a transaction is applied once, by {@code TransactionIndexContext.commit()}. Both the write
   * phase of a transaction (BEGUN) and the record-serialization step of its commit (COMMIT_1ST_PHASE, which re-runs
   * {@code DocumentIndexer.updateDocument} for every record updated in the transaction) therefore only queue.
   * Including COMMIT_1ST_PHASE matters here and not for the other index types: an LSM key/value entry re-applied
   * twice collapses into the same key, while a vector put mints a NEW vector id every time, so the second pass used
   * to leave one extra vector plus one extra tombstone per updated record - doubling the growth of the index file
   * and of the in-memory location index on every re-embedding cycle (issue #5516). The replay itself comes in
   * through {@link #putReplay}/{@link #removeReplay} and bypasses this check.
   * <p>
   * {@code isIndexChangesReplayed()} is always true today (#6964): every transaction that reaches
   * {@code COMMIT_1ST_PHASE} here is one originating its own commit - the leader's, or a replica's own - and
   * always replays its queue, so this branch always queues rather than applying directly. The check is kept
   * rather than inlined to {@code true}: it names the invariant this method actually depends on (index replay
   * happens later) instead of hard-coding today's one way of guaranteeing it.
   */
  private boolean isTransactionalCall() {
    final TransactionContext tx = getDatabase().getTransaction();
    final TransactionContext.STATUS txStatus = tx.getStatus();
    return txStatus == TransactionContext.STATUS.BEGUN ||
        (txStatus == TransactionContext.STATUS.COMMIT_1ST_PHASE && tx.isIndexChangesReplayed());
  }

  /**
   * Whether no id the journal tombstoned is also one it allocated. Assertion support for {@link #undoReplay},
   * which passes the set it has already built for its own sweep.
   */
  private static boolean disjoint(final IntHashSet allocated, final VectorIndexReplayUndo undo) {
    for (int i = undo.tombstonedAtRebase; i < undo.tombstonedCount; i++)
      if (allocated.contains(undo.tombstonedIds[i]))
        return false;
    return true;
  }

  /**
   * The journal this transaction's commit replay accumulates its NON-transactional side effects into, created on
   * first use, or null when there is no transaction that could still abort (issue #7931).
   * <p>
   * The window is exactly {@link TransactionContext.STATUS#COMMIT_1ST_PHASE}: that is where
   * {@code TransactionIndexContext.commit()} replays the queued operations, and it is the only state from which a
   * transaction can still reach {@code rollback()} with its pages undone. A write outside a transaction has nothing
   * to roll back, and one that has already reached the 2nd phase is durable.
   */
  private VectorIndexReplayUndo openReplayUndo() {
    final TransactionContext tx = replayableTransaction();
    if (tx == null)
      return null;

    final VectorLocationIndex locations = vectorIndex();

    VectorIndexReplayUndo undo = (VectorIndexReplayUndo) tx.getIndexReplayConclusion(this);
    if (undo == null) {
      undo = new VectorIndexReplayUndo(this, locations);
      tx.addIndexReplayConclusion(this, undo);
    } else if (undo.locationsAtReplay != locations)
      // A rebuild or a compaction republished the locations since an EARLIER operation of this same replay: put
      // and remove hold the write lock per call, not for the whole replay, so the window is between two of this
      // transaction's own operations. See VectorIndexReplayUndo.rebaseTo.
      undo.rebaseTo(locations);

    return undo;
  }

  /** The journal {@link #openReplayUndo()} already opened for the transaction in flight, or null. Never creates one. */
  private VectorIndexReplayUndo replayUndoIfOpen() {
    final TransactionContext tx = replayableTransaction();
    return tx != null ? (VectorIndexReplayUndo) tx.getIndexReplayConclusion(this) : null;
  }

  /**
   * The transaction whose replay is running and can still abort, or null. See {@link #openReplayUndo()}.
   * <p>
   * {@code getTransactionIfExists()} rather than {@code getTransaction()}: the latter THROWS
   * {@code TransactionException} on a thread with no database context rather than answering null, so the null
   * branch below would never be reached and this would raise on a caller that legitimately has no transaction -
   * a background compaction or flush worker, say - instead of answering "not a replay" (#7934 review).
   */
  private TransactionContext replayableTransaction() {
    final TransactionContext tx = getDatabase().getTransactionIfExists();
    return tx != null && tx.getStatus() == TransactionContext.STATUS.COMMIT_1ST_PHASE ? tx : null;
  }

  /**
   * Puts back everything one aborted transaction's commit replay published into this index's process-wide state
   * (issue #7931). Called by {@link VectorIndexReplayUndo#undoIndexReplay()} from
   * {@code TransactionContext.rollback()}, on the transaction's own thread and while it still holds this index
   * file's commit lock - so no other transaction can have moved these ids meanwhile.
   * <p>
   * The order is the reverse of the replay's: the ids this transaction ALLOCATED are forgotten first, then the
   * tombstones are lifted, then the delta entries the deletes dropped go back. The two id sets are DISJOINT, which
   * is what makes that unconditional: {@code TransactionIndexContext.commit()} replays every REMOVE of an index
   * before any ADD/REPLACE of it, and {@link #allocateVectorId()} never reuses an id, so an id this transaction
   * allocated cannot also be one it tombstoned. Asserted below rather than merely stated, because the invariant
   * lives in another class: were it to break, forgetting an allocated id and then restoring its tombstoned
   * location would publish an offset into a page the rollback has just discarded. (Assertions are on under
   * Surefire, whose {@code enableAssertions} defaults to true and which this build does not turn off, so the
   * tripwire is live in every {@code mvn test} run - the same basis {@link #queueDeltaEntry} relies on.)
   * <p>
   * The second implicit dependency is in {@link #remove}: it resolves the ids to tombstone purely by RID through
   * {@code getVectorIdsForRid}, and {@code markDeleted} clears the id's presence bit before returning, so a RID
   * whose replay reaches {@code removeReplay} twice - the ordered lane can, when a same-transaction rewrite
   * collapses into one queued key - finds nothing live the second time and records nothing twice here.
   * <p>
   * What is deliberately NOT undone: the vector ids themselves, which stay burnt - handing one back would let a
   * concurrent allocation collide with it, and an unused id costs nothing but a hole in the id space that the
   * location index is already chunked to tolerate - and the insert/delete metric counters, which count attempts.
   * <p>
   * <b>The persisted graph is not compensated either, and does not need to be.</b> A rebuild can publish between
   * the replay and this call - it takes the same write lock, and both halves run inside it - folding an
   * uncommitted delta entry into the graph as a node. Forgetting that id here is exactly what makes the node
   * harmless: {@code LiveVectorBitsFilter} refuses a non-live id during the walk, which is the same state a
   * committed DELETE leaves behind and the state issue #7842 made cheap to carry.
   */
  void undoReplay(final VectorIndexReplayUndo undo) {
    // Materialising cannot be needed (the replay already did it) but is the contract of every other write path here.
    vectorIndex();

    lock.writeLock().lock();
    try {
      // Read under the lock: a rebuild publishes under it, and the tombstones below are judged against the generation in
      // force, which a read before the lock could already have lost to a publish
      final VectorLocationIndex locations = vectorIndex();
      // A compaction or a rebuild may have republished the location index wholesale since the replay. Only the
      // disjointness assertion below needs to know: the tombstones are decided per id against the current generation.
      final boolean locationsStillOurs = locations == undo.locationsAtReplay;

      // Built once and used twice - by the assertion below and by the delta-buffer sweep further down - so the
      // invariant check costs O(tombstoned) rather than the O(allocated x tombstoned) a nested scan would, on a
      // path where assertions are live (see the note on disjointness above). Sized in TABLE slots, which is what
      // the constructor takes: at the element count itself the set would rehash on the last few adds.
      final IntHashSet allocated;
      if (undo.allocatedCount > 0) {
        allocated = new IntHashSet(undo.allocatedCount * 2);
        for (int i = 0; i < undo.allocatedCount; i++)
          allocated.add(undo.allocatedIds[i]);
      } else
        allocated = null;

      assert !locationsStillOurs || allocated == null || disjoint(allocated, undo) :
          "an id was both allocated and tombstoned by one replay: TransactionIndexContext.commit() no longer "
              + "replays every REMOVE before any ADD, which this compensation depends on";

      // UNCONDITIONAL, unlike the two blocks below: nothing here reads a captured offset, and every id in this set
      // was minted by the aborted replay and can never be legitimate. It must not be skipped when the locations
      // were republished, either - a rebuild trims the delta buffer to `vectorId >= deltaSnapshotId`, and when it
      // captured that snapshot BEFORE the replay allocated (its own publish then runs after, under this same write
      // lock) the aborted id clears the trim and survives. The delta scan filters on the TOMBSTONE set, not on
      // liveness, so a forgotten id reads as perfectly live there: leaving that entry is exactly the "search
      // matches a record on an embedding no transaction committed" window this whole fix exists to close.
      if (allocated != null) {
        for (int i = 0; i < undo.allocatedCount; i++) {
          final int id = undo.allocatedIds[i];
          locations.forget(id);
          // A search that ran between the replay and the abort could have pulled the uncommitted vector into the
          // shared cache, where it would outlive the id itself (the same reason the delete path evicts, #5412).
          evictFromSearchCaches(id);
        }

        if (!deltaVectors.isEmpty()) {
          // Counted inside the predicate rather than by a recount afterwards, for the reason given in remove().
          final int[] releasedPayloads = new int[1];
          deltaVectors.removeIf(entry -> {
            if (!allocated.contains(entry.vectorId))
              return false;
            if (entry.vector != null)
              releasedPayloads[0]++;
            return true;
          });
          if (releasedPayloads[0] > 0)
            deltaResidentPayloadsChanged(-releasedPayloads[0]);
        }
      }

      // A tombstone is lifted only where the current generation still holds it. On the generation the replay wrote to,
      // that is every one. A full rebuild that published since carries them over (issue #11099) and reads the same data
      // file, so the captured offsets still address it. A compaction publishes no tombstone at all, and its rewritten file
      // is exactly what the captured offsets no longer address, so nothing is lifted there. Walked in reverse, so an id
      // tombstoned twice across a republish is restored from its newest record and then reads as live to the older one.
      // `lifted` collects the ids made live again, `buffered` those of them that are back in the delta buffer.
      IntHashSet lifted = null;
      IntHashSet buffered = null;
      for (int i = undo.tombstonedCount - 1; i >= 0; i--) {
        final long offsetAndFlag = undo.tombstonedOffsetAndFlag[i];
        if (offsetAndFlag == VectorLocationIndex.ABSENT || !locations.isDeleted(undo.tombstonedIds[i]))
          // ABSENT cannot happen - the id was live when it was recorded - but restoring a location from a sentinel would
          // publish a wild offset, so decline instead: the id then stays tombstoned, which is the pre-fix behaviour.
          continue;
        // addOrUpdate with deleted=false is the exact inverse of markDeleted: it lifts the id out of the tombstone
        // set and puts its location back, in that order.
        locations.addOrUpdate(undo.tombstonedIds[i], VectorLocationIndex.isCompactedOf(offsetAndFlag),
            VectorLocationIndex.offsetOf(offsetAndFlag), undo.tombstonedRids[i], false);
        if (lifted == null) {
          lifted = new IntHashSet(undo.tombstonedCount * 2);
          buffered = new IntHashSet(undo.tombstonedCount * 2);
        }
        lifted.add(undo.tombstonedIds[i]);
      }

      if (undo.droppedDeltaEntries != null) {
        // The entries of the ids just made live again, still the same record's (a renumbering compaction reuses id
        // numbers). After a full rebuild the vector may also be in the graph it built, which costs nothing but a
        // duplicate the delta scan skips by RID; one written after the rebuild read the pages is findable only here
        // until the next rebuild.
        //
        // Re-added directly rather than through queueDeltaEntry(): these entries were in the buffer a moment ago,
        // so re-applying the heap budget to them could only strip payloads the buffer had already accounted for.
        int restoredPayloads = 0;
        for (final DeltaVectorEntry entry : undo.droppedDeltaEntries) {
          if (!locations.isLocationOf(entry.vectorId, entry.rid))
            continue;
          deltaVectors.add(entry);
          if (entry.vector != null)
            ++restoredPayloads;
          if (lifted != null)
            buffered.add(entry.vectorId);
        }
        if (restoredPayloads > 0)
          deltaResidentPayloadsChanged(restoredPayloads);
      }

      // A full rebuild that published since the replay built its graph without the ids it read as deleted, so a lifted id
      // that neither the graph nor a restored entry holds is queued again, the way a restart re-queues the vectors its
      // graph lacks. Without a payload: the delta scan reads it from the pages, and nothing is read under this lock.
      if (lifted != null)
        for (int i = 0; i < undo.tombstonedCount; i++) {
          final int id = undo.tombstonedIds[i];
          if (lifted.contains(id) && !buffered.contains(id) && !graphHolds(id)) {
            deltaVectors.add(new DeltaVectorEntry(id, undo.tombstonedRids[i], null));
            buffered.add(id);
          }
        }

      // Floored at zero on both counters: a rebuild that ran in the window already subtracted the mutations this
      // replay charged, and a compaction resets the page gauge outright, so an unclamped refund could drive either
      // negative - which reads to every policy that consults them as "nothing pending, ever".
      if (undo.mutationsCharged > 0)
        mutationsSinceSerialize.updateAndGet(v -> Math.max(0, v - undo.mutationsCharged));

      // Only when the refund brought the pending work back to nothing: anything still charged was charged by
      // another writer since, and that writer needs the graph to stay MUTABLE.
      // LOADING means "no graph in memory yet", which a graph published since the replay (a build, or the persisted
      // graph loaded by a search) has made false: put back, it would send every later search to wait on graphBuildLock
      // and re-validate the persisted graph as if nothing were resident (issue #11129). Settled is what that graph is.
      if (undo.graphStateFlippedFrom != null && graphState == GraphState.MUTABLE && mutationsSinceSerialize.get() <= 0)
        this.graphState = undo.graphStateFlippedFrom == GraphState.LOADING && graphIndex != null ?
            GraphState.IMMUTABLE :
            undo.graphStateFlippedFrom;

      if (undo.mutablePagesCreated > 0)
        currentMutablePages.updateAndGet(v -> Math.max(0, v - undo.mutablePagesCreated));

      // -1, not the value the replay found: "re-derive from the page count on the next insert", which is right
      // whatever else happened in the window. Restoring the captured value would be wrong twice over - the pages
      // the cursor advanced onto are discarded with the transaction, and a rebuild or a compaction that ran
      // meanwhile has already repointed it (to -1 and to the new file's last page respectively), so putting the
      // old number back would aim the next insert at a page of a file that no longer exists.
      //
      // Not gated on mutablePagesCreated: the cursor moves whenever a page is WRITTEN, not only when one is
      // created - persistVectorWithLocation and persistDeletionTombstones both set it from getTotalPages() - 1
      // when they find it at -1 - so gating would leave the value this replay installed behind on the common
      // path. The cost of resetting it anyway is one getTotalPages() call, which is a counter read, not a scan.
      //
      // The one unconditional write in an otherwise conditioned method, and it discards no other writer's work:
      // no CONCURRENT TRANSACTION can have advanced this cursor, because advancing it means writing this index's
      // pages and this transaction holds that file's commit lock until reset(); and the only other writers - a
      // rebuild and a compaction - set it to a value that -1 merely asks the next insert to re-derive. The cost
      // of being wrong in that direction is one getTotalPages() call, not a lost write.
      currentInsertPageNum = -1;
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Batch insert multiple vectors in a single lock acquisition.
   * Called by TransactionIndexContext during commit replay for efficient batch processing (issue #3864).
   * Skips per-vector HNSW graph inserts and schedules a single inactivity rebuild at the end.
   * Vectors are immediately visible in search via delta scan (mergeWithDeltaScan).
   * <p>
   * <b>Failure handling differs from {@link #put(Object[], RID[])} on purpose.</b> {@code put}
   * throws on a bad key type because the caller is still on the stack and can react;
   * {@code putBatch} runs during commit replay where the originating caller has long returned, so
   * a thrown exception would abort the entire batch and lose every following row. Instead, each
   * bad row is logged at WARNING (with rid, type, and cause) and the batch continues - silent
   * index drift is the only failure mode worse than skipping a single row, and the WARNING gives
   * operators a signal to investigate.
   *
   * @param keysList list of key arrays, each containing a single ComparableVector or float[]
   * @param ridsList list of corresponding RIDs
   */
  public void putBatch(final List<Object[]> keysList, final List<RID> ridsList) {
    if (keysList.isEmpty())
      return;

    final long startTime = System.currentTimeMillis();

    // Materialise the locations BEFORE taking the write lock (issue #6722; PR #6731 review). The deferred parse
    // is O(index size) page reads, and the first write against a freshly reopened index is what triggers it, so
    // running it inside the exclusive section would block every other reader and writer of this index for the
    // whole scan - the stall the dedicated load lock exists to avoid, and the one #5391 moved the graph-build
    // validation off this same lock for. Once materialised the flag never goes back, so this single call is
    // what makes every allocateVectorId() below a plain volatile read.
    checkIdAllocatorIsComplete();

    // A node that did not see the size decided (a follower promoted by a failover) holds vectors that already fix it, and a batch
    // of another length must be refused as by any sized index, not size the index a second time (issue #11141). Derived here,
    // before the index lock: it reads records through the location index and the database, which a thread holding that lock may
    // be waiting on while it waits for the decision. Free once sized, and cached while the index holds no vector
    if (metadata.dimensions < 1)
      deriveDimensionsFromData();

    lock.writeLock().lock();
    try {
      putBatchUnderLock(keysList, ridsList);
    } finally {
      lock.writeLock().unlock();
    }

    // Schedule ONE inactivity rebuild for the entire batch (outside the lock)
    scheduleInactivityRebuild();

    final long elapsed = System.currentTimeMillis() - startTime;
    metrics.addInsertLatency(elapsed);
  }

  /** The body of {@link #putBatch}, run by a caller that holds the write lock and did the steps that precede it. */
  private void putBatchUnderLock(final List<Object[]> keysList, final List<RID> ridsList) {
    // See put(): opened before the first page write so the insert cursor is captured (issue #7931).
    final VectorIndexReplayUndo undo = openReplayUndo();

    for (int i = 0; i < keysList.size(); i++) {
      final Object[] keys = keysList.get(i);
      final RID rid = ridsList.get(i);

      if (keys == null || keys.length == 0 || keys[0] == null)
        continue;

      final float[] vector;
      if (keys[0] instanceof ComparableVector c)
        vector = c.vector;
      else {
        try {
          vector = VectorUtils.toFloatArray(keys[0], metadata.encoding);
        } catch (final IllegalArgumentException e) {
          // Drop the row but log loudly: putBatch runs during commit replay where the originating
          // call site has long returned, so a swallowed conversion failure is the only thing
          // separating an operator from silent index drift. The cause is preserved for triage.
          LogManager.instance().log(this, Level.WARNING,
              "Vector index '%s' skipping batch entry for %s: unsupported key type %s (%s)",
              indexName, rid, keys[0].getClass().getSimpleName(), e.getMessage());
          continue;
        }
      }

      // The first vector of an index created to take its dimensions from it (issue #10915) - the one an index built over
      // existing records meets first. Not in the lock-free part of put(): the lock order is the decision's, then the index's
      // The bound on the dimensions is not asked here: this is the replay of a commit, whose first vector put() already sized
      // the index on, or the copy of one another node accepted
      if (metadata.dimensions < 1)
        sizeOnVector(vector.length, false);

      if (vector.length != metadata.dimensions) {
        LogManager.instance().log(this, Level.WARNING,
            "Vector index '%s' skipping batch entry for %s: %s of length %d does not match index dimension %d",
            indexName, rid, keys[0].getClass().getSimpleName(), vector.length, metadata.dimensions);
        continue;
      }

      final int id = allocateVectorId();
      if (undo != null) {
        undo.recordAllocated(id);
        // Before the vector is visible: a search that finds it finds it marked (issue #13323)
        undo.recordPut(rid);
      }

      persistVectorWithLocation(id, rid, vector);

      final VectorFloat<?> vf = vts.createFloatVector(vector);

      // Add to delta buffer for search visibility via mergeWithDeltaScan, reusing the already-converted
      // VectorFloat so the search path never re-converts the whole buffer per query (issue #5391).
      queueDeltaEntry(new DeltaVectorEntry(id, rid, vf));

      mutationsSinceSerialize.incrementAndGet();
      if (undo != null)
        ++undo.mutationsCharged;
    }

    if (graphState == GraphState.IMMUTABLE || graphState == GraphState.LOADING) {
      if (undo != null)
        undo.recordGraphFlip(graphState);
      this.graphState = GraphState.MUTABLE;
    }

    metrics.incrementInsertOperations(keysList.size());
  }

  /**
   * The {@code ComparableKey} a queued {@code REMOVE} rides on: the vector the caller is retiring, whenever it can
   * be read from the key it passed (issue #7971).
   * <p>
   * The removal itself never needed a key - {@link #remove(Object[], Identifiable, boolean)} resolves what to
   * tombstone through the RID reverse index and ignores the key entirely - so this used to queue a placeholder. That
   * placeholder could never equal the real vector of the {@code ADD} it was meant to retire, so
   * {@code TransactionIndexContext}'s per-key dedup never collapsed the pair, and a transaction that rewrote one
   * record's embedding twice left TWO live {@code ADD} entries behind, under two different keys.
   * <p>
   * <b>What this does and does not close.</b> What stops that record being indexed under both of its embeddings is
   * the write-order stamp {@code TransactionIndexContext.commit()} picks the surviving entry by: it answers
   * correctly whatever keys the entries landed under, which is why it and not this is the fix for issue #7971 (PR
   * #8001 review asked for the causal story to be exact). What this closes is the state of the QUEUE: the lane is
   * left holding one live {@code ADD} per RID rather than one per rewrite, which is what an in-transaction reader
   * of that lane needs - {@link TransactionVectorOverlay} contributes one row per pending RID and takes the last
   * entry it finds, so a lane carrying three of them would have it ranking a record by an embedding the record no
   * longer has, inside the transaction, where no commit has happened to correct it.
   * <p>
   * {@code DocumentIndexer.updateDocument} already hands the previous key tuple to {@code remove()}, so the
   * truthful key is right there. Queuing it lets the existing dedup retire the superseding {@code ADD} exactly the
   * way it does for every other index. The placeholder, {@link #NO_VECTOR_REMOVAL_KEY}, stays as the fallback for the
   * callers that have no usable old value (a property that was not set, an unconvertible one): the {@code REMOVE} must
   * still be queued, it just has nothing to coalesce with, and {@code TransactionIndexContext.commit()} drops the
   * superseded entries by write order anyway. The transaction keeps one entry per (key, RID) on this non-unique index,
   * so the removals of different records under the shared placeholder stay distinct, and the placeholder is zero
   * floats long, so it can never equal the key of an {@code ADD}, which always carries {@code dimensions} of them.
   */
  private ComparableVector removalKey(final Object[] keys) {
    if (keys != null && keys.length > 0 && keys[0] != null) {
      if (keys[0] instanceof ComparableVector c) {
        if (c.vector.length == metadata.dimensions)
          return c;
      } else
        try {
          final float[] vector = VectorUtils.toFloatArray(keys[0], metadata.encoding);
          if (vector.length == metadata.dimensions)
            return new ComparableVector(vector);
        } catch (final RuntimeException ignored) {
          // Not a vector this index can key on: fall through to the placeholder. The REMOVE is queued either way.
          //
          // Broader than the IllegalArgumentException put() catches, on purpose (PR #8001 review). For put() the
          // key IS the data, so a conversion it cannot make has to be raised to a caller still on the stack. Here
          // the key is only a dedup hint - the removal resolves what to tombstone through the RID reverse index
          // and never reads it - so there is no failure to report, and remove() must not gain a way to throw that
          // it did not have before this method existed. A conversion that grows a new unchecked failure mode for
          // some future encoding therefore costs the dedup, not the delete.
        }
    }
    return NO_VECTOR_REMOVAL_KEY;
  }

  @Override
  public void remove(final Object[] keys) {
    // Not directly supported - use remove(keys, rid) instead
    throw new UnsupportedOperationException("Use remove(keys, rid) for vector index");
  }

  @Override
  public void remove(final Object[] keys, final Identifiable value) {
    remove(keys, value, false);
  }

  /**
   * Replay entry point: the operation was already queued on the transaction, apply it to the index now.
   */
  @Override
  public void removeReplay(final Object[] keys, final Identifiable rid) {
    remove(keys, rid, true);
  }

  private void remove(final Object[] keys, final Identifiable value, final boolean replay) {
    final RID rid = value.getIdentity();

    if (!replay && isTransactionalCall()) {
      // Queue on TransactionIndexContext for file locking and transaction tracking.
      // TransactionIndexContext will replay this operation during commit, which will hit the else branch below.
      getDatabase().getTransaction()
          .addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE,
              new Object[] { removalKey(keys) }, rid);

    } else {
      // Materialise the locations BEFORE taking the write lock (issue #6722; PR #6731 review). The deferred parse
      // is O(index size) page reads, and the first write against a freshly reopened index is what triggers it, so
      // running it inside the exclusive section would block every other reader and writer of this index for the
      // whole scan - the stall the dedicated load lock exists to avoid, and the one #5391 moved the graph-build
      // validation off this same lock for. Once materialised the flag never goes back, so this single call is
      // what makes every vectorIndex() below a plain volatile read.
      vectorIndex();

      // No transaction OR during commit replay: apply immediately
      // During commit phases, TransactionIndexContext.commit() calls this method directly
      lock.writeLock().lock();
      try {
        // See put(): opened before the first page write so the insert cursor is captured (issue #7931).
        final VectorIndexReplayUndo undo = openReplayUndo();

        // Find all vectors with matching RID and mark as deleted. Resolve them in O(k) through the RID reverse index
        // instead of scanning every vector id in the index (issue #5318): the old full scan made any record update on
        // a vector-indexed type O(index size), so bulk updates degraded quadratically.
        final List<Integer> deletedIds = new ArrayList<>();
        final VectorLocationIndex locations = vectorIndex();
        // Whatever ids it finds: a record whose vector a rebuild recovered from the record alone has no id here to find (issue #13148)
        trackRemovalForRebuild(rid);
        for (final int vectorId : locations.getVectorIdsForRid(rid)) {
          if (locations.isLocationOf(vectorId, rid)) {
            // Read the location BEFORE the tombstone releases it: un-tombstoning has to restore the exact offset,
            // and after markDeleted() it is no longer readable from the index (issue #7931).
            if (undo != null)
              undo.recordTombstoned(vectorId, locations.getOffsetAndFlag(vectorId), rid);
            locations.markDeleted(vectorId);
            deletedIds.add(vectorId);
            // Do not let the shared search cache pin a vector that no longer exists (issue #5412)
            evictFromSearchCaches(vectorId);
          }
        }

        // Persist deletion tombstones
        if (!deletedIds.isEmpty()) {
          persistDeletionTombstones(deletedIds, rid);

          // Remove matching entries from delta buffer
          if (!deltaVectors.isEmpty()) {
            // The payloads those entries held are gone with them, so the heap accounting has to give them back:
            // leaving it high would keep declining payloads for writes the buffer now has room for (issue #7357).
            // Counted inside the predicate rather than by a recount afterwards, because this runs on every delete
            // and not only during a bulk load, and a recount walks the whole buffer a second time right after
            // removeIf() has already walked it (PR #7360 review). The holder array is what a lambda needs to
            // accumulate; the write lock is held throughout, so nothing else is reading the counter meanwhile.
            final int[] releasedPayloads = new int[1];
            deltaVectors.removeIf(entry -> {
              if (!entry.rid.equals(rid))
                return false;
              if (entry.vector != null)
                releasedPayloads[0]++;
              if (undo != null)
                undo.recordDroppedDelta(entry);
              return true;
            });
            if (releasedPayloads[0] > 0)
              deltaResidentPayloadsChanged(-releasedPayloads[0]);
          }

          // Phase 5+: Periodic rebuild strategy (amortizes cost over many operations)
          if (graphState == GraphState.IMMUTABLE || graphState == GraphState.LOADING) {
            if (undo != null)
              undo.recordGraphFlip(graphState);
            // Transition to MUTABLE state to track ongoing mutations
            this.graphState = GraphState.MUTABLE;
          }

          // Increment mutation counter (count number of deletions)
          mutationsSinceSerialize.addAndGet(deletedIds.size());

          if (undo != null)
            undo.mutationsCharged += deletedIds.size();

          // Schedule inactivity rebuild timer (issue #3737)
          scheduleInactivityRebuild();
        }
      } finally {
        lock.writeLock().unlock();
      }
    }
  }

  /**
   * Schedules a compaction when the data file has grown well past what its live vectors need.
   * <p>
   * The file is append-only: an update writes a new vector plus a tombstone for the one it supersedes, a delete
   * writes a tombstone, and nothing reclaims either - so a workload that keeps re-embedding the same vectors grows
   * the file without bound while the live set stays the same size. That was the other half of issue #5516, the half
   * a heap dump cannot show, and leaving it to an operator remembering to run COMPACT INDEX is not a fix.
   * <p>
   * The trigger is the garbage ratio rather than a page count, because a vector compaction is not the cheap merge an
   * LSM-tree compaction is: it rebuilds the graph and rewrites the file, so it has to pay for itself in reclaimed
   * space. The work happens on the async executor - never on the committing thread - and goes through
   * {@link #compact()}, so it is the same replication-safe path an explicit COMPACT INDEX takes.
   */
  public void onAfterCommit() {
    // The whole body is guarded, the decision included: this runs inside the commit, before it is marked
    // committed, so anything thrown here would fail a transaction whose data is already durable.
    try {
      if (!isCompactionDue())
        return;

      // scheduleCompaction() inside async().compact() flips AVAILABLE -> COMPACTION_SCHEDULED, so a second commit
      // arriving while one is still pending is a no-op instead of a queue of redundant rewrites.
      ((DatabaseAsyncExecutorImpl) getDatabase().async()).compact(this);
    } catch (final Exception e) {
      // Scheduling must never fail the commit that just succeeded - the file simply stays as it is and the next
      // commit, or an explicit COMPACT INDEX, picks it up. On a closing database (the async executor is already
      // gone) that is routine and stays quiet; anywhere else it means this index has stopped reclaiming on its
      // own, which nobody would notice at FINE.
      // toString() rather than getMessage(): an exception that only carries a cause has a null message, and the one
      // line that says this index stopped reclaiming on its own must not read "... : null".
      LogManager.instance().log(this, getDatabase().isOpen() ? Level.WARNING : Level.FINE,
          "Could not schedule the compaction of vector index '%s': %s", indexName, e.toString());
    }
  }

  /**
   * Whether the data file holds enough garbage to be worth rewriting: at least
   * {@link GlobalConfiguration#VECTOR_INDEX_COMPACTION_BLOAT_FACTOR} times the pages its live vectors need.
   * <p>
   * Runs after every commit, so it stays on counters and configuration lookups already in memory - the page count,
   * the number of resident locations, two settings read live - and never touches a page.
   */
  private boolean isCompactionDue() {
    if (compactionBlockedBySharedIds || !isCompactionAllowedOnThisNode(getDatabase()))
      return false;

    final ContextConfiguration configuration = getDatabase().getConfiguration();

    // Read both knobs live so they behave the same way: the cached minPagesToScheduleACompaction only reflects the
    // value an index was built with, which would make one of the two gates ignore a runtime change.
    final int minPages = configuration.getValueAsInteger(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE);
    if (minPages <= 0)
      // Automatic compaction disabled for every index type.
      return false;

    final int bloatFactor = configuration.getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_COMPACTION_BLOAT_FACTOR);
    if (bloatFactor <= 0)
      // Explicit COMPACT INDEX only.
      return false;

    // The ratio below reads VectorLocationIndex.size() as the live-vector count, which holds because that map never
    // evicts (issue #5559 deleted the bounded backend that could). Anything that gives it back an eviction policy
    // owes this an explicit live count instead - a map that evicts reports a lower bound, so an index holding more
    // live vectors than it caches reads as permanently bloated and rewrites itself after nearly every commit.
    // COMPACT INDEX already derives that count by parsing the pages.
    final int totalPages = totalPagesForBloatRatio();
    if (totalPages < minPages)
      // Too small to be worth a rewrite whatever its garbage ratio is.
      return false;

    final int pagesForLiveSet = estimatePagesForLiveSet();
    if (pagesForLiveSet < 1)
      return false;

    return totalPages >= (long) pagesForLiveSet * bloatFactor;
  }

  /**
   * Every page the ratio has to account for. {@link #getTotalPages()} is the mutable file alone, but the live set the
   * estimate is built from spans the compacted companion too when one is loaded ({@code loadVectorsFromFile} pulls its
   * locations into the same map), so counting only the mutable would compare a part against the whole and let the file
   * grow well past the configured factor before anything fired.
   * <p>
   * A companion only exists on a database whose index was compacted by a build older than #5521 - nothing writes one
   * any more, and the first compaction folds it into the new mutable and drops it - so this is the upgrade window
   * rather than the steady state. Cheap enough to be right in it anyway.
   * <p>
   * {@code compactedSubIndex} is not volatile and this reads it from the committing thread while a compaction may be
   * clearing it on an async one. Deliberate: the answer feeds a heuristic, so a stale read moves one compaction by
   * one commit and nothing else, and a volatile read on the commit path would cost more than that is worth.
   */
  private int totalPagesForBloatRatio() {
    return getTotalPages() + (compactedSubIndex != null ? compactedSubIndex.getTotalPages() : 0);
  }

  /**
   * Whether this node is the one that compacts. A Raft follower receives the compacted file from the leader, and
   * {@code runWithCompactionReplication} already declines on a follower - but it declines from inside an async task
   * that had to be queued, run and reset first. A write-heavy follower is exactly the node whose garbage ratio keeps
   * crossing the threshold, so without this gate every one of its commits schedules a task that does nothing.
   * Mirrors the leader check {@code TimeSeriesMaintenanceScheduler.runMaintenance} makes for the same reason.
   *
   * @return true when standalone (never replicated) or on the current leader
   */
  static boolean isCompactionAllowedOnThisNode(final DatabaseInternal database) {
    // Through the current wrapper: getDatabase() is the raw instance the schema was loaded with (issue #11021)
    return !database.isFollower();
  }

  /**
   * Pages the live vectors alone would occupy, derived from the entry layout {@code persistVectorWithLocation}
   * writes. An estimate on purpose: it feeds a ratio against a configurable factor, so being a few percent out
   * moves when a compaction happens, never whether the result is correct.
   */
  private int estimatePagesForLiveSet() {
    // size() is the resident location count, which is the live count: markDeleted() and an addOrUpdate() that
    // supersedes an id both remove the old entry from the map rather than flagging it (getActiveCount() filters
    // defensively, but on this backend it has nothing left to filter). Only the unbounded backend reaches here -
    // isCompactionDue() turns back a map that evicts, which is what would break that equivalence. Counting the
    // values instead would be a full map scan on every commit, which this check must not do.
    final int liveVectors = vectorIndex().size();
    if (liveVectors < 1)
      return 0;

    // vectorId + bucketId + position are zig-zag varints, so 4+4+8 is their typical size, not their maximum (a
    // 32-bit id can reach 5 bytes and a 64-bit position 10). Under-counting here over-counts how many entries fit
    // in a page, which makes the trigger marginally eager - harmless for a ratio against a configurable factor.
    // Plus the deleted flag and the quantization-type byte, both always written.
    // A quantized entry then carries the array length as an int, plus the array and its min/max (INT8) or median
    // (BINARY) - exactly what calculateQuantizedDataSize returns, so the size comes from the reader's own arithmetic
    // instead of a second copy of it here. NONE and PRODUCT return 0 there: they keep the vector in the document,
    // which leaves the page entry as the header above.
    final int quantizedSize = LSMVectorIndexPageParser.calculateQuantizedDataSize(metadata.dimensions,
        metadata.quantizationType);
    final int entrySize = 4 + 4 + 8 + 1 + 1 + (quantizedSize > 0 ? 4 + quantizedSize : 0);

    final int usablePerPage = getPageSize() - BasePage.PAGE_HEADER_SIZE - HEADER_BASE_SIZE;
    final int entriesPerPage = Math.max(1, usablePerPage / entrySize);
    return (liveVectors + entriesPerPage - 1) / entriesPerPage;
  }

  @Override
  public long countEntries() {
    checkIsValid();
    // Use vectorIndex which already applies LSM merge-on-read semantics
    // (latest entry for each RID, filtering out deleted entries)
    return vectorIndex().getActiveCount();
  }

  @Override
  public String getName() {
    return indexName;
  }

  @Override
  public String getTypeName() {
    return metadata.typeName;
  }

  @Override
  public List<String> getPropertyNames() {
    return metadata.propertyNames;
  }

  @Override
  public List<Integer> getFileIds() {
    // #4937: the companion graph file receives page writes during the transaction too - it must be part of
    // the commit lock set, or its pages pass the version checks without their file lock held.
    final LSMVectorIndexGraphFile gf = graphFile;
    if (gf != null)
      return List.of(mutable.getFileId(), gf.getFileId());
    return Collections.singletonList(mutable.getFileId());
  }

  @Override
  public int getPageSize() {
    return mutable.getPageSize();
  }

  public int getTotalPages() {
    return mutable.getTotalPages();
  }

  public int getFileId() {
    return mutable.getFileId();
  }

  public DatabaseInternal getDatabase() {
    return mutable.getDatabase();
  }

  /**
   * Upgrade a bare internal-storage RID to a {@link DatabaseRID} bound to this index's database so callers can do {@code result.getFirst().asDocument()} without
   * relying on thread-local database context.
   */
  private RID bindRid(final RID rid) {
    return rid instanceof DatabaseRID ? rid : getDatabase().newRID(rid.getBucketId(), rid.getPosition());
  }

  public String getComponentName() {
    return mutable.getName();
  }

  /**
   * Get the current graph index (for Phase 2: reading vectors from graph file).
   * Package-private to allow access from ArcadePageVectorValues.
   *
   * @return The current graph index (may be OnHeapGraphIndex or OnDiskGraphIndex)
   */
  ImmutableGraphIndex getGraphIndex() {
    return graphIndex;
  }

  @Override
  public IndexInternal getAssociatedIndex() {
    return null;
  }

  @Override
  public void setTypeIndex(final TypeIndex typeIndex) {
    this.typeIndex = typeIndex;
  }

  /**
   * The wrapper this bucket sub-index belongs to, like every other index family answers - {@link
   * com.arcadedb.index.sparsevector.LSMSparseVectorIndex} included. It used to answer null ("not applicable for this
   * index type"), which was never true: a vector index IS registered under a {@link TypeIndex}, and the null made two
   * callers do the wrong thing (issue #6359).
   * <p>
   * {@code LocalSchema.dropIndexInternal} skips {@code parentTypeIndex.removeIndexOnBucket(...)} when this is null, so
   * a dropped vector sub-index stayed listed by its wrapper - a reference to an index that no longer exists, on every
   * path that drops one. And {@code LocalDocumentType.addSuperType} compares it to decide whether a super type's
   * index is already propagated to a bucket, so it never recognised one and minted a duplicate on every attempt.
   */
  @Override
  public TypeIndex getTypeIndex() {
    return typeIndex;
  }

  /**
   * The type that owns this index's bucket was renamed: the index now belongs to the new name. Only the name it reports moves; the
   * data and graph files keep the names they have, as they do after a compaction, since the schema finds them by component name.
   * Left on the old name, every reader resolving the index's type failed ({@code SELECT FROM schema:indexes}: "Type with name
   * ... was not found"), or found an unrelated type created later under that name, until a reload (issue #12035).
   */
  @Override
  public void updateTypeName(final String newTypeName) {
    metadata.typeName = newTypeName;
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return new byte[0]; // Vector indexes use float arrays, not binary key types
  }

  @Override
  public String getMostRecentFileName() {
    // The CURRENT component, not the name this index was created with. The schema keys its index entries by this
    // (LocalDocumentType.toJSON) and a compaction swaps in a new data file with a new name, so answering the
    // creation name leaves the leader's schema pointing at a file that no longer exists while a follower - which
    // rebuilds the index from the file it received - names it correctly, and the two schemas diverge. Same
    // contract as LSMTreeIndex.getMostRecentFileName().
    return mutable.getName();
  }

  @Override
  public boolean scheduleCompaction() {
    checkIsValid();
    if (getDatabase().getPageManager().isPageFlushingSuspended(getDatabase()))
      return false;
    return status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.COMPACTION_SCHEDULED);
  }

  @Override
  public boolean isCompacting() {
    return status.get() == INDEX_STATUS.COMPACTION_IN_PROGRESS;
  }

  @Override
  public boolean isValid() {
    return valid && buildState != BUILD_STATE.INVALID;
  }

  /**
   * Ensures the index is in READY state before allowing queries.
   * Throws IndexException if index is BUILDING or INVALID.
   */
  private void ensureIndexReady() {
    if (buildState == BUILD_STATE.INVALID) {
      throw new IndexException("Index '" + indexName +
          "' is INVALID due to interrupted build. Run 'REBUILD INDEX " + indexName + "' to fix.");
    }
    if (buildState == BUILD_STATE.BUILDING) {
      throw new IndexException("Index '" + indexName +
          "' is currently being built. Wait for build to complete.");
    }
  }

  /**
   * Persists the build state to metadata and schema.
   * Called during index build lifecycle to track state across restarts.
   */
  private void persistBuildState(final BUILD_STATE state) {
    this.buildState = state;
    this.metadata.buildState = state.name();
    // Force schema save to persist state immediately
    try {
      getDatabase().getSchema().getEmbedded().saveConfiguration();
    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.SEVERE, "Failed to persist build state %s for index %s", e, state, indexName);
      throw new IndexException("Failed to persist build state for index '" + indexName + "'", e);
    }
  }

  /**
   * FOR TESTING ONLY: Simulates a crash by setting build state to BUILDING.
   * This is used by tests to verify crash recovery logic.
   */
  void simulateCrashForTest() {
    persistBuildState(BUILD_STATE.BUILDING);
  }

  /**
   * FOR TESTING ONLY: Marks index as INVALID for testing query blocking.
   */
  void markInvalidForTest() {
    persistBuildState(BUILD_STATE.INVALID);
  }

  @Override
  public Schema.INDEX_TYPE getType() {
    return Schema.INDEX_TYPE.LSM_VECTOR;
  }

  @Override
  public boolean isUnique() {
    return false;
  }

  @Override
  public boolean isAutomatic() {
    return true;
  }

  @Override
  public LSMTreeIndexAbstract.NULL_STRATEGY getNullStrategy() {
    return LSMTreeIndexAbstract.NULL_STRATEGY.SKIP;
  }

  @Override
  public void setNullStrategy(final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    // Not applicable for vector index
  }

  @Override
  public int getAssociatedBucketId() {
    if (metadata.associatedBucketId == -1)
      LogManager.instance().log(this, Level.WARNING, "getAssociatedBucketId() returning -1, metadata not set!");
    return metadata.associatedBucketId;
  }

  @Override
  public boolean supportsOrderedIterations() {
    return false;
  }

  @Override
  public boolean compact() throws IOException, InterruptedException {
    // Every exit before the state moves to COMPACTION_IN_PROGRESS has to hand the scheduling slot back. A
    // compaction that gives up here - a backup suspended page flushing, the index went invalid - would otherwise
    // leave the status at COMPACTION_SCHEDULED for good, and since scheduleCompaction() only moves AVAILABLE ->
    // SCHEDULED, that silently disables every later compaction of this index, the explicit COMPACT INDEX included,
    // until the database is reopened. Rare while compaction was operator-driven; reachable on any backup window now
    // that a commit can schedule one.
    boolean compactionStarted = false;
    try {
      LogManager.instance().log(this, Level.FINE, "compact() called for index: %s", null, getName());
      checkIsValid();
      final DatabaseInternal database = getDatabase();

      if (database.getMode() == ComponentFile.MODE.READ_ONLY)
        throw new DatabaseIsReadOnlyException("Cannot update the index '" + getName() + "'");

      if (database.getPageManager().isPageFlushingSuspended(database)) {
        LogManager.instance().log(this, Level.FINE, "compact() returning false: page flushing suspended");
        // POSTPONE COMPACTING (DATABASE BACKUP IN PROGRESS?)
        return false;
      }

      LogManager.instance().log(this, Level.FINE,
          "compact() current status: %s, attempting compareAndSet from COMPACTION_SCHEDULED to COMPACTION_IN_PROGRESS",
          status.get());
      if (!status.compareAndSet(INDEX_STATUS.COMPACTION_SCHEDULED, INDEX_STATUS.COMPACTION_IN_PROGRESS)) {
        LogManager.instance()
            .log(this, Level.FINE, "compact() returning false: status compareAndSet failed (current status: %s)",
                status.get());
        // COMPACTION NOT SCHEDULED
        return false;
      }
      compactionStarted = true;

      try {
          // Compaction IS a rebuild that also rewrites the data file: the rebuild already reads every page, resolves
        // the LSM merge and produces the live set, so the compacted content is exactly what it computes. Running the
        // two as one pass is what keeps them from disagreeing about which vectors are live - a standalone compactor
        // with its own merge rules used to resurrect deleted vectors and duplicate updated ones.
        //
        // Same component-shipping pipeline as LSMTreeIndex compaction and PaginatedSparseVectorEngine flush: the
        // recording session captures registerFile + the page writes + the drop of the files they replace, and the
        // synthetic WAL ships the new component to followers atomically with the leader's commit. The compacted
        // pages are written synchronously, so the wait below is not what makes THEM durable: it is the guard that
        // the session ships nothing still pending from the rest of the rebuild (#4928).
        final boolean success = database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
          final int fileIdBefore = getFileId();
          buildGraphFromScratch(null, true);
          // If the bounded wait gives up (#4928), the shipped component could contain unflushed (zero) pages:
          // fail the compaction, it is rescheduled later.
          if (!database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database))
            throw new IOException("Vector index compaction aborted: pages are still pending flush after the no-progress timeout");
          // The data file is swapped only when the rewrite actually ran (it is skipped on an empty or
          // partially-recovered live set), so the file id is what says whether anything was compacted.
          return getFileId() != fileIdBefore;
        });
        if (success) {
          // Track successful compaction
          metrics.incrementCompactionCount();
        }
        return success;
      } catch (final TimeoutException e) {
        LogManager.instance().log(this, Level.FINE, "compact() caught TimeoutException: %s", e.getMessage());
        // IGNORE IT, WILL RETRY LATER
        return false;
      } finally {
        status.set(INDEX_STATUS.AVAILABLE);
      }

    } finally {
      if (!compactionStarted)
        // Never reached COMPACTION_IN_PROGRESS: release the slot this attempt reserved so the next commit, or an
        // operator, can schedule again.
        status.compareAndSet(INDEX_STATUS.COMPACTION_SCHEDULED, INDEX_STATUS.AVAILABLE);
    }
  }

  @Override
  public JSONObject toJSON() {
    // Store complete vector index metadata in schema JSON for replication.
    // This single source of truth is used both for schema persistence and distributed replication.
    final JSONObject json = new JSONObject();

    // Add required fields for schema loading (matching LSMTreeIndex pattern)
    json.put("type", getType());
    // The field, not getAssociatedBucketId(), which warns on an orphan; never getBucketById(): an orphan whose bucket
    // association was lost must still serialize (issue #11569)
    json.put("bucket", IndexInternal.bucketNameForJSON(getDatabase().getSchema(), metadata.associatedBucketId, getName()));

    // Add vector-specific metadata. The name is the CURRENT component, not the one this instance was built with:
    // a compaction swaps the data file, and a node that reloads the index from the file it received names it after
    // that file. Serializing the creation name instead would make the leader's schema and its followers' differ by
    // this field alone after every compaction. Nothing reads it back - it is informational, which is why
    // LSMTreeIndex writes no name at all.
    json.put("indexName", getMostRecentFileName());
    json.put("typeName", metadata.typeName);
    json.put("properties", metadata.propertyNames);
    json.put("dimensions", metadata.dimensions);
    if (metadata.sizeOnFirstVector)
      json.put("sizeOnFirstVector", true);
    json.put("similarityFunction", metadata.similarityFunction.name());

    if (metadata.quantizationType != VectorQuantizationType.NONE)
      json.put("quantization", metadata.quantizationType.name());
    if (metadata.encoding != VectorEncoding.FLOAT32)
      json.put("encoding", metadata.encoding.name());
    json.put("maxConnections", metadata.maxConnections);
    json.put("beamWidth", metadata.beamWidth);
    // Every remaining knob is written too, so the persisted definition is complete: a setting that only lives until
    // the next restart is barely better than one that was dropped at creation (issue #5639). LSMVectorIndexMetadata
    // reads each of these back, and a value equal to its default round-trips as itself.
    json.put("efSearch", metadata.efSearch);
    json.put("efSearchConfigured", metadata.efSearchConfigured);
    json.put("neighborOverflowFactor", metadata.neighborOverflowFactor);
    json.put("alphaDiversityRelaxation", metadata.alphaDiversityRelaxation);
    json.put("locationCacheSize", metadata.locationCacheSize);
    json.put("graphBuildCacheSize", metadata.graphBuildCacheSize);
    json.put("mutationsBeforeRebuild", metadata.mutationsBeforeRebuild);
    json.put("inactivityRebuildTimeoutMs", metadata.inactivityRebuildTimeoutMs);
    json.put("idPropertyName", metadata.idPropertyName);
    json.put("storeVectorsInGraph", metadata.storeVectorsInGraph);
    json.put("addHierarchy", metadata.addHierarchy);
    json.put("buildState", metadata.buildState);
    json.put("version", CURRENT_VERSION);

    // Product Quantization (PQ) configuration. Written whatever the quantization is: these are only meaningful under
    // PRODUCT, but emitting them conditionally left one exception to "the persisted definition carries every setting"
    // for a reader to work out, and four small integers are not worth the exception.
    json.put("pqSubspaces", metadata.pqSubspaces);
    json.put("pqClusters", metadata.pqClusters);
    json.put("pqCenterGlobally", metadata.pqCenterGlobally);
    json.put("pqTrainingLimit", metadata.pqTrainingLimit);
    json.put("fusedPQ", metadata.fusedPQ);
    json.put("rerankOversample", metadata.rerankOversample);

    return json;
  }

  /**
   * Applies metadata from the schema JSON to this vector index.
   * Called by LocalSchema.load() after the index is created to ensure metadata
   * from the central schema overrides any defaults or file-based values.
   * Particularly important during replication when metadata comes from the
   * replicated schema JSON rather than separate .metadata.json files.
   *
   * @param indexJSON The complete index JSON from the schema containing all configuration
   */
  @Override
  public void setMetadata(final JSONObject indexJSON) {
    if (indexJSON == null)
      return;

    final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy = LSMTreeIndexAbstract.NULL_STRATEGY.valueOf(
        indexJSON.getString("nullStrategy", LSMTreeIndexAbstract.NULL_STRATEGY.ERROR.name()));

    // Read into a scratch instance first, so a definition it refuses (issue #11568) leaves this index exactly as it was: an
    // incremental schema reload applies the definition to the instance it keeps, which searches are using meanwhile, and a
    // refusal half way through fromJSON() would otherwise leave it with a mix of the old settings and the new ones
    new LSMVectorIndexMetadata(metadata.typeName, new String[0], metadata.associatedBucketId).fromJSON(indexJSON);

    setNullStrategy(nullStrategy);

    if (indexJSON.has("typeName"))
      this.metadata.typeName = indexJSON.getString("typeName");
    if (indexJSON.has("properties")) {
      final var jsonArray = indexJSON.getJSONArray("properties");
      this.metadata.propertyNames = new ArrayList<>();
      for (int i = 0; i < jsonArray.length(); i++)
        metadata.propertyNames.add(jsonArray.getString(i));
    }

    metadata.fromJSON(indexJSON);

    LogManager.instance().log(this, Level.FINE, "Applied metadata from schema to vector index: %s (dimensions=%d)",
        indexName,
        this.metadata.dimensions);
  }

  @Override
  public void flush() {
    if (status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE)) {

      // Build and persist graph if it hasn't been built yet. This ensures the graph is available on next
      // database open (fast restart). See needsGraphBuild() for exactly which states count as "needs one".
      final LSMVectorIndexGraphFile gf = graphFile;
      // Not for a READ_ONLY handle: it refuses every mutation, so nothing is pending, and it does not own the directory - a graph
      // built here would fail to persist and leave a manifest of its failure behind, in files a read-write process may be writing
      // (#10507)
      final boolean needsBuild = getDatabase().getMode() == ComponentFile.MODE.READ_WRITE && needsGraphBuild(gf);

      // Reset before deciding: see the field javadoc for why releaseBackgroundResources() needs this to
      // distinguish "this flush() skipped" from "this flush() attempted (and possibly failed)".
      flushDeferredRebuild = false;

      // needsGraphBuild() answers from page counters so that the overwhelmingly common close - nothing to build -
      // never materialises the locations issue #6722 deferred. Past that point the choice is between building the
      // whole graph here and recording a deferral, and both want the real live count, so the branches below do go
      // through vectorIndex(). Its parse is a rounding error against the build it is deciding about, and getting
      // it wrong would send a large index down the synchronous-build arm that issue #6067 exists to avoid.

      if (needsBuild && !valid) {
        // Background resources are already gone, so there is no build pool to run this on - and asking for one
        // would not fail, it would quietly BUILD one: getOrCreateGraphBuildPool() replaces a shut-down pool, and
        // nothing would ever shut the replacement down, because the releasing step has already happened
        // (issue #6518). Skipping costs a rebuild on the next open; building here would cost a leaked pool for
        // the life of the process. WARNING rather than FINE precisely because this should not be reachable: both
        // close paths flush BEFORE releasing, so seeing this means a caller inverted them.
        LogManager.instance().log(this, Level.WARNING,
            "Not building the graph of vector index %s on flush: its background resources have already been "
                + "released, so the build has no pool to run on and would leak a new one. The %d pending vectors "
                + "stay on disk and are re-indexed on the next open. This means flush() was called after "
                + "releaseBackgroundResources() - both close paths are supposed to do the reverse",
            indexName, mutationsSinceSerialize.get());
        flushDeferredRebuild = true;
        markCloseTimeRebuildDeferred(gf);
      } else if (needsBuild && vectorIndex().size() >= ASYNC_REBUILD_MIN_GRAPH_SIZE) {
        // A synchronous full rebuild here would block close() for as long as the whole rebuild takes - measured
        // (issue #6067) at 43s for a single write to a 200k-vector index, scaling with total index size rather
        // than with what was actually written, because there is no incremental persist: any rebuild is a full
        // rebuild. The vectors themselves are already durably persisted (ordinary page/WAL writes, unrelated to
        // the graph); only the graph TOPOLOGY is stale or absent. Leave graphState as-is - MUTABLE, or LOADING
        // with no persisted graph - and defer the rebuild to whenever this index is next actually searched,
        // reusing the exact lazy-load/staleness-detection path (ensureGraphAvailable()) that already handles a
        // stale persisted graph on every ordinary reopen. A session that closes and reopens without searching
        // this index never pays the cost at all; one that does pays it at the query instead of at close() - that
        // follow-up rebuild is itself still synchronous on the search that triggers it (ensureGraphAvailable()'s
        // stale-graph fallback is not gated by this same threshold), so this trades an unconditional cost on
        // EVERY close() for a conditional one paid by at most one search, not for a non-blocking one.
        LogManager.instance().log(this, Level.FINE,
            "Deferring graph build on close for index %s: %d vectors is at or above the async rebuild threshold "
                + "(%d), so the rebuild is deferred to the next search on this index instead of blocking close()",
            indexName, vectorIndex().size(), ASYNC_REBUILD_MIN_GRAPH_SIZE);
        flushDeferredRebuild = true;
        markCloseTimeRebuildDeferred(gf);
      } else if (needsBuild && getDatabase().getEmbedded() instanceof LocalDatabase local && local.isClosedForReopen()) {
        // A close for reopen (HA snapshot install, idle close) refuses begin(), which the from-scratch build needs: the
        // build would burn its whole CPU cost and then fail with DatabaseIsReopeningException, logging two SEVERE traces
        // and persisting nothing. Defer to the next search on the reopened index instead, as the large-index arm does.
        LogManager.instance().log(this, Level.FINE,
            "Deferring graph build on close for index %s: the database is closing for reopen and refuses the build's transaction",
            indexName);
        flushDeferredRebuild = true;
        markCloseTimeRebuildDeferred(gf);
      } else if (needsBuild) {
        try {
          LogManager.instance()
              .log(this, Level.FINE, "Building graph before close for index: %s (this may take 1-2 minutes for large datasets)",
                  indexName);
          final long startTime = System.currentTimeMillis();
          // Releases the resident graph, the search cache and the pooled searchers before building the
          // replacement (issue #6503): status is UNAVAILABLE by this point and a closing database sends no
          // further requests, so nothing can still be reading them, and a from-scratch build otherwise retains
          // all three for the whole build on top of its own working set.
          buildGraphFromScratchReleasingResidentGraph(null);
          final long elapsed = System.currentTimeMillis() - startTime;
          LogManager.instance().log(this, Level.FINE, "Graph building completed in %d seconds", elapsed / 1000);
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Failed to build graph before close: " + e.getMessage(), e);
          // Don't fail close if graph building fails
        }
      } else {
        LogManager.instance()
            .log(this, Level.FINE, "Skipping graph build on close: vectorIndexSize=%d, graphState=%s",
                residentLocations.size(),
                graphState);
      }
    }
  }

  /**
   * {@code true} when the graph is behind the live vector set and a build has not been persisted for it yet.
   * Shared between {@link #flush()} and {@link #releaseBackgroundResources()} (issue #6657's post-cancellation
   * recheck) so the two cannot silently drift onto different predicates.
   * <p>
   * LOADING means "not loaded into memory", which is not the same as "not persisted on disk": the graph loads
   * lazily on the first search, so a session that never searched leaves it LOADING even when a complete graph is
   * already on disk, and rebuilding then only reproduces a file that already exists.
   * {@code initializeGraphIndex()} already draws exactly this distinction with the same predicate.
   */
  private boolean needsGraphBuild(final LSMVectorIndexGraphFile gf) {
    final boolean graphAlreadyOnDisk = gf != null && gf.hasPersistedGraph();
    return hasAnyVectors() && (graphState == GraphState.MUTABLE
        || (graphState == GraphState.LOADING && !graphAlreadyOnDisk));
  }

  /**
   * Records, in the graph's manifest sidecar, that this close chose to skip a rebuild it would otherwise have run
   * (issue #6657) - so {@link #getStats()} can answer "did the last close defer a rebuild" directly instead of an
   * operator having to go looking for the {@code FINE} log line above. Deliberately a manifest write rather than an
   * in-memory field: a fresh {@link LSMVectorIndex} instance is constructed on every database open (see the two
   * {@code open()}/{@code create()} factory methods), so a plain field set here would be gone by the time anyone
   * could read it - the whole point is to answer the question the moment BEFORE the next search would otherwise
   * silently pay for it.
   * <p>
   * A no-op when {@code gf} is {@code null}: a never-yet-built index that was also never discovered on a previous
   * load has no manifest path to write to. That index has no on-disk graph either, so the deferral is still fully
   * recoverable - {@link #ensureGraphAvailable()} builds it from scratch on the next search - only the stats
   * signal for the gap between reopen and that search is unavailable, which is the narrower of the two arms this
   * covers.
   * <p>
   * Guarded by {@link #graphBuildLock} - {@code tryLock()}, not {@code lock()} - because every other writer of
   * this manifest (the normal post-build persist, both {@code markUnusable} failure paths) already holds it via
   * {@code buildGraphFromScratchWithRetry()}, and {@code LSMVectorIndexGraphManifest}'s own class javadoc requires
   * callers not to write one manifest concurrently: {@code markCloseDeferred()}'s read-then-write is not atomic,
   * so racing it against an in-flight build's completion write could clobber a just-persisted fresh
   * manifest with stale pre-build values. An async rebuild can still be running when {@code close()} calls
   * {@code flush()} - {@code releaseBackgroundResources()} is what cancels it, and {@code close()} runs that
   * AFTER {@code flush()} (see the "flush FIRST, release SECOND" note below) - so the race is real, not
   * theoretical. A plain {@code lock()} would fix that only by blocking this close on whatever that other build
   * still has left to do, which is exactly the synchronous-close cost issue #6067/#6653 exists to avoid, so a
   * held lock is skipped here rather than waited for. That skip is not the full story on its own, though: a build
   * holding the lock might go on to complete (its own write then correctly clears this flag) or might instead be
   * CANCELLED by {@link #releaseBackgroundResources()} right after this method returns - and a cancelled build's
   * {@code CancellationException} path does not touch the manifest at all. {@link #releaseBackgroundResources()}
   * calls this method again, unconditionally, after it has cancelled and joined any in-flight build, by which
   * point {@code graphState} reliably says which of the two happened - that second call is the actual backstop
   * for a skip here, not "the build's completion write" alone.
   */
  private void markCloseTimeRebuildDeferred(final LSMVectorIndexGraphFile gf) {
    if (gf == null)
      return;
    if (graphBuildLock.tryLock()) {
      try {
        gf.getManifest().markCloseDeferred();
      } finally {
        graphBuildLock.unlock();
      }
    } else
      LogManager.instance().log(this, Level.FINE,
          "Not recording the close-time rebuild deferral for index %s: a graph build already holds the build "
              + "lock and its own completion will supersede this note anyway", indexName);
  }

  /**
   * Flush FIRST, release SECOND - the same order {@code LocalDatabase.closeDurableParts()} uses, and for the
   * reason stated there: an index whose graceful shutdown is a graph build needs its build pool alive for it.
   * <p>
   * The reverse order silently leaked a whole pool (issue #6518). {@link #releaseBackgroundResources()} shuts the
   * graph-build pool down, and {@link #getOrCreateGraphBuildPool()} treats a shut-down pool as one to REPLACE, so
   * a {@link #flush()} that followed it built a brand new pool, ran the rebuild on that, and left it running -
   * nothing shuts a pool down after the release step has already happened. Measured on a dirty 200-vector index:
   * 17 live worker threads on an index that is closed and marked invalid, with the graph persisted correctly, so
   * nothing failed and nothing said anything. That is what issue #5418 was filed for, reached through another door.
   */
  @Override
  public void close() {
    flush();
    releaseBackgroundResources();
  }

  /**
   * Retires this instance after a schema reload has published its successor (issue #8310): cancels the inactivity
   * rebuild timer and refuses to arm it again or to start an async rebuild. Left alone on purpose: a graph build
   * already running, which a query that resolved this instance before the swap may be waiting on, and the graph
   * build pool it runs on. {@link #releaseBackgroundResources()} would cancel both.
   */
  @Override
  public synchronized void onSuperseded() {
    superseded = true;
    cancelInactivityRebuildTimer();
    // The buffer goes with this instance once the queries still holding it are done, and its successor charges its
    // own: left open, the payloads of every retired instance would be counted against the database for good (#12379)
    deltaPayloadAccount.close();
  }

  /**
   * Stops the inactivity rebuild timer, the graph build pool and the pooled graph searchers (issue #5418). Split
   * out of {@link #close()} because {@code LocalDatabase} must be able to stop them on every database close and
   * drop WITHOUT closing the index files, which stay open until the pending pages have been flushed.
   */
  @Override
  public void releaseBackgroundResources() {
    // Invalidate first so a concurrent timer thread that wins the monitor after
    // cancelInactivityRebuildTimer() nulls inactivityTimer cannot bypass the isValid()
    // guard and resurrect a fresh Timer.
    valid = false;
    cancelInactivityRebuildTimer();

    // This instance is no longer the schema's (a close, a drop, a simulated crash): whatever its buffer still holds
    // stops counting against the heap share the vector indexes of the database have together (issue #12379)
    deltaPayloadAccount.close();

    // Shut down the dedicated graph build pool to cancel any in-progress build operations.
    // This interrupts ForkJoinPool workers inside jvector's GraphIndexBuilder.build(),
    // which otherwise would not respond to Thread.interrupt() on the parent thread.
    final ForkJoinTask<?> activeTask = graphBuildActiveTask;
    final ForkJoinPool    pool       = graphBuildPool;
    if (pool != null && !pool.isShutdown()) {
      pool.shutdownNow();
      boolean terminated = false;
      try {
        terminated = pool.awaitTermination(5, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }

      // In the common case shutdownNow() above drains the pool within the wait above, which means the
      // insertion task has already reached a terminal state (completed or cancelled) and the caller's
      // ForkJoinTask.join() is already unblocking on its own - forcing it here would race
      // GraphIndexBuilder.close() (in the joiner's try-with-resources) against a worker that is still
      // legitimately finishing its share of the insertion.
      //
      // A timeout means shutdownNow() could not drain it: some worker is very likely still executing
      // JVector compute that does not observe interruption (see getOrCreateGraphBuildPool()'s javadoc), so
      // the task is not going to reach that terminal state on its own. Only then force it: an external
      // (non-pool) joiner parked in ForkJoinTask.join() ignores Thread.interrupt() and waits on the task's
      // own completion status, which a plain shutdownNow() never sets for a task that had already started -
      // the caller could otherwise wait long after the workers it was waiting on have gone idle (issue
      // #5872). cancel() sets that status directly and wakes the joiner regardless, at the cost of the same
      // narrow close()-vs-straggler-worker race shutdownNow() alone could not avoid either, now bounded to
      // this already-exceptional path instead of every cancelled build.
      if (!terminated) {
        if (activeTask != null)
          // false, not true: ForkJoinTask's own javadoc says mayInterruptIfRunning "has no effect... interrupts
          // are not used to control cancellation" - true here would imply an interruption that never happens.
          activeTask.cancel(false);
        // cancel() above (when it ran) unblocks a joiner parked on activeTask; it does not stop the pool
        // worker(s) actually executing JVector compute, which is exactly why shutdownNow() alone was not
        // enough to reach here. Give operators the same visibility the async-rebuild-thread branch below
        // already gives them: this pool (and whatever it is still running) may keep going in the background
        // after close() returns.
        LogManager.instance().log(this, Level.WARNING,
            "Graph build pool for index %s did not terminate within 5s of close(); a worker may keep running "
                + "in the background after close() returned", indexName);
      }
    }

    // Cancel any in-progress async graph rebuild
    final Thread rebuildThread = asyncRebuildThread;
    if (rebuildThread != null && rebuildThread.isAlive()) {
      rebuildThread.interrupt();
      try {
        rebuildThread.join(5000); // Wait up to 5 seconds for clean shutdown
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (rebuildThread.isAlive())
        // The pool shutdownNow() above and this interrupt() are best-effort: if JVector's build code was in a
        // stretch that does not check interruption, the thread outlives this close() call. It still holds its
        // REBUILD_SEMAPHORE permit - only released in startAsyncGraphRebuild()'s own finally block once
        // buildGraphFromScratch() actually returns - so surface that here rather than let it show up minutes
        // later as an unrelated rebuild-permit timeout on a completely different index.
        LogManager.instance().log(this, Level.WARNING,
            "Async graph rebuild thread for index %s did not terminate within 5s of close(); it may keep "
                + "running in the background and hold the JVM-wide REBUILD_SEMAPHORE permit until it finishes",
            indexName);
      asyncRebuildThread = null;
      asyncRebuildInProgress = false;
    }

    // The same for a build a search handed off (issue #9896): it may be queued for a rebuild permit, which an interrupt
    // ends, or building on the pool shut down above. Ending it hands the ownership back and fails the search still
    // waiting for it, if any, with the build's own error.
    final Thread searchBuilder = searchBuildThread;
    if (searchBuilder != null && searchBuilder.isAlive()) {
      searchBuilder.interrupt();
      try {
        searchBuilder.join(5000);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (searchBuilder.isAlive())
        LogManager.instance().log(this, Level.WARNING,
            "Graph build thread started by a search on index %s did not terminate within 5s of close(); it may keep "
                + "running in the background and hold a JVM-wide rebuild permit until it finishes", indexName);
    }

    // Release the pooled graph searchers (and the graph views they hold) - issue #5413.
    final GraphSearcherPool searchers = searcherPool;
    if (searchers != null)
      searchers.clear();

    // Issue #6657, closing a false-negative gap in the deferral flag above: flush() runs BEFORE this method, so
    // an async rebuild that flush() found already holding graphBuildLock - and therefore skipped marking, trusting
    // "its own completion write" to account for it - may have been CANCELLED by the shutdown just above rather
    // than actually completing. A cancelled build's CancellationException path (see the catch block around it)
    // does not touch the manifest at all, successful or not, so the flag would otherwise sit wherever the last
    // real build left it - typically false - even though a rebuild is now genuinely owed. By this point that
    // build has been cancelled and joined (or logged above as a rare straggler that outlived the join), so
    // graphState reliably distinguishes "it finished" (no longer MUTABLE, needsGraphBuild() now false - that
    // build's own write already cleared the flag, nothing to do) from "it did not" (still MUTABLE, mark it now).
    //
    // Gated on flushDeferredRebuild, not on needsGraphBuild() alone (review round 4): flush()'s OTHER branch -
    // the one that actually ATTEMPTS a synchronous build rather than skipping - can also leave graphState at
    // MUTABLE, either because the attempt failed (buildGraphFromScratchExclusively() then correctly writes
    // closeDeferredRebuild=false via markUnusable()) or because new mutations arrived mid-build. Neither of those
    // is "flush() chose to defer", and rechecking unconditionally would overwrite that correct false with a
    // misleading true - mislabeling "close attempted a rebuild and it failed" as "close skipped the rebuild for
    // performance". flushDeferredRebuild is set only inside flush()'s three skip branches and reset at the top of
    // every flush(), so it answers exactly the question this recheck needs: did THIS close's flush() skip, not
    // just "is a rebuild still owed for some reason". As a side effect this also keeps the recheck from ever
    // firing on a path that never called flush() at all - LocalDatabase.closeInternal(true) (whole-database
    // drop) and LocalDatabase.kill() (crash simulation) both call releaseBackgroundResources() without one.
    //
    // Idempotent with flush()'s own attempt above: on the ordinary path where that one already succeeded,
    // markCloseDeferred()'s own already-true short-circuit turns this into a single extra read, not a rewrite -
    // and only on the close of a large, recently-mutated index, not on every close.
    //
    // Known residual gap, same shape one layer further out: markCloseTimeRebuildDeferred()'s own tryLock() can
    // still lose to a STRAGGLER build thread - one that outlived shutdownNow()'s 5s budget and the pool's
    // awaitTermination() above (see the WARNING logged a few lines up) - if that straggler happens to be the one
    // holding graphBuildLock at the exact moment this recheck runs. Narrow (needs both an unresponsive build AND
    // it specifically being the lock holder right now) and not chased further: unlike the cancellation case this
    // recheck exists for, there is no later "the build is definitely done by now" moment available to retry from
    // inside this method. Same acceptance as the gf == null case in markCloseTimeRebuildDeferred()'s javadoc -
    // documented rather than solved.
    if (flushDeferredRebuild) {
      final LSMVectorIndexGraphFile gfAfterRelease = graphFile;
      if (needsGraphBuild(gfAfterRelease))
        markCloseTimeRebuildDeferred(gfAfterRelease);
    }
  }

  @Override
  public void drop() {
    lock.writeLock().lock();
    try {
      // Clear all vector locations. Raw, and it also closes the deferral (issue #6722): the files this index was
      // going to parse are about to go away, so a materialisation triggered after this point would read a dropped
      // file rather than produce anything useful.
      residentLocations.clear();
      locationsMaterialized = true;
      searchVectorCache = null; // Release the shared search cache (issue #5412)
      searchBinaryCodes = null;
      final GraphSearcherPool searchers = searcherPool;
      if (searchers != null)
        searchers.clear(); // Release the pooled graph searchers (issue #5413)
      ordinalToVectorId = new int[0];
      currentInsertPageNum = -1;

      final DatabaseInternal db = mutable != null ? mutable.getDatabase() : null;

      // Drop compacted sub-index if it exists
      if (compactedSubIndex != null) {
        try {
          final int compactedFileId = compactedSubIndex.getFileId();
          if (db != null && db.isOpen()) {
            db.getPageManager().deleteFile(db, compactedFileId);
            db.getFileManager().dropFile(compactedFileId);
            db.getSchema().getEmbedded().removeFile(compactedFileId);
          } else {
            final File compactedFile = compactedSubIndex.getOSFile();
            if (compactedFile != null && compactedFile.exists() && !compactedFile.delete()) {
              LogManager.instance().log(this, Level.WARNING, "Error deleting compacted index file '%s'",
                  compactedFile.getPath());
            }
          }
        } catch (final Exception e) {
          LogManager.instance()
              .log(this, Level.WARNING, "Error dropping compacted sub-index for '%s': %s", indexName, e.getMessage());
        }
      }

      // Drop the mutable component (this properly deletes the physical file)
      if (mutable != null) {
        try {
          final int mutableFileId = mutable.getFileId();
          if (db != null && db.isOpen()) {
            db.getPageManager().deleteFile(db, mutableFileId);
            db.getFileManager().dropFile(mutableFileId);
            db.getSchema().getEmbedded().removeFile(mutableFileId);
          } else {
            final File mutableFile = mutable.getOSFile();
            if (mutableFile != null && mutableFile.exists() && !mutableFile.delete()) {
              LogManager.instance().log(this, Level.WARNING, "Error deleting mutable index file '%s'",
                  mutableFile.getPath());
            }
          }
        } catch (final Exception e) {
          LogManager.instance()
              .log(this, Level.WARNING, "Error dropping mutable component for '%s': %s", indexName, e.getMessage());
        }
      }

      // Delete the graph file, with its pages and its registrations like the files above: deleting the OS file alone left the
      // component registered in the file manager and in the schema for the rest of the open (issue #11568 review)
      final LSMVectorIndexGraphFile gf = graphFile;
      if (gf != null) {
        try {
          if (db != null && db.isOpen() && db.getFileManager().existsFile(gf.getFileId())) {
            db.getPageManager().deleteFile(db, gf.getFileId());
            db.getFileManager().dropFile(gf.getFileId());
            db.getSchema().getEmbedded().removeFile(gf.getFileId());
          }
        } catch (final Exception e) {
          LogManager.instance()
              .log(this, Level.WARNING, "Error dropping the graph file of '%s': %s", indexName, e.getMessage());
        }
        final File graphIndexFile = gf.getOSFile();
        if (graphIndexFile != null && graphIndexFile.exists())
          graphIndexFile.delete();
        // And the sidecar that describes it: left behind, it would be read as vouching for whatever graph file a
        // later index happened to create under the same name (issue #6106).
        gf.getManifest().invalidate();
      }

      // And the Product Quantization file next to it, which no component owns: left behind by every DROP INDEX of a PRODUCT
      // index, and by the load sweep of a replaced one (issue #11568 review)
      discardProductQuantization();

      // NOTE: Metadata is now embedded in the schema JSON via toJSON() and is automatically
      // deleted when the schema is updated. We no longer need to delete separate .metadata.json files.

      // Close the component
      close();
    } finally {
      lock.writeLock().unlock();
      valid = false;
    }
  }

  @Override
  public Map<String, Long> getStats() {
    final Map<String, Long> stats = new HashMap<>();

    // Existing metrics. One read of the volatile field for the whole snapshot: a rebuild publishes a replacement
    // instance (issue #5568), and three separate reads could each land on a different generation and report three
    // numbers that never described the same index.
    final VectorLocationIndex locations = vectorIndex();
    stats.put("totalVectors", (long) locations.size());
    stats.put("activeVectors", locations.getActiveCount());
    // Ask the deleted-id set instead of subtracting: a tombstoned id keeps no resident location since issue #5516,
    // so size() - activeCount() is always 0 now and this stat would report "no deletions" on an index full of them.
    stats.put("deletedVectors", (long) locations.getDeletedCount());
    stats.put("dimensions", (long) metadata.dimensions);
    stats.put("maxConnections", (long) metadata.maxConnections);
    stats.put("beamWidth", (long) metadata.beamWidth);

    // NEW: Graph state metrics
    stats.put("graphState", (long) graphState.ordinal()); // LOADING=0, IMMUTABLE=1, MUTABLE=2
    stats.put("graphNodeCount", graphIndex != null ? (long) graphIndex.getIdUpperBound() : 0L);
    stats.put("mutationsSinceRebuild", (long) mutationsSinceSerialize.get());
    stats.put("asyncRebuildInProgress", asyncRebuildInProgress ? 1L : 0L);
    stats.put("rebuildSnapshotGeneration", rebuildSnapshotGeneration);
    // The build cache the last graph build of this session ran with, in vectors, 0 before the first one. Below the corpus
    // size a build read the rest of its vectors back from pages; below what the configuration asks for, the heap gate of a
    // search-decided build cut it down to fit (issue #11497, searchRebuildsWithReducedCache).
    stats.put("lastGraphBuildCacheSize", (long) lastGraphBuildCacheSize);

    // Whether the LAST close() skipped a rebuild it would otherwise have run (issue #6657), as opposed to
    // graphState/mutationsSinceRebuild above, which cannot tell that apart from ordinary mid-session mutations.
    // A small manifest read rather than a cached field: unlike the other stats above, this one specifically has
    // to survive being read on a freshly reopened index, before that index's own first search - see
    // markCloseTimeRebuildDeferred() for why a field would not.
    final LSMVectorIndexGraphFile statsGraphFile = graphFile;
    final LSMVectorIndexGraphManifest.Content manifestContent =
        statsGraphFile != null ? statsGraphFile.getManifest().read() : null;
    stats.put("closeTimeRebuildPending", manifestContent != null && manifestContent.closeDeferredRebuild() ? 1L : 0L);
    // How large the graph ON DISK is, as opposed to graphNodeCount just above, which reports how much of it this
    // session has loaded - 0 until something searches, however many vectors are persisted (issue #6798). Read
    // from the same manifest content: the two are the only stats here that survive a reopen before a first
    // search, and telling "no graph exists" apart from "no graph is loaded" needs both of them.
    stats.put("persistedGraphNodeCount",
        manifestContent != null && manifestContent.vectorCount() > 0
            && statsGraphFile.hasPersistedGraph() ? (long) manifestContent.vectorCount() : 0L);

    // Calculate mutations threshold (use configured value or default)
    final int defaultMutationsThreshold = getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD);
    stats.put("mutationsThreshold", metadata.mutationsBeforeRebuild > 0 ?
        (long) metadata.mutationsBeforeRebuild : (long) defaultMutationsThreshold);
    // The threshold actually used: the absolute one above, raised to a fraction of the graph size so a large
    // index is not fully rebuilt for a trickle of inserts (issue #5391).
    stats.put("effectiveMutationsThreshold", (long) getEffectiveMutationsBeforeRebuild());

    // Delta vectors cached in RAM for brute-force scan between rebuilds
    stats.put("deltaVectorsCount", (long) deltaVectors.size());
    // What the buffer costs the heap, as opposed to how many entries it holds: the two diverge once ingest
    // outruns the rebuilds and the payload budget starts declining vectors (issue #7357).
    stats.put("deltaResidentVectors", (long) deltaResidentPayloads.get());
    stats.put("deltaResidentVectorsCapacity", (long) deltaPayloadCapacity());
    // Bulk loads currently holding this index's speculative rebuild off (issue #7357). Exposed because a
    // suspension that is never lifted is otherwise invisible: the index simply stops rebuilding, with nothing in
    // the logs and no gauge moving, until the database is reopened.
    stats.put("backgroundMaintenanceSuspensions", (long) backgroundMaintenanceSuspensions.get());

    // Nodes the build that produced the current graph could not link, which no beam search can return at any
    // efSearch and which the delta scan therefore has to serve (issues #5615, #7190). Answered from the field
    // while this session has resolved a graph, and from the manifest before it has - the same reason
    // persistedGraphNodeCount above is read from there: "how many are only reachable by scan" is a question an
    // operator has to be able to ask on a freshly reopened index too.
    final int[] unreachableOrdinals = graphUnreachableOrdinals;
    stats.put("compactionBlockedBySharedIds", compactionBlockedBySharedIds ? 1L : 0L);
    stats.put("recordsLeftOutBySharedIds", (long) recordsLeftOutBySharedIds);
    stats.put(LAST_BUILD_SKIPPED_RECORDS_STAT, lastBuildSkippedRecords);
    stats.put("unreachableGraphNodes", unreachableOrdinals != null ?
        (long) unreachableOrdinals.length :
        manifestContent != null ? (long) manifestContent.unreachableOrdinals().length : 0L);

    // The size-independent bound on that scan and the measured walk cost it is derived from (issue #6797).
    // deltaScanBudget is Long.MAX_VALUE when the policy is off or no search has walked this graph yet, which is
    // the same thing the engine means by it: nothing here will trigger a rebuild.
    stats.put("graphWalkVisitedAvg", (long) graphWalkVisited);
    final int scanBudget = deltaScanBudget();
    stats.put("deltaScanBudget", scanBudget == Integer.MAX_VALUE ? Long.MAX_VALUE : (long) scanBudget);
    // The amortization half of the same trigger: how much brute-force work the scans have cost since the last
    // build, and what the next build is estimated to cost. The trigger needs BOTH the budget above to be
    // exceeded and the first of these to have reached the second.
    stats.put("deltaScanWorkSinceRebuild", deltaScanWorkSinceRebuild.get());
    final ImmutableGraphIndex statsGraph = graphIndex;
    stats.put("estimatedRebuildWork", statsGraph != null ? estimateRebuildWork(statsGraph.size()) : 0L);
    stats.put("deltaScanWorkTarget",
        statsGraph != null ? deltaScanWorkTarget(statsGraph.size(), maxDeltaScanRatio()) : 0L);

    // Populate metrics from LSMVectorIndexMetrics
    metrics.populateStats(stats);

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

    // Width of the pool that builds the graph (issue #5577). Report the width the next build would use, not the
    // one of the live pool, so the effect of changing the setting is visible before a rebuild rather than after.
    stats.put("graphBuildParallelism", (long) computeGraphBuildParallelism());

    // NEW: Memory estimates
    // Measured, not multiplied out: the location index reports the heap its own arrays occupy (issue #5588), so
    // this stat answers what the index costs rather than what a per-entry estimate says it should. It used to be
    // the 24-byte payload, then count x 90 for the retained size of the map generation (issue #5568).
    stats.put("estimatedLocationIndexBytes", locations.estimatedRetainedBytes());
    stats.put("estimatedOrdinalMapBytes", ordinalToVectorId != null ?
        (long) ordinalToVectorId.length * 4L : 0L);

    // NEW: Page statistics
    stats.put("mutablePages", (long) currentMutablePages.get());
    stats.put("compactedPages", compactedSubIndex != null ? (long) compactedSubIndex.getTotalPages() : 0L);

    return stats;
  }

  @Override
  public boolean setStatus(final INDEX_STATUS[] expectedStatuses, final INDEX_STATUS newStatus) {
    for (final INDEX_STATUS expectedStatus : expectedStatuses)
      if (this.status.compareAndSet(expectedStatus, newStatus))
        return true;
    return false;
  }

  @Override
  public LSMVectorIndexMetadata getMetadata() {
    return metadata;
  }

  @Override
  public void setMetadata(final IndexMetadata metadata) {
    checkIsValid();
    this.metadata = (LSMVectorIndexMetadata) metadata;
  }

  /**
   * Why {@code REBUILD INDEX} must drop and re-create this index instead of rebuilding it in place
   * ({@link #reconcileWithBucket}), or null when it can be rebuilt in place. The rebuild in place keeps the vector ids the index
   * holds, so an index whose ids cannot be trusted, or that was never built to the end, is created again.
   */
  public String inPlaceRebuildRefusal() {
    if (metadata.dimensions < 1)
      return "the vector index '" + indexName + "' has not decided its dimensions yet";
    if (buildState != BUILD_STATE.READY)
      return "the vector index '" + indexName + "' was not built to the end (" + buildState + ")";
    final List<String> problems = checkIntegrity();
    return problems.isEmpty() ? null : "the vector index '" + indexName + "' is damaged: " + problems.getFirst();
  }

  /**
   * {@code REBUILD INDEX} in place: makes the committed index hold exactly what a build from the records of its bucket puts, without
   * dropping it and without the database write lock. A record the index already holds as a write of it would leave it (one live
   * vector of the record, with the payload a write stores) is not touched, so it stays in the resident graph and keeps being found by
   * its searches. A record the index misses, holds more than once or with another payload is written again (a fresh id, searched in
   * the delta buffer until the next graph build), and an entry no record of the bucket holds is removed.
   * <p>
   * The caller holds the commit locks of the bucket and of the files of this index, so nothing else commits to either meanwhile. The
   * changes go through ordinary transactions of the calling thread, with the WAL, committed every {@code batchSize} records: a stop
   * at any point leaves every record either as it was or as the rebuild set it. {@link #compactAfterRebuild} then rewrites the file and
   * builds a fresh graph.
   *
   * @return the number of records written again or taken out of the index
   */
  public long reconcileWithBucket(final int batchSize, final BuildIndexCallback callback) {
    final DatabaseInternal database = getDatabase();
    final VectorLocationIndex locations = vectorIndex();
    // The records the index holds a vector of: what is left once the scan has seen the records of the bucket belongs to none
    final Set<RID> heldRecords = new HashSet<>();
    locations.getActiveVectorIds().forEach(vectorId -> {
      final RID rid = locations.getRid(vectorId);
      if (rid != null)
        heldRecords.add(rid);
    });
    final ComparableVector supersedeKey = buildSupersedeKey();
    final long[] counters = new long[3]; // records scanned, records changed, records left out
    // as a build reports them (issue #10938): a value that is not a vector of the index's dimensions is left out, and said so
    final List<String> rejectedSamples = new ArrayList<>(MAX_REJECTED_RECORDS_REPORTED);

    database.begin();
    try {
      database.scanBucket(database.getSchema().getBucketById(metadata.associatedBucketId).getName(), record -> {
        final RID rid = record.getIdentity();
        heldRecords.remove(rid);
        final Document document = (Document) record;
        final Object[][] keys = new Object[1][];
        database.getIndexer().forEachIndexKey(this, document, k -> keys[0] = k);
        final float[] vector = usableVector(keys[0]);
        if (vector == null && keys[0] != null && keys[0].length > 0 && keys[0][0] != null
            && ++counters[2] <= MAX_REJECTED_RECORDS_REPORTED)
          rejectedSamples.add(rid.toString());
        if (!holdsExactly(rid, vector)) {
          if (locations.getVectorIdsForRid(rid).length > 0)
            // replayed before the ADD below, in the same commit: the record ends with its one fresh vector
            database.getTransaction().addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE,
                new Object[] { supersedeKey }, rid);
          if (vector != null)
            put(new Object[] { vector }, new RID[] { rid });
          ++counters[1];
        }
        IndexBuildTestHooks.recordIndexed(this, rid);
        if (callback != null)
          callback.onDocumentIndexed(document, ++counters[0]);
        IndexInternal.commitBuildBatch(database, counters[0], batchSize, false);
        return true;
      }, (rid, exception) -> {
        if (exception instanceof RuntimeException runtimeException)
          throw runtimeException;
        throw new IndexException("Error reading record " + rid + " while rebuilding index '" + indexName + "'", exception);
      });

      for (final RID rid : heldRecords) {
        database.getTransaction().addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE,
            new Object[] { supersedeKey }, rid);
        IndexInternal.commitBuildBatch(database, ++counters[1], batchSize, false);
      }
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    lastBuildSkippedRecords = counters[2];
    if (counters[2] > 0)
      LogManager.instance().log(this, Level.WARNING,
          "Vector index '%s': %d %s not indexed, holding a value that is not a vector of %d dimensions (first: %s). Fix or remove "
              + "the value of %s in these records, then run REBUILD INDEX to index them", indexName, counters[2],
          counters[2] == 1 ? "record is" : "records are", metadata.dimensions, String.join(", ", rejectedSamples),
          metadata.propertyNames);
    return counters[1];
  }

  /**
   * The second half of a rebuild in place ({@link #reconcileWithBucket}), run once the commit locks are released: the data file is
   * compacted, which writes it again with the live vectors only and builds a fresh graph while the resident one keeps answering, and
   * a PRODUCT-quantized index trains a new codebook, as a rebuild always did. A compaction that cannot run now (a backup in progress,
   * the file busy) leaves the index complete, with its graph caught up by the next build.
   */
  public void compactAfterRebuild() throws IOException, InterruptedException {
    if (metadata.quantizationType == VectorQuantizationType.PRODUCT)
      discardProductQuantization();
    if (scheduleCompaction())
      compact();
  }

  /** The vector a write of {@code keys} stores, or null when it stores none (no value, or one this index refuses). */
  private float[] usableVector(final Object[] keys) {
    if (keys == null || keys.length == 0 || keys[0] == null)
      return null;
    final float[] vector;
    try {
      vector = keys[0] instanceof ComparableVector c ? c.vector : VectorUtils.toFloatArray(keys[0], metadata.encoding);
    } catch (final IllegalArgumentException e) {
      return null;
    }
    if (vector.length != metadata.dimensions)
      return null;
    for (final float component : vector)
      if (!Float.isFinite(component))
        return null;
    return vector;
  }

  /**
   * Whether the committed index holds of {@code rid} exactly what a write of {@code vector} puts: no live vector when it is null,
   * otherwise one, whose stored payload (an inline-quantized index stores one, the others read the record) is the one the write
   * stores.
   */
  private boolean holdsExactly(final RID rid, final float[] vector) {
    final VectorLocationIndex locations = vectorIndex();
    int live = 0;
    int liveId = -1;
    for (final int vectorId : locations.getVectorIdsForRid(rid))
      if (locations.isLocationOf(vectorId, rid)) {
        ++live;
        liveId = vectorId;
      }
    if (vector == null)
      return live == 0;
    if (live != 1)
      return false;

    final VectorQuantizationMetadata qmeta = (VectorQuantizationMetadata) quantizeVector(vector);
    if (qmeta == null)
      return true;
    final long offsetAndFlag = locations.getOffsetAndFlag(liveId);
    if (offsetAndFlag == VectorLocationIndex.ABSENT)
      return false;
    final float[] stored = readVectorFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag),
        VectorLocationIndex.isCompactedOf(offsetAndFlag));
    final byte[] written = qmeta instanceof VectorQuantizationMetadata.Int8QuantizationMetadata int8 ? int8.quantized :
        ((VectorQuantizationMetadata.BinaryQuantizationMetadata) qmeta).packed;
    return stored != null && Arrays.equals(stored, dequantizeVector(written, qmeta));
  }

  /**
   * {@code buildIndexBatchSize} is IGNORED here, and deliberately: this build chunks by BYTES
   * ({@code arcadedb.vectorIndex.txChunkSizeMB}), not by record count, so a record count means nothing to it. The
   * permission to commit at all arrives as its own parameter (issue #6324, item 1) - reading it off the batch size
   * would make a user's {@code REBUILD INDEX ... WITH batchSize = 0} silently turn the chunking off for the whole
   * rebuild.
   */
  @Override
  public long build(final int buildIndexBatchSize, final boolean sharesCallerTransaction,
      final BuildIndexCallback callback) {
    return build(callback, null, !sharesCallerTransaction);
  }

  /**
   * Build the vector index with optional graph building progress callback.
   * Uses WAL bypass and transaction chunking for efficient bulk loading.
   *
   * @param callback      Callback for document indexing progress
   * @param graphCallback Callback for graph building progress
   *
   * @return Total number of records indexed
   */
  public long build(final BuildIndexCallback callback, final GraphBuildCallback graphCallback) {
    return build(callback, graphCallback, true);
  }

  /**
   * Build the vector index with optional graph building progress callback.
   * Uses WAL bypass and transaction chunking for efficient bulk loading.
   *
   * @param callback             Callback for document indexing progress
   * @param graphCallback        Callback for graph building progress
   * @param chunkedCommitAllowed whether the build owns the transaction it runs in and may therefore commit it
   *                             periodically to bound its size. False when the build is sharing a transaction opened
   *                             by a caller - a {@code CREATE INDEX} inside an open transaction - where committing
   *                             would publish the caller's unfinished work halfway through a DDL statement
   *                             (issue #6324, item 1)
   *
   * @return Total number of records indexed
   */
  public long build(final BuildIndexCallback callback, final GraphBuildCallback graphCallback,
      final boolean chunkedCommitAllowed) {
    final long totalRecords;

    lock.writeLock().lock();
    try {
      if (status.compareAndSet(INDEX_STATUS.AVAILABLE, INDEX_STATUS.UNAVAILABLE)) {
        // a build that stops before its scan completes must not report the count of an earlier one (issue #10938)
        lastBuildSkippedRecords = 0;
        try {
          final DatabaseInternal db = getDatabase();

          // PHASE 1: Mark index as BUILDING and disable WAL
          persistBuildState(BUILD_STATE.BUILDING);

          final boolean startedTransaction =
              db.getTransaction().getStatus() != TransactionContext.STATUS.BEGUN;
          if (startedTransaction)
            db.getWrappedDatabaseInstance().begin();

          // Disable the WAL for the bulk load on THIS transaction only (issue #8129). Setting the session flag
          // instead outlived the build: the thread's TransactionContext is reused across begin()/commit(), so every
          // later transaction on it committed without the WAL. The override is cleared by each chunk commit's
          // reset(), hence re-applied after every begin() below, and restored in the finally for a build that shares
          // a transaction it did not open.
          final Boolean originalWALOverride = db.getTransaction().getUseWALForThisTransaction();
          db.getTransaction().setUseWALForThisTransaction(false);
          // Every commit of this build - the vector-data chunks, the graph persist chunks, and the final one -
          // waits on the bulk budget rather than the interactive default (issue #7361). Set here rather than
          // only where the graph is persisted: it is one build, and the transaction is this one throughout.
          // Captured and restored in the finally exactly like originalWALOverride above, and for the same reason: when
          // this build did NOT open the transaction it is running in (build() is public and an embedded caller
          // may hold one), the caller's own later commit must not inherit a budget meant for a bulk build.
          final Long originalCommitLockTimeout = db.getTransaction().getCommitLockTimeout();
          db.getTransaction().setCommitLockTimeout(getGraphPersistCommitLockTimeout());

          LogManager.instance().log(this, Level.INFO,
              "Building vector index '%s' with WAL disabled and transaction chunking...", indexName);

          try {
            // PHASE 2: Bulk load vector data with chunking
            totalRecords = bulkLoadVectorData(callback, chunkedCommitAllowed);

            // PHASE 3: Build and persist graph with chunking. Not on a replicated database (issue #8905): the graph file
            // is node-local - every node builds and persists its own graph, on the inner instance and without the WAL
            // (buildGraphFromScratchExclusively, #8292) - so its pages have different versions on every node and cannot
            // travel in a replicated entry. And the persist commits on the inner instance, which commits THIS build's
            // transaction too, so the bulk-loaded vector pages it still held landed on this node only. Skipped, the
            // graph is built the way every other node of the cluster builds it for this same build: node-locally, on
            // first use. It is also exactly what this build does whenever the graph is already loaded.
            final boolean graphPersisted = vectorIndex().size() > 0 && graphState == GraphState.LOADING && !isReplicated();
            if (graphPersisted) {
              buildGraphWithChunking(graphCallback, chunkedCommitAllowed);
            }

            // PHASE 4: Final commit, durability, and only then READY (issue #11238). The last chunk is committed here,
            // WITHOUT the WAL like every chunk before it, whenever the build may commit at all: a build that shares a
            // transaction it did not open (TypeIndexBuilder wraps every build in one) used to leave it to that caller,
            // whose commit ran after the finally below had switched the WAL back on and wrote the last chunk through
            // the WAL on top of pages the earlier chunks had only handed to the asynchronous flush. A kill before that
            // flush left recovery a version gap on those pages, and it replayed nothing after it, every later
            // transaction of the database included. A build that may not commit (a caller's open transaction) has
            // committed nothing yet: the caller's own commit writes all of it through the WAL.
            final boolean commitsItsOwnPages = startedTransaction || chunkedCommitAllowed;
            if (commitsItsOwnPages) {
              db.getWrappedDatabaseInstance().commit();
              try {
                makeBuiltPagesDurable();
              } finally {
                if (!startedTransaction)
                  // the caller's transaction, now empty, for the caller to commit (or roll back) as it always did
                  db.getWrappedDatabaseInstance().begin();
              }
            }

            // buildGraphWithChunking() rewrites the graph pages inside this transaction, which drops the manifest;
            // only here, past the commit, is there a persisted graph to vouch for again (issue #6106), and only once
            // its pages are on the disk: a manifest certifying pages that a kill took away would be read as a valid
            // graph (issue #11238). Left without one, the graph is rebuilt on the next open.
            // Single read, not a check-then-use, and this runs on the thread that owns the initial build while
            // the index is UNAVAILABLE (no concurrent COMPACT INDEX possible) - intentionally left out of #6536's
            // local-capture sweep.
            if (!graphPersisted || !commitsItsOwnPages || isOnDisk(graphFile))
              writeGraphManifest(graphFile, ordinalToVectorId);
            else
              graphFile.getManifest().markUnusable("graph pages not on the disk yet");

            persistBuildState(BUILD_STATE.READY);

            LogManager.instance().log(this, Level.INFO,
                "Vector index '%s' build complete: %d records, state=READY", indexName, totalRecords);

          } catch (final IOException e) {
            // On IO error during graph building: rollback and mark INVALID
            if (startedTransaction && db.getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
              db.getWrappedDatabaseInstance().rollback();

            markGraphManifestUnusable(e);
            persistBuildState(BUILD_STATE.INVALID);

            LogManager.instance().log(this, Level.SEVERE,
                "Vector index '%s' build FAILED (I/O error), marked INVALID: %s", e, indexName, e.getMessage());
            throw new IndexException("Failed to build vector index '" + indexName + "' due to I/O error", e);

          } catch (final Exception e) {
            // On other error: rollback and mark INVALID
            if (startedTransaction && db.getTransaction().getStatus() == TransactionContext.STATUS.BEGUN)
              db.getWrappedDatabaseInstance().rollback();

            markGraphManifestUnusable(e);
            persistBuildState(BUILD_STATE.INVALID);

            LogManager.instance().log(this, Level.SEVERE,
                "Vector index '%s' build FAILED, marked INVALID: %s", e, indexName, e.getMessage());
            throw e;

          } finally {
            // RESTORE the WAL override of the transaction the build ran in (null, the session's setting, unless a
            // caller sharing its transaction had set one)
            db.getTransaction().setUseWALForThisTransaction(originalWALOverride);
            db.getTransaction().setCommitLockTimeout(originalCommitLockTimeout);
          }

        } finally {
          status.set(INDEX_STATUS.AVAILABLE);
        }
      } else
        throw new NeedRetryException("Error building vector index '" + indexName + "' because it is not available");
    } finally {
      lock.writeLock().unlock();
    }

    return totalRecords;
  }

  /**
   * Makes the vector pages this build committed WITHOUT the WAL durable before the index is declared READY (issue #11238).
   * <p>
   * Those commits only handed the pages to the asynchronous flush. A process killed before it wrote them reopened an
   * index READY and empty, and the first WAL-logged write of one of those pages - the next insert of an indexed record -
   * left recovery a version gap it cannot bridge, so it stopped replaying and every transaction committed after it, on
   * any type, was lost too.
   * <p>
   * The pages the flush writes within {@link GlobalConfiguration#FLUSH_ALL_PAGES_TIMEOUT} are forced to the disk, which
   * costs the build nothing more than the wait. The ones it could not write - a flush suspended by a backup, a flush
   * lagging behind a very large build - are committed once more, through the WAL, as full page images, in chunks of the
   * bulk-load size: recovery applies a full image whatever version the page has on disk, so the build is durable either
   * way, and the WAL carries only what the flush did not.
   */
  private void makeBuiltPagesDurable() {
    final DatabaseInternal db = getDatabase();
    final int fileId = mutable.getFileId();
    final int[] notOnDisk = db.getPageManager().flushAndSyncWithoutWAL(db, fileId, mutable.getTotalPages(), flushWaitMillis(db));
    if (notOnDisk.length == 0)
      return;

    LogManager.instance().log(this, Level.INFO,
        "Vector index '%s': %d pages not on the disk yet, writing them through the WAL", indexName, notOnDisk.length);

    final int pageSize = mutable.getPageSize();
    final long chunkSizeBytes = getBulkLoadChunkSizeBytes();
    final long commitLockTimeout = getGraphPersistCommitLockTimeout();
    final DatabaseInternal wrapped = db.getWrappedDatabaseInstance();
    wrapped.begin();
    try {
      db.getTransaction().setCommitLockTimeout(commitLockTimeout);
      long bytesInChunk = 0;
      for (final int pageNumber : notOnDisk) {
        db.getTransaction().getPageToModify(new PageId(db, fileId, pageNumber), pageSize, false).markFullyModified();
        bytesInChunk += pageSize;
        if (bytesInChunk >= chunkSizeBytes) {
          wrapped.commit();
          wrapped.begin();
          db.getTransaction().setCommitLockTimeout(commitLockTimeout);
          bytesInChunk = 0;
        }
      }
      wrapped.commit();
    } catch (final IOException e) {
      rollbackIfBegun(wrapped);
      throw new IndexException("Cannot write the pages of vector index '" + indexName + "' through the WAL", e);
    } catch (final RuntimeException e) {
      rollbackIfBegun(wrapped);
      throw e;
    }
  }

  /**
   * Whether every committed page of a component this index wrote WITHOUT the WAL is on the disk, waiting for the flush up
   * to {@link GlobalConfiguration#FLUSH_ALL_PAGES_TIMEOUT} (issue #11238). For the graph file, which is node-local and
   * never goes through the WAL: what is not on the disk is not certified, and is rebuilt on the next open.
   */
  private boolean isOnDisk(final PaginatedComponent component) {
    if (component == null)
      return true;
    final DatabaseInternal db = getDatabase();
    return db.getPageManager()
        .flushAndSyncWithoutWAL(db, component.getFileId(), component.getTotalPages(), flushWaitMillis(db)).length == 0;
  }

  private static long flushWaitMillis(final DatabaseInternal db) {
    final long timeout = db.getConfiguration().getValueAsLong(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    // 0 is "wait forever" for this setting
    return timeout > 0 ? timeout : Long.MAX_VALUE / 2;
  }

  private static void rollbackIfBegun(final DatabaseInternal db) {
    if (db.isTransactionActive())
      db.rollback();
  }

  /**
   * Bulk load vector data with transaction chunking to avoid memory/size limits.
   * Called during index build with WAL disabled.
   *
   * @param callback             Callback for document indexing progress
   * @param chunkedCommitAllowed whether this build owns its transaction and may commit it at a chunk boundary
   *
   * @return Total number of vectors loaded
   */
  private long bulkLoadVectorData(final BuildIndexCallback callback, final boolean chunkedCommitAllowed) {
    final AtomicInteger total = new AtomicInteger();
    final long LOG_INTERVAL = 10000;
    final long startTime = System.currentTimeMillis();
    final DatabaseInternal db = getDatabase();

    if (metadata.propertyNames == null || metadata.propertyNames.isEmpty())
      throw new IndexException("Cannot rebuild vector index '" + indexName + "' because property names are missing");

    // Get chunk size from configuration (default 50MB). Guard against accidental 0/negative values to avoid huge
    // single commits.
    // Bounded by the replicated entry cap when the build replicates (issue #8905)
    final long chunkSizeBytes = getBulkLoadChunkSizeBytes();

    LogManager.instance().log(this, Level.INFO,
        "Building vector index '%s' with %.1fMB chunk size (WAL disabled)...", indexName,
        chunkSizeBytes / (1024.0 * 1024.0));

    // Track bytes written for chunking
    final AtomicLong bytesInCurrentChunk = new AtomicLong(0);

    // A failed chunk commit is parked here, the scan is stopped, and the failure is rethrown below for build() to roll back
    // and mark the index INVALID (issue #8906): it leaves the transaction unusable and every later record failing for the
    // same reason
    final AtomicReference<RuntimeException> chunkCommitFailure = new AtomicReference<>();

    // A record that cannot be indexed (a value that is not a vector of the index's dimensions, a NaN component) is left out,
    // as Neo4j leaves out a node whose property is no vector of the index's dimension (#10863), but no longer silently
    // (issue #10938): the build counts them all, names the first ones in ONE warning instead of a SEVERE line per record from
    // the scan, and keeps the count for the index statistics and the CREATE INDEX result. The bucket scan calls back on this
    // thread, one record at a time, so the plain list is safe: the atomic is only the holder a lambda can update
    final AtomicLong rejectedRecords = new AtomicLong();
    final List<String> rejectedSamples = new ArrayList<>(MAX_REJECTED_RECORDS_REPORTED);

    // A build over an index that already holds entries (a direct build() call: every schema path builds a fresh, empty
    // index) must REPLACE a record's vector, not add a second one beside it (issue #9506). A dense vector index keeps one
    // live vector per RID - remove() tombstones every id the RID resolves to - and the duplicates broke that: they
    // doubled countEntries(), a delete then tombstoned two ids per record, and a search, whose graph is keyed by RID,
    // kept one of them and disagreed with the count. Captured once: an index that starts the build empty pays nothing.
    final VectorLocationIndex existingLocations = vectorIndex();
    final ComparableVector supersedeKey = existingLocations.size() > 0 ? buildSupersedeKey() : null;

    // Scan the bucket and index all documents
    db.scanBucket(db.getSchema().getBucketById(metadata.associatedBucketId).getName(), record -> {
      final RID rid = record.getIdentity();
      if (supersedeKey != null && existingLocations.getVectorIdsForRid(rid).length > 0)
        // Queued on this transaction like the ADD below, and therefore committed in the same chunk: the commit replays
        // every REMOVE before any ADD, so the record's committed ids are tombstoned and the ADD writes its one fresh id.
        // Not charged to the chunk on its own: a tombstone is a page entry of at most 21 bytes (three varints and two
        // flag bytes), and the per-record estimate below (dimensions * 4 + 32) covers an unquantized vector entry and its
        // tombstone together - measured, such an entry is ~9 bytes. A quantized index of very few dimensions can exceed
        // it by a few bytes a record, which the half of the replicated entry cap held back as headroom absorbs (see
        // getBulkLoadChunkSizeBytes, issue #8905)
        db.getTransaction().addIndexOperation(this, TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE,
            new Object[] { supersedeKey }, rid);

      // Add to index
      // !chunkedCommitAllowed IS "this build shares a transaction it did not open": the two are exact inverses on
      // every path into this method, and a build that owns its transaction has nothing for that transaction to
      // correct.
      final Document source = IndexInternal.buildSourceRecord(db, record, !chunkedCommitAllowed);
      try {
        db.getIndexer().addToIndex(LSMVectorIndex.this, rid, source);
      } catch (final IllegalArgumentException e) {
        // only the value this index refuses is a rejected record: what fails anywhere else stops the build at once
        if (rejectedRecords.incrementAndGet() <= MAX_REJECTED_RECORDS_REPORTED)
          rejectedSamples.add(rid + " (" + e.getMessage() + ")");
        return true;
      }
      total.incrementAndGet();
      IndexBuildTestHooks.recordIndexed(LSMVectorIndex.this, rid);

      // Estimate bytes written (rough approximation)
      // Each vector: dimensions * 4 bytes + metadata overhead
      final long estimatedBytes = (long) metadata.dimensions * 4 + 32;
      bytesInCurrentChunk.addAndGet(estimatedBytes);

      // Periodic logging
      if (total.get() % LOG_INTERVAL == 0) {
        final long elapsed = System.currentTimeMillis() - startTime;
        final double rate = total.get() / (elapsed / 1000.0);
        LogManager.instance().log(this, Level.INFO,
            "Building vector index '%s': %d records (%.0f rec/sec), chunk: %.1fMB...",
            indexName, total.get(), rate, bytesInCurrentChunk.get() / (1024.0 * 1024.0));
      }

      // Chunk boundary: commit and start new transaction
      if (chunkedCommitAllowed && bytesInCurrentChunk.get() >= chunkSizeBytes) {
        LogManager.instance().log(this, Level.INFO,
            "Committing chunk: %.1fMB written, %d vectors...",
            bytesInCurrentChunk.get() / (1024.0 * 1024.0), total.get());

        try {
          db.getWrappedDatabaseInstance().commit();
          db.getWrappedDatabaseInstance().begin();
          db.getTransaction().setUseWALForThisTransaction(false); // Re-disable WAL for new transaction
          db.getTransaction().setCommitLockTimeout(getGraphPersistCommitLockTimeout()); // and re-apply the bulk lock budget
        } catch (final RuntimeException e) {
          chunkCommitFailure.set(e);
          return false;
        }

        bytesInCurrentChunk.set(0);
      }

      if (callback != null)
        callback.onDocumentIndexed(source, total.get());

      return true;
    }, (rid, exception) -> {
      // a record that cannot be read, or a failure of the callback past the index write, stops the build at once, as it does
      // for an LSM tree index, instead of being logged and skipped by the scan
      if (exception instanceof RuntimeException re)
        throw re;
      throw new IndexException("Error on building vector index '" + indexName + "' at record " + rid, exception);
    });

    final RuntimeException failure = chunkCommitFailure.get();
    if (failure != null)
      throw new IndexException("Cannot build vector index '" + indexName
          + "': a chunk commit or the restart of its transaction failed after " + total.get() + " records were indexed", failure);

    final long rejected = rejectedRecords.get();
    lastBuildSkippedRecords = rejected;
    if (rejected > 0)
      LogManager.instance().log(this, Level.WARNING,
          "Vector index '%s': %d %s not indexed, holding a value that is not a vector of %d dimensions (first: %s). Fix or remove "
              + "the value of %s in these records, then run REBUILD INDEX to index them", indexName, rejected,
          rejected == 1 ? "record is" : "records are", metadata.dimensions, String.join(", ", rejectedSamples),
          metadata.propertyNames);

    final long elapsed = System.currentTimeMillis() - startTime;
    LogManager.instance().log(this, Level.INFO,
        "Completed loading vectors for index '%s': %d records in %dms (%.0f rec/sec)",
        indexName, total.get(), elapsed, total.get() / (elapsed / 1000.0));

    return total.get();
  }

  /**
   * The key a build queues its supersede {@code REMOVE} under (issue #9506): a vector no {@code ADD} can carry.
   * <p>
   * The transaction keeps one entry per (key, RID), so a {@code REMOVE} queued under the same key as the {@code ADD} that
   * follows it is displaced by that {@code ADD} and never reaches the index. The record's own vector is therefore the
   * wrong key, and so would an all-zero one be: an all-zero vector is a valid embedding under
   * EUCLIDEAN (issue #8962). NaN components are refused by {@code put()} before anything is queued, so no {@code ADD}
   * key can equal this one. The key is otherwise unused: {@code remove()} resolves what to tombstone by RID alone.
   */
  private ComparableVector buildSupersedeKey() {
    final float[] key = new float[metadata.dimensions];
    Arrays.fill(key, Float.NaN);
    return new ComparableVector(key);
  }

  /**
   * Build graph from vectors and persist with chunking support.
   * Called during index build with WAL disabled.
   *
   * @param graphCallback        Callback for graph building progress
   * @param chunkedCommitAllowed whether this build owns the transaction it runs in and may therefore commit it at a
   *                             chunk boundary. False when the build joined a caller's transaction (issue #6324,
   *                             item 1): the graph is then written in one go, which is the same trade the caller
   *                             already made by opening a transaction around the writes being indexed
   */
  private void buildGraphWithChunking(final GraphBuildCallback graphCallback, final boolean chunkedCommitAllowed)
      throws IOException {
    LogManager.instance().log(this, Level.INFO,
        "LSM Vector graph building with transaction chunking for: %s", indexName);

    final DatabaseInternal db = getDatabase();

    // Get chunk size from configuration (default 50MB). Guard against accidental 0/negative to ensure chunked graph
    // persistence. Zero when the build may not commit, which is writeGraph's own documented way of saying "no
    // chunking" and therefore leaves the chunk callback unreachable rather than merely unused.
    final long chunkSizeMB = chunkedCommitAllowed ? getTxChunkSize() : 0L;

    // Track if we started the transaction (for graph building)
    final boolean startedTransaction = db.getTransaction().getStatus() != TransactionContext.STATUS.BEGUN;
    final long commitLockTimeout = getGraphPersistCommitLockTimeout();
    if (startedTransaction) {
      db.begin();
      db.getTransaction().setUseWALForThisTransaction(false);
    }
    // OUTSIDE the branch above, deliberately. The only caller is build(), whose PHASE 1 has already begun the
    // transaction this runs in, so startedTransaction is false on the real path - gating the budget on it left
    // the first chunk commit, and a whole single-chunk persist, back on the interactive 5s default (issue #7361).
    // Applying it to whichever transaction is current is right either way: this method is a bulk persist, and the
    // budget is a property of what the commit is FOR, not of who opened it. Restored in the finally below for the
    // same reason build() restores its own: a transaction this method did not open outlives it.
    final Long originalCommitLockTimeout = db.getTransaction().getCommitLockTimeout();
    db.getTransaction().setCommitLockTimeout(commitLockTimeout);

    try {
      // Build graph from scratch (already reads from pages)
      buildGraphFromScratchWithRetry(graphCallback, false, false);

      // Persist graph with chunking callback
      final ChunkCommitCallback chunkCallback = bytesWritten -> {
        LogManager.instance().log(this, Level.INFO,
            "LSM Vector graph persistence chunk complete: %.1fMB written",
            bytesWritten / (1024.0 * 1024.0));

        // Commit current transaction
        db.commit();

        // Start new transaction and disable WAL
        db.begin();
        db.getTransaction().setUseWALForThisTransaction(false);
        db.getTransaction().setCommitLockTimeout(commitLockTimeout);
      };

      // Create vector values accessor for graph serialization
      final String vectorProp =
          vectorPropertyName();
      // Serialization walks every ordinal exactly once, so feed the shared search cache while doing it: the
      // index comes out of a rebuild with its working set already resident instead of cold (issue #5412).
      final RandomAccessVectorValues vectors = ArcadePageVectorValues.forSearch(getDatabase(), metadata.dimensions,
          vectorProp,
          vectorIndex(), ordinalToVectorId, this, getSearchVectorCache());

      // Single read, not a check-then-use, and this runs on the thread that owns the initial build while the
      // index is UNAVAILABLE (no concurrent COMPACT INDEX possible) - intentionally left out of #6536's
      // local-capture sweep.
      // This 4-argument overload passes no PQ, so it never writes FusedPQ. CREATE INDEX and REBUILD INDEX do not reach this method today (issue #10514)
      graphFile.writeGraph(graphIndex, vectors, chunkSizeMB, chunkCallback);

      // Final commit for graph
      if (startedTransaction) {
        db.commit();
        LogManager.instance().log(this, Level.INFO,
            "LSM Vector graph persisted with chunking for index: %s", indexName);
      }

    } catch (final Exception e) {
      if (startedTransaction)
        db.rollback();
      throw e;
    } finally {
      db.getTransaction().setCommitLockTimeout(originalCommitLockTimeout);
    }
  }

  @Override
  public PaginatedComponent getComponent() {
    return mutable;
  }

  @Override
  public Type[] getKeyTypes() {
    // Honour the index encoding: an INT8 index is built over a {@code byte[]} property (one
    // signed byte per dimension, stored as ArcadeDB's {@code BINARY} type which maps to a Java
    // {@code byte[]}). The default FLOAT32 path keeps the historical contract.
    return new Type[] {
        metadata.encoding == VectorEncoding.INT8 ? Type.BINARY : Type.ARRAY_OF_FLOATS
    };
  }

  public int getDimensions() {
    return metadata.dimensions;
  }

  /** The records the last build of this index could not index: their value is not a vector of its dimensions (#10938). */
  public long getLastBuildSkippedRecords() {
    return lastBuildSkippedRecords;
  }

  public VectorSimilarityFunction getSimilarityFunction() {
    return metadata.similarityFunction;
  }

  public int getMaxConnections() {
    return metadata.maxConnections;
  }

  public int getBeamWidth() {
    return metadata.beamWidth;
  }

  public String getIdPropertyName() {
    return metadata.idPropertyName;
  }

  /**
   * Gets the current number of mutable pages.
   */
  public int getCurrentMutablePages() {
    return currentMutablePages.get();
  }

  /** The pages the live vectors alone would need - exposed so a test can express its threshold in those terms. */
  int estimatePagesForLiveSetForTest() {
    return estimatePagesForLiveSet();
  }

  /**
   * Get the VectorLocationIndex (used by the tests to inspect the resident locations)
   */
  protected VectorLocationIndex getVectorIndex() {
    return vectorIndex();
  }

  /**
   * Whether the deferred location load of issue #6722 has already happened - exposed so a test can tell "not
   * materialised yet" apart from "materialised and empty", which {@link #countEntries()} cannot.
   */
  boolean areLocationsMaterializedForTest() {
    return locationsMaterialized;
  }

  /** The location index as it stands, WITHOUT materialising it - the one raw read a test needs (issue #6722). */
  VectorLocationIndex residentLocationsForTest() {
    return residentLocations;
  }

  void setAfterLiveSetReadForTest(final Runnable hook) {
    afterLiveSetReadForTest = hook;
  }

  void setBeforeOrdinalWalkForTest(final Runnable hook) {
    beforeOrdinalWalkForTest = hook;
  }

  void setAfterOrdinalWalkForTest(final Runnable hook) {
    afterOrdinalWalkForTest = hook;
  }

  void setAfterPagesParsedForTest(final Runnable hook) {
    afterPagesParsedForTest = hook;
  }

  /** The bound of {@link #removedDuringRebuild}, which a test cannot reach with a million removals. */
  void setMaxTrackedRemovalsForTest(final int max) {
    maxTrackedRemovals = max;
  }

  void setBeforeOnDiskGraphSwapForTest(final Runnable hook) {
    beforeOnDiskGraphSwapForTest = hook;
  }

  /** Whether the resident graph has a node for {@code vectorId}. */
  private boolean graphHolds(final int vectorId) {
    final int[] ordinalMap = ordinalToVectorId;
    return ordinalMap != null && ordinalMapHolds(ordinalMap, renumberedLookups.get(ordinalMap), vectorId);
  }

  /**
   * Whether {@code ordinalMap} has an ordinal for {@code vectorId}. {@code lookup} is the one of {@code ordinalMap} when a
   * renumbering compaction translated it, {@code null} otherwise: such a map holds -1 entries and is not sorted, so it cannot be
   * binary searched (issue #9241).
   */
  private static boolean ordinalMapHolds(final int[] ordinalMap, final OrdinalLookup lookup, final int vectorId) {
    return (lookup != null ? lookup.ordinalOf(vectorId) : Arrays.binarySearch(ordinalMap, vectorId)) >= 0;
  }

  /** Takes the delta-buffer entry of {@code vectorId} out of the buffer, as a delete's replay drops it, or null. */
  DeltaVectorEntry takeDeltaEntryForTest(final int vectorId) {
    lock.writeLock().lock();
    try {
      for (final DeltaVectorEntry entry : deltaVectors)
        if (entry.vectorId == vectorId) {
          deltaVectors.remove(entry);
          if (entry.vector != null)
            deltaResidentPayloadsChanged(-1);
          return entry;
        }
      return null;
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Whether any deferred materialisation on this instance ran while its thread held the index-wide write lock -
   * the stall the dedicated load lock exists to prevent (issue #6722). Must stay false on every path.
   */
  boolean didMaterializeUnderWriteLockForTest() {
    return materializedUnderWriteLock;
  }

  /**
   * Apply a replicated page update to VectorLocationIndex.
   * Called by TransactionManager.applyChanges() during HA replication to keep
   * in-memory VectorLocationIndex synchronized with replicated pages.
   * <p>
   * This ensures replicas don't have stale VectorLocationIndex that causes offset mismatches.
   * <p>
   * A replicated page is also the only way a vector written on ANOTHER node reaches this node's search, so it does what a
   * local {@code put()}/{@code remove()} does to the in-memory search state (issue #9857): a vector id this node has never
   * seen is queued in the delta buffer, a live id the page tombstones leaves the buffer and the search cache, both count as
   * mutations, and the graph turns MUTABLE so a rebuild picks them up. Before this, the location index alone moved: the
   * first search on a follower built its graph, and every vector replicated afterwards stayed invisible to that node - and
   * to the leader it later became - until a restart or a REBUILD INDEX. The same path applies a follower's own commit on
   * the leader (issue #9428), so the leader's search missed the vectors inserted on a follower in the same way.
   * <p>
   * "New" is decided against the location index BEFORE the entry is published, because a page carries every entry it
   * holds and not only the ones this transaction wrote: an id already live or tombstoned is a re-read, and a page applied
   * twice changes nothing the second time. The delta entry carries no payload - {@link #deltaVectorOf} reads it back on
   * demand, as it does for an entry whose payload the heap budget declined - so the apply thread never reads a record,
   * which this transaction may not even have written yet. The pages of the compacted file are left out of the accounting:
   * a compaction adds and removes no vector, and since #5870 it renumbers the ids it carries.
   * <p>
   * The whole page is applied under the index write lock, as {@code put()} applies a local write. That makes the id
   * allocator, the location index, the delta buffer and the mutation counter move as one step against a concurrent graph
   * build, which reads the allocator and the counter as one instant (issue #7742) and republishes the location index
   * under the same lock.
   *
   * @param page The page that was just replicated and written
   */
  public void applyReplicatedPageUpdate(final MutablePage page) {
    applyReplicatedPageUpdate(page, true);
  }

  /**
   * Applies the pages of this index that one replicated or recovered transaction wrote, in the order a parse of the files
   * reads them: the compacted file first, then the mutable one, each by ascending page number (issue #13216).
   * <p>
   * The order matters because the location index applies an entry over whatever it holds, and a live entry read after a
   * tombstone of the same id lifts it (LSM merge-on-read, see {@link VectorLocationIndex#addOrUpdate}). A transaction lists
   * its pages in no particular order, so a page holding the live entry of an id applied after the later page holding its
   * tombstone brought the superseded vector back. Ids are only ever appended, so page order is write order.
   *
   * @param pages    the pages of this index the transaction wrote; reordered in place
   * @param fromPeer see {@link #applyReplicatedPageUpdate(MutablePage, boolean)}
   */
  public void applyReplicatedPageUpdates(final List<MutablePage> pages, final boolean fromPeer) {
    if (pages.size() > 1) {
      final LSMVectorIndexCompacted compacted = compactedSubIndex;
      sortInParseOrder(pages, compacted != null ? compacted.getFileId() : -1);
    }
    for (int i = 0; i < pages.size(); i++)
      applyReplicatedPageUpdate(pages.get(i), fromPeer);
  }

  /**
   * Sorts the pages of one index in the order a parse of its files reads them: the pages of the compacted file first, then the
   * others, each by ascending page number.
   *
   * @param compactedFileId the file id of the compacted sub-index, or -1 when the index has none
   */
  static void sortInParseOrder(final List<MutablePage> pages, final int compactedFileId) {
    pages.sort((a, b) -> {
      final boolean aCompacted = a.getPageId().getFileId() == compactedFileId;
      if (aCompacted != (b.getPageId().getFileId() == compactedFileId))
        return aCompacted ? -1 : 1;
      return Integer.compare(a.getPageId().getPageNumber(), b.getPageId().getPageNumber());
    });
  }

  /**
   * @param page     The page that was just replicated or recovered and written
   * @param fromPeer true for a page written on another node, false for this database's own WAL replayed while it opens.
   *                 Recovery rebuilds the locations only: no graph is resident yet, and the first search reconciles the
   *                 graph it loads against the pages, charging the tombstones it finds there once (issue #7842) - also
   *                 counting them here would charge them twice
   */
  public void applyReplicatedPageUpdate(final MutablePage page, final boolean fromPeer) {
    // The WAL replay of an open runs before anything has read the locations, and the deferred parse of issue #6722 reads
    // every page once the replay is over, in page order, which is what the entries mean (issue #13216). Materialising them
    // here instead parsed pages the replay had not reached yet, and patching that map page by page in the order the WAL
    // entries list their pages let a page holding the live entry of an id, applied after the page holding its tombstone,
    // bring the superseded vector back: the first open counted it as live, the next one did not. The parse also derives the
    // id allocator from every id it reads, so nothing is owed here.
    if (!fromPeer && !locationsMaterialized)
      return;

    try {
      final int pageNum = page.getPageId().getPageNumber();
      final int fileId = page.getPageId().getFileId();

      // Determine if this page is in the compacted or mutable file
      final boolean isCompacted = compactedSubIndex != null && fileId == compactedSubIndex.getFileId();

      // Read page header
      final int offsetFreeContent = page.readInt(OFFSET_FREE_CONTENT);
      final int numberOfEntries = page.readInt(OFFSET_NUM_ENTRIES);

      LogManager.instance().log(this, Level.FINE,
          "applyReplicatedPageUpdate: index=%s, pageNum=%d, entries=%d, freeContent=%d, contentSize=%d",
          indexName, pageNum, numberOfEntries, offsetFreeContent, page.getContentSize());

      if (numberOfEntries == 0)
        return; // Empty page, nothing to update

      // Calculate header size (compacted page 0 has extra metadata)
      final int headerSize;
      if (isCompacted && pageNum == 0) {
        // Compacted page 0: base header + dimensions + similarity + maxConn + beamWidth
        headerSize = HEADER_BASE_SIZE + (4 * 4); // 9 + 16 = 25 bytes
      } else {
        headerSize = HEADER_BASE_SIZE; // 9 bytes
      }

      // Calculate absolute file offset for this page
      final long pageStartOffset = (long) pageNum * getPageSize();

      // Materialise the locations BEFORE taking the write lock (issue #6722): the deferred parse is O(index size) page
      // reads, and running it inside the exclusive section would block every reader and writer of this index for the
      // whole scan. Once materialised it never goes back, so the vectorIndex() below is a plain volatile read.
      vectorIndex();

      boolean mutated = false;
      lock.writeLock().lock();
      try {
        final VectorLocationIndex locations = vectorIndex();
        // Each id is judged by the state it had BEFORE this page, read the first time the page mentions it. Not entry by
        // entry: a page holding both an id's live entry and its tombstone re-publishes the live one first when it is
        // applied again (LSM merge-on-read), and the tombstone after it would then read as a fresh delete.
        final IntHashSet seen;
        if (fromPeer && !isCompacted) {
          // One set per index, reused under the write lock that serializes every apply, rather than one per page
          seen = replicatedPageSeenIds;
          seen.clear();
        } else
          seen = null;
        IntHashSet liveBefore = null;
        IntHashSet unknownBefore = null;
        IntHashSet queued = null;
        IntHashSet tombstoned = null;
        int inserted = 0;

        // Parse variable-sized entries sequentially (no pointer table)
        int currentOffset = headerSize;
        for (int i = 0; i < numberOfEntries; i++) {
          // Record absolute file offset for this entry
          final long entryFileOffset = pageStartOffset + BasePage.PAGE_HEADER_SIZE + currentOffset;

          // Read variable-sized vectorId
          final int id = (int) page.readNumber(currentOffset);
          currentOffset += page.readNumberSize(currentOffset);

          // Read variable-sized bucketId
          final int bucketId = (int) page.readNumber(currentOffset);
          currentOffset += page.readNumberSize(currentOffset);

          // Read variable-sized position
          final long position = page.readNumber(currentOffset);
          currentOffset += page.readNumberSize(currentOffset);

          final RID rid = new RID(bucketId, position);

          // Read deleted flag (fixed 1 byte)
          final boolean deleted = page.readByte(currentOffset) == 1;
          currentOffset += 1;

          // Read quantization type byte (always written, even if NONE)
          final byte quantOrdinal = (byte) page.readByte(currentOffset);
          currentOffset += 1;
          final VectorQuantizationType quantType = quantOrdinal >= 0 && quantOrdinal < VectorQuantizationType.values().length
              ? VectorQuantizationType.values()[quantOrdinal] : VectorQuantizationType.NONE;

          // Skip quantized vector data based on type
          if (quantType == VectorQuantizationType.INT8) {
            final int vectorLength = page.readInt(currentOffset);
            currentOffset += 4; // vector length (int)
            currentOffset += vectorLength; // quantized bytes
            currentOffset += 8; // min + max (2 floats)
          } else if (quantType == VectorQuantizationType.BINARY) {
            final int originalLength = page.readInt(currentOffset);
            currentOffset += 4; // original length (int)
            currentOffset += (originalLength + 7) / 8; // packed bytes (1 bit per dimension)
            currentOffset += 4; // median (float)
          }

          // The page may carry ids another node allocated (issue #9428): a follower's own commit applied on the leader,
          // the leader's applied on a follower, a build run elsewhere. Left behind them, the next local insert would mint
          // an id one of these entries already holds and supersede it in the location index of every node. Advanced
          // BEFORE the entry is published, so no allocation can slip in between the two, and only ever forward, so a
          // page carrying older ids (a tombstone, a renumbered compaction) never rewinds it. The read is only a fast path
          // that skips the CAS when the allocator is already ahead; accumulateAndGet alone is what makes it correct.
          if (id >= nextId.get())
            nextId.accumulateAndGet(id + 1, Math::max);

          // What the entry changes for the search, read BEFORE it is published (issue #9857): an id neither live nor
          // tombstoned before this page is a vector this node has never seen, and a tombstone over an id that was live
          // (or that this page just queued) is a delete. Anything else re-reads state this node already has. Ids are
          // never reused, so an id that was tombstoned before cannot come back as a new vector.
          if (seen != null && seen.add(id)) {
            if (locations.isLive(id)) {
              if (liveBefore == null)
                liveBefore = new IntHashSet();
              liveBefore.add(id);
            } else if (!locations.isDeleted(id)) {
              if (unknownBefore == null)
                unknownBefore = new IntHashSet();
              unknownBefore.add(id);
            }
          }

          // A tombstone is the removal of the record on a node that does not replay the commit itself: a rebuild running here
          // must know it as remove() lets it know (issue #13148)
          if (deleted)
            trackRemovalForRebuild(rid);

          // Update VectorLocationIndex with this entry's absolute file offset
          // LSM semantics: later entries override earlier ones
          locations.addOrUpdate(id, isCompacted, entryFileOffset, rid, deleted);

          if (!deleted) {
            if (unknownBefore != null && unknownBefore.contains(id)) {
              if (queued == null)
                queued = new IntHashSet();
              if (queued.add(id)) {
                // No payload: deltaVectorOf() reads the vector back when a search scores the entry, and skips the entry
                // when it cannot - the record this transaction carries may not be applied yet, or already deleted
                queueDeltaEntry(new DeltaVectorEntry(id, rid, null));
                ++inserted;
              }
            }
          } else if ((liveBefore != null && liveBefore.contains(id)) || (queued != null && queued.contains(id))) {
            if (tombstoned == null)
              tombstoned = new IntHashSet();
            if (tombstoned.add(id)) {
              // Do not let the shared search cache pin a vector that no longer exists (issue #5412)
              evictFromSearchCaches(id);
            }
          }
        }

        final int removed = tombstoned == null ? 0 : tombstoned.size();
        if (removed > 0 && !deltaVectors.isEmpty()) {
          // The delta entries of the ids this page tombstoned leave the buffer, as remove() drops them: otherwise every
          // search scans and skips them, and they hold their payload until the next rebuild (issue #7357). One pass for
          // the whole page, where remove() makes one per deleted record; the buffer it walks is bounded by the rebuilds.
          final IntHashSet dropped = tombstoned;
          final int[] releasedPayloads = new int[1];
          deltaVectors.removeIf(entry -> {
            if (!dropped.contains(entry.vectorId))
              return false;
            if (entry.vector != null)
              releasedPayloads[0]++;
            return true;
          });
          if (releasedPayloads[0] > 0)
            deltaResidentPayloadsChanged(-releasedPayloads[0]);
        }

        if (inserted + removed > 0) {
          if (graphState == GraphState.IMMUTABLE || graphState == GraphState.LOADING)
            this.graphState = GraphState.MUTABLE;
          mutationsSinceSerialize.addAndGet(inserted + removed);
          mutated = true;
        }
      } finally {
        lock.writeLock().unlock();
      }

      // Outside the lock, as put() and remove() do (issue #3737). The rebuild that absorbs the delta buffer then also runs
      // on a node nobody searches, which keeps the buffer bounded there, and a follower promoted to leader takes over a
      // graph that already holds everything it replicated.
      if (mutated)
        scheduleInactivityRebuild();

      LogManager.instance()
          .log(this, Level.FINE, "Applied replicated page update: pageNum=%d, fileId=%d, isCompacted=%b, entries=%d",
              pageNum,
              fileId, isCompacted, numberOfEntries);

    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.SEVERE, "Error applying replicated page update for index %s: %s", e, indexName,
              e.getMessage());
    }
  }

  /**
   * Reports, once per index, that a configured location cache limit is being ignored (issues #5568 and #5559).
   * <p>
   * {@code arcadedb.vectorIndex.locationCacheSize} (and its per-index {@code locationCacheSize} metadata) used to
   * cap the location index and let it evict. That is not a cache bound - it is data loss. A location is the only
   * record of which RID a vector id belongs to and where its entry sits in the file; there is no vector id to
   * offset index on disk, so an evicted entry cannot be recovered. Measured: a cap of 100 over 1000 live vectors
   * makes {@code countEntries()} report 100 and {@link #getStats()} under-report by the same 900. Every reader
   * that resolves a vector id reads a missing location as deleted (see the result loops of the search paths), so
   * a query whose neighbours were evicted drops them.
   * <p>
   * The cap was introduced when the index held one location per WRITE, so it grew without bound on a re-embedding
   * workload. Issue #5516 removed that: a tombstoned id releases its location, so residency is O(live vectors) -
   * proportional to the data the user asked to index - and issue #5588 brought the per-vector cost from ~90 bytes
   * to {@value VectorLocationIndex#APPROX_RETAINED_BYTES_PER_LOCATION}. Capping that buys a memory ceiling by silently returning wrong results, which is never the right trade
   * for a database.
   * <p>
   * {@code locationCacheSize} is refused outright when it arrives through DDL or a builder
   * ({@code LSMVectorIndexMetadata.applyUserMetadata}), so the only two ways to reach this warning are the global
   * setting and a schema persisted by an older version. Both are tolerated - refusing them would stop a server
   * starting or a database opening - and both are reported here instead. Bringing the footprint down is a storage
   * question, not an eviction one, and issue #5588 answered it: the locations are laid out in primitive arrays
   * indexed by vector id, with no per-entry objects at all.
   *
   * @param database The database instance, since {@code mutable} may not be initialized yet
   */
  private void warnIfLocationCacheSizeConfigured(final DatabaseInternal database) {
    final int configured = metadata != null && metadata.locationCacheSize > -1 ?
        metadata.locationCacheSize :
        database.getConfiguration().getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_LOCATION_CACHE_SIZE);

    if (configured > 0 && locationCacheCapReported.compareAndSet(false, true))
      LogManager.instance().log(this, Level.WARNING,
          """
          Ignoring a location cache limit of %d for vector index '%s': evicting a live vector location deletes the \
          only mapping from its vector id to its record, so a capped index silently drops vectors from searches. \
          Locations are resident only for live vectors since issue #5516 and are laid out in primitive arrays \
          since issue #5588, so the index costs ~%d bytes per indexed vector regardless of this setting""",
          configured, indexName, VectorLocationIndex.APPROX_RETAINED_BYTES_PER_LOCATION);
  }

  /**
   * Get the explicitly configured graph build cache size (per-index metadata or global setting).
   *
   * @return Maximum number of vectors to cache during graph building, or 0/-1 when left to auto-sizing
   */
  private int getGraphBuildCacheSize() {
    if (metadata != null && metadata.graphBuildCacheSize > -1) {
      return metadata.graphBuildCacheSize;
    }
    return mutable.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_SIZE);
  }

  /**
   * Computes how many vectors the graph-build cache should hold.
   * <p>
   * An explicit {@code arcadedb.vectorIndex.graphBuildCacheSize} (or the per-index metadata) wins. Otherwise the
   * cache holds the whole corpus when it fits {@code arcadedb.vectorIndex.graphBuildCacheMaxHeapPercent}, for both
   * document-backed indexes (NONE/PRODUCT) and inline-quantized indexes (INT8/BINARY). Document-backed misses still
   * cost a record lookup plus a full property deserialization, which is why a bound below the corpus (issue #3144)
   * made a from-scratch fp32 build re-read almost every vector, hundreds of times each; INT8/BINARY misses are
   * cheaper (an index page) but the percent knob used to skip them entirely (issue #7146).
   * <p>
   * The budget is a share of the heap ceiling, then capped at 90% of the heap currently AVAILABLE: taking the
   * percent of leftover heap made a served ingest of the same corpus choose a third of the cache an embedded
   * build would get (issue #7146), while sizing off the ceiling with no available-heap cap made an online rebuild
   * holding the old graph ask for the same amount whether that headroom existed or not (issue #6503). See
   * {@link VectorHeapBudget#buildCacheBudgetBytes(int)}.
   * <p>
   * <b>The search caches' plan is not available (issue #12511).</b> A search cache allocates its chunks on first use, so
   * the room it planned on and has not filled yet is in the available-heap reading as free, and so is what it filled since
   * the last collection of the old generation. The build cache used to take those bytes, the searches running next to the
   * build then filled their caches into them, and a 2 GB heap ran out while a server built the graphs of a 768-dimension
   * corpus. The whole capacity of the database's search caches is now taken off the available heap before the 90% cap
   * applies ({@link #availableHeapNetOfSearchCaches(long)}), as {@link #affordableSearchCacheEntries} charges it among the
   * search caches (issue #12391). The heap gates of a build ({@link #fitSearchBuildToHeap(int, long, long)},
   * {@link #admitOnlineRebuild(long, long, boolean)}) take the same charge. The share of the ceiling is left as it is, so an
   * embedded and a served build still agree (issue #7146).
   *
   * @param expectedSize number of vectors the build will walk
   *
   * @return the number of vectors to hold, always positive
   */
  int computeGraphBuildCacheCapacity(final int expectedSize) {
    final int configured = getGraphBuildCacheSize();
    if (configured > 0)
      return configured;
    return computeGraphBuildCacheCapacity(expectedSize, VectorHeapBudget.maxHeapBytes(), VectorHeapBudget.availableHeapBytes());
  }

  /**
   * {@link #computeGraphBuildCacheCapacity(int)} against heap readings the caller supplies, so a test can pin them.
   *
   * @param maxHeap       the heap ceiling, as {@link VectorHeapBudget#maxHeapBytes()} reads it
   * @param availableHeap the heap available now, as {@link VectorHeapBudget#availableHeapBytes()} reads it
   */
  int computeGraphBuildCacheCapacity(final int expectedSize, final long maxHeap, final long availableHeap) {
    final int configured = getGraphBuildCacheSize();
    if (configured > 0)
      return configured;

    // There used to be an `if (inlineQuantization) return DEFAULT_CACHE_SIZE;` here (issue #3144), and with it a
    // boolean parameter every caller had to compute. The percent knob must apply to INT8/BINARY as well
    // (issue #7146), so the parameter went with the branch: how a miss is resolved is a property of the reader,
    // not of the capacity, and keeping an argument the method ignores only invites a caller to believe otherwise.

    final int heapPercent = mutable.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT);
    if (heapPercent <= 0)
      return ArcadePageVectorValues.DEFAULT_CACHE_SIZE;

    final long heapBudget = VectorHeapBudget.buildCacheBudgetBytes(heapPercent, maxHeap,
        availableHeapNetOfSearchCaches(availableHeap));
    final long affordable = Math.max(ArcadePageVectorValues.DEFAULT_CACHE_SIZE,
        heapBudget / VectorHeapBudget.bytesPerCachedVector(metadata.dimensions));
    final long wanted = Math.max(1, expectedSize);

    return (int) Math.min(Math.min(affordable, wanted), Integer.MAX_VALUE / 2);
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
  private void evictFromSearchCaches(final int vectorId) {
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
   * place in the range. See {@link #searchCacheCapacity(long, long, int)} for the rule.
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
    final int configured = mutable.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_SIZE);
    if (configured < 0)
      return 0;
    if (configured > 0)
      return Math.min(configured, maxCapacity);

    final int heapPercent = mutable.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT);
    if (heapPercent <= 0)
      return 0;

    final long idRange = Math.max(MIN_SEARCH_CACHE_SIZE, Math.max(nextId.get(), vectorIndex().size()));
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
   * {@code MIN_SEARCH_CACHE_SIZE} is the floor of the database's first cache only, so that a small index is still fully
   * resident from its first query on a small heap. Applied to every one of dozens of bucket indexes, the floor alone was
   * 25 MB each at 768 dimensions; past the first, an index gets what the shared budget leaves, and none when it leaves
   * less than that many entries: its searches read the vectors from the pages.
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
   * @return the entries the cache may hold: at least {@code MIN_SEARCH_CACHE_SIZE}, or 0 when the budget leaves no useful
   * cache after the caches the database already has
   */
  long affordableSearchCacheEntries(final int heapPercent, final long bytesPerEntry, final long availableHeap,
      final boolean sizingCodes) {
    long othersPlan = 0L;
    for (final Index index : getDatabase().getSchema().getIndexes()) {
      if (!(index instanceof LSMVectorIndex owner))
        continue;
      final FlatVectorCache vectors = owner.searchVectorCache;
      if (vectors != null && (owner != this || sizingCodes))
        othersPlan += vectors.capacity() * FlatVectorCache.bytesPerVector(vectors.dimensions());
      final BinaryCodeCache codes = owner.searchBinaryCodes;
      if (codes != null && (owner != this || !sizingCodes))
        othersPlan += codes.capacity() * BinaryCodeCache.bytesPerCode(owner.metadata.dimensions);
    }
    // The graph builds running on any index of the database, this one included: a build's cache is preloaded as soon as it
    // is sized, before any collection can show it in the available-heap reading (issue #12544). Read from the database's
    // ledger rather than from the indexes walked above, which no longer list an index a schema reload has replaced while its
    // build still runs
    othersPlan += graphBuildCachesPlannedBytes(true);
    final long budget = VectorHeapBudget.budgetBytes(heapPercent, availableHeap);
    if (othersPlan == 0L)
      return Math.max(MIN_SEARCH_CACHE_SIZE, budget / bytesPerEntry);

    final long entries = Math.max(0L, budget - othersPlan) / bytesPerEntry;
    // A few slots are no cache: direct-mapped by id, each id of a range far larger than them evicts the one it shares its slot
    // with on every search, which costs a write per miss and saves next to no page read
    return entries < MIN_SEARCH_CACHE_SIZE ? 0L : entries;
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
    for (final Index index : getDatabase().getSchema().getIndexes())
      if (index instanceof LSMVectorIndex owner) {
        final FlatVectorCache vectors = owner.searchVectorCache;
        if (vectors != null)
          planned += vectors.capacity() * FlatVectorCache.bytesPerVector(vectors.dimensions());
        final BinaryCodeCache codes = owner.searchBinaryCodes;
        if (codes != null)
          planned += codes.capacity() * BinaryCodeCache.bytesPerCode(owner.metadata.dimensions);
      }
    return planned;
  }

  /**
   * The heap the caches of the graph builds running on the database's vector indexes plan on (issue #12544), see
   * {@link #graphBuildCachePlannedBytes(int, int, int)}: the database's {@link VectorGraphBuildCacheLedger}, which still
   * counts the build of an index a schema reload has replaced.
   *
   * @param includingThis whether the build of this index is charged too: never when this index is the one sizing a build, since
   *                      a build must not charge itself
   *
   * @return the bytes, 0 when no build runs
   */
  long graphBuildCachesPlannedBytes(final boolean includingThis) {
    final long all = graphBuildCacheLedger().bytes();
    return includingThis ? all : Math.max(0L, all - graphBuildCachePlannedBytes);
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
    return Math.max(0L, availableHeap - searchCachesPlannedBytes() - graphBuildCachesPlannedBytes(false));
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
   * @param idRange         the vector ids to hold, at least {@code MIN_SEARCH_CACHE_SIZE}
   * @param affordable      the entries the budget affords, 0 when it affords none (issue #12391) and otherwise at least
   *                        {@code MIN_SEARCH_CACHE_SIZE}, and at most what the cache can hold
   * @param currentCapacity capacity of the cache the index holds, 0 for none
   *
   * @return the number of entries to hold
   */
  static int searchCacheCapacity(final long idRange, final long affordable, final int currentCapacity) {
    if (currentCapacity >= idRange)
      return currentCapacity;
    final long roundUp = Long.highestOneBit(idRange - 1) << 1;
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
        final int configured = mutable.getDatabase().getConfiguration()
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
   * Call this wherever {@link #graphIndex} stops pointing at the graph the pool was populated for. Nulling or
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
  private void releasePooledSearchers() {
    final GraphSearcherPool searchers = searcherPool;
    if (searchers != null)
      searchers.clear();
  }

  /**
   * Epoch used to decide whether a pooled searcher (and the graph view it holds) is still valid. It must change on
   * anything that can alter what a search would see: a graph rebuild swaps {@link #graphIndex} and advances
   * {@link #rebuildSnapshotGeneration}, and every insert/update/delete bumps {@link #mutationsSinceSerialize}.
   * <p>
   * The value never repeats. That matters because graph identity is not a sufficient guard on its own: the
   * live-builder path keeps serving searches from the same graph instance while it grows, so the epoch is the only
   * thing that can tell a pooled view its contents moved underneath it.
   */
  private long searcherPoolEpoch() {
    // The mutation counter alone cannot carry this: a rebuild subtracts back exactly what it absorbed
    // (mutationsAtBuildStart), so a settled index reads the same value after every rebuild and an epoch taken from it
    // repeats. Pairing it with the rebuild generation, which only ever increases, makes the epoch strictly monotonic
    // across both kinds of event. The generation occupies the high bits so ordinary mutations still move the low ones.
    return (rebuildSnapshotGeneration << 32) | (mutationsSinceSerialize.get() & 0xFFFFFFFFL);
  }

  /**
   * Get the mutations before rebuild threshold from configuration (per-index metadata or global default).
   *
   * @return Number of mutations before rebuilding graph index
   */
  private int getMutationsBeforeRebuild() {
    if (metadata != null && metadata.mutationsBeforeRebuild > 0) {
      return metadata.mutationsBeforeRebuild;
    }
    return mutable.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD);
  }

  /**
   * Threshold actually used to decide whether the graph should be rebuilt.
   * <p>
   * A rebuild always re-indexes the whole graph, so triggering one every fixed number of mutations means
   * spending O(index size) to absorb a handful of vectors: at 200K vectors the engine rebuilds a 200K-node graph
   * for every 100 inserts, which is the escalating GC and CPU load reported in issue #5391 and makes bulk
   * ingestion quadratic. Scaling the threshold with the current graph size amortizes rebuilds geometrically
   * (a constant number of full rebuilds per doubling), while pending vectors stay exactly searchable through the
   * delta buffer in the meantime. The result is capped so the delta buffer's RAM stays bounded.
   *
   * @return Number of pending mutations that trigger a graph rebuild
   */
  private int getEffectiveMutationsBeforeRebuild() {
    final ImmutableGraphIndex graph = this.graphIndex;
    final int absolute = getMutationsBeforeRebuild();
    if (graph == null)
      return absolute;

    final ContextConfiguration configuration = mutable.getDatabase().getConfiguration();
    return computeRebuildThreshold(absolute, graph.size(),
        configuration.getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO),
        configuration.getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_MAX_PENDING_MUTATIONS));
  }

  /**
   * The arithmetic of {@link #getEffectiveMutationsBeforeRebuild()}, as a pure function of its four inputs.
   * <p>
   * Extracted so the shape of the threshold across graph sizes no engine test can build - a million vectors, ten
   * million - can be asserted directly instead of inferred (issue #6797). The behaviour is unchanged: the
   * ratio-derived term is capped by {@code maxPending} and the absolute floor is applied last, so an explicit
   * {@code mutationsBeforeRebuild} above the ceiling still wins.
   *
   * @param absolute   the absolute {@code mutationsBeforeRebuild} floor
   * @param graphSize  number of nodes in the graph the rebuild would re-index
   * @param ratio      fraction of {@code graphSize} that may accumulate as pending mutations, 0 to disable scaling
   * @param maxPending ceiling on the ratio-derived term, 0 for no ceiling
   *
   * @return number of pending mutations that trigger a graph rebuild
   */
  static int computeRebuildThreshold(final int absolute, final long graphSize, final float ratio, final int maxPending) {
    if (ratio <= 0f)
      return absolute;

    final long scaled = (long) (graphSize * (double) ratio);
    final long capped = maxPending > 0 ? Math.min(scaled, maxPending) : scaled;
    return (int) Math.max(absolute, capped);
  }

  /**
   * Records what one graph walk actually cost, in nodes whose similarity it computed.
   * <p>
   * This is the denominator {@link #deltaScanBudget()} measures the brute-force delta scan against, and it is
   * taken from JVector's own {@code visitedCount} rather than estimated from {@code efSearch}, {@code
   * maxConnections} and the graph size: the beam is chosen adaptively per query, a {@code Bits} filter can make a
   * walk visit far more nodes than the beam suggests, and a degraded graph can make it visit far fewer. Only the
   * measurement knows.
   * <p>
   * Smoothed as an exponential moving average with a weight of 1/4 on the new sample, so a single unusually wide
   * or narrow query cannot move the rebuild policy on its own, and kept in a plain volatile int rather than an
   * atomic: this is on the hot path of every search, samples are all of the same order, and a lost update under
   * concurrency costs nothing but a slightly staler average.
   *
   * The unit is node visits, not nanoseconds, and it is compared against a buffered-vector count that is also a
   * node visit - which is what makes the two comparable at all. It is not a perfect exchange rate: a visit on the
   * PQ-scored approximate path is cheaper than the exact compare a buffered vector costs, so a query mix that
   * includes that path raises this average relative to the wall-clock it stands for and leaves the budget more
   * generous than the ratio literally asks for. That is the side to err on - a too-generous budget only leaves
   * the engine nearer the behaviour it had before this policy existed, whereas a too-tight one would spend
   * rebuild CPU nobody asked for - and {@code maxDeltaScanRatio} is there to move it either way.
   *
   * @param visited number of nodes the walk scored, from {@link SearchResult#getVisitedCount()}
   */
  private void recordGraphWalkCost(final int visited) {
    if (visited <= 0)
      return;
    final int previous = graphWalkVisited;
    // Integer division, deliberately: a sample within three visits of the current average truncates to no change
    // at all. That is a feature at this resolution - the average is a denominator for a rebuild decision, not a
    // measurement anyone reads - and it keeps the whole update to one add, one subtract and one shift on a path
    // every query takes. A float would track those last three visits and buy nothing with them.
    graphWalkVisited = previous <= 0 ? visited : previous + (visited - previous) / 4;
  }

  /**
   * The largest delta buffer a query is willing to scan before a rebuild is triggered to drain it, or
   * {@link Integer#MAX_VALUE} when the policy is disabled or has nothing measured to work from (issue #6797).
   * <p>
   * <b>Why a second trigger at all.</b> Every other rebuild trigger is denominated in mutations, and no number of
   * mutations bounds what a query pays. The delta buffer is answered by a linear scan, so its cost is
   * {@code O(buffer)}; the graph walk it supplements is {@code O(log corpus)}. {@code rebuildGraphRatio} makes the
   * buffer a fixed <em>fraction of the corpus</em>, which is asymptotically the wrong shape - 20% of the corpus
   * scanned linearly dominates a logarithmic walk at every scale - and {@code maxPendingMutations} caps it at a
   * fixed count, which stops scaling entirely (at the defaults, from 250,000 vectors upward the same absolute scan
   * cost lands on an index of any size). Measured at that cap on a 200,000-vector index, the scan was roughly four
   * fifths of query time.
   * <p>
   * <b>Why it does not simply cost bulk ingest more rebuilds.</b> The two goals genuinely conflict - a full rebuild
   * is {@code O(corpus)}, so bounding the buffer by a constant makes ingestion quadratic, which is exactly what
   * {@code rebuildGraphRatio} exists to prevent - and no single threshold can serve both. What breaks the tie is
   * that only one of the two workloads is paying: this budget is evaluated on the search path, against a walk cost
   * that only searches produce. An ingest-only workload never reaches it and keeps the geometric amortization
   * untouched; a query-heavy workload trades rebuild CPU it has to spare for the latency it is actually losing.
   * The floor applied on top is the <em>absolute</em> {@code mutationsBeforeRebuild}, deliberately, and not the
   * ratio-scaled {@link #getEffectiveMutationsBeforeRebuild()} the count trigger uses. Flooring at the effective
   * threshold would make this policy inert by construction: the count trigger already fires there, so a budget
   * that could never bind below it could never fire first, and firing below it is the entire point. What the
   * absolute floor buys is the guarantee that no configuration of this setting rebuilds more eagerly than
   * {@code mutationsBeforeRebuild} already permits, which is the promise an operator tuning that knob is owed.
   * <p>
   * <b>One workload it cannot see.</b> The issue #6502 and #6514 pre-filter plans answer a narrow allow-list by
   * scanning it directly and return without walking the graph at all, so they produce no {@code visitedCount} to
   * feed {@link #recordGraphWalkCost(int)}. An index queried <em>only</em> that way therefore keeps a
   * {@link Integer#MAX_VALUE} budget and this policy stays inert for it, however long its delta buffer gets. That
   * is deliberate rather than an oversight: the budget's whole claim is that the scan is measured against a walk
   * this index actually performs, and there is no walk on that path to measure it against. Inventing a
   * denominator from {@code efSearch} and the corpus size is exactly the assumed-not-measured estimate this
   * design rejects. Such a workload still has the count thresholds, and its pre-filter scan is bounded by the
   * allow-list rather than by the corpus.
   *
   * @return buffered-vector count at which the scan is judged to have outgrown the walk
   */
  private int deltaScanBudget() {
    return deltaScanBudget(maxDeltaScanRatio());
  }

  private int deltaScanBudget(final float ratio) {
    if (ratio <= 0f)
      return Integer.MAX_VALUE;

    final int walkCost = graphWalkVisited;
    if (walkCost <= 0)
      // Nothing measured yet: no search has walked this graph, so there is no query latency to protect.
      return Integer.MAX_VALUE;

    final long budget = (long) Math.max(1.0d, walkCost * (double) ratio);
    return (int) Math.min(Integer.MAX_VALUE, Math.max(getMutationsBeforeRebuild(), budget));
  }

  private float maxDeltaScanRatio() {
    return mutable.getDatabase().getConfiguration()
        .getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO);
  }

  /**
   * Whether the delta buffer has outgrown {@link #deltaScanBudget()} <em>and</em> the scans have paid for the
   * rebuild that would drain it. Split out so the search path and the inactivity timer decide it identically: it
   * would be odd for a search to judge the scan too expensive and the timer, looking at the same buffer with the
   * machine idle, to decline.
   */
  private boolean deltaScanOverBudget() {
    // Buffer size first, before the setting is read: this runs on the search path of every query whose pending
    // mutations have not reached the count threshold, and an empty buffer - the state an index spends most of its
    // life in - can be answered with one field read and no configuration lookup at all.
    final int buffered = deltaVectors.size();
    if (buffered <= 0)
      return false;

    final float ratio = maxDeltaScanRatio();
    if (buffered < deltaScanBudget(ratio))
      return false;

    final ImmutableGraphIndex graph = this.graphIndex;
    return graph != null
        && deltaScanPaysForARebuild(deltaScanWorkSinceRebuild.get(), deltaScanWorkTarget(graph.size(), ratio));
  }

  /**
   * The second half of the trigger, and the one that keeps it honest.
   * <p>
   * {@link #deltaScanBudget()} says the scan has outgrown the walk. It is denominated in the cost of ONE query
   * and knows nothing about what draining the buffer costs, so on its own it would ask for a rebuild the moment
   * the buffer refilled - seconds after a rebuild that took minutes on a large index, and again after that,
   * turning a background thread into a permanently busy one. That would be a worse problem than the one being
   * fixed.
   * <p>
   * What decides it instead is the amortized argument, in the one currency both sides can be counted in:
   * similarity computations. The scan work already spent since the last rebuild is measured
   * ({@code deltaScanWorkSinceRebuild}); what a rebuild will cost is estimated from the graph. A rebuild is
   * triggered only once the first has reached the second - so the extra rebuild CPU this policy can introduce is
   * bounded by the query CPU it removes, whatever the budget or the ingest rate. It also needs no clock and no
   * arbitrary duty-cycle constant, and self-tunes in both directions at once: a bigger index makes the rebuild
   * side larger, and a busier query load makes the scan side fill faster.
   * <p>
   * The two conditions are complementary, and each blocks a case the other admits: a 50-entry buffer scanned a
   * million times satisfies this one and buys nothing, which the budget rejects; a buffer far over the budget on
   * an index nobody is querying satisfies that one and is not worth a rebuild, which this rejects.
   *
   * @param scanWorkSinceRebuild similarity computations the delta scan has performed since the last build
   * @param rebuildWork          similarity computations the next build is expected to perform
   */
  static boolean deltaScanPaysForARebuild(final long scanWorkSinceRebuild, final long rebuildWork) {
    return scanWorkSinceRebuild >= rebuildWork;
  }

  /**
   * Order-of-magnitude estimate of the similarity computations a from-scratch build of a graph this size will
   * perform: one beam search per node, at the construction beam width. The real figure is a few times higher -
   * JVector's diversity pruning compares each node's candidate neighbours against each other on top of the
   * search - and deliberately not modelled, because this feeds a policy rather than a report and the factor it
   * is off by is exactly what {@code ratio} is there to absorb. Erring low makes the amortization guard slightly
   * more willing to rebuild than a perfect estimate would.
   * <p>
   * {@code maxDeltaScanRatio} scales this as well as the per-query budget, so the setting reads the same way on
   * both halves of the trigger: raising it makes the engine more tolerant of the scan and rebuild less often,
   * lowering it does the opposite.
   */
  private long estimateRebuildWork(final int graphSize) {
    return (long) Math.max(0, graphSize) * Math.max(1, metadata.beamWidth);
  }

  /**
   * {@link #estimateRebuildWork(int)} scaled by {@code maxDeltaScanRatio}: the number the accumulated scan work is
   * actually compared against, so the setting reads the same way on both halves of the trigger - raising it makes
   * the engine more tolerant of the scan and rebuild less often, lowering it does the opposite.
   * <p>
   * Kept apart from the estimate rather than folded into it so that neither number lies. {@code getStats()}
   * reports both, and an operator reading {@code estimatedRebuildWork} to answer "how expensive is my next
   * rebuild" gets an answer that depends on the graph alone - not one that moves when a latency-tuning knob does,
   * which would make two databases differing only in {@code maxDeltaScanRatio} appear to have differently
   * expensive rebuilds.
   */
  private long deltaScanWorkTarget(final int graphSize, final float ratio) {
    return (long) Math.min(Long.MAX_VALUE, (double) estimateRebuildWork(graphSize) * Math.max(0f, ratio));
  }

  /**
   * Visible for tests: the amortization counter, without the manifest read {@link #getStats()} performs. A test
   * that has to poll this after every query in a loop cannot afford the full snapshot.
   */
  long deltaScanWorkForTest() {
    return deltaScanWorkSinceRebuild.get();
  }

  /**
   * Test-only hook: saturates the JVM-wide {@link #REBUILD_SEMAPHORE} so that any async graph rebuild dispatched
   * afterwards parks in {@link #startAsyncGraphRebuild()} before it touches anything, letting a test assert on the
   * state a search left behind - {@code deltaVectorsCount}, {@code mutationsSinceRebuild}, {@code graphState},
   * {@code graphRebuildCount} - instead of racing the rebuild that consumes it.
   * <p>
   * <b>A query that has to BUILD a graph does now take a permit</b> ({@code buildGraphFromScratchUnderRebuildPermit},
   * issue #7814), so holding the permits parks such a query for up to
   * {@code VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS}. Every caller below is a test of a REUSE path, where the search
   * publishes a persisted graph rather than building one and takes no permit; a test that means to observe a
   * from-scratch build must release the permits before it searches, or hold them precisely to observe that the
   * build queues.
   * <p>
   * Must be paired with {@link #releaseAllRebuildPermitsForTest()} in a {@code finally} block: the permits are
   * JVM-wide, so a leaked acquisition starves every later vector rebuild in the same JVM. Blocks until the permits
   * are free, which is deliberate - an earlier test's rebuild still holding one is exactly the convoy the caller
   * needs to be out of before it can observe anything stable.
   * <p>
   * Assumes the sequential, single-JVM run this module's tests get today ({@code forkCount=1}, no parallel
   * classes), same as {@code GraphAnalyticalView.acquireAllBuildPermitsForTest()}. Two callers under a parallel
   * Surefire would serialize on the semaphore rather than deadlock, but the second would then be observing a
   * window the first had already let a rebuild run in, so the guarantee this hook exists to give would be gone.
   */
  static void acquireAllRebuildPermitsForTest() {
    REBUILD_SEMAPHORE.acquireUninterruptibly(MAX_CONCURRENT_REBUILDS);
  }

  /** Test-only hook: releases the permits taken by {@link #acquireAllRebuildPermitsForTest()}. */
  static void releaseAllRebuildPermitsForTest() {
    REBUILD_SEMAPHORE.release(MAX_CONCURRENT_REBUILDS);
  }

  /**
   * Test-only hook: whether {@link #graphBuildLock} is currently held by anyone.
   * <p>
   * Pins the ordering invariant issue #7814 rests on. A rebuild permit is taken BEFORE this lock everywhere in
   * this class, never after, because {@link #startAsyncGraphRebuild()}'s thread holds the permit while it waits
   * for this lock - so a search that waited for a permit while holding it would deadlock the pair until the
   * permit timeout expired ten minutes later. Nothing in the type system says so, and the failure is a stall
   * rather than an exception, so a test asserts it directly: while a search is parked on the permit, this must
   * answer {@code false}.
   * <p>
   * {@link ReentrantLock#isLocked()}, so this answers for ANY holder rather than for the calling thread. That is
   * what the assertion above wants - nobody at all may hold it while a search waits - and is worth knowing before
   * reusing this for a question about ownership, which it cannot answer.
   */
  boolean graphBuildLockHeldForTest() {
    return graphBuildLock.isLocked();
  }

  /**
   * Test-only hook: whether {@link #ensureGraphAvailable(WorkGuard)} still has work to do, i.e. whether the next search of
   * any kind goes back to the persisted graph or to a build instead of answering from the delta buffer (issue #11497).
   */
  boolean graphNotYetMaterialisedForTest() {
    return graphNotYetMaterialised();
  }

  /**
   * Test-only hook: pins the heap figures the heap gate of a search-decided build reads ({@link #fitSearchBuildToHeap(int)},
   * issue #11497), so a test can make that gate refuse, or cut the build cache, through a real search without filling a
   * real heap. A negative figure goes back to the live reading.
   *
   * @param availableHeap         what {@link VectorHeapBudget#availableHeapBytes()} answers for the gate
   * @param reclaimableCacheBytes what the page read cache answers for the gate as the bytes it could give up
   */
  void pinSearchBuildHeapReadingForTest(final long availableHeap, final long reclaimableCacheBytes) {
    pinnedAvailableHeapForTest = availableHeap;
    pinnedReclaimableCacheForTest = reclaimableCacheBytes;
  }

  /** Charges one query's brute-force scan of {@code scanned} buffered vectors to the amortization window. */
  private void recordDeltaScanWork(final int scanned) {
    if (scanned > 0)
      deltaScanWorkSinceRebuild.addAndGet(scanned);
  }

  /**
   * Get the inactivity rebuild timeout from configuration (per-index metadata or global default).
   *
   * @return Inactivity timeout in milliseconds, or 0 if disabled
   */
  private int getInactivityRebuildTimeoutMs() {
    if (metadata != null && metadata.inactivityRebuildTimeoutMs >= 0)
      return metadata.inactivityRebuildTimeoutMs;
    return mutable.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS);
  }

  /**
   * Decide whether the inactivity rebuild timer should actually rebuild the graph.
   * <p>
   * A rebuild is only expensive - O(current graph size) - once the graph has grown past
   * {@link #ASYNC_REBUILD_MIN_GRAPH_SIZE}. The timer used to rebuild on {@code pending > 0} alone regardless
   * of graph size, so a single insert into a large settled index cost a full O(N) rebuild on the next quiet
   * period (issue #6496). The fix is not to gate small graphs too - that would defer a rebuild that was never
   * expensive to begin with, taking away the guarantee that a handful of buffered vectors get flushed out of
   * the linear-scan delta buffer promptly - but to apply the same threshold the search path uses, and only
   * where it is a matter of cost: once the graph is large enough that a rebuild is no longer free.
   * <p>
   * The two paths now deliberately differ on a small graph (issue #12342). The timer rebuilds it on any pending
   * mutation, because it runs after a quiet period and off the search thread, so the build delays no query. The
   * search path does not: {@link #rebuildGraphBeforeSearch()} rebuilds a resident small graph only once the
   * mutation threshold is reached ({@link #smallGraphRebuildIsDue()}), because the build runs on the calling
   * thread under {@link #graphBuildLock} and a rebuild per search after every write made every other search of
   * the bucket queue behind it, while the new vectors are searched exactly through the delta buffer anyway.
   * <p>
   * "How large is the graph" is asked through {@link #inactivityRebuildScopeSize()} rather than off
   * {@link #graphIndex} directly, because on this path a null graph does not mean what it means on the search
   * path (issue #6798).
   *
   * Package-private so a test can put the index into a given state and ask the timer's question directly. Driving
   * it through a real timer instead would have to race the search path, which evaluates the same condition on
   * every query and would usually get there first (issue #6797).
   *
   * @return {@code true} when pending mutations justify (or exceed) a rebuild
   */
  boolean inactivityRebuildIsWorthIt() {
    final int pending = mutationsSinceSerialize.get();
    if (pending <= 0)
      return false;

    if (inactivityRebuildScopeSize() < ASYNC_REBUILD_MIN_GRAPH_SIZE)
      // Small graph (or none yet): a rebuild is cheap regardless of how many mutations are pending, and it runs
      // here, after a quiet period, not on a search thread (the search path waits for the mutation threshold,
      // see smallGraphRebuildIsDue()). Any pending mutation is worth flushing promptly.
      return true;

    final int threshold = getEffectiveMutationsBeforeRebuild();
    // Rebuild once the mutation-driven threshold is reached...
    if (pending >= threshold)
      return true;

    // ...or when the buffer those mutations left behind has outgrown what a query can afford to scan
    // (issue #6797). A quiet period is the best possible moment to pay for that rebuild, and the two policies
    // have to agree: it would be odd for the search path to judge the scan too expensive and the timer, looking
    // at the same buffer with the machine idle, to decline.
    if (deltaScanOverBudget())
      return true;

    // ...or when enough of it has accumulated to justify a full rebuild.
    // The floor prevents a single insert from triggering a full O(N) rebuild
    // on every quiet period while still eventually absorbing a trickle of writes.
    final int floor = Math.max(threshold / 10, 1);
    return pending >= floor;
  }

  /**
   * How many vectors a rebuild triggered by the inactivity timer would actually have to cover - which is the
   * question both {@link #inactivityRebuildIsWorthIt()} and the timer task's sync/async arm choice are really
   * asking when they compare against {@link #ASYNC_REBUILD_MIN_GRAPH_SIZE}.
   * <p>
   * They used to ask it of {@link #graphIndex} alone, and {@code graphIndex == null} counted as "small". Null
   * carries three meanings, though, and only two of them are small (issue #6798):
   * <ol>
   *   <li>no graph has ever been built for this index - a first build, which must run whatever it costs, since
   *       nothing else will ever produce a graph;</li>
   *   <li>a graph was built and is genuinely tiny (or emptied out by deletions) - cheap by definition;</li>
   *   <li><b>a large graph is fully persisted and this session has simply never loaded it</b>, because the load
   *       is lazy on the first search and this session has not searched.</li>
   * </ol>
   * The third is the ordinary shape of a loader process - open, write, go quiet - and it was being read as the
   * first two: the mutation threshold was skipped entirely and one insert rebuilt every vector in the index,
   * synchronously, on the timer thread. It is the same conflation issue #6772 fixed for a session that searches;
   * that fix works by loading the persisted graph inside {@link #ensureGraphAvailable()}, which the timer never
   * calls, so it does not reach here.
   * <p>
   * The answer for that third case is the <b>live</b> vector count rather than the persisted graph's node count,
   * because {@link #buildGraphFromScratch()} covers the live set, not the graph it replaces - so the live count
   * is the direct measure of the cost being gated, where a graph size is only ever a proxy for it. It also gives
   * the right answer where the two diverge: a large persisted graph whose vectors have since been deleted really
   * is cheap to rebuild, and gets flushed promptly like any other small index.
   * <p>
   * Deliberately confined to the case {@link #graphNotYetMaterialised()} identifies - this session has not yet
   * resolved what is on disk - so that everything downstream of a resolution keeps answering exactly as before,
   * including the window inside {@code buildGraphFromScratchExclusively()} where a rebuild nulls the resident
   * graph before publishing its replacement. {@link #rebuildGraphBeforeSearch()} is left reading
   * {@link #graphIndex} directly for a related reason: {@link #ensureGraphAvailable()} always runs immediately
   * before it, so a null there really is case 1 or 2, and routing a search down the large-graph arm would hand
   * it the async rebuild and an empty result set instead of a slow but correct one.
   *
   * @return the number of vectors a rebuild would build over, or 0 when that is a first build
   */
  private int inactivityRebuildScopeSize() {
    final ImmutableGraphIndex resident = this.graphIndex;
    if (resident != null)
      return resident.size();

    if (!graphNotYetMaterialised())
      // Already resolved: nothing is on disk that this session has not accounted for, so a null graph here is a
      // first build or an emptied index, and both are cheap.
      return 0;

    final LSMVectorIndexGraphFile gf = graphFile;
    if (gf == null || !gf.hasPersistedGraph())
      return 0; // Case 1: no graph anywhere. A first build must not be gated - see the javadoc above.

    // Case 3. size(), not getActiveCount(): the two agree on this backend - markDeleted() drops the location and
    // keeps only the id in the tombstone set, so a resident location IS a live vector, the same equivalence
    // estimatePagesForLiveSet() relies on - but size() is O(1) where getActiveCount() popcounts every allocated
    // chunk. That matters here specifically: inactivityRebuildIsWorthIt() runs from scheduleInactivityRebuild(),
    // which put() calls after EVERY single insert, and graphNotYetMaterialised() stays true for a whole
    // ingest-then-idle load - so a per-chunk scan here would make an O(N) load O(N^2), on exactly the workload
    // this fix exists to protect, and would do it inside the instance monitor every other insert serializes on.
    // The location index is already materialised: this is only reached with pending mutations, and recording
    // those materialised it.
    return vectorIndex().size();
  }

  /**
   * {@inheritDoc}
   * <p>
   * On this index the maintenance in question is the speculative graph rebuild the inactivity timer starts
   * (issue #7357). That rebuild is triggered by the index going quiet, which during a bulk load means nothing:
   * a loader stalls for an index compaction, a page-flush burst or a long GC, and any of those outlast the
   * window. The rebuild that starts then covers the corpus loaded SO FAR, takes minutes on a large one, and is
   * already stale when it lands, so the next quiet moment starts another over a larger set. The reporter's load
   * paid {@code build(1M) + build(1.6M) + build(2.6M) + build(4.2M)} and had not finished after six and a half
   * hours; the same load with no vector index took twenty-six minutes.
   * <p>
   * Writes are unaffected: they keep going into the delta buffer and stay searchable through the delta scan
   * exactly as they do between two rebuilds at any other time. Only the speculative rebuild waits.
   */
  @Override
  public void suspendBackgroundMaintenance() {
    backgroundMaintenanceSuspensions.incrementAndGet();
  }

  /**
   * {@inheritDoc}
   * <p>
   * Arms the inactivity timer again as the last suspension lifts, so the one rebuild the whole load is worth
   * starts as soon as the index is genuinely quiet rather than waiting for another write that may never come.
   */
  @Override
  public void resumeBackgroundMaintenance() {
    final int before = backgroundMaintenanceSuspensions.getAndUpdate(current -> current > 0 ? current - 1 : 0);

    // Only the call that lifts the LAST suspension arms anything. The two other cases return without touching the
    // timer, and the first of them is why this reads the count BEFORE the decrement rather than after (PR #7360
    // review): an unpaired resume must be a true no-op, and arming here would reset lastMutationNanos and so push
    // the inactivity deadline out by a whole window - a side effect the javadoc promises this does not have.
    if (before != 1)
      return;

    // The window starts now: what the load left behind is exactly what a rebuild should cover, and the timer is
    // measuring quiet from the last write, which may be some way back.
    if (mutationsSinceSerialize.get() > 0)
      scheduleInactivityRebuild();
  }

  /**
   * Records a mutation against the inactivity rebuild window (issue #3737), arming the timer if it is not already.
   * Called after each mutation.
   * <p>
   * The window is measured from {@link #lastMutationNanos} rather than by rescheduling the task, so this costs one
   * volatile store on the write path and touches the timer only when nothing is armed - see that field for why the
   * difference matters at ingest scale (issue #7357). The gate that decides whether a rebuild is worth running at
   * all has moved to the moment the task fires for the same reason: asked here it ran once per written record,
   * asked there it runs once per quiet period, and the answer that counts is the one at fire time anyway.
   * <p>
   * When the task fires it triggers a rebuild for any pending mutation count on a small graph, or once pending
   * mutations reach {@link #inactivityRebuildIsWorthIt() a threshold-derived floor} on a large one (issue #6496) -
   * see that method for why the two cases are treated differently.
   */
  private void scheduleInactivityRebuild() {
    lastMutationNanos = System.nanoTime();
    if (inactivityRebuildTask == null)
      armInactivityRebuild(getInactivityRebuildTimeoutMs());
  }

  /**
   * Arms the inactivity rebuild task to fire in {@code delayMs}, unless one is already armed.
   *
   * @param delayMs delay in milliseconds; a non-positive value means the feature is disabled and arms nothing
   */
  private synchronized void armInactivityRebuild(final long delayMs) {
    if (inactivityRebuildTask != null)
      return; // Already armed: it re-arms itself for the remainder if it fires early

    if (!isValid())
      return; // Index closed or dropped - no point scheduling

    if (superseded)
      return; // Retired by a schema reload: a write landing here after the swap must not arm it again (issue #8310)

    if (delayMs <= 0)
      return; // Disabled

    final TimerTask task = new TimerTask() {
      @Override
      public void run() {
        try {
          runInactivityRebuild(this);
        } catch (final Throwable e) {
          // Throwable, not just Exception|AssertionError: an OutOfMemoryError from a rebuild that no longer fits
          // (issue #6503) is an Error too. AssertionError already mattered here because JVector validates with
          // `assert`, so a build over an index whose vectors can no longer be read (a closing database, say)
          // throws one straight through - either way, letting it escape kills this index's own TimerThread, and
          // every inactivity rebuild after it silently stops firing until the database is reopened.
          LogManager.instance().log(this, Level.WARNING,
              "Error during inactivity rebuild for index %s: %s", indexName, e.getMessage());
        }
      }
    };

    inactivityRebuildTask = task;

    if (inactivityTimer == null)
      inactivityTimer = new Timer("VectorIndex-InactivityTimer-" + indexName, true);
    inactivityTimer.schedule(task, delayMs);
  }

  /**
   * Clears {@code task} as the armed one, so the index is free to arm another. A no-op when a later task has
   * already replaced it, which is what makes a task cancelled by {@link #cancelInactivityRebuildTimer()} and
   * running anyway unable to disarm its successor.
   *
   * @param task the task that is standing down
   */
  private synchronized void disarmInactivityRebuild(final TimerTask task) {
    if (inactivityRebuildTask == task)
      inactivityRebuildTask = null;
  }

  /**
   * The inactivity rebuild task's body, running on the shared timer thread.
   *
   * @param self the task that fired, so it can stand down before deciding whether to arm a successor
   */
  private void runInactivityRebuild(final TimerTask self) {
    final int timeoutMs = getInactivityRebuildTimeoutMs();

    // Spent from here on, whatever this call decides: every arm below goes through armInactivityRebuild(), which
    // declines while a task is still armed.
    disarmInactivityRebuild(self);

    if (timeoutMs <= 0)
      return; // Disabled since this task was armed

    if (superseded)
      return; // Retired by a schema reload while this task was already running: cancel() cannot stop it (issue #8310)

    // The deadline is read here, not enforced by the scheduling: a write that landed after this task was armed
    // moved it, and the remaining wait is what is left of the window from that write (issue #7357).
    final long quietMs = (System.nanoTime() - lastMutationNanos) / 1_000_000L;
    if (quietMs < timeoutMs) {
      armInactivityRebuild(timeoutMs - quietMs);
      return;
    }

    // A bulk load is open on this index, so the quiet window means nothing: a loader pauses for a compaction, a
    // page-flush burst or a long GC, and reading that as "the load is over" is what made an inactivity rebuild
    // start over a partial corpus and then be superseded by the next one, over and over, for a load that never
    // completed (issue #7357). Keep waiting instead; resumeBackgroundMaintenance() arms this again at the end.
    if (backgroundMaintenanceSuspensions.get() > 0) {
      armInactivityRebuild(timeoutMs);
      return;
    }

    // Only rebuild if there are enough pending mutations to justify a full O(N) rebuild (issue #6496). Staying
    // disarmed on a "no" is deliberate: nothing about the answer changes until the next mutation, and that
    // mutation arms this again.
    if (!inactivityRebuildIsWorthIt())
      return;

    LogManager.instance().log(this, Level.INFO,
        "Inactivity timeout expired (%d ms), triggering graph rebuild for %d pending mutations (index: %s)",
        timeoutMs, mutationsSinceSerialize.get(), indexName);

    // Asked again rather than reusing what inactivityRebuildIsWorthIt() just computed: the two questions
    // are "is a rebuild worth it" and "which arm", and answering the second from a value read before the
    // first would pin the arm to a graph size that a concurrent rebuild may already have moved on from.
    // O(1) either way - see inactivityRebuildScopeSize() on why it does not walk anything.
    if (inactivityRebuildScopeSize() >= ASYNC_REBUILD_MIN_GRAPH_SIZE) {
      // Large graph: async rebuild (semaphore acquired inside the async thread).
      // Asked through inactivityRebuildScopeSize() so a large graph this session has never loaded takes
      // this arm rather than the synchronous one below (issue #6798) - the timer thread is shared with
      // every other index's inactivity task, and a full O(N) build on it stalls all of them.
      startAsyncGraphRebuild();
    } else {
      // Small graph: synchronous rebuild on the timer thread.
      // Use tryAcquire to avoid blocking the timer thread indefinitely.
      // If another rebuild holds the permit, re-arm the timer so this index
      // retries at the next interval rather than staying stuck with pending mutations.
      if (REBUILD_SEMAPHORE.tryAcquire()) {
        try {
          // Asked again right before the build, not only at the top: a retirement landing in between would
          // otherwise still pay for one full build on the retired instance (issue #8310). What is left after this
          // read is the same case as a build already running when the retirement arrives - bounded and finished.
          if (!superseded)
            buildGraphFromScratch();
        } finally {
          REBUILD_SEMAPHORE.release();
        }
      } else {
        LogManager.instance().log(this, Level.FINE,
            "Skipping inactivity rebuild for index %s: another rebuild is already in progress, will retry in %d ms",
            indexName, timeoutMs);
        armInactivityRebuild(timeoutMs);
      }
    }
  }

  /**
   * Cancel the inactivity rebuild timer if one is scheduled.
   */
  private synchronized void cancelInactivityRebuildTimer() {
    final TimerTask task = inactivityRebuildTask;
    if (task != null) {
      task.cancel();
      inactivityRebuildTask = null;
    }
    final Timer timer = inactivityTimer;
    if (timer != null) {
      timer.cancel();
      inactivityTimer = null;
    }
  }

  /**
   * Refuses to answer a search or a count on an instance a drop or a {@code REBUILD INDEX} has retired. Its locations and
   * graph were released with it, so every read answered as if the index were empty - 0 rows, 0 entries - which a caller
   * cannot tell from a real empty answer, while the {@link TypeIndex} over it and an {@code LSMTreeIndex} bucket refuse: the
   * caller has to fetch the index again by name (issue #10897). {@link #getStats()} is not guarded: it describes this
   * instance, and the close-time diagnostics it carries are read after the instance was released. A superseded instance (a
   * schema reload published its successor) stays valid on purpose, so a query that resolved it before the swap still
   * completes.
   */
  private void checkIsValid() {
    if (!valid)
      throw new StaleIndexException("Index '" + indexName + "' is not valid. Probably has been drop or rebuilt");
  }
}
