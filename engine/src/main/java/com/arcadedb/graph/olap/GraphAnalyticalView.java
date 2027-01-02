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
package com.arcadedb.graph.olap;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeWeight;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.NeighborView;
import com.arcadedb.graph.NodeEdgeWeights;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.IntHashSet;

import java.lang.ref.SoftReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * Graph Analytical View (GAV) — a synchronized, read-optimized CSR representation of the OLTP graph.
 * <p>
 * Stores one {@link CSRAdjacencyIndex} per edge type, with a per-bucket
 * {@link NodeIdMapping} across all vertex types and per-bucket {@link ColumnStore}s
 * for property access. This enables:
 * <ul>
 *   <li>Type-filtered traversal and counting via edge type selection</li>
 *   <li>Per-bucket parallelism aligned with ArcadeDB's storage architecture</li>
 *   <li>Columnar property access (dictionary-encoded strings, null bitmaps)</li>
 *   <li>Optional auto-update on transaction commit</li>
 * </ul>
 * <p>
 * <b>Neighbor order is unrelated to OLTP order.</b> {@link #getVertices}, {@link #getNeighborView} and
 * {@link #scanNeighbors} always return a node's neighbors sorted ascending by internal dense node ID -
 * further permuted by a one-time cache-locality renumbering at build time ({@code CSRBuilder}'s BFS/RCM
 * pass) - never in edge-insertion or OLTP-recency order. This holds for every vertex, promoted
 * super-node or not: it is what lets {@link #isConnectedTo}, {@link #countEdgesBetween},
 * {@link #getMeanEdgesPerConnectedPair} and triangle counting binary-search or merge-join the adjacency
 * arrays instead of scanning them. A query the planner can answer from either the OLTP edge list or a
 * ready GAV (see {@code GAVExpandAll}/{@code GAVExpandInto}) may therefore return its rows in a different
 * order depending on which path was chosen - by design, not as an artifact of the OLTP layout underneath
 * (classic or striped/promoted - see {@link com.arcadedb.graph.StripedEdgeList}). An application that
 * needs a specific result order must request it explicitly (e.g. {@code ORDER BY}) rather than relying on
 * either path's default.
 * <p>
 * Usage:
 * <pre>
 *   // Via builder (recommended)
 *   GraphAnalyticalView gav = GraphAnalyticalView.builder(database)
 *       .withVertexTypes("Person", "Company")
 *       .withEdgeTypes("FOLLOWS", "WORKS_AT")
 *       .withProperties("name", "age")
 *       .withUpdateMode(UpdateMode.SYNCHRONOUS)
 *       .build();
 *
 *   int nodeId = gav.getNodeId(vertexRID);
 *   long followsOut = gav.countEdges(nodeId, Vertex.DIRECTION.OUT, "FOLLOWS");
 *   int[] neighbors = gav.getVertices(nodeId, Vertex.DIRECTION.OUT, "FOLLOWS");
 *   Object name = gav.getProperty(nodeId, "name");
 * </pre>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class GraphAnalyticalView implements GraphTraversalProvider {

  /** Maximum number of concurrent CSR builds/compactions across all databases. */
  private static final int MAX_CONCURRENT_BUILDS = Math.max(2, Runtime.getRuntime().availableProcessors());

  /**
   * The "multiplicity unknowable" answer, which the {@link com.arcadedb.graph.GraphTraversalProvider}
   * contract spells as any negative value. Still returned by {@link #getMeanEdgesPerConnectedPair}; since
   * issue #6775 an active delta overlay is no longer a reason for {@link #countEdgesBetween} to give it,
   * because a pair the overlay has deletions for is now counted exactly (see {@link #countBetweenForType}).
   */
  private static final long MULTIPLICITY_UNKNOWN = -1L;

  /** Semaphore bounding concurrent CPU-intensive build operations. */
  // Package-private so a test can hold a build back between opening its watch and starting its scan
  static final Semaphore BUILD_PERMITS = new Semaphore(MAX_CONCURRENT_BUILDS);

  /** The answer for a node with no edges of the type and direction asked for. */
  private static final int[]            EMPTY_INT          = new int[0];
  private static final NodeEdgeWeights  EMPTY_EDGE_WEIGHTS = new NodeEdgeWeights(EMPTY_INT, new double[0]);

  /** Shared executor for all GAV async builds and compactions. Uses virtual threads for lightweight scheduling. */
  private static volatile ExecutorService EXECUTOR;

  static ExecutorService getExecutor() {
    ExecutorService exec = EXECUTOR;
    if (exec == null || exec.isShutdown()) {
      synchronized (GraphAnalyticalView.class) {
        exec = EXECUTOR;
        if (exec == null || exec.isShutdown())
          EXECUTOR = exec = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("gav-worker-", 0).factory());
      }
    }
    return exec;
  }

  /**
   * Runs {@code task} on the build executor. The scan of a build reads every record of the view's types, as the view is shared by
   * all the users, while the triggers its reads fire run as the user of the calling thread, who asked for the build or committed
   * what made it necessary (see {@link CallerUser#bindTriggers}).
   */
  private void executeOnWorker(final Runnable task) {
    getExecutor().execute(CallerUser.bindTriggers((DatabaseInternal) database, task));
  }

  /** As {@link #executeOnWorker(Runnable)}, for who committed {@code cause}: the calling thread can be merging the change of another. */
  private void executeOnWorker(final TxDelta cause, final Runnable task) {
    if (cause.committer == null)
      executeOnWorker(task);
    else
      getExecutor().execute(CallerUser.bindTriggers((DatabaseInternal) database, cause.committer, task));
  }

  /**
   * Gracefully shuts down the shared async build executor. Waits up to 30 seconds
   * for in-progress builds to complete, then forcibly terminates remaining tasks.
   * Called when the last REGISTERED database instance is closed. NOTE (#4927): unlike the PageManager -
   * whose lifecycle is refcounted - this teardown deliberately stays on the ACTIVE_INSTANCES-empty
   * heuristic: the executor lazily re-creates itself on the next getExecutor(), so the mid-flight-open
   * race that was fatal for the flush thread merely costs a re-created executor here.
   * The executor is lazily re-created if a new database is opened later.
   *
   * <p><b>Multi-database note:</b> The executor is shared across all databases in the JVM.
   * When an individual database closes, {@link GraphAnalyticalViewRegistry#shutdownAll} unregisters
   * its GAV listeners and traversal providers, but any already-submitted async build tasks remain
   * on the executor until all databases close. Those orphaned tasks self-terminate with
   * {@code DatabaseIsClosedException} when they attempt to access the closed database — no data
   * loss or corruption occurs. The 30-second drain timeout applies to all pending work from all
   * databases simultaneously.</p>
   */
  public static void closeExecutor() {
    synchronized (GraphAnalyticalView.class) {
      final ExecutorService exec = EXECUTOR;
      if (exec == null || exec.isShutdown())
        return;
      exec.shutdown();
      try {
        if (!exec.awaitTermination(30, TimeUnit.SECONDS))
          exec.shutdownNow();
      } catch (final InterruptedException e) {
        exec.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * The state of a view. {@code FAILED} is a view whose build or restore threw and that has no snapshot to serve:
   * {@link #getBuildError()} says why (issue #11011). A view that fails to REBUILD keeps the snapshot it had and reads
   * {@code STALE}, with the same error.
   */
  public enum Status {
    NOT_BUILT, BUILDING, READY, STALE, FAILED
  }

  /**
   * How a view follows the commits to the types it covers.
   * <ul>
   *   <li>{@code OFF}: a relevant commit marks the view STALE.</li>
   *   <li>{@code SYNCHRONOUS}: each commit's change is merged into the overlay by the committing thread, before its
   *   commit returns.</li>
   *   <li>{@code ASYNCHRONOUS}: each commit's change is merged into the overlay off the committing thread (issue
   *   #10189). Until it is, the view reports STALE, which a view allowed to serve stale keeps serving on the previous
   *   snapshot.</li>
   * </ul>
   * In both incremental modes the overlay is compacted into a fresh CSR in the background past the compaction threshold,
   * while the view keeps serving.
   */
  public enum UpdateMode {
    OFF, SYNCHRONOUS, ASYNCHRONOUS
  }

  /**
   * Immutable snapshot of all mutable CSR state. Swapped atomically via a single volatile write
   * to guarantee readers always see a consistent view, even during background compaction/rebuild.
   */
  static final class Snapshot {
    final Map<String, CSRAdjacencyIndex> csrPerType;
    final NodeIdMapping                  nodeMapping;
    final ColumnStore[]                  bucketColumns;
    // Materialized edge property data — null until background materialization completes
    final Map<String, ColumnStore>       edgeColumnStores;
    final Map<String, int[]>             bwdToFwd;
    final DeltaOverlay                   overlay;
    final long                           buildTimestamp;
    final long                           buildDurationMs;
    // The database's last committed transaction id as of the start of the scan that produced this CSR (see
    // #6583). Persisted alongside the CSR as its freshness certificate: on a later open, if the database's last
    // committed transaction id still equals this value, nothing was committed in between, so the persisted CSR is
    // still exactly correct and can be reused without a rescan. -1 for a snapshot that must never be persisted
    // (not applicable — no build has produced one yet).
    final long                           asOfTransactionId;
    // True when this snapshot was loaded from a persisted CSR file rather than produced by a scan of the graph.
    // Exposed via isRestoredFromPersistedCsr() — mainly for tests and operational visibility.
    final boolean                        restoredFromDisk;
    // The vertex/edge/property scope actually scanned into this snapshot. Usually identical to the enclosing
    // view's own vertexTypes/edgeTypes/propertyFilter/edgePropertyFilter fields, EXCEPT when produced by the
    // public two-arg build(vertexTypes, edgeTypes), which lets a caller rescan a NAMED view with a scope
    // narrower than it was constructed with — those fields are final and never updated to match. Recorded here
    // (rather than read from the view's fields) so persistCsrIfPossible() can write a certificate that describes
    // what this snapshot actually covers, not what the view was originally configured for (#6583 review).
    final String[]                       vertexTypes;
    final String[]                       edgeTypes;
    final String[]                       propertyFilter;
    final String[]                       edgePropertyFilter;
    // Whether every edge of the database is in this snapshot, for the edge types the view does not materialize (issue
    // #9915): the value the view's uncovered-edge write counter had when the scan that produced it started, when that
    // scan met no edge of such a type; -1 when it met one, or when nobody knows (a CSR restored from disk). See
    // coversEveryEdge()
    final long                           uncoveredEdgeFreeAsOf;
    // The concrete edge types the scan materialized: a type that leaves the filter later (its super-type changed) keeps
    // the edges the scan counted as covered, so it never counts as proven empty
    final Set<String>                    scannedEdgeTypes;
    // The view's uncovered-edge write counter as the scan that produced this snapshot started, whatever the scan met, and the
    // buckets of the edges of a type the view did not materialize that the scan met (issue #10214): what proves that an edge
    // type which joins the filter later - attached to a listed type - holds no edge the CSR lacks. -1 and null when nobody
    // knows (a CSR restored from disk)
    final long                           uncoveredWritesMark;
    final IntHashSet                     uncoveredEdgeBuckets;
    // The buckets each concrete edge type the scan materialized owned as it started, by the type's name, sorted (issue #12507): what a
    // slice is made of, and what tells the type it was scanned from from another that took its name later. The name alone cannot: a
    // type dropped and created again, or one renamed over another, answers to the name of the slice with other buckets, and file ids
    // are not reused. The object identity of the type cannot either, a follower reloads every type instance for each replicated DDL
    // statement. Null when nobody knows (a legacy snapshot), which falls back to the name
    final Map<String, int[]>             edgeTypeBuckets;
    // Merged (undirected or multi-type) neighbour views, built on first request. A snapshot never changes, so a view stays
    // valid for its life, and merging plus sorting the whole adjacency costs far more than the traversal that asks for it
    // (issue #9282). Soft, so a view over a huge edge set is given back under memory pressure rather than pinned.
    final Map<String, SoftReference<NeighborView>> mergedNeighborViews = new ConcurrentHashMap<>();
    // The entries the reads that did not take a neighbour view of this snapshot visited per node instead, by the key of the view
    // (issue #10471): the view that was never built is built once they add up to what it costs, see neighborViewForVisits(). Like
    // the views, it lives and dies with the snapshot: a commit replaces the snapshot and the reads start from nothing
    final Map<String, LongAdder> neighborViewDemand = new ConcurrentHashMap<>();
    // Every edge type this snapshot answers for, as the array the views are asked with (see slicesOf): built on first use. Two
    // threads may both build it; either array is right
    volatile String[] allEdgeTypeSlices;
    // This snapshot's ids renumbered onto a gapless range, built on first request for the same reason (issue #10411): the
    // renumbering depends on nothing but the snapshot, and the views it translates are held by the slices a request resolves to
    // (issue #12032). Two threads may both build it; either is right
    volatile SoftReference<GraphTraversalProvider> denseIds;
    // Whether every edge slice of this snapshot is of a type the filter still covers, for one schema version (issues #12032,
    // #12039): see holdsOnlyCoveredEdgeTypes()
    final AtomicReference<SliceCoverage> sliceCoverage = new AtomicReference<>();
    // Whether every vertex bucket of this snapshot, in its node mapping or in its overlay, is still owned by a vertex type the filter
    // covers, for one schema version (issue #12549): see holdsOnlyCoveredVertexTypes()
    final AtomicReference<SliceCoverage> nodeBucketCoverage = new AtomicReference<>();

    Snapshot(final Map<String, CSRAdjacencyIndex> csrPerType, final NodeIdMapping nodeMapping,
        final ColumnStore[] bucketColumns, final Map<String, ColumnStore> edgeColumnStores,
        final Map<String, int[]> bwdToFwd,
        final DeltaOverlay overlay, final long buildTimestamp, final long buildDurationMs,
        final long asOfTransactionId, final boolean restoredFromDisk,
        final String[] vertexTypes, final String[] edgeTypes, final String[] propertyFilter, final String[] edgePropertyFilter) {
      this(csrPerType, nodeMapping, bucketColumns, edgeColumnStores, bwdToFwd, overlay, buildTimestamp, buildDurationMs,
          asOfTransactionId, restoredFromDisk, vertexTypes, edgeTypes, propertyFilter, edgePropertyFilter, -1L, null, -1L, null, null);
    }

    Snapshot(final Map<String, CSRAdjacencyIndex> csrPerType, final NodeIdMapping nodeMapping,
        final ColumnStore[] bucketColumns, final Map<String, ColumnStore> edgeColumnStores,
        final Map<String, int[]> bwdToFwd,
        final DeltaOverlay overlay, final long buildTimestamp, final long buildDurationMs,
        final long asOfTransactionId, final boolean restoredFromDisk,
        final String[] vertexTypes, final String[] edgeTypes, final String[] propertyFilter, final String[] edgePropertyFilter,
        final long uncoveredEdgeFreeAsOf, final Set<String> scannedEdgeTypes, final long uncoveredWritesMark,
        final IntHashSet uncoveredEdgeBuckets, final Map<String, int[]> edgeTypeBuckets) {
      this.edgeTypeBuckets = edgeTypeBuckets;
      this.uncoveredEdgeFreeAsOf = uncoveredEdgeFreeAsOf;
      this.scannedEdgeTypes = scannedEdgeTypes;
      this.uncoveredWritesMark = uncoveredWritesMark;
      this.uncoveredEdgeBuckets = uncoveredEdgeBuckets;
      this.csrPerType = csrPerType;
      this.nodeMapping = nodeMapping;
      this.bucketColumns = bucketColumns;
      this.edgeColumnStores = edgeColumnStores;
      this.bwdToFwd = bwdToFwd;
      this.overlay = overlay;
      this.buildTimestamp = buildTimestamp;
      this.buildDurationMs = buildDurationMs;
      this.asOfTransactionId = asOfTransactionId;
      this.restoredFromDisk = restoredFromDisk;
      this.vertexTypes = vertexTypes;
      this.edgeTypes = edgeTypes;
      this.propertyFilter = propertyFilter;
      this.edgePropertyFilter = edgePropertyFilter;
    }

    Snapshot withOverlay(final DeltaOverlay newOverlay) {
      return new Snapshot(csrPerType, nodeMapping, bucketColumns, edgeColumnStores, bwdToFwd,
          newOverlay, buildTimestamp, buildDurationMs, asOfTransactionId, restoredFromDisk,
          vertexTypes, edgeTypes, propertyFilter, edgePropertyFilter, uncoveredEdgeFreeAsOf, scannedEdgeTypes, uncoveredWritesMark,
          uncoveredEdgeBuckets, edgeTypeBuckets);
    }

  }

  private final Database   database;
  private final String     name;
  private final String[]   vertexTypes;
  private final String[]   edgeTypes;
  private final String[]   propertyFilter;
  private final String[]   edgePropertyFilter; // null = no edge properties (default)
  private       int        propertySampleSize = CSRBuilder.DEFAULT_PROPERTY_SAMPLE_SIZE;
  // Per-view override of GlobalConfiguration.GAV_USE_WHEN_STALE; null follows the database's configuration, read
  // live on every isReady() so an ALTER DATABASE reaches views already built (and restored ones) - see #7875.
  private volatile Boolean useWhenStale;
  // coversVertexType(null) input with the schema version it was computed at: the own buckets of the vertex types the view
  // does not list, null when one of them is not a LocalBucket and so cannot be proven empty. Asked once per vertex by the
  // SQL traversal functions, so the type list is not walked on every call; one immutable holder behind one reference, so
  // a reader never pairs a version with another thread's buckets
  private record VertexCoverage(long schemaVersion, LocalBucket[] unlistedBuckets, DocumentType[] joinedTypes) {
  }

  private volatile VertexCoverage allVertexTypesCovered;
  // Whether the view holds each vertex type its filter covers without listing it by name - a sub-type of a listed type -
  // for one base CSR and one schema version (issue #10208). Such a type was scanned, or joined the family after the scan:
  // created then, it was empty and the overlay has held its vertices since, while an existing type attached to a listed
  // one brings vertices no scan read
  private record JoinedVertexTypes(NodeIdMapping scannedWith, long schemaVersion, ConcurrentMap<String, Boolean> verdicts) {
  }

  private volatile JoinedVertexTypes joinedVertexTypes;
  // coversVertexType(null)'s answer for the joined types, for one base CSR and one schema version: asked per vertex by the
  // SQL traversal functions, so one read instead of a lookup per sub-type. Both verdicts are fixed for that pair
  private record JoinedCoverage(NodeIdMapping scannedWith, long schemaVersion, boolean allHeld) {
  }

  private volatile JoinedCoverage joinedCoverage;
  // The buckets whose records the view holds, for one snapshot, schema version and types-change serial: what a user has to be
  // allowed to read for the view to answer on that user's behalf (see isReadableBy)
  private record CoveredBuckets(Snapshot snapshot, long schemaVersion, long typesSerial, int[] bucketIds) {
  }

  private volatile CoveredBuckets coveredBuckets;
  // Edges written of a type the view does not materialize, since it started tracking changes: what tells a snapshot that
  // its scan's "no such edge" no longer holds (issue #9915). Only ever grows
  private final AtomicLong uncoveredEdgeWrites = new AtomicLong();
  // Per edge type the view does not materialize, what its writes left (issue #10214). One entry per such edge type ever
  // written, never removed: bounded by the schema
  private final ConcurrentMap<String, UncoveredEdgeType> uncoveredEdgeTypes = new ConcurrentHashMap<>();
  // Distinct per view instance, as two views can register the commit callback of the same transaction
  private final String                                   uncoveredCommitKeyPrefix =
      "gav-uncovered-" + Integer.toHexString(System.identityHashCode(this)) + "-";

  /**
   * An edge type the view does not materialize that was written: the value of uncoveredEdgeWrites its latest edge moved it to - a
   * type attached to a listed one since a scan holds edges that scan did not read when it was written past the scan's mark - and,
   * built once, the key and the callback its commits register, so an edge written allocates nothing.
   */
  private final class UncoveredEdgeType {
    private final AtomicLong lastWrite = new AtomicLong(-1L);
    private final String     commitKey;
    private final Runnable   onCommit;

    private UncoveredEdgeType(final String name) {
      this.commitKey = uncoveredCommitKeyPrefix + name;
      this.onCommit = () -> noteUncoveredEdgeWrite(this);
    }
  }
  // Whether the base CSR holds every edge type the filter covers without listing it - a sub-type of a listed edge type - for
  // one base CSR and one schema version (issue #10214)
  private record JoinedEdgeCoverage(Map<String, CSRAdjacencyIndex> scannedWith, long schemaVersion, boolean allHeld) {
  }

  private final AtomicReference<JoinedEdgeCoverage> joinedEdgeCoverage = new AtomicReference<>();
  // Whether a snapshot's edge slices (issues #12032, #12039), or its vertex buckets (issue #12549), are all of types the filter still
  // covers, for one schema version and one types-change serial. The serial moves the moment a type changes, the version only when the
  // schema is saved: for a DDL statement in an open transaction that is its commit, and until then a verdict keyed on the version alone
  // is served as it was
  private record SliceCoverage(long schemaVersion, long typesSerial, boolean allCovered) {
    boolean isCurrent(final long version, final long serial) {
      return schemaVersion == version && typesSerial == serial;
    }
  }

  // The edge types that existed when the listeners were armed (issue #10214). A transaction already open then may have created
  // edges of one of them that no listener heard, and committed after any scan since: only a scan that materialized such a type
  // proves the CSR holds it. A type created later has every edge heard
  private volatile Set<String>                      edgeTypesWhenArmed = Set.of();
  private volatile UpdateMode updateMode;

  /** Single volatile reference for all mutable CSR state — ensures atomic visibility to readers. */
  private volatile Snapshot          snapshot;
  /** Edge type name -> the concrete slices that answer it, valid for one schema generation (issue #8426). */
  private volatile EdgeTypeExpansions edgeTypeExpansions;
  private volatile Status            status    = Status.NOT_BUILT;
  private volatile CountDownLatch    readyLatch = new CountDownLatch(1);
  private volatile Throwable         buildError;
  // True from the moment restoreFromDiskOrBuildAsync() finds a plausible persisted CSR (see #6632) until
  // whatever touches the view first — checkBuilt() or awaitReady() — resolves it. Written before `status`
  // is flipped to READY (see restoreFromDiskOrBuildAsync()) and read without synchronization elsewhere, so
  // its value is guaranteed visible to any thread that observes that READY write — the same plain-volatile
  // publish pattern `snapshot`+`status` already rely on throughout this class (e.g. build()).
  private volatile boolean           pendingDiskRestore;
  // True for the FULL duration of a dispatched deferred restore, including a buildAsync() fallback if the
  // restore turns out unusable — see dispatchDeferredRestore(). Unlike pendingDiskRestore (cleared the
  // instant the FIRST caller dispatches the work, not when the work finishes), this is what checkBuilt()
  // gates its wait on: it stays true until the view actually settles, so a second concurrent caller landing
  // after dispatch but before completion still waits instead of throwing (review on PR #6633), while a
  // caller that hits a genuinely unrelated BUILDING view — a brand-new one built directly via buildAsync(),
  // which never sets this flag at all — keeps that method's own documented fail-fast contract unchanged.
  private volatile boolean           deferredRestoreInFlight;

  // Monotonic ticket bumped by every path that DISPATCHES a snapshot-producing operation - build(),
  // buildAsync(), onRelevantCommit()'s async rebuild, applyDelta()'s compaction rebuild, and
  // dispatchDeferredRestore() - captured as that operation's own "myGeneration" at dispatch time. Right
  // before actually committing a result to this.snapshot/this.status, an operation compares its captured
  // value against the current field: if another, later-dispatched operation has since bumped it, this one
  // has been superseded and skips the commit instead of overwriting a newer result with an older one
  // (issue #6636). Every read and write of this field happens inside a block synchronized on `this`
  // (buildAsync()/onRelevantCommit()/applyDelta()/dispatchDeferredRestore() are themselves synchronized
  // methods, build() and every executor-task commit site below enter synchronized(this) to read or write
  // it), so a plain long - not volatile, not an Atomic - is sufficient: the monitor alone establishes the
  // happens-before edge between one thread's bump and another's later read.
  // Deliberately NOT bumped by applyDelta()'s own synchronous overlay merge (this.snapshot =
  // current.withOverlay(merged)): that merge is cooperative with a concurrent compaction rebuild - which
  // buffers and re-applies exactly those deltas against its own captured generation - not competing with
  // it, so bumping here would make the compaction's own commit spuriously stale on every rebuild that
  // overlaps so much as one incoming delta.
  private long generation;

  // Incremental auto-update
  private DeltaCollector         deltaCollector;
  public static final int        DEFAULT_COMPACTION_THRESHOLD = 10_000;
  private static final int       MAX_PENDING_DELTAS           = 100_000;
  private volatile int           compactionThreshold = DEFAULT_COMPACTION_THRESHOLD;
  private final AtomicBoolean    compacting = new AtomicBoolean(false);
  private final AtomicBoolean    buildQueued = new AtomicBoolean(false);
  // SYNCHRONOUS and ASYNCHRONOUS: the committed changes reach the view in the order their transactions committed (issue #10249)
  private final CommitOrderGate  commitOrder = new CommitOrderGate(this::commitOrderMaxWaitMs);
  // ASYNCHRONOUS only (issue #10189): the committed changes waiting to be merged off the committing threads, in commit
  // callback order, and how many of them were committed and are not merged yet. The count is raised before the change is
  // queued, so a reader that sees it at zero sees every change committed before it looked merged
  private final ConcurrentLinkedQueue<QueuedDelta> asyncDeltas      = new ConcurrentLinkedQueue<>();
  private final AtomicInteger                     asyncDeltaLag    = new AtomicInteger();
  private final AtomicBoolean                     asyncMergeQueued = new AtomicBoolean();
  // Set by the first commit that finds the queue full, cleared by the merge task that drops the queue for a rebuild
  private final AtomicBoolean                     asyncQueueOverflowed = new AtomicBoolean();
  // Transactions that reached the covered buckets as pages, which no record listener hears (issue #12250): a follower applying the
  // replicated log, the leader applying a commit a follower made in its own transaction. Only ever grows
  private final AtomicLong                        replicatedCommits = new AtomicLong();
  // replicatedCommits when the scan of the base being served started: a base whose value is behind lacks a change it cannot get by
  // a delta, and the view reports STALE until a scan reads it. 0 for a CSR restored from disk, which predates this view instance
  private volatile long                           replicatedCommitsInBase;
  // One rebuild asked for by a query on a view behind on replicated commits at a time, and when the last one was asked for
  private final AtomicBoolean                     replicatedRebuildRequested = new AtomicBoolean();
  private volatile long                           lastReplicatedRebuildNanos = System.nanoTime() - TimeUnit.HOURS.toNanos(1);
  // Rebuilds asked for in a row with no query finding the view current in between: the commits keep coming faster than a rebuild
  // can serve, and each one doubles the wait before the next. Incremented only by the thread that won replicatedRebuildRequested and
  // reset by any query that finds the view current, with no atomic update: a lost one moves the backoff by a single step, which
  // is all it is for
  private volatile int                            replicatedRebuildsInARow;
  // How many queued changes a merge task merges under this instance's monitor before releasing it, so a status check, a
  // compaction swap or a build publication never waits behind a long backlog
  private static final int                        ASYNC_MERGE_BATCH = 64;
  // Past this many changes waiting, the queue is dropped for a rebuild. Only lowered by setMaxQueuedAsyncDeltasForTest()
  private volatile int                            maxQueuedAsyncDeltas = MAX_PENDING_DELTAS;
  // Bumped by every publication of a full build or a restore, before the build's watch is cleared: a queued change that
  // was not buffered in a watch, and whose commit callback saw an older count, committed before that build's scan
  // started, so the base it would be merged into already holds it (issue #10189). Written only under this instance's
  // monitor, which is what makes the ++ safe; read without it
  private volatile long                           baseReplacements;

  CommitOrderGate getCommitOrder() {
    return commitOrder;
  }

  private long commitOrderMaxWaitMs() {
    return database.getConfiguration().getValueAsLong(GlobalConfiguration.GAV_COMMIT_ORDER_MAX_WAIT);
  }

  /**
   * A committed change waiting for the asynchronous merge, with the base it was buffered against (see {@link #applyDelta})
   * and, for one buffered against none, the {@link #baseReplacements} its commit callback saw.
   */
  private record QueuedDelta(TxDelta delta, Map<String, CSRAdjacencyIndex> bufferedAgainst, long baseReplacementsSeen) {
  }

  // SYNCHRONOUS and ASYNCHRONOUS: the graph changed in a way no build dispatched since has scanned and no delta can bring
  // in - a GraphBatch load that ended, or lightweight edges a build could not reconcile (issue #9572)
  private volatile boolean       followUpRebuildPending;
  // true when an edge property update (which cannot be represented in the overlay) was buffered
  // during a compaction rebuild and needs a follow-up rebuild to become visible. See issue #4513.
  private volatile boolean       edgePropRebuildNeeded;

  // Raw TxDeltas buffered during compaction. Non-null only while a compaction rebuild is in progress.
  // Accessed only under synchronized(this), so ArrayList is safe.
  private List<TxDelta>          pendingDeltas;

  // The watch of the full build (build()/buildAsync()) in flight, opened before its scan starts together with the
  // change listeners, so a commit landing during the scan is recorded rather than lost (issue #8378). Null when no
  // such build is running. Written under synchronized(this), read without it by the commit callbacks.
  private volatile BuildWatch    buildWatch;
  // The watch whose scan produced the current base CSR, kept while that CSR is the base because a delta whose
  // transaction committed during the scan can be delivered after the build published (issue #8378). Accessed
  // only under synchronized(this).
  private BuildWatch             baseWatch;
  // The watch of the compaction in flight, opened at its dispatch, before its scan starts. A transaction's pages are readable
  // before its after-commit callback delivers its change, so a change the compaction scan read can reach the view after the
  // swap: it is checked against what the scan read, as a full build's is, by keeping this watch as the base watch of the
  // CSR the compaction publishes. Written under synchronized(this), read without it by the record listeners.
  private volatile BuildWatch    compactionWatch;
  // Test-only: see setBeforeBuildScanForTest(), setAfterBuildWatchOpenedForTest() and setAfterBuildWatchClosedForTest()
  private volatile Runnable      beforeBuildScanForTest;
  private volatile Runnable      afterBuildWatchOpenedForTest;
  private volatile Runnable      afterBuildWatchClosedForTest;
  // Test-only: see setBeforeDiskRestoreForTest()
  private volatile Runnable      beforeDiskRestoreForTest;
  // SHUTDOWN_AWAIT_MS, shortened only by setShutdownAwaitMsForTest()
  private volatile long          shutdownAwaitMs    = SHUTDOWN_AWAIT_MS;
  // Raised by shutdown(): a build() that learns the outcome of the build that superseded it must not report success
  // when that one was cut short by the shutdown and published nothing (issue #8403)
  private volatile boolean       shutDown;
  // The contraction hierarchies kept on this view (issue #9437), copy-on-write: read on every published snapshot
  private volatile ContractionHierarchy[] contractionHierarchies = new ContractionHierarchy[0];

  // Tracks scheduled-but-not-yet-completed async builds and compactions for this view.
  // shutdown()/drop() block on this so a closing database does not race the worker virtual thread,
  // which would otherwise see a closed database or cleared transaction context and log a SEVERE error.
  private final AtomicInteger    inFlightTasks      = new AtomicInteger();
  private final Object           inFlightMonitor    = new Object();

  /** Maximum time shutdown() waits for an in-flight async build/compaction to settle. */
  private static final long      SHUTDOWN_AWAIT_MS  = 30_000L;
  /**
   * Least time between the starts of two rebuilds that queries ask for on a view behind on replicated commits (issue #12250). The
   * wait is the longer of this and twice the last build's duration, so the rebuilds keep one build thread busy half of the time
   * at most, and none run while nobody queries the view. It doubles with every rebuild a query finds overtaken by a newer commit,
   * up to {@link #REPLICATED_REBUILD_MAX_INTERVAL_MS}, and drops back once a query finds the view current.
   */
  static final long              REPLICATED_REBUILD_MIN_INTERVAL_MS = 1_000L;
  static final long              REPLICATED_REBUILD_MAX_INTERVAL_MS = 30_000L;

  /**
   * Creates a builder for configuring the analytical view.
   */
  public static GraphAnalyticalViewBuilder builder(final Database database) {
    return new GraphAnalyticalViewBuilder(database);
  }

  /**
   * Simple constructor for backward compatibility. Use {@link #builder(Database)} for full control.
   */
  public GraphAnalyticalView(final Database database) {
    this(database, null, null, null, null, null, UpdateMode.OFF);
  }

  GraphAnalyticalView(final Database database, final String name, final String[] vertexTypes, final String[] edgeTypes,
      final String[] propertyFilter, final String[] edgePropertyFilter, final UpdateMode updateMode) {
    this.database = database;
    this.name = name;
    this.vertexTypes = vertexTypes;
    this.edgeTypes = edgeTypes;
    this.propertyFilter = propertyFilter;
    this.edgePropertyFilter = edgePropertyFilter;
    this.updateMode = updateMode;
  }

  /**
   * Registers this view as a {@link GraphTraversalProvider} so the query planner can discover it.
   * Called by the builder after construction.
   */
  void registerAsTraversalProvider() {
    GraphTraversalProviderRegistry.register(database, this);
  }

  /**
   * Builds (or rebuilds) the analytical view synchronously.
   * Status transitions: NOT_BUILT/READY → BUILDING → READY.
   */
  public void build() {
    build(vertexTypes, edgeTypes);
  }

  /**
   * Builds (or rebuilds) the analytical view synchronously.
   *
   * @param vertexTypes vertex type names to include (null = all)
   * @param edgeTypes   edge type names to include (null = all)
   */
  public void build(final String[] vertexTypes, final String[] edgeTypes) {
    for (final ContractionHierarchy hierarchy : contractionHierarchies)
      hierarchy.onRebuildRequested();
    // Unlike buildAsync()/onRelevantCommit()/applyDelta()'s rebuild - each of which calls database.begin() on a
    // fresh worker thread AFTER sampling asOfTransactionId, so the scan's transaction cannot have cached
    // anything before that point - this method runs the scan on whatever transaction is already active on the
    // CALLING thread (e.g. REBUILD GRAPH ANALYTICAL VIEW / a caller invoking build() directly inside its own
    // transaction), or with none active at all. Under the default READ_COMMITTED that's harmless (no per-page
    // caching, every read is current). Under REPEATABLE_READ, a transaction that was already open - and may
    // already have cached some of the pages this scan is about to read - can miss a commit that landed between
    // its own begin() and this sample, while asOfTransactionId (sampled here) claims coverage through it. The
    // certificate would then be wrong in the direction that matters: a "complete" persisted CSR that is
    // actually missing something. Since there is no way from here to know which pages (if any) that ambient
    // transaction already cached, treat the certificate as unusable whenever that risk exists at all, rather
    // than trying to bound it: asOfTransactionId=-1 makes persistCsrIfPossible() skip persisting this snapshot
    // (see its existing "< 0" guard), the same way a snapshot that must never be persisted already reads.
    // The level of the transaction the scan runs in, which begin(level) can set apart from the database's default
    final boolean certificateMayBeUnsound = database.isTransactionActive() && ((DatabaseInternal) database).getTransaction()
        .getIsolationLevel() == Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ;

    // The scan runs on the calling thread but OUTSIDE this instance's monitor, exactly as buildAsync()'s runs on its
    // worker: holding the monitor for a scan as long as the graph is big stalled every commit callback, status wait
    // and restore that needed it for that long (issues #8378, #8403). Dispatch and publication take the monitor;
    // the generation captured here is what orders this build against any other dispatched meanwhile (issue #6636).
    final long myGeneration;
    final CountDownLatch latch;
    final BuildWatch watch;
    synchronized (this) {
      // A direct build() (e.g. REBUILD GRAPH ANALYTICAL VIEW) supersedes any not-yet-resolved deferred
      // restore-from-disk (see #6632): without clearing this, a later awaitReady() call would still see
      // pendingDiskRestore == true and dispatch dispatchDeferredRestore(), re-reading a possibly-superseded
      // persisted file (or a wholly redundant rebuild) right after this scan already produced a fresh,
      // authoritative snapshot.
      pendingDiskRestore = false;
      // Retroactively supersedes any snapshot-producing task dispatched earlier but still in flight (issue #6636),
      // e.g. an already-dispatched deferred restore-from-disk
      myGeneration = ++generation;
      latch = new CountDownLatch(1);
      readyLatch = latch;
      status = Status.BUILDING;
      buildError = null;
      // Opened before the scan, with the listeners armed: see publishBuild() (issue #8378)
      try {
        watch = openBuildWatch();
      } catch (final RuntimeException | Error e) {
        failDispatch(latch, e);
        throw e;
      }
      // Counted like an async build, so shutdown() waits for the scan rather than unregistering under it
      inFlightTasks.incrementAndGet();
    }
    try {
      final long asOfTransactionId = certificateMayBeUnsound ? -1L : currentLastTransactionId();
      // Before the scan, like the certificate: a replicated commit counted after this point may be missing from what it
      // reads. A scan in the caller's REPEATABLE_READ transaction may read pages that transaction holds from before a
      // commit counted already, so it vouches for none once one was counted: the view then reports STALE, and the next
      // query rebuilds it in a fresh transaction
      final long replicated = replicatedCommits.get();
      final long replicatedMark = certificateMayBeUnsound && replicated > 0 ? -1L : replicated;
      final long buildStart = System.currentTimeMillis();
      final Runnable beforeScan = beforeBuildScanForTest;
      if (beforeScan != null)
        beforeScan.run();
      final CSRBuilder builder = newCSRBuilder();
      builder.setScanObserver(watch);
      final CSRBuilder.CSRResult result = builder.build(vertexTypes, edgeTypes);
      final long durationMs = System.currentTimeMillis() - buildStart;

      boolean committed = false;
      boolean shutDownMeanwhile = false;
      CountDownLatch newer = null;
      synchronized (this) {
        if (myGeneration == generation) {
          // Atomic swap — readers see all-or-nothing
          replicatedCommitsInBase = replicatedMark;
          publishBuild(result, durationMs, asOfTransactionId, vertexTypes, edgeTypes, watch);
          this.notifyAll();
          committed = true;
        } else {
          closeBuildWatch(watch);
          // Superseded by a build dispatched while this one scanned: that one publishes, and this call reports its
          // outcome (see adoptNewerOutcome()). None when shutdown() superseded it: the view is gone, which the caller
          // must hear rather than a success nothing was published for
          if (readyLatch != latch)
            newer = readyLatch;
          else
            shutDownMeanwhile = true;
          LogManager.instance().log(this, Level.FINE,
              "GraphAnalyticalView '%s': build result discarded (superseded by a newer build/restore)", name);
        }
      }
      if (committed) {
        invalidateGraphStatisticsCache();
        if (followUpRebuildPending)
          rebuildAfterPublication();
      } else if (newer != null)
        adoptNewerOutcome(newer);
      else if (shutDownMeanwhile)
        throw new DatabaseOperationException("GraphAnalyticalView '" + name + "' was shut down while it was being built");
    } catch (final RuntimeException | Error e) {
      // An Error too: a watch left open would keep the view BUILDING and buffer every later commit until it overflowed
      CountDownLatch newer = null;
      synchronized (this) {
        closeBuildWatch(watch);
        if (myGeneration == generation) {
          this.buildError = e;
          this.status = snapshot != null ? Status.STALE : Status.FAILED;
          // The listeners were armed before the scan: with no CSR to keep up to date they would only tax every commit
          if (snapshot == null)
            unregisterChangeListeners();
          // The caller hears the exception, the server log hears which view failed, as for a build in the background
          logBuildFailure("Build", e);
        } else if (readyLatch != latch && !shutDown)
          // Not once shut down: a build dispatched on the view since then is not the one this call was superseded by
          newer = readyLatch;
        this.notifyAll();
      }
      // Superseded while it scanned: what this call reports is the newer build's outcome, as when its own scan succeeds
      if (newer == null)
        throw e;
      adoptNewerOutcome(newer);
    } finally {
      latch.countDown();
      taskCompleted();
    }
  }

  /**
   * Reports, for a {@link #build()} call a newer build superseded while it scanned, the outcome of the build that
   * publishes instead: returns once it has published, and throws its failure if it failed. Either way the caller
   * learns what the view now holds, not what its own discarded scan would have produced. Follows the chain when the
   * newer build is itself superseded.
   */
  private void adoptNewerOutcome(CountDownLatch newer) {
    final Throwable failure;
    try {
      while (true) {
        newer.await();
        synchronized (this) {
          if (readyLatch == newer || status != Status.BUILDING) {
            failure = buildError;
            break;
          }
          newer = readyLatch;
        }
      }
    } catch (final InterruptedException e) {
      // The newer build has not published yet: returning would report a success the caller cannot rely on
      Thread.currentThread().interrupt();
      throw new DatabaseOperationException(
          "Interrupted while waiting for the rebuild of GraphAnalyticalView '" + name + "' that superseded this one", e);
    }
    // The chain can end in a shutdown: the last build published nothing, and neither did the ones it superseded
    if (failure == null && shutDown)
      throw new DatabaseOperationException("GraphAnalyticalView '" + name + "' was shut down while it was being built");
    if (failure instanceof RuntimeException runtime)
      throw runtime;
    if (failure instanceof Error error)
      throw error;
    if (failure != null)
      throw new DatabaseOperationException("Rebuild of GraphAnalyticalView '" + name + "' failed", failure);
  }

  /**
   * Arms the change listeners and opens the watch of a full build, BEFORE its scan starts. Every commit the scan
   * races with is then either in what it reads or recorded by the watch; without it, one landing between the start
   * of the scan and the listeners being armed at publication was in neither, and lost from the view for good
   * (issue #8378). Must be called under this instance's monitor.
   */
  private BuildWatch openBuildWatch() {
    final BuildWatch watch = new BuildWatch(MAX_PENDING_DELTAS);
    final BuildWatch previous = buildWatch;
    if (previous != null)
      previous.handOverTo(watch); // superseded: its build will not publish
    buildWatch = watch;
    final Runnable afterOpened = afterBuildWatchOpenedForTest;
    if (afterOpened != null)
      afterOpened.run();
    if (deltaCollector == null)
      registerChangeListeners();
    else
      // Listeners armed before this watch existed: a transaction still open may have reported edge sources to no
      // watch. Read after publishing the watch, the reverse of the order a transaction writes them in
      deltaCollector.registerInFlightEdgeSources(watch);
    return watch;
  }

  /**
   * Undoes the dispatch of a build whose watch could not be opened - arming the listeners failed, say, because the
   * database is closing: the view must not stay BUILDING behind a latch nobody counts down, nor keep a half-opened watch
   * that would disable its compactions (issue #8403). Must be called under this instance's monitor.
   */
  private void failDispatch(final CountDownLatch latch, final Throwable e) {
    final BuildWatch opened = buildWatch;
    if (opened != null)
      closeBuildWatch(opened);
    buildError = e;
    status = snapshot != null ? Status.STALE : Status.FAILED;
    if (snapshot == null)
      unregisterChangeListeners();
    latch.countDown();
    notifyAll();
  }

  /** Closes the watch of a build that will not publish. Must be called under this instance's monitor. */
  private void closeBuildWatch(final BuildWatch watch) {
    watch.close();
    if (buildWatch == watch)
      buildWatch = null;
  }

  /**
   * Publishes the CSR a full build produced, reconciled with every commit its scan raced with (issue #8378). Must be
   * called under this instance's monitor, which is what orders it against the commit callbacks.
   * <ul>
   *   <li>SYNCHRONOUS and ASYNCHRONOUS: the deltas buffered while the scan ran are re-applied on the new base, each edge
   *   change deduplicated against what the scan actually read (see {@link BuildWatch}). The watch stays bound to the new
   *   base, because a delta committed during the scan may still be delivered after this point.</li>
   *   <li>OFF: a relevant commit during the scan publishes the view STALE, which is what the same commit does to a
   *   built view.</li>
   * </ul>
   * More buffered deltas than {@link #MAX_PENDING_DELTAS} publish the view STALE rather than reconcile it.
   */
  private void publishBuild(final CSRBuilder.CSRResult result, final long durationMs, final long asOfTransactionId,
      final String[] builtVertexTypes, final String[] builtEdgeTypes, final BuildWatch watch) {
    // Before the watch is cleared: a commit callback that finds no watch then sees this publication counted
    // noopengrep: volatile-read-modify-write - written only under this instance's monitor (see the field)
    ++baseReplacements;
    // A change still queued for the asynchronous merge is in this scan, which started after it committed, or it was
    // buffered in this watch and is re-applied below (issue #10189). Dropped BEFORE the watch closes: a change the closed
    // watch refuses is queued by its commit callback without this instance's monitor, and one queued between the close and
    // the discard was dropped with the others although the scan, which it committed after, never read it
    discardQueuedAsyncDeltas();
    final List<TxDelta> buffered = watch.close();
    final Runnable afterClosed = afterBuildWatchClosedForTest;
    if (afterClosed != null)
      afterClosed.run();
    if (buildWatch == watch)
      buildWatch = null;

    Snapshot fresh = snapshotFromResult(result, durationMs, asOfTransactionId, builtVertexTypes, builtEdgeTypes, propertyFilter,
        edgePropertyFilter);
    Status newStatus = Status.READY;
    boolean edgePropertiesDirty = false;
    baseWatch = null;

    if (watch.hasOverflowed()) {
      LogManager.instance().log(this, Level.WARNING,
          "GraphAnalyticalView '%s': more than %d transactions committed while its CSR was being built; marking it STALE",
          name, MAX_PENDING_DELTAS);
      newStatus = Status.STALE;
    } else if (updateMode != UpdateMode.OFF) {
      if (watch.hasWatchedSources()) {
        watch.bindTo(result.getCsrPerType());
        baseWatch = watch;
      }
      if (!buffered.isEmpty()) {
        try {
          DeltaOverlay overlay = new DeltaOverlay(result.getMapping().size());
          for (final TxDelta d : buffered)
            overlay = mergeAgainstBase(overlay, d, result.getMapping(), baseWatch, result.getCsrPerType());
          edgePropertiesDirty = overlay.isEdgePropertiesDirty();
          if (overlay.hasChanges())
            fresh = fresh.withOverlay(overlay);
        } catch (final RuntimeException e) {
          // A change that cannot be replayed must not fail the build, which would leave a first build NOT_BUILT with nothing to
          // retry it: the scan is published STALE, and the rebuild that follows reads the change from the graph (issue #10338). Only a
          // RuntimeException: an Error is left to fail the build, as before
          LogManager.instance().log(this, Level.WARNING,
              "GraphAnalyticalView '%s': cannot replay the changes committed during the build, rebuilding", e, name);
          followUpRebuildPending = true;
          edgePropertiesDirty = false;
        }
      }
      // The scan cannot tell duplicated lightweight copies apart, so the reconciliation of the pairs it raced on is
      // checked against the graph: a view that disagrees is not published READY, it rebuilds (issue #9572)
      if (!lightEdgesAgreeWithGraph(fresh, watch.takeRacedLightPairs())) {
        LogManager.instance().log(this, Level.FINE,
            "GraphAnalyticalView '%s': lightweight edges changed during the build could not be reconciled, rebuilding", name);
        followUpRebuildPending = true;
      }
      // A commit reported with no delta, by the listener of the mode the view had before a switch, is in no buffer
      if (watch.hadRelevantCommit())
        followUpRebuildPending = true;
    } else if (watch.hadRelevantCommit())
      newStatus = Status.STALE;
    // A bulk load that ended during the scan is only partly in it, and in no delta, and lightweight edges the
    // reconciliation got wrong are in no delta either: the rebuild they asked for follows
    if (updateMode != UpdateMode.OFF && followUpRebuildPending)
      newStatus = Status.STALE;

    this.snapshot = fresh;
    this.status = newStatus;
    notifyContractionHierarchies();
    if (deltaCollector == null)
      registerChangeListeners();

    // A buffered change to a base edge's properties has no overlay representation: rebuild the columns (#4513)
    if (edgePropertiesDirty) {
      final TxDelta forced = new TxDelta();
      forced.forceEdgePropertyRebuild = true;
      applyDelta(forced);
    }
  }

  /**
   * Merges a delta into an overlay of the current base, deduplicating its edge changes against what the scan that
   * produced the base read when {@code watch} describes that scan (issue #8378).
   */
  private static DeltaOverlay mergeAgainstBase(final DeltaOverlay overlay, final TxDelta delta, final NodeIdMapping mapping,
      final BuildWatch watch, final Map<String, CSRAdjacencyIndex> baseCsrPerType) {
    if (watch == null)
      return overlay.merge(delta, mapping, null, null, baseCsrPerType);
    watch.account(delta);
    return overlay.merge(delta, mapping, watch.getCsrPerType(), watch, baseCsrPerType);
  }

  /**
   * Builds the analytical view asynchronously in a background thread.
   * Returns immediately. Use {@link #awaitReady(long, TimeUnit)} or
   * {@link #getStatus()} to check completion.
   */
  public synchronized void buildAsync() {
    if (!buildQueued.compareAndSet(false, true))
      return; // a build is already queued or running
    for (final ContractionHierarchy hierarchy : contractionHierarchies)
      hierarchy.onRebuildRequested();
    // See build(vertexTypes, edgeTypes)'s identical guard: supersedes any not-yet-resolved deferred
    // restore-from-disk (see #6632). Also reached, harmlessly, from dispatchDeferredRestore()'s own
    // fallback call - pendingDiskRestore is already false there by the time it calls this.
    pendingDiskRestore = false;
    // Captured at dispatch time, not when the background task actually starts its scan: see the
    // `generation` field javadoc (issue #6636) - this is what lets a later-dispatched build correctly
    // supersede an earlier one regardless of which finishes first.
    final long myGeneration = ++generation;
    final CountDownLatch latch = new CountDownLatch(1);
    readyLatch = latch;
    status = Status.BUILDING;
    buildError = null;
    // This scan starts after the bulk load that asked for it ended, so it reads all of it
    followUpRebuildPending = false;
    // Opened at dispatch, with the listeners armed, so no commit between now and publication escapes (issue #8378)
    final BuildWatch watch;
    try {
      watch = openBuildWatch();
    } catch (final RuntimeException | Error e) {
      failDispatch(latch, e);
      buildQueued.set(false);
      throw e;
    }
    // Track the queued task synchronously so a concurrent close()/drop() can wait for it
    // even before the virtual thread has had a chance to mount.
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        BUILD_PERMITS.acquireUninterruptibly();
        try {
          final long asOfTransactionId = currentLastTransactionId();
          // Before the scan, like the certificate: a replicated commit counted after this point may be missing from what it reads
          final long replicatedMark = replicatedCommits.get();
          // The build thread needs its own read transaction for database iteration
          database.begin();
          try {
            final long buildStart = System.currentTimeMillis();
            final Runnable beforeScan = beforeBuildScanForTest;
            if (beforeScan != null)
              beforeScan.run();
            final CSRBuilder builder = newCSRBuilder();
            builder.setScanObserver(watch);
            final CSRBuilder.CSRResult result = builder.build(vertexTypes, edgeTypes);
            final long durationMs = System.currentTimeMillis() - buildStart;

            boolean committed = false;
            synchronized (GraphAnalyticalView.this) {
              if (myGeneration == generation) {
                replicatedCommitsInBase = replicatedMark;
                publishBuild(result, durationMs, asOfTransactionId, vertexTypes, edgeTypes, watch);
                GraphAnalyticalView.this.notifyAll();
                committed = true;
              } else {
                closeBuildWatch(watch);
                LogManager.instance().log(this, Level.FINE,
                    "GraphAnalyticalView '%s': async build result discarded (superseded by a newer build/restore)", name);
              }
            }
            if (committed)
              invalidateGraphStatisticsCache();
          } finally {
            if (database.isTransactionActive())
              database.rollback();
          }
        } catch (final Exception | Error e) {
          // An Error too, OutOfMemoryError first: a build that dies of one without this would leave the view BUILDING for
          // good, its latch counted down and nothing on the way, so a waiter could not tell it from a slow one (issue #11011)
          synchronized (GraphAnalyticalView.this) {
            closeBuildWatch(watch);
            if (myGeneration == generation)
              failBackgroundWork(e);
            GraphAnalyticalView.this.notifyAll();
          }
          logBuildFailure("Async build", e);
        } finally {
          // Taken before the context goes, which is where the user this build runs its triggers as is kept
          final Runnable followUpRebuild = CallerUser.bindTriggers((DatabaseInternal) database, this::rebuildAfterPublication);
          // #4956: this virtual thread dies right after the task, but its DatabaseContext entry (pinning Binary
          // temp buffers) would otherwise linger until the next periodic sweep. Remove it before the latch is
          // released so callers observing readiness see a clean state.
          DatabaseContext.INSTANCE.removeCurrentThreadContexts();
          BUILD_PERMITS.release();
          buildQueued.set(false);
          latch.countDown();
          taskCompleted();
          // A bulk load ended while this build was scanning, or its lightweight edges disagreed with the graph: it
          // published STALE, and the next build reads the graph as it is now
          if (followUpRebuildPending)
            followUpRebuild.run();
        }
      });
    } catch (final RejectedExecutionException e) {
      closeBuildWatch(watch);
      // Same cleanup as a failed async build: the listeners armed before dispatch go, and the name is freed
      failBackgroundWork(e);
      this.notifyAll();
      buildQueued.set(false);
      latch.countDown();
      taskCompleted();
      LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': async build rejected (executor shut down)", name);
    }
  }

  /**
   * Waits until the view reaches READY status or the timeout expires.
   * <p>
   * If the view is still a deferred restore-from-disk (see #6632), this is one of the two ways — the
   * other being a real query, via {@link #checkBuilt()} — that dispatches it: an explicit status wait is
   * a legitimate signal that the caller wants the view actually resolved, not just optimistically READY.
   *
   * An {@code ASYNCHRONOUS} view also waits for the commits not merged yet (issue #10189).
   * <p>
   * A view behind on commits that reached the node as pages (issue #12250) asks for the rebuild it needs while it waits, no more
   * often than the backoff of {@link #REPLICATED_REBUILD_MIN_INTERVAL_MS} allows. Under commits that arrive faster than a rebuild
   * serves, it can stay behind and the wait runs to its timeout. An {@code OFF} view is rebuilt by nothing but an explicit rebuild,
   * so the wait returns false at once.
   *
   * @return true if the view is READY, false if the timeout elapsed or the build failed
   */
  public boolean awaitReady(final long timeout, final TimeUnit unit) {
    triggerDeferredDiskRestoreIfPending();
    final long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
    try {
      while (true) {
        final Status currentStatus;
        final CountDownLatch latch;
        synchronized (this) {
          currentStatus = status;
          latch = readyLatch;
          if (currentStatus == Status.READY) {
            final boolean behindReplicated = isBehindReplicatedCommits();
            if (!hasUnmergedAsyncChanges() && !behindReplicated)
              return true;
            // Shut down: what is still queued is never merged. OFF: a replicated commit leaves it STALE until it is rebuilt
            if (shutDown || (behindReplicated && updateMode == UpdateMode.OFF))
              return false;
            final long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0)
              return false;
            if (behindReplicated) {
              // Waiting is asking for the view: the rebuild it needs (issue #12250), asked for again once the backoff allows
              requestRebuildForReplicatedCommits();
              TimeUnit.NANOSECONDS.timedWait(this, Math.min(remainingNanos, TimeUnit.MILLISECONDS.toNanos(100)));
            } else
              // ASYNCHRONOUS: committed changes not merged yet (issue #10189). The merge notifies under this monitor
              TimeUnit.NANOSECONDS.timedWait(this, remainingNanos);
            continue;
          }
        }
        // STALE, or NOT_BUILT after a failed build or a shutdown: nothing is on the way, and the latch of the build that
        // ended is already counted down, so waiting on it again would spin until the timeout (issue #8403)
        if (currentStatus != Status.READY && currentStatus != Status.BUILDING)
          return false;
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0)
          return false;
        if (latch == null)
          return false;
        if (!latch.await(remainingNanos, TimeUnit.NANOSECONDS))
          return false;
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Drops this view: unregisters listeners, removes from registries and schema.
   * Call this when the view is no longer needed (user-initiated removal).
   */
  public void drop() {
    // Dropped views have no schema definition left to restore against, so persisting the CSR here
    // would just be written and immediately deleted below.
    shutdown(false);
    if (name != null) {
      GraphAnalyticalViewPersistence.remove(database, name);
      GraphAnalyticalViewCSRPersistence.delete(database, name);
      for (final ContractionHierarchy hierarchy : contractionHierarchies)
        CCHOrderPersistence.delete(hierarchy.orderFile());
    }
  }

  /**
   * Shuts down this view without removing the schema definition.
   * Called during database close to release resources while preserving persistence.
   * <p>
   * Blocks (up to {@link #SHUTDOWN_AWAIT_MS}) for any queued or in-flight async build/compaction
   * to drain. This prevents a worker virtual thread from racing the database close path: without
   * this wait the worker can wake up after close() has cleared the per-thread transaction context
   * (or even closed the database) and crash with a misleading SEVERE log line.
   */
  public void shutdown() {
    shutdown(true);
  }

  /**
   * Takes this view out of service for good because a type it names was renamed (issue #10368): its snapshot and every
   * structure built with it are keyed by the old name, so the view does not carry the rename itself, the view built from the
   * renamed definition replaces it. Runs inside the schema session that publishes the rename, under the database write lock,
   * so it does not wait for a build in flight - which may need that lock to finish - as {@link #shutdown()} does: that build
   * finds the view shut down and publishes nothing. Its persisted CSR and contraction orders are deleted, they name the old
   * types.
   */
  void retireForTypeRename() {
    shutdown(false, false);
    if (name != null) {
      GraphAnalyticalViewCSRPersistence.delete(database, name);
      for (final ContractionHierarchy hierarchy : contractionHierarchies)
        CCHOrderPersistence.delete(hierarchy.orderFile());
    }
  }

  private void shutdown(final boolean persistCsr) {
    shutdown(persistCsr, true);
  }

  private void shutdown(final boolean persistCsr, final boolean awaitTasks) {
    // a hierarchy being prepared stops at its next check instead of holding the wait below
    for (final ContractionHierarchy hierarchy : contractionHierarchies)
      hierarchy.close();
    if (awaitTasks)
      awaitInFlightTasks(shutdownAwaitMs);
    synchronized (this) {
      // A build or compaction still scanning past the wait above must not publish, and re-arm the listeners, on a
      // view that is gone (issue #8403). Nor may the view keep saying BUILDING: that build will never publish it
      ++generation;
      shutDown = true;
      if (status == Status.BUILDING)
        status = snapshot != null ? Status.STALE : Status.NOT_BUILT;
      // Runs the persist-to-disk write (when eligible) while holding this instance's monitor: any concurrent
      // awaitReady()/getStatus() caller blocks for the duration of the write - accepted
      // because it only happens once per close and is gated by GAV_PERSIST_CSR.
      // A change still queued (its merge task outlived the wait above) goes into the overlay first: the snapshot then
      // carries changes and is not persisted, rather than persisted without them under a certificate the next open rejects.
      // A view dropped has nothing to persist, and its queue is only discarded
      if (persistCsr) {
        mergeQueuedAsyncDeltas();
        persistCsrIfPossible();
        persistContractionOrdersIfPossible();
      }
      discardQueuedAsyncDeltas();
      unregisterChangeListeners();
      GraphTraversalProviderRegistry.unregister(database, this);
      if (name != null)
        GraphAnalyticalViewRegistry.unregister(database, name, this);
    }
    invalidateGraphStatisticsCache();
  }

  /**
   * Clears the database-scoped {@link com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider}
   * multiplicity cache whenever this view transitions between being available and unavailable as a
   * {@link GraphTraversalProvider} (initial build, or shutdown/drop). Without this, a mean-edges estimate
   * cached from sampling (before this view existed, or after it was dropped) would keep being served
   * unchanged even though a newly built view could now answer it exactly - the count-stamp alone cannot
   * detect this, since building or dropping a view does not change the edge type's record count.
   * <p>
   * Not called from the incremental delta/compaction rebuild paths: those fire on data mutations, which
   * already change the edge count and invalidate the cache stamp on their own.
   */
  private void invalidateGraphStatisticsCache() {
    final Database unwrapped = DatabaseInternal.unwrap(database);
    if (unwrapped instanceof DatabaseInternal di && di.getGraphStatisticsCache() != null)
      di.getGraphStatisticsCache().clear();
  }

  /**
   * Waits up to {@code timeoutMs} for any queued or running async build/compaction to finish.
   * Counter is incremented synchronously when a task is scheduled, so this wait covers tasks
   * that have not yet started executing on the shared virtual-thread pool.
   */
  private void awaitInFlightTasks(final long timeoutMs) {
    if (inFlightTasks.get() == 0)
      return;
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    synchronized (inFlightMonitor) {
      while (inFlightTasks.get() > 0) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
          LogManager.instance().log(this, Level.WARNING,
              "GraphAnalyticalView '%s': %d in-flight task(s) did not settle within %d ms during shutdown",
              name, inFlightTasks.get(), timeoutMs);
          return;
        }
        try {
          final long waitMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
          inFlightMonitor.wait(waitMs);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void taskCompleted() {
    if (inFlightTasks.decrementAndGet() == 0) {
      synchronized (inFlightMonitor) {
        inFlightMonitor.notifyAll();
      }
    }
  }

  /**
   * Returns true when {@code e} (or any cause in its chain) reflects the database closing
   * out from under an in-flight build or compaction. These races are benign: the user closed
   * the database while a virtual-thread build was still queued or just dispatched, so the
   * worker correctly aborts. We log them at FINE instead of SEVERE so they don't pollute logs.
   */
  private static boolean isBenignShutdownError(final Throwable e) {
    Throwable current = e;
    while (current != null) {
      if (current instanceof DatabaseIsClosedException || current instanceof TransactionException)
        return true;
      current = current.getCause();
    }
    return false;
  }

  /**
   * The one answer to "what happens to a view whose background work failed" (issue #11032), given by every handler of an
   * asynchronous build and of a deferred restore from disk, whether the task ran and failed or the executor refused it. Called
   * holding this view's monitor, by the generation the failure belongs to.
   * <p>
   * With a snapshot the view keeps serving it, STALE. With nothing to serve it goes FAILED and leaves: its change listeners and
   * its traversal provider are unregistered, and so is its name, so a CREATE of the same name builds it afresh, while the reason
   * stays in the registry for the schema row until the view is built again or dropped. A restore failing does not say the
   * definition is bad, but neither does a build failing of an {@link OutOfMemoryError}: both leave a view with nothing to
   * serve, and the definition stays persisted either way.
   * <p>
   * The name is freed only while this is still the view registered under it. A view dropped and re-created meanwhile must not
   * lose its successor to the old one's failure, and a database closing empties the registry first, where recording the
   * failure would pin the closed database in it.
   */
  private void failBackgroundWork(final Throwable e) {
    buildError = e;
    if (snapshot != null) {
      status = Status.STALE;
      return;
    }
    status = Status.FAILED;
    unregisterChangeListeners();
    GraphTraversalProviderRegistry.unregister(database, this);
    if (name != null)
      GraphAnalyticalViewRegistry.unregisterFailed(database, name, this, e);
  }

  /**
   * Logs a build or restore that failed in the background, at SEVERE with the view's name unless the database was closing.
   * An {@link OutOfMemoryError} says what to change, since the stack trace of an allocation says nothing useful.
   */
  private void logBuildFailure(final String what, final Throwable e) {
    // Quiet only when the view or the database is really going away: a transaction failure of a live build is a failure
    if (isBenignShutdownError(e) && (shutDown || !database.isOpen()))
      LogManager.instance().log(this, Level.FINE, "%s of GraphAnalyticalView '%s' aborted because the database is closing", what,
          name);
    else if (e instanceof OutOfMemoryError)
      LogManager.instance().log(this, Level.SEVERE,
          "%s of GraphAnalyticalView '%s' failed: it ran out of heap (max heap %s, page cache %s). The view is %s. Raise the heap "
              + "(-Xmx) or lower %s, then rebuild it with REBUILD GRAPH ANALYTICAL VIEW", what, name,
          FileUtils.getSizeAsString(Runtime.getRuntime().maxMemory()),
          FileUtils.getSizeAsString(database.getConfiguration().getValueAsLong(GlobalConfiguration.MAX_PAGE_RAM) * 1024 * 1024),
          status, GlobalConfiguration.MAX_PAGE_RAM.getKey());
    else
      LogManager.instance().log(this, Level.SEVERE, "%s of GraphAnalyticalView '%s' failed", e, what, name);
  }

  // --- GraphTraversalProvider SPI ---

  /**
   * Whether {@code user} may read the records of every bucket this view holds: the buckets of every vertex and edge type its filter
   * covers, sub-types included, and the ones its snapshot was scanned from or has taken records of since, which a type that left the
   * filter may still own until the view has rebuilt. One read check per bucket, the one the record path makes when it opens the
   * bucket.
   */
  @Override
  public boolean isReadableBy(final SecurityDatabaseUser user) {
    if (user == null)
      return true;
    final int[] bucketIds = coveredBucketIds();
    for (int i = 0; i < bucketIds.length; i++)
      if (!user.requestAccessOnFile(bucketIds[i], SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
    return true;
  }

  /** The file ids {@link #isReadableBy} checks, computed once per snapshot, schema version and types-change serial. */
  private int[] coveredBucketIds() {
    final Snapshot snap = snapshot;
    final LocalSchema schema = database.getSchema().getEmbedded();
    // Both read BEFORE the types are walked: a change made meanwhile leaves an entry for the older version
    final long version = schema.getVersion();
    final long serial = schema.getTypesChangeSerial();
    final CoveredBuckets cached = coveredBuckets;
    if (cached != null && cached.snapshot() == snap && cached.schemaVersion() == version && cached.typesSerial() == serial)
      return cached.bucketIds();

    final IntHashSet ids = new IntHashSet();
    for (final DocumentType type : schema.getTypes())
      if ((type instanceof VertexType && coversVertexTypeByFilter(type)) || (type instanceof EdgeType && coversEdgeTypeByFilter(type)))
        for (final Bucket bucket : type.getBuckets(false))
          ids.add(bucket.getFileId());
    if (snap != null) {
      final NodeIdMapping mapping = snap.nodeMapping;
      if (mapping != null)
        for (int i = 0; i < mapping.getNumBuckets(); i++)
          ids.add(mapping.getBucketId(i));
      if (snap.edgeTypeBuckets != null)
        for (final int[] edgeBuckets : snap.edgeTypeBuckets.values())
          addAll(ids, edgeBuckets);
      // The commits taken in since the scan: neither of the above names the buckets of a type created after it. A commit publishes a
      // new snapshot, so this is walked again with it
      final DeltaOverlay overlay = snap.overlay;
      if (overlay != null) {
        addAll(ids, overlay.getOverflowVertexBuckets());
        for (final String edgeType : overlay.getAddedEdgeTypes())
          addAll(ids, overlay.getAddedEdgeBuckets(edgeType));
      }
    }
    final int[] bucketIds = ids.toArray();
    coveredBuckets = new CoveredBuckets(snap, version, serial, bucketIds);
    return bucketIds;
  }

  private static void addAll(final IntHashSet ids, final int[] values) {
    if (values != null)
      for (final int value : values)
        ids.add(value);
  }

  @Override
  public boolean coversVertexType(final String typeName) {
    if (typeName == null) {
      if (vertexTypes == null)
        return true; // built without filter = all types
      // the version is read before the scan: a type created meanwhile leaves a cached entry for the older version
      final long version = database.getSchema().getEmbedded().getVersion();
      VertexCoverage cached = allVertexTypesCovered;
      if (cached == null || cached.schemaVersion() != version) {
        cached = new VertexCoverage(version, unlistedVertexBuckets(), joinedVertexTypes());
        allVertexTypesCovered = cached;
      }
      if (cached.unlistedBuckets() == null)
        return false;
      if (cached.joinedTypes().length > 0 && !holdsAllJoinedVertexTypes(cached.joinedTypes(), version))
        return false;
      // An unlisted vertex type breaks coverage only once it holds a vertex: no walk can reach a type that has none. The
      // common case is an abstract parent whose records all live in listed sub-types (LSQB's Message over Post and
      // Comment), which made the view unusable for every walk (#9301 follow-up). Read per call, not cached, because a
      // record created in such a type changes the answer without changing the schema. Committed records only: a caller
      // whose transaction holds changes is refused the view by the registry (GraphTraversalProviderRegistry.isWithheld)
      for (final LocalBucket bucket : cached.unlistedBuckets())
        if (!isCommittedEmpty(bucket))
          return false;
      return true;
    }
    if (vertexTypes == null || containsType(vertexTypes, typeName))
      return true; // we include all vertex types, or this one is listed
    final DocumentType type = database.getSchema().getTypeOrNull(typeName);
    return type != null && coversVertexTypeByFilter(type) && holdsJoinedVertexType(type);
  }

  /**
   * Whether a vertex of {@code typeName} that is being written is one the view is built over: the type is listed, or sits under
   * a listed one (issue #10208). It is what the commit listeners route the vertex by, and it is decided by the schema alone,
   * like {@link #coversEdgeType}.
   * <p>
   * Not by {@link #coversVertexType}, which also asks whether the base CSR HOLDS the type's vertices. A listener that routed by
   * that lost the vertex of a type attached to a listed one after the scan (issue #10491): the type held committed vertices the
   * scan never read, so the answer was no, the listener dropped the vertex, and the rebuild that answer dispatches - from inside
   * the writing transaction - scanned before it committed and read the vertex from nowhere, while the delta that would have
   * carried it had never been collected. Routed by the filter, the vertex reaches the overlay and the rebuild's watch like any
   * other, and whether the view is SERVED for the type stays {@link #coversVertexType}'s call.
   */
  boolean routesVertexType(final String typeName) {
    if (vertexTypes == null || containsType(vertexTypes, typeName))
      return true;
    final DocumentType type = database.getSchema().getTypeOrNull(typeName);
    return type != null && coversVertexTypeByFilter(type);
  }

  /**
   * The view meets a vertex type the first time one of its vertices is written, and takes its verdict on the type then:
   * whether the base CSR holds it (issue #10208). Taken at that moment because it is what tells a type created after the scan
   * (empty, every vertex heard since) from one attached to the family with vertices the scan never read, which no later question
   * can: by then both hold vertices. A type listed by name, or outside the family, has no verdict to take. Decided once per base
   * CSR and schema version, so a repeat write to the type costs a map lookup.
   */
  void meetWrittenVertexType(final String typeName) {
    if (vertexTypes == null || containsType(vertexTypes, typeName))
      return;
    final DocumentType type = database.getSchema().getTypeOrNull(typeName);
    if (type != null && coversVertexTypeByFilter(type))
      holdsJoinedVertexType(type);
  }

  private boolean holdsAllJoinedVertexTypes(final DocumentType[] joinedTypes, final long version) {
    final Snapshot snap = snapshot;
    if (snap == null)
      return true;
    final JoinedCoverage cached = joinedCoverage;
    if (cached != null && cached.scannedWith() == snap.nodeMapping && cached.schemaVersion() == version)
      return cached.allHeld();
    boolean allHeld = true;
    for (final DocumentType joined : joinedTypes)
      if (!holdsJoinedVertexType(joined)) {
        allHeld = false;
        break;
      }
    joinedCoverage = new JoinedCoverage(snap.nodeMapping, version, allHeld);
    return allHeld;
  }

  /** The vertex types the filter covers without listing them by name: the sub-types of the listed ones. */
  private DocumentType[] joinedVertexTypes() {
    final List<DocumentType> joined = new ArrayList<>();
    for (final DocumentType dt : database.getSchema().getTypes())
      if (dt instanceof VertexType && !containsType(vertexTypes, dt.getName()) && coversVertexTypeByFilter(dt))
        joined.add(dt);
    return joined.toArray(new DocumentType[0]);
  }

  /**
   * Whether the base CSR, with its overlay, holds the vertices of {@code type}, a sub-type of a listed type (issue #10208).
   * It does when its scan read the type, or when the type had no committed vertex the first time the view met it after
   * the scan: it was created since, and its vertices reached the overlay one commit at a time. An existing type attached
   * to a listed one since the scan holds vertices the view never read: the view does not claim it, and rebuilds (OFF:
   * turns STALE) to take it in. Decided once per base CSR, and carried over a schema change for the types still covered.
   */
  private boolean holdsJoinedVertexType(final DocumentType type) {
    final Snapshot snap = snapshot;
    // No CSR yet: the build in flight scans the family as it is when it starts, and its watch takes in what commits since
    if (snap == null)
      return true;
    final long version = database.getSchema().getEmbedded().getVersion();
    JoinedVertexTypes joined = joinedVertexTypes;
    if (joined == null || joined.scannedWith() != snap.nodeMapping || joined.schemaVersion() != version) {
      final ConcurrentMap<String, Boolean> verdicts = new ConcurrentHashMap<>();
      if (joined != null && joined.scannedWith() == snap.nodeMapping)
        // A schema change carries the verdicts over for the types still in the family: a type detached and attached again
        // is asked again, with whatever vertices it holds by then
        for (final Map.Entry<String, Boolean> verdict : joined.verdicts().entrySet()) {
          final DocumentType still = database.getSchema().getTypeOrNull(verdict.getKey());
          if (still != null && coversVertexTypeByFilter(still))
            verdicts.put(verdict.getKey(), verdict.getValue());
        }
      joined = new JoinedVertexTypes(snap.nodeMapping, version, verdicts);
      joinedVertexTypes = joined;
    }
    final String name = type.getName();
    final Boolean known = joined.verdicts().get(name);
    if (known != null)
      return known;

    final boolean holds = isScanned(snap.nodeMapping, name) || hasNoCommittedRecord(type);
    if (joined.verdicts().putIfAbsent(name, holds) == null && !holds)
      dispatchTypeChangeRebuild("vertex type '" + name + "' joined the view's types with records its CSR does not hold", null);
    return holds;
  }

  private static boolean isScanned(final NodeIdMapping mapping, final String typeName) {
    for (int i = 0; i < mapping.getNumBuckets(); i++)
      if (typeName.equals(mapping.getBucketTypeName(i)))
        return true;
    return false;
  }

  private static boolean hasNoCommittedRecord(final DocumentType type) {
    for (final Bucket bucket : type.getBuckets(false))
      if (!(bucket instanceof LocalBucket localBucket) || !isCommittedEmpty(localBucket))
        return false;
    return true;
  }

  /**
   * Hands {@link #onTypeChange} to the build executor: the coverage check that found the change is asked on the query path,
   * which must neither wait for this instance's monitor nor start a rebuild itself. Until it runs, the view already answers as
   * the check found.
   *
   * @param change      what happened to the view's types, for the log
   * @param stillNeeded asked under the monitor when the task runs: whether no rebuild has published since the check (see
   *                    {@link #unlessRebuiltSince}), or null when the task is due whatever happened. A build that published in
   *                    between has read the types as they are
   */
  private void dispatchTypeChangeRebuild(final String change, final BooleanSupplier stillNeeded) {
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        try {
          if (!shutDown)
            onTypeChange(change, stillNeeded);
        } finally {
          taskCompleted();
          DatabaseContext.INSTANCE.removeCurrentThreadContexts();
        }
      });
    } catch (final RejectedExecutionException e) {
      // Shutting down: nothing left to rebuild
      taskCompleted();
    }
  }

  /**
   * The view's CSR no longer matches its types: a type holding records no scan read joined the listed family (see
   * {@link #holdsJoinedVertexType} and {@link #holdsJoinedEdgeTypes}), or an edge or vertex type its CSR holds left it (see
   * {@link #holdsOnlyCoveredEdgeTypes} and {@link #holdsOnlyCoveredVertexTypes}).
   */
  synchronized void onTypeChange(final String change, final BooleanSupplier stillNeeded) {
    // A rebuild (a REBUILD of an OFF view, or one that ran for another reason) may have published since the check that found the
    // change, having read the types as they are: marking the snapshot it published STALE would put out of service a view that was
    // just repaired
    if (stillNeeded != null && !stillNeeded.getAsBoolean())
      return;
    LogManager.instance().log(this, Level.INFO, "GraphAnalyticalView '%s': %s; %s", name, change,
        updateMode == UpdateMode.OFF ? "marking it STALE" : "rebuilding");
    if (updateMode == UpdateMode.OFF) {
      status = Status.STALE;
      return;
    }
    followUpRebuildPending = true;
    rebuildAfterPublication();
  }

  /**
   * Whether the vertex types this view was built with hold {@code type}: it is listed, or one of its super-types is, because
   * a type brings its sub-types along, as it does on the record path and as an edge type does in the view (issue #10208).
   */
  private boolean coversVertexTypeByFilter(final DocumentType type) {
    if (vertexTypes == null || containsType(vertexTypes, type.getName()))
      return true;
    for (final String listed : vertexTypes)
      if (type.instanceOf(listed))
        return true;
    return false;
  }

  /** The own buckets of the vertex types this view does not hold, or null when one of them is not a {@link LocalBucket}. */
  private LocalBucket[] unlistedVertexBuckets() {
    final List<LocalBucket> unlisted = new ArrayList<>();
    for (final DocumentType dt : database.getSchema().getTypes())
      if (dt instanceof VertexType && !coversVertexTypeByFilter(dt))
        for (final Bucket bucket : dt.getBuckets(false)) {
          if (!(bucket instanceof LocalBucket localBucket))
            return null;
          unlisted.add(localBucket);
        }
    return unlisted.toArray(new LocalBucket[0]);
  }

  /**
   * Whether {@code bucket} holds no committed record, with no scan and none of the per-user permission check of
   * {@link LocalBucket#count()}: the committed counter, or, while that is not known yet (a fresh open with no statistics,
   * an unclean shutdown), a bucket with no page written. A bucket that cannot be proven empty counts as holding a record:
   * one that was emptied but whose counter reads -1 keeps the view partial until the counter is known again (the next
   * {@code count(*)} on the type recounts it).
   */
  private static boolean isCommittedEmpty(final LocalBucket bucket) {
    final long count = bucket.getCachedRecordCount();
    return count == 0 || (count < 0 && bucket.getTotalPages() == 0);
  }

  @Override
  public boolean coversEdgeType(final String edgeTypeName) {
    if (edgeTypeName == null) {
      if (edgeTypes == null)
        return true; // built without filter = all types
      // Check if explicit types cover all edge types in the schema
      for (final DocumentType dt : database.getSchema().getTypes())
        if (dt instanceof EdgeType && !coversEdgeTypeByFilter(dt))
          return false;
      return true;
    }
    if (edgeTypes == null)
      return true; // we include all edge types
    if (containsType(edgeTypes, edgeTypeName))
      return true;
    final DocumentType type = database.getSchema().getTypeOrNull(edgeTypeName);
    return type != null && coversEdgeTypeByFilter(type);
  }

  /**
   * Whether every edge of the database is in this view: every edge type is materialized ({@link #coversEdgeType}
   * with {@code null}), or the edge types that are not hold no edge (issue #9915). A schema that grows an edge type the
   * view does not list - empty, or used by another part of the application - otherwise turned away every request that
   * names no edge type, which means "all of them", however little the new type changed what such a request walks.
   * <p>
   * Bucket counts cannot prove a type empty: a lightweight edge has no record. What proves it is the scan that built the
   * snapshot, which reads every entry of every edge list it walks, whatever its type, and the view's listeners, which
   * hear every edge written since - record or lightweight, one by one or in bulk. Read per call, never cached: an edge
   * written changes the answer without changing the schema, which is also why the plans the query engines cache are
   * not given this answer ({@link #coversEdgeType} stays the schema-only check they rely on) and only a per-call lookup
   * such as {@link ContractionHierarchy#find} is.
   */
  public boolean coversEveryEdge() {
    if (!holdsJoinedEdgeTypes())
      return false;
    if (coversEdgeType(null))
      return true;
    final Snapshot snap = snapshot;
    if (snap == null || snap.uncoveredEdgeFreeAsOf < 0 || snap.uncoveredEdgeFreeAsOf != uncoveredEdgeWrites.get())
      return false;
    // A type the scan materialized that the filter no longer covers (its super-type changed) holds edges the scan did
    // not count as uncovered
    if (snap.scannedEdgeTypes != null)
      for (final DocumentType dt : database.getSchema().getTypes())
        if (dt instanceof EdgeType && !coversEdgeTypeByFilter(dt) && snap.scannedEdgeTypes.contains(dt.getName()))
          return false;
    return true;
  }

  /**
   * An edge of {@code edgeTypeName}, a type this view does not materialize, was written (issue #9915): see
   * {@link #coversEveryEdge()} and, for the type joining the filter later, {@link #holdsJoinedEdgeTypes()} (issue #10214).
   */
  void onUncoveredEdgeWritten(final String edgeTypeName) {
    if (edgeTypeName == null) {
      uncoveredEdgeWrites.incrementAndGet();
      return;
    }
    UncoveredEdgeType type = uncoveredEdgeTypes.get(edgeTypeName);
    if (type == null)
      type = uncoveredEdgeTypes.computeIfAbsent(edgeTypeName, UncoveredEdgeType::new);
    noteUncoveredEdgeWrite(type);
    // TOLD AT THE CREATION, BUT A SCAN CANNOT READ THE EDGE BEFORE ITS COMMIT: ONE CREATED BEFORE A SCAN SAMPLED ITS MARK AND
    // COMMITTED AFTER IS NOT IN THAT SCAN, SO THE COMMIT MOVES THE COUNTER AGAIN, PAST THE MARK. ONCE PER TYPE AND TRANSACTION
    if (database instanceof DatabaseInternal internal) {
      final TransactionContext tx = internal.getTransactionIfExists();
      if (tx != null && tx.isActive())
        tx.addAfterCommitCallbackIfAbsent(type.commitKey, type.onCommit);
    }
  }

  private void noteUncoveredEdgeWrite(final UncoveredEdgeType type) {
    type.lastWrite.accumulateAndGet(uncoveredEdgeWrites.incrementAndGet(), Math::max);
  }

  /**
   * Whether the base CSR, with its overlay, holds the edges of every edge type the filter covers without listing it: a sub-type
   * of a listed type (issue #10214). One created after the scan was empty then, and the overlay has held its edges since. An
   * existing type attached to a listed one since the scan brings edges no scan read, and a hop on the listed type, which reads
   * its sub-types' slices, would miss them: the view is not served until it has rebuilt (OFF: it turns STALE).
   * <p>
   * {@link #coversEdgeType} cannot give this answer: it is the schema-only check the cached query plans rely on and the one the
   * listeners route a written edge to the overlay by, while this one depends on the edges written. So it is asked where the view
   * is served - {@link #isReady()} - and by {@link #coversEveryEdge()}. Decided once per base CSR and schema version; the decision
   * that finds a type unheld dispatches its rebuild, which makes this the one side effect of {@link #isReady()} besides the deferred
   * restore.
   */
  private boolean holdsJoinedEdgeTypes() {
    if (edgeTypes == null)
      // EVERY EDGE TYPE IS MATERIALIZED: NONE CAN JOIN
      return true;
    final Snapshot snap = snapshot;
    // No CSR yet: the build in flight scans the family as it is when it starts, and its watch takes in what commits since
    if (snap == null)
      return true;
    final long version = database.getSchema().getEmbedded().getVersion();
    final JoinedEdgeCoverage cached = joinedEdgeCoverage.get();
    if (cached != null && cached.scannedWith() == snap.csrPerType && cached.schemaVersion() == version)
      return cached.allHeld();

    String unheld = null;
    for (final DocumentType dt : database.getSchema().getTypes())
      if (dt instanceof EdgeType && !containsType(edgeTypes, dt.getName()) && coversEdgeTypeByFilter(dt) && !holdsJoinedEdgeType(dt,
          snap)) {
        unheld = dt.getName();
        break;
      }
    // Two threads missing the cache at once compute the same verdict; only the one that publishes it dispatches the rebuild
    if (joinedEdgeCoverage.compareAndSet(cached, new JoinedEdgeCoverage(snap.csrPerType, version, unheld == null)) && unheld != null)
      dispatchTypeChangeRebuild("edge type '" + unheld + "' joined the view's types with records its CSR does not hold", null);
    return unheld == null;
  }

  /**
   * Whether the CSR holds the edges of {@code type}, a sub-type of a listed edge type: the scan materialized it, or the type was
   * created after the listeners were armed - so every edge of it was heard - and is proven to hold no edge the CSR lacks: the scan
   * met none of its buckets among the edges it did not materialize, and none was written while the type was not covered since the
   * scan started. A bucket count cannot prove an edge type empty: a lightweight edge has no record, and a transaction still open
   * holds edges no count shows yet.
   * <p>
   * A type the scan materialized is not held on its name alone (issue #12507): it may have left the filter since (detached from the
   * listed type) and been written to there, an edge no listener of the view heard, before it was attached again.
   */
  private boolean holdsJoinedEdgeType(final DocumentType type, final Snapshot snap) {
    final String name = type.getName();
    final UncoveredEdgeType written = uncoveredEdgeTypes.get(name);
    if (snap.csrPerType.containsKey(name) || (snap.scannedEdgeTypes != null && snap.scannedEdgeTypes.contains(name)))
      // THE SCAN READ A TYPE OF THIS NAME, BUT AN EDGE WRITTEN SINCE, WHILE THE TYPE WAS NOT COVERED, WAS HEARD BY NOBODY: A TYPE
      // DETACHED, WRITTEN TO AND ATTACHED AGAIN HOLDS AN EDGE THE CSR LACKS (#12507). A MARK THAT IS NOT KNOWN PROVES NOTHING
      return written == null || (snap.uncoveredWritesMark >= 0 && written.lastWrite.get() <= snap.uncoveredWritesMark);
    if (snap.uncoveredWritesMark < 0 || snap.uncoveredEdgeBuckets == null || edgeTypesWhenArmed.contains(name))
      return false;
    for (final int bucketId : type.getBucketIds(false))
      if (snap.uncoveredEdgeBuckets.contains(bucketId))
        return false;
    return written == null || written.lastWrite.get() <= snap.uncoveredWritesMark;
  }

  /**
   * Whether every edge slice the snapshot holds, in its base or in its overlay, is of a type the filter still covers (issues
   * #12032, #12039). A type leaves the filter while the snapshot keeps its slice under its old name: dropped (a sub-type of a
   * listed type is not refused), detached from the listed type ({@code SUPERTYPE -}), or renamed (the definition names only the
   * listed types, so a sub-type's slice keeps the name it was scanned with). No commit follows such a change to replace the
   * snapshot, and its slice went on answering the hops and the counts that read every slice, and the view's edge count. The view
   * is not served until it has rebuilt (OFF: it turns STALE). Decided once per snapshot, schema version and types-change serial
   * (the serial is what moves for a DDL statement inside an open transaction, whose schema save waits for the commit); the
   * decision that finds a slice left behind dispatches the rebuild.
   * <p>
   * A slice is identified by the buckets of the type it was scanned from, not by its name alone (issue #12507): a name that
   * resolves to another type after two DDL statements with no read of the view between them, a type dropped and created again or a
   * rename swap, owns other buckets, and file ids are not reused. A type that owns more than the slice was scanned from (ALTER TYPE
   * ... BUCKET +) still holds it. A type detached, written to and attached again is not seen here, its slice is still its own: see
   * {@link #holdsJoinedEdgeType}.
   */
  private boolean holdsOnlyCoveredEdgeTypes() {
    final Snapshot snap = snapshot;
    if (snap == null)
      return true;
    final LocalSchema schema = database.getSchema().getEmbedded();
    // Both read BEFORE the slices are looked at: a type that changes while they are, moves one of them past the pair the verdict
    // is stored with, and the next call decides again
    final long version = schema.getVersion();
    final long serial = schema.getTypesChangeSerial();
    final SliceCoverage cached = snap.sliceCoverage.get();
    if (cached != null && cached.isCurrent(version, serial))
      return cached.allCovered();

    // The slices of the base, then the ones only the overlay holds: no merged set is built per decision (a snapshot a commit
    // replaces is decided again)
    String left = firstLeftEdgeSlice(snap, snap.csrPerType.keySet(), null);
    if (left == null && snap.overlay != null)
      left = firstLeftEdgeSlice(snap, snap.overlay.getAddedEdgeTypes(), snap.overlay);
    // Two threads missing the verdict at once compute the same one; only the one that publishes it dispatches the rebuild
    if (snap.sliceCoverage.compareAndSet(cached, new SliceCoverage(version, serial, left == null)) && left != null)
      dispatchTypeChangeRebuild("the CSR holds the edges of type '" + left
          + "', which the view's edge types no longer cover (dropped, renamed, detached from a listed type or replaced by another type of "
          + "that name)",
          unlessRebuiltSince(snap));
    return left == null;
  }

  /**
   * What a task dispatched about {@code snap} asks under the monitor: whether the view still holds the CSR that {@code snap} was
   * decided for. A commit replaces the snapshot and keeps the CSR, so the change is still there to be taken in; a build that
   * published has read the types as they are, and any slice it holds is decided again, on its own snapshot. The change is not
   * decided afresh: a type detached, written to and attached again before the task runs would hold its slice, and the rebuild
   * that takes in the edges it was written while detached would be dropped.
   */
  private BooleanSupplier unlessRebuiltSince(final Snapshot snap) {
    final Map<String, CSRAdjacencyIndex> base = snap.csrPerType;
    return () -> {
      final Snapshot current = snapshot;
      return current != null && current.csrPerType == base;
    };
  }

  /** {@link #unlessRebuiltSince} for the snapshot the view holds now, for the tests that play the task of an earlier check. */
  BooleanSupplier unlessRebuiltSinceNow() {
    final Snapshot snap = snapshot;
    return snap == null ? () -> false : unlessRebuiltSince(snap);
  }

  /**
   * The first of {@code slices} that is no longer the edge type the filter covers that it was scanned from, or null when all still
   * are: no type of that name, not an edge type, not covered, or another type that owns other buckets (issue #12507).
   *
   * @param overlay the overlay the slices are the added edge types of, null for the slices of the base: the slice of a type the scan
   *                did not read has no scanned buckets, and is told by the buckets of the edges the overlay holds for it
   */
  private String firstLeftEdgeSlice(final Snapshot snap, final Collection<String> slices, final DeltaOverlay overlay) {
    for (final String slice : slices) {
      final DocumentType type = database.getSchema().getTypeOrNull(slice);
      if (!(type instanceof EdgeType) || !type.getName().equals(slice) || !coversEdgeTypeByFilter(type) || !ownsSliceBuckets(snap,
          overlay, type))
        return slice;
    }
    return null;
  }

  /**
   * Whether {@code type}, the type now holding the name of a slice, owns every bucket the slice was scanned from, or written to when
   * the scan did not read the type. A subset, not an equality: a type given another bucket keeps its slice, and the edges written
   * to that bucket are heard like any other of a covered type. Without a record of the buckets (a legacy snapshot), the name stands.
   */
  private static boolean ownsSliceBuckets(final Snapshot snap, final DeltaOverlay overlay, final DocumentType type) {
    final String slice = type.getName();
    int[] recorded = snap.edgeTypeBuckets != null ? snap.edgeTypeBuckets.get(slice) : null;
    if (recorded == null && overlay != null)
      recorded = overlay.getAddedEdgeBuckets(slice);
    if (recorded == null)
      return true;
    final List<Integer> owned = type.getBucketIds(false);
    for (final int bucketId : recorded)
      if (!owned.contains(bucketId))
        return false;
    return true;
  }

  /**
   * Whether the snapshot is known to hold an edge slice (see {@link #holdsOnlyCoveredEdgeTypes}) or the vertices of a bucket (see
   * {@link #holdsOnlyCoveredVertexTypes}) its types no longer cover.
   */
  private boolean holdsLeftTypes(final Snapshot snap) {
    if (snap == null)
      return false;
    final SliceCoverage edges = snap.sliceCoverage.get();
    final SliceCoverage vertices = snap.nodeBucketCoverage.get();
    final boolean edgesLeft = edges != null && !edges.allCovered();
    final boolean verticesLeft = vertices != null && !vertices.allCovered();
    if (!edgesLeft && !verticesLeft)
      return false;
    final LocalSchema schema = database.getSchema().getEmbedded();
    final long version = schema.getVersion();
    final long serial = schema.getTypesChangeSerial();
    return (edgesLeft && edges.isCurrent(version, serial)) || (verticesLeft && vertices.isCurrent(version, serial));
  }

  /**
   * Whether every vertex the snapshot holds, in its node mapping or in its overlay, is in a bucket still owned by a vertex type the
   * filter covers (issue #12549): the vertex-side counterpart of {@link #holdsOnlyCoveredEdgeTypes}. A sub-type of a listed type
   * leaves the view while the snapshot keeps its vertices: dropped ({@code DROP TYPE ... UNSAFE} is not refused for a sub-type),
   * detached from the listed type ({@code SUPERTYPE -}), renamed (the node mapping names each bucket by the type it was scanned
   * from), or dropped and created again under the same name. The coverage checks that start from the schema
   * ({@link #coversVertexType}) cannot see a type that is no longer in it, so the view went on answering every whole-graph procedure
   * and count with the vertices of the dropped type. This one starts from what the snapshot holds. The view is not served until it
   * has rebuilt (OFF: it turns STALE). Decided once per snapshot, schema version and types-change serial; the decision that finds a
   * bucket left behind dispatches the rebuild.
   * <p>
   * A bucket is identified by its file id, which is never reused: a type of the same name that does not own it is not the type the
   * vertices were scanned from. A type that owns more buckets than it did ({@code ALTER TYPE ... BUCKET +}) still holds them.
   */
  private boolean holdsOnlyCoveredVertexTypes() {
    final Snapshot snap = snapshot;
    if (snap == null)
      return true;
    final LocalSchema schema = database.getSchema().getEmbedded();
    // Both read BEFORE the buckets are looked at, as in holdsOnlyCoveredEdgeTypes()
    final long version = schema.getVersion();
    final long serial = schema.getTypesChangeSerial();
    final SliceCoverage cached = snap.nodeBucketCoverage.get();
    if (cached != null && cached.isCurrent(version, serial))
      return cached.allCovered();

    final String left = firstLeftNodeBucket(snap);
    // Two threads missing the verdict at once compute the same one; only the one that publishes it dispatches the rebuild
    if (snap.nodeBucketCoverage.compareAndSet(cached, new SliceCoverage(version, serial, left == null)) && left != null)
      dispatchTypeChangeRebuild("the CSR holds the vertices of " + left
              + ", which the view's vertex types no longer cover (dropped, renamed, detached from a listed type or replaced by another type "
              + "of that name)",
          unlessRebuiltSince(snap));
    return left == null;
  }

  /**
   * What the first bucket of the snapshot whose vertex type has left the view was scanned as, or null when every bucket is still owned
   * by the covered vertex type it was scanned from. The buckets of the node mapping are told by the type name the scan recorded; the
   * ones only the overlay holds vertices of (a type created after the scan) by any covered vertex type that owns them.
   */
  private String firstLeftNodeBucket(final Snapshot snap) {
    final Schema schema = database.getSchema();
    final NodeIdMapping mapping = snap.nodeMapping;
    for (int i = 0, buckets = mapping.getNumBuckets(); i < buckets; i++) {
      final String typeName = mapping.getBucketTypeName(i);
      final int bucketId = mapping.getBucketId(i);
      if (!ownsVertexBucket(schema.getTypeOrNull(typeName), typeName, bucketId))
        return "type '" + typeName + "'";
    }
    final int[] added = snap.overlay != null ? snap.overlay.getOverflowVertexBuckets() : null;
    if (added != null)
      for (final int bucketId : added)
        if (mapping.getBucketIdxForBucketId(bucketId) < 0) {
          // The type the bucket map names is asked again by its name: the map is published apart from the type registry
          final DocumentType owner = schema.getTypeByBucketId(bucketId);
          if (owner == null || !ownsVertexBucket(schema.getTypeOrNull(owner.getName()), owner.getName(), bucketId))
            return "bucket #" + bucketId + (owner != null ? " of type '" + owner.getName() + "'" : "");
        }
    return null;
  }

  /** Whether {@code type} is the vertex type named {@code typeName}, still covered by the filter, and owns {@code bucketId}. */
  private boolean ownsVertexBucket(final DocumentType type, final String typeName, final int bucketId) {
    return type instanceof VertexType && type.getName().equals(typeName) && coversVertexTypeByFilter(type) && type.getBucketIds(false)
        .contains(bucketId);
  }

  /** A builder whose scan reports whether it met an edge of a type the view does not materialize (issue #9915). */
  private CSRBuilder newCSRBuilder() {
    final CSRBuilder builder = new CSRBuilder(database, propertyFilter, edgePropertyFilter, propertySampleSize);
    builder.setUncoveredEdgeWrites(uncoveredEdgeWrites);
    return builder;
  }

  /**
   * Whether the filter this view was built with materializes {@code type}: the type is listed, or one of its
   * super-types is, because a type brings its sub-types along, as it does on the record path (issue #8426).
   */
  private boolean coversEdgeTypeByFilter(final DocumentType type) {
    if (edgeTypes == null || containsType(edgeTypes, type.getName()))
      return true;
    for (final String listed : edgeTypes)
      if (type.instanceOf(listed))
        return true;
    return false;
  }

  /**
   * The concrete edge types that answer a requested one: the type itself and every materialized sub-type. The view
   * keeps one slice per CONCRETE type (issue #8426), so a lookup of {@code K} with {@code KC EXTENDS K} has to read
   * both slices, exactly as a query for {@code K} reads both types' buckets on the record path.
   *
   * @return {@code requested} itself when none of its types has a sub-type to add and no type is named twice, else a new
   * array with each type followed by the sub-types it brought, without duplicates: a type named twice ({@code -[:E|E]->},
   * {@code out('E','E')}) is one set of edges, so its slice is walked once (issues #14111, #14351). Callers must not modify the result.
   */
  @Override
  public String[] resolveEdgeTypes(final String... requested) {
    if (requested == null || requested.length == 0)
      return requested;
    if (requested.length == 1)
      return expandEdgeType(requested[0]);

    // A request lists a few types: a quadratic scan for a repeated one costs less than a set on every call
    boolean asSet = false;
    for (int i = 0; i < requested.length && !asSet; i++) {
      if (expandEdgeType(requested[i]).length > 1)
        asSet = true;
      else
        for (int j = 0; j < i; j++)
          if (Objects.equals(requested[i], requested[j])) {
            asSet = true;
            break;
          }
    }
    if (!asSet)
      return requested;

    final Set<String> resolved = new LinkedHashSet<>();
    for (final String type : requested)
      resolved.addAll(Arrays.asList(expandEdgeType(type)));
    return resolved.toArray(new String[0]);
  }

  /** The types-change serial of the schema: what the expansions {@link #resolveEdgeTypes} answers are cached under. */
  @Override
  public long getTypesGeneration() {
    return database.getSchema().getEmbedded().getTypesChangeSerial();
  }

  private String[] expandEdgeType(final String edgeType) {
    if (edgeType == null)
      return new String[] { null };
    final LocalSchema schema = database.getSchema().getEmbedded();
    final long serial = schema.getTypesChangeSerial();
    EdgeTypeExpansions cache = edgeTypeExpansions;
    if (cache == null || cache.serial != serial) {
      cache = new EdgeTypeExpansions(serial);
      edgeTypeExpansions = cache;
    }
    String[] expanded = cache.byName.get(edgeType);
    if (expanded == null) {
      expanded = computeEdgeTypeExpansion(edgeType);
      cache.byName.put(edgeType, expanded);
    }
    return expanded;
  }

  private String[] computeEdgeTypeExpansion(final String edgeType) {
    final DocumentType type = database.getSchema().getTypeOrNull(edgeType);
    if (type == null || type.getSubTypes().isEmpty())
      return new String[] { edgeType };

    final Set<String> family = new LinkedHashSet<>();
    CSRBuilder.collectTypeFamily(type, family);
    final List<String> served = new ArrayList<>(family.size());
    for (final String name : family) {
      // The requested type is always asked, even by a caller the view does not cover; a sub-type only when the view
      // materializes it
      if (name.equals(type.getName())) {
        served.add(edgeType);
        continue;
      }
      final DocumentType subType = database.getSchema().getTypeOrNull(name);
      if (subType != null && coversEdgeTypeByFilter(subType))
        served.add(name);
    }
    return served.toArray(new String[0]);
  }

  /** The edge types a schema generation's expansions were computed for. */
  private static final class EdgeTypeExpansions {
    final long                       serial;
    final ConcurrentMap<String, String[]> byName = new ConcurrentHashMap<>();

    EdgeTypeExpansions(final long serial) {
      this.serial = serial;
    }
  }

  /**
   * Every edge type this snapshot can answer for with no type given: the ones it holds a base slice for and the ones
   * whose edges exist only in the overlay because the type had none when the view was built (issue #8426). Enumerating
   * the slices alone made those edges invisible to an untyped hop.
   */
  private static Collection<String> allEdgeTypes(final Snapshot snap) {
    final DeltaOverlay ov = snap.overlay;
    if (ov == null)
      return snap.csrPerType.keySet();
    final Set<String> added = ov.getAddedEdgeTypes();
    if (added.isEmpty() || snap.csrPerType.keySet().containsAll(added))
      return snap.csrPerType.keySet();
    final Set<String> all = new LinkedHashSet<>(snap.csrPerType.keySet());
    all.addAll(added);
    return all;
  }

  private static boolean containsType(final String[] types, final String typeName) {
    for (final String t : types)
      if (t.equals(typeName))
        return true;
    return false;
  }

  @Override
  public int[] getNeighborIds(final int nodeId, final Vertex.DIRECTION direction, final String... edgeTypes) {
    return getVertices(checkBuilt(), nodeId, direction, edgeTypes);
  }

  @Override
  public void getDegrees(final int[] degrees, final Vertex.DIRECTION direction, final String... edgeTypes) {
    getDegrees(checkBuilt(), degrees, direction, edgeTypes);
  }

  /**
   * The degrees over the slices {@code edgeTypes} resolve to (every slice the snapshot holds when none is given), each slice read
   * once. The types asked are resolved together, not one at a time: asked for a type and its sub-type, or for every type the view
   * holds, a per-type sum read the sub-type's slice once for itself and again inside its super type (issue #12075).
   */
  private void getDegrees(final Snapshot snap, final int[] degrees, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    final Collection<String> slices = edgeTypes == null || edgeTypes.length == 0 ?
        allEdgeTypes(snap) :
        new LinkedHashSet<>(Arrays.asList(resolveEdgeTypes(edgeTypes)));
    if (slices.size() == 1) {
      degreesOfSlice(snap, degrees, direction, slices.iterator().next());
      return;
    }

    Arrays.fill(degrees, 0);
    final int[] slice = new int[degrees.length];
    for (final String concrete : slices) {
      degreesOfSlice(snap, slice, direction, concrete);
      for (int v = 0; v < degrees.length; v++)
        degrees[v] += slice[v];
    }
  }

  /** The degrees of ONE concrete slice and its overlay, with no type expansion. */
  private static void degreesOfSlice(final Snapshot snap, final int[] degrees, final Vertex.DIRECTION direction,
      final String edgeType) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    final DeltaOverlay ov = snap.overlay;
    final int n = Math.min(degrees.length, snap.nodeMapping.size());

    // Zero the whole buffer first: callers reuse buffers (zero-GC APIs), and the CSR fast path below only
    // writes indices [0, n). Without this, a missing CSR (csr == null) or an oversized buffer (degrees.length >
    // nodeMapping.size()) would leave stale values, onto which the overlay deltas would then accumulate.
    Arrays.fill(degrees, 0);

    if (csr != null) {
      // Fast path: direct offset subtraction from CSR arrays — no per-node method dispatch
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
        for (int v = 0; v < n; v++)
          degrees[v] = csr.outDegree(v);
      }
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
        if (direction == Vertex.DIRECTION.BOTH) {
          for (int v = 0; v < n; v++)
            degrees[v] += csr.inDegree(v);
        } else {
          for (int v = 0; v < n; v++)
            degrees[v] = csr.inDegree(v);
        }
      }
    }

    // Apply overlay deltas if active: to the nodes it changes, rather than one lookup per node of the graph (issue #10411)
    if (ov != null) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH)
        applyOverlayDegrees(ov, degrees, edgeType, true);
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH)
        applyOverlayDegrees(ov, degrees, edgeType, false);
    }
  }

  private static void applyOverlayDegrees(final DeltaOverlay ov, final int[] degrees, final String edgeType,
      final boolean outgoing) {
    final BitSet changed = new BitSet();
    ov.markChangedNodes(edgeType, outgoing, changed);
    for (int v = changed.nextSetBit(0); v >= 0 && v < degrees.length; v = changed.nextSetBit(v + 1))
      degrees[v] += outgoing ?
          ov.getAddedOutNeighbors(v, edgeType).length - ov.countDeletedOutEdges(v, edgeType) :
          ov.getAddedInNeighbors(v, edgeType).length - ov.countDeletedInEdges(v, edgeType);
  }

  @Override
  public NeighborView getNeighborView(final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    return getNeighborView(checkBuilt(), direction, requestedEdgeTypes);
  }

  @Override
  public long getNeighborViewBuildCost(final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    return neighborViewBuildCost(checkBuilt(), direction, requestedEdgeTypes);
  }

  @Override
  public long getNeighborViewOfSliceBuildCost(final Vertex.DIRECTION direction, final String edgeType) {
    return neighborViewOfSliceBuildCost(checkBuilt(), direction, edgeType);
  }

  @Override
  public NeighborView getNeighborViewForVisits(final long expectedVisits, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    return neighborViewForVisits(checkBuilt(), expectedVisits, direction, requestedEdgeTypes);
  }

  @Override
  public NeighborView getNeighborViewOfSliceForVisits(final long expectedVisits, final Vertex.DIRECTION direction,
      final String edgeType) {
    return neighborViewOfSliceForVisits(checkBuilt(), expectedVisits, direction, edgeType);
  }

  @Override
  public double getMeanDegree(final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    return meanDegree(checkBuilt(), direction, requestedEdgeTypes);
  }

  private NeighborView getNeighborView(final Snapshot snap, final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);

    // The overlay changes the topology: the view is the base with the overlay applied, built once per snapshot (issue #10411)
    if (hasActiveOverlay(snap))
      return overlayNeighborView(snap, direction, slicesOf(snap, edgeTypes), neighborViewKey(direction, edgeTypes));

    final int n = snap.nodeMapping.size();

    if (edgeTypes != null && edgeTypes.length == 1) {
      // Single edge type: zero-copy — return CSR arrays directly
      final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeTypes[0]);
      if (csr == null)
        return null;
      if (direction == Vertex.DIRECTION.BOTH)
        return cachedMergedNeighborView(snap, direction, edgeTypes, List.of(csr), n);
      return buildNeighborViewFromCSR(csr, n, direction);
    }

    // Multiple or all edge types: merge CSR arrays into a single packed structure
    final Collection<CSRAdjacencyIndex> indices;
    if (edgeTypes != null && edgeTypes.length > 0) {
      final List<CSRAdjacencyIndex> list = new ArrayList<>(edgeTypes.length);
      for (final String et : edgeTypes) {
        final CSRAdjacencyIndex csr = snap.csrPerType.get(et);
        if (csr != null)
          list.add(csr);
      }
      if (list.isEmpty())
        return null;
      if (list.size() == 1) {
        if (direction == Vertex.DIRECTION.BOTH)
          return cachedMergedNeighborView(snap, direction, edgeTypes, list, n);
        return buildNeighborViewFromCSR(list.get(0), n, direction);
      }
      indices = list;
    } else {
      indices = snap.csrPerType.values();
      if (indices.isEmpty())
        return null;
      if (indices.size() == 1) {
        if (direction == Vertex.DIRECTION.BOTH)
          return cachedMergedNeighborView(snap, direction, edgeTypes, indices, n);
        return buildNeighborViewFromCSR(indices.iterator().next(), n, direction);
      }
    }

    return cachedMergedNeighborView(snap, direction, edgeTypes, indices, n);
  }

  /**
   * The merged view of {@code direction} over {@code indices}, built once per snapshot and shared by every caller that asks
   * for the same direction and edge types.
   */
  private static NeighborView cachedMergedNeighborView(final Snapshot snap, final Vertex.DIRECTION direction,
      final String[] edgeTypes, final Collection<CSRAdjacencyIndex> indices, final int n) {
    return cachedNeighborView(snap, neighborViewKey(direction, edgeTypes), () -> buildMergedNeighborView(indices, n, direction));
  }

  /** The key a neighbour view of {@code direction} over {@code edgeTypes} (null or empty: every type) is cached under. */
  private static String neighborViewKey(final Vertex.DIRECTION direction, final String[] edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0)
      return direction + "|*";
    final String[] sorted = edgeTypes.clone();
    Arrays.sort(sorted);
    return direction + "|" + String.join("\u0000", sorted);
  }

  private static NeighborView cachedNeighborView(final Snapshot snap, final String key, final Supplier<NeighborView> builder) {
    // compute() so concurrent callers share one build of a large merge instead of each sorting the whole adjacency, and
    // so a reference the GC cleared is replaced rather than left behind
    final NeighborView[] result = new NeighborView[1];
    snap.mergedNeighborViews.compute(key, (k, cached) -> {
      final NeighborView hit = cached != null ? cached.get() : null;
      if (hit != null) {
        result[0] = hit;
        return cached;
      }
      result[0] = builder.get();
      return new SoftReference<>(result[0]);
    });
    return result[0];
  }

  /**
   * The neighbour view of a snapshot that carries an overlay (issue #10411): the adjacency every per-node read answers -
   * {@link #getNeighborsFromCSR}'s arithmetic, the base CSR less the overlay's deletions plus its additions, sorted - packed for
   * the whole id space, the vertices only the overlay holds included. Answering null instead sent every whole-graph reader
   * down the per-node path for as long as the overlay lived, one array per node and one overlay lookup per node and type,
   * which a single committed edge made a quarter slower for up to {@link #DEFAULT_COMPACTION_THRESHOLD} changes.
   * <p>
   * Built once per snapshot and kept with it, like the merged views of the base: a snapshot never changes, and a commit merged
   * into the overlay publishes a new one. A node the overlay does not change copies its base slice; only the changed ones are
   * merged. One edge type in one direction the overlay does not touch, with no vertex added, is the base CSR itself.
   */
  private static NeighborView overlayNeighborView(final Snapshot snap, final Vertex.DIRECTION direction, final String[] slices,
      final String key) {
    final DeltaOverlay ov = snap.overlay;
    final int n = ov.getNodeIdUpperBound();
    final CSRAdjacencyIndex unchanged = unchangedBaseCsr(snap, direction, slices);
    if (unchanged != null)
      return buildNeighborViewFromCSR(unchanged, n, direction);
    return cachedNeighborView(snap, key, () -> {
      final List<NeighborView> parts = new ArrayList<>(slices.length * 2);
      for (final String slice : slices) {
        if (direction != Vertex.DIRECTION.IN)
          addOverlaySlice(snap, slice, true, n, parts);
        if (direction != Vertex.DIRECTION.OUT)
          addOverlaySlice(snap, slice, false, n, parts);
      }
      if (parts.isEmpty())
        return new NeighborView(n, new int[n + 1], EMPTY_INT);
      return parts.size() == 1 ? parts.getFirst() : mergeNeighborViews(parts, n);
    });
  }

  /**
   * The base CSR of the one slice a view of {@code direction} reads when the overlay changes none of it and adds no vertex: the
   * view is then the CSR's own arrays, built from nothing. Null in every other case.
   */
  private static CSRAdjacencyIndex unchangedBaseCsr(final Snapshot snap, final Vertex.DIRECTION direction, final String[] slices) {
    final DeltaOverlay ov = snap.overlay;
    if (slices.length != 1 || direction == Vertex.DIRECTION.BOTH || ov.getNodeIdUpperBound() != snap.nodeMapping.size())
      return null;
    final CSRAdjacencyIndex csr = snap.csrPerType.get(slices[0]);
    if (csr == null)
      return null;
    return ov.changesNodes(slices[0], direction == Vertex.DIRECTION.OUT) ? null : csr;
  }

  /**
   * What {@link #getNeighborView(Snapshot, Vertex.DIRECTION, String...)} would have to write for this snapshot (issue #10471):
   * nothing when the view is the base CSR's own arrays or was built before, and otherwise one offset per node plus every entry of
   * the adjacency it packs, which is what a build copies whatever the read that asked for it. Without an overlay the views are
   * the CSR's arrays, or a merge kept for the life of the base, which no commit invalidates.
   */
  private long neighborViewBuildCost(final Snapshot snap, final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    if (!hasActiveOverlay(snap))
      return 0L;
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
    return overlayViewBuildCost(snap, direction, slicesOf(snap, edgeTypes), neighborViewKey(direction, edgeTypes));
  }

  /** {@link #neighborViewBuildCost} of the slice of {@code edgeType} alone, see {@link #getNeighborViewOfSlice}. */
  private static long neighborViewOfSliceBuildCost(final Snapshot snap, final Vertex.DIRECTION direction, final String edgeType) {
    if (!hasActiveOverlay(snap))
      return 0L;
    final String[] slice = { edgeType };
    return overlayViewBuildCost(snap, direction, slice, neighborViewKey(direction, slice));
  }

  /**
   * The edge types a view reads: the resolved ones, every type of the snapshot when none were asked for. The array of every type
   * is made once per snapshot, which never changes: a read with no edge type is a hot path and must not allocate one per call.
   * The caller reads it and does not change it.
   */
  private static String[] slicesOf(final Snapshot snap, final String[] edgeTypes) {
    if (edgeTypes != null && edgeTypes.length > 0)
      return edgeTypes;
    String[] all = snap.allEdgeTypeSlices;
    if (all == null) {
      all = allEdgeTypes(snap).toArray(new String[0]);
      snap.allEdgeTypeSlices = all;
    }
    return all;
  }

  private static long overlayViewBuildCost(final Snapshot snap, final Vertex.DIRECTION direction, final String[] slices,
      final String key) {
    if (unchangedBaseCsr(snap, direction, slices) != null)
      return 0L;
    final SoftReference<NeighborView> cached = snap.mergedNeighborViews.get(key);
    if (cached != null && cached.get() != null)
      return 0L;
    return (long) snap.overlay.getNodeIdUpperBound() + adjacencyEntries(snap, direction, slices);
  }

  /**
   * Whether a read that visits {@code expectedVisits} entries of this snapshot per node, if it gets no view, should have one built
   * (issue #10471). A view packs the adjacency of the whole graph, and the snapshot of a view with an overlay is replaced by every
   * commit, so it is a cost of the snapshot, not of one read. Renting or buying: the reads that went without a view are added up
   * for the snapshot, and the view is built by the read that brings the sum to what the build costs. A single read that visits as
   * much as the build writes (a whole-graph count) builds it at once; point reads, thousands of them between two commits, build it
   * when they have spent as much as it costs and never when the next commit comes first. Whatever the reads, the work wasted on
   * per-node reads or on a view nobody read again is bounded by the cost of the view.
   */
  private static boolean neighborViewPaysFor(final Snapshot snap, final long requestedVisits, final Vertex.DIRECTION direction,
      final String[] slices, final String key) {
    // an estimate is not negative: a caller that overflowed one must not take away what the other reads spent
    final long expectedVisits = Math.max(0L, requestedVisits);
    final long cost = overlayViewBuildCost(snap, direction, slices, key);
    if (cost == 0L || expectedVisits >= cost)
      return true;

    // A view that costs something although one was built for this key was given back under memory pressure (it is held softly):
    // what the reads spent on it is gone with it, and they earn it again, instead of the first small read after the eviction
    // finding the demand already spent and rebuilding the whole view for itself, which is what this accounting exists to prevent
    // (the cost is not zero here, so an entry for the key is a reference that was cleared: a held view would have made it zero)
    final SoftReference<NeighborView> evicted = snap.mergedNeighborViews.get(key);
    final LongAdder demand = snap.neighborViewDemand.computeIfAbsent(key, k -> new LongAdder());
    if (evicted != null && snap.mergedNeighborViews.remove(key, evicted))
      demand.reset();

    // The add and the sum are not one atomic step, on purpose: readers racing at the threshold may overshoot it by a read or ask for
    // the view together, and the build is one per snapshot and key whoever asks (cachedNeighborView), so the race costs at most the
    // few reads that could have been served by it. The sum stays below twice the cost: the read that reaches the cost builds the
    // view, and a read that finds it built returns above without adding
    demand.add(expectedVisits);
    return demand.sum() >= cost;
  }

  private NeighborView neighborViewForVisits(final Snapshot snap, final long expectedVisits, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    if (hasActiveOverlay(snap)) {
      final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
      if (!neighborViewPaysFor(snap, expectedVisits, direction, slicesOf(snap, edgeTypes), neighborViewKey(direction, edgeTypes)))
        return null;
    }
    return getNeighborView(snap, direction, requestedEdgeTypes);
  }

  private static NeighborView neighborViewOfSliceForVisits(final Snapshot snap, final long expectedVisits,
      final Vertex.DIRECTION direction, final String edgeType) {
    if (hasActiveOverlay(snap)) {
      final String[] slice = { edgeType };
      if (!neighborViewPaysFor(snap, expectedVisits, direction, slice, neighborViewKey(direction, slice)))
        return null;
    }
    return getNeighborViewOfSlice(snap, direction, edgeType);
  }

  /** The entries of the base adjacency of {@code slices} in {@code direction}: both lists of an edge for {@code BOTH}. */
  private static long adjacencyEntries(final Snapshot snap, final Vertex.DIRECTION direction, final String[] slices) {
    long entries = 0L;
    for (final String slice : slices) {
      final CSRAdjacencyIndex csr = snap.csrPerType.get(slice);
      if (csr != null)
        entries += csr.getEdgeCount();
    }
    return direction == Vertex.DIRECTION.BOTH ? entries * 2 : entries;
  }

  private double meanDegree(final Snapshot snap, final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    final String[] slices = slicesOf(snap, resolveEdgeTypes(requestedEdgeTypes));
    return (double) adjacencyEntries(snap, direction, slices) / Math.max(1, nodeCountOf(snap));
  }

  /**
   * The adjacency of one edge type in one direction with the overlay applied, for every node below {@code n}; nothing when
   * neither the base nor the overlay holds an edge of it.
   */
  private static void addOverlaySlice(final Snapshot snap, final String slice, final boolean outgoing, final int n,
      final List<NeighborView> parts) {
    final DeltaOverlay ov = snap.overlay;
    final CSRAdjacencyIndex csr = snap.csrPerType.get(slice);
    final BitSet changed = new BitSet();
    ov.markChangedNodes(slice, outgoing, changed);
    if (csr == null && changed.isEmpty())
      return;

    final int baseNodes = csr != null ? Math.min(snap.nodeMapping.size(), n) : 0;
    final int[] baseNeighbors = csr == null ? null : outgoing ? csr.getForwardNeighbors() : csr.getBackwardNeighbors();

    // The changed nodes' adjacency, in id order: few next to the nodes the overlay leaves alone
    final int[][] changedAdjacency = new int[changed.cardinality()][];
    int c = 0;
    for (int v = changed.nextSetBit(0); v >= 0 && v < n; v = changed.nextSetBit(v + 1))
      changedAdjacency[c++] = overlaySliceOf(ov, csr, baseNeighbors, v < baseNodes, v, slice, outgoing);

    final int[] offsets = new int[n + 1];
    c = 0;
    for (int v = 0; v < n; v++) {
      final int degree;
      if (changed.get(v))
        degree = changedAdjacency[c++].length;
      else if (v < baseNodes)
        degree = outgoing ? csr.outDegree(v) : csr.inDegree(v);
      else
        degree = 0;
      offsets[v + 1] = offsets[v] + degree;
    }

    final int[] neighbors = new int[offsets[n]];
    c = 0;
    for (int v = 0; v < n; v++) {
      final int[] source;
      final int from;
      if (changed.get(v)) {
        source = changedAdjacency[c++];
        from = 0;
      } else if (v < baseNodes) {
        source = baseNeighbors;
        from = outgoing ? csr.outOffset(v) : csr.inOffset(v);
      } else
        continue;
      System.arraycopy(source, from, neighbors, offsets[v], offsets[v + 1] - offsets[v]);
    }
    parts.add(new NeighborView(n, offsets, neighbors));
  }

  /** One node's adjacency of one slice and direction with the overlay applied, the way {@link #getNeighborsFromCSR} reads it. */
  private static int[] overlaySliceOf(final DeltaOverlay ov, final CSRAdjacencyIndex csr, final int[] baseNeighbors,
      final boolean inBase, final int nodeId, final String slice, final boolean outgoing) {
    int[] base = EMPTY_INT;
    if (inBase) {
      final int start = outgoing ? csr.outOffset(nodeId) : csr.inOffset(nodeId);
      final int end = outgoing ? csr.outOffsetEnd(nodeId) : csr.inOffsetEnd(nodeId);
      if (start < end)
        base = copyBaseExcludingDeleted(baseNeighbors, start, end, ov, slice, nodeId, outgoing);
    }
    final DeltaOverlay.AddedNeighbors added = ov.getAdded(nodeId, slice, outgoing);
    if (added == null || added.nodeIds().length == 0)
      return base;
    final int[] result = Arrays.copyOf(base, base.length + added.nodeIds().length);
    System.arraycopy(added.nodeIds(), 0, result, base.length, added.nodeIds().length);
    Arrays.sort(result);
    return result;
  }

  /** {@link #buildMergedNeighborView} over views rather than CSRs: each node's ranges concatenated and sorted. */
  private static NeighborView mergeNeighborViews(final List<NeighborView> parts, final int n) {
    final int[] offsets = new int[n + 1];
    for (int v = 0; v < n; v++) {
      int degree = 0;
      for (final NeighborView part : parts)
        degree += part.degree(v);
      offsets[v + 1] = offsets[v] + degree;
    }
    final int[] neighbors = new int[offsets[n]];
    for (int v = 0; v < n; v++) {
      int pos = offsets[v];
      for (final NeighborView part : parts) {
        final int from = part.offset(v);
        final int length = part.offsetEnd(v) - from;
        System.arraycopy(part.neighbors(), from, neighbors, pos, length);
        pos += length;
      }
      if (offsets[v + 1] - offsets[v] > 1)
        Arrays.sort(neighbors, offsets[v], offsets[v + 1]);
    }
    return new NeighborView(n, offsets, neighbors);
  }

  private static NeighborView buildNeighborViewFromCSR(final CSRAdjacencyIndex csr, final int n,
      final Vertex.DIRECTION direction) {
    if (direction == Vertex.DIRECTION.OUT)
      return new NeighborView(n, csr.getForwardOffsets(), csr.getForwardNeighbors());
    if (direction == Vertex.DIRECTION.IN)
      return new NeighborView(n, csr.getBackwardOffsets(), csr.getBackwardNeighbors());

    // BOTH: merge forward + backward into a single packed structure
    return buildMergedNeighborView(List.of(csr), n, direction);
  }

  private static NeighborView buildMergedNeighborView(final Collection<CSRAdjacencyIndex> indices,
      final int n, final Vertex.DIRECTION direction) {
    // First pass: compute degree per node
    final int[] offsets = new int[n + 1];
    for (final CSRAdjacencyIndex csr : indices)
      for (int i = 0; i < n; i++) {
        if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH)
          offsets[i + 1] += csr.outDegree(i);
        if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH)
          offsets[i + 1] += csr.inDegree(i);
      }

    // Convert counts to prefix sums
    for (int i = 1; i <= n; i++)
      offsets[i] += offsets[i - 1];

    // Second pass: fill neighbors
    final int totalEdges = offsets[n];
    final int[] neighbors = new int[totalEdges];
    final int[] pos = new int[n]; // current write position per node
    for (int i = 0; i < n; i++)
      pos[i] = offsets[i];

    for (final CSRAdjacencyIndex csr : indices) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
        final int[] fwdNbrs = csr.getForwardNeighbors();
        for (int i = 0; i < n; i++) {
          final int start = csr.outOffset(i);
          final int end = csr.outOffsetEnd(i);
          for (int j = start; j < end; j++)
            neighbors[pos[i]++] = fwdNbrs[j];
        }
      }
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
        final int[] bwdNbrs = csr.getBackwardNeighbors();
        for (int i = 0; i < n; i++) {
          final int start = csr.inOffset(i);
          final int end = csr.inOffsetEnd(i);
          for (int j = start; j < end; j++)
            neighbors[pos[i]++] = bwdNbrs[j];
        }
      }
    }

    // Sort each node's merged neighbor list so algorithms using sorted intersection
    // (e.g., triangle counting via merge-join) produce correct results
    for (int i = 0; i < n; i++) {
      final int start = offsets[i];
      final int end = offsets[i + 1];
      if (end - start > 1)
        Arrays.sort(neighbors, start, end);
    }

    return new NeighborView(n, offsets, neighbors);
  }

  // --- Node ID / RID mapping ---

  /**
   * Returns the dense node ID for a given RID, or -1 if not in the view.
   */
  public int getNodeId(final RID rid) {
    return nodeIdOf(checkBuilt(), rid);
  }

  /**
   * Returns the RID for a given dense node ID.
   */
  public RID getRID(final int nodeId) {
    return ridOf(checkBuilt(), nodeId);
  }

  @Override
  public int getBucketId(final int nodeId) {
    return nodeId < 0 ? -1 : bucketIdOf(checkBuilt(), nodeId);
  }

  private static int bucketIdOf(final Snapshot snap, final int nodeId) {
    if (nodeId < 0)
      return -1;
    if (nodeId >= snap.nodeMapping.size()) {
      final DeltaOverlay ov = snap.overlay;
      final RID rid = ov != null ? ov.getOverflowRID(nodeId) : null;
      return rid != null ? rid.getBucketId() : -1;
    }
    return snap.nodeMapping.getBucketId(snap.nodeMapping.getBucketIdx(nodeId));
  }

  /**
   * The node mapping of the snapshot being served: a rebuild publishes a new one, while the delta overlay of a
   * synchronous update keeps it and appends the IDs of new vertices past it.
   */
  @Override
  public Object getNodeIdSpace() {
    // Resolved as every read resolves it: a view restored from disk on first use publishes its snapshot only then, and a
    // token taken before would not match the mapping the walk then reads, failing it for nothing
    try {
      return checkBuilt().nodeMapping;
    } catch (final IllegalStateException e) {
      // Never built: there is no ID to read either, so any token is as good
      return this;
    }
  }

  // --- Node type queries ---

  /**
   * Returns the vertex type name for the given node.
   */
  public String getNodeTypeName(final int nodeId) {
    final Snapshot snap = checkBuilt();
    return snap.nodeMapping.getTypeName(nodeId);
  }

  /**
   * Returns the bucket index for the given node.
   */
  public int getNodeBucketIdx(final int nodeId) {
    final Snapshot snap = checkBuilt();
    return snap.nodeMapping.getBucketIdx(nodeId);
  }

  // --- Edge counting (mirrors Vertex.countEdges) ---

  /**
   * Returns the edge count for a node in the given direction, optionally filtered by edge types.
   * Mirrors {@code Vertex.countEdges(DIRECTION, String...)}.
   */
  public long countEdges(final int nodeId, final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    return countEdges(checkBuilt(), nodeId, direction, requestedEdgeTypes);
  }

  private long countEdges(final Snapshot snap, final int nodeId, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
    long total = 0;
    if (edgeTypes != null && edgeTypes.length > 0) {
      for (final String edgeType : edgeTypes)
        total += countEdgesOfType(snap, nodeId, direction, edgeType);
      return total;
    }
    for (final String edgeType : allEdgeTypes(snap))
      total += countEdgesOfType(snap, nodeId, direction, edgeType);
    return total;
  }

  /**
   * Read off the base slices, one per concrete edge type, so it costs O(types) rather than a pass over the nodes. While an
   * overlay serves committed changes the slices are not the whole graph, and the answer is -1: the caller then sums
   * {@link #countEdges} per node, which the overlay does answer for.
   */
  @Override
  public long countAllEdges(final String... requestedEdgeTypes) {
    return countAllEdges(checkBuilt(), requestedEdgeTypes);
  }

  private long countAllEdges(final Snapshot snap, final String... requestedEdgeTypes) {
    if (hasActiveOverlay(snap))
      return -1;

    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
    // A type named twice, or a type and one of its sub-types, is still one set of edges
    final Collection<String> types = edgeTypes != null && edgeTypes.length > 0 ?
        new LinkedHashSet<>(Arrays.asList(edgeTypes)) :
        snap.csrPerType.keySet();
    long total = 0;
    for (final String type : types) {
      final CSRAdjacencyIndex csr = snap.csrPerType.get(type);
      if (csr != null)
        total += csr.getEdgeCount();
    }
    return total;
  }

  private long countEdgesOfType(final Snapshot snap, final int nodeId, final Vertex.DIRECTION direction,
      final String edgeType) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    if (csr != null)
      return countDirectional(snap, csr, nodeId, direction, edgeType);

    // No base CSR but overlay may have edges for this type. Nothing to subtract here: the overlay's
    // deleted counts are an exclusion budget spent against a base CSR run, and there is no base run
    // for this type. An edge added and then deleted within the same window is withdrawn from the
    // added index by DeltaOverlay.merge() rather than masked (issue #6775), so what is left is
    // already the live set.
    long total = 0;
    final DeltaOverlay ov = snap.overlay;
    if (ov != null) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH)
        total += ov.getAddedOutNeighbors(nodeId, edgeType).length;
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH)
        total += ov.getAddedInNeighbors(nodeId, edgeType).length;
    }
    return total;
  }

  // --- Neighbor access (mirrors Vertex.getVertices) ---

  /**
   * Returns dense node IDs of connected vertices in the given direction, optionally filtered by edge types.
   * Mirrors {@code Vertex.getVertices(DIRECTION, String...)}.
   */
  public int[] getVertices(final int nodeId, final Vertex.DIRECTION direction, final String... requestedEdgeTypes) {
    return getVertices(checkBuilt(), nodeId, direction, requestedEdgeTypes);
  }

  private int[] getVertices(final Snapshot snap, final int nodeId, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);

    if (edgeTypes != null && edgeTypes.length == 1) {
      final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeTypes[0]);
      if (csr != null)
        return getNeighborsFromCSR(snap, csr, nodeId, direction, edgeTypes[0]);
      // No base CSR — check overlay only
      if (snap.overlay == null)
        return new int[0];
      return getNeighborsFromCSR(snap, null, nodeId, direction, edgeTypes[0]);
    }

    // Multiple edge types: collect from each
    final List<int[]> segments = new ArrayList<>();
    int totalLen = 0;
    if (edgeTypes != null && edgeTypes.length > 0) {
      for (final String et : edgeTypes) {
        final CSRAdjacencyIndex csr = snap.csrPerType.get(et);
        final int[] neighbors = csr != null
            ? getNeighborsFromCSR(snap, csr, nodeId, direction, et)
            : getNeighborsFromCSR(snap, null, nodeId, direction, et);
        if (neighbors.length > 0) {
          segments.add(neighbors);
          totalLen += neighbors.length;
        }
      }
    } else {
      for (final String et : allEdgeTypes(snap)) {
        final int[] neighbors = getNeighborsFromCSR(snap, snap.csrPerType.get(et), nodeId, direction, et);
        if (neighbors.length > 0) {
          segments.add(neighbors);
          totalLen += neighbors.length;
        }
      }
    }

    if (totalLen == 0)
      return new int[0];
    if (segments.size() == 1)
      return segments.get(0);

    final int[] result = new int[totalLen];
    int pos = 0;
    for (final int[] seg : segments) {
      System.arraycopy(seg, 0, result, pos, seg.length);
      pos += seg.length;
    }
    Arrays.sort(result);
    return result;
  }

  /** The slice of {@code edgeType} alone, overlay included, with no type expansion (issue #10213). */
  @Override
  public int[] getNeighborIdsOfSlice(final int nodeId, final Vertex.DIRECTION direction, final String edgeType) {
    return getNeighborIdsOfSlice(checkBuilt(), nodeId, direction, edgeType);
  }

  private int[] getNeighborIdsOfSlice(final Snapshot snap, final int nodeId, final Vertex.DIRECTION direction,
      final String edgeType) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    if (csr == null && snap.overlay == null)
      return EMPTY_INT;
    return getNeighborsFromCSR(snap, csr, nodeId, direction, edgeType);
  }

  /** The relationships of {@code edgeType} alone joining the pair, with no type expansion (issue #10213). */
  @Override
  public long countEdgesBetweenInSlice(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
      final String edgeType) {
    return countBetweenForType(checkBuilt(), nodeA, nodeB, direction, edgeType);
  }

  /** The zero-copy view of the slice of {@code edgeType} alone, with no type expansion (issue #10213). */
  @Override
  public NeighborView getNeighborViewOfSlice(final Vertex.DIRECTION direction, final String edgeType) {
    return getNeighborViewOfSlice(checkBuilt(), direction, edgeType);
  }

  private static NeighborView getNeighborViewOfSlice(final Snapshot snap, final Vertex.DIRECTION direction,
      final String edgeType) {
    // The overlay changes the topology: the slice with the overlay applied, built once per snapshot (issue #10411)
    if (hasActiveOverlay(snap)) {
      final String[] slice = { edgeType };
      return overlayNeighborView(snap, direction, slice, neighborViewKey(direction, slice));
    }
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    if (csr == null)
      return null;
    final int n = snap.nodeMapping.size();
    if (direction == Vertex.DIRECTION.BOTH)
      return cachedMergedNeighborView(snap, direction, new String[] { edgeType }, List.of(csr), n);
    return buildNeighborViewFromCSR(csr, n, direction);
  }

  // --- Vectorized scan ---

  /**
   * Creates a vectorized scan operator for the neighbors of a node, for a specific edge type.
   */
  public CSRScanOperator scanNeighbors(final int nodeId, final Vertex.DIRECTION direction, final String edgeType) {
    final Snapshot snap = checkBuilt();
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    if (csr == null)
      throw new IllegalArgumentException("Edge type not in view: " + edgeType);
    return new CSRScanOperator(csr, nodeId, direction);
  }

  // --- Connectivity (mirrors Vertex.isConnectedTo) ---

  /**
   * Checks if nodeA has an edge to nodeB, optionally filtered by edge type.
   * O(log(degree)) using binary search on sorted CSR.
   */
  public boolean isConnectedTo(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    return isConnectedTo(checkBuilt(), nodeA, nodeB, direction, requestedEdgeTypes);
  }

  private boolean isConnectedTo(final Snapshot snap, final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
    if (edgeTypes != null && edgeTypes.length > 0) {
      for (final String edgeType : edgeTypes)
        if (isConnectedForType(snap, nodeA, nodeB, direction, edgeType))
          return true;
      return false;
    }
    for (final String edgeType : allEdgeTypes(snap))
      if (isConnectedForType(snap, nodeA, nodeB, direction, edgeType))
        return true;
    return false;
  }

  /**
   * Counts the edges joining nodeA to nodeB, optionally filtered by edge type. A negative value means
   * the count is unknowable; since issue #6775 a delta overlay is no longer a reason for that - a pair
   * the overlay has deletions for is counted exactly, in agreement with {@link #getVertices} and
   * {@link #isConnectedTo} rather than against them (see {@link #countBetweenForType}) - but the
   * "negative means unknown" branch below stays, because it is the contract
   * {@link com.arcadedb.graph.GraphTraversalProvider} publishes and a future edge type may need it.
   * <p>
   * This is the multiplicity {@link #isConnectedTo} collapses to a boolean, and a pattern
   * relationship matches once per edge, so a Cypher hop between two pinned vertices needs it rather
   * than the boolean. Parallel edges sit next to each other in the sorted adjacency array, so the
   * equal range around the binary search hit gives the count in O(log(degree) + multiplicity).
   */
  @Override
  public long countEdgesBetween(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    return countEdgesBetween(checkBuilt(), nodeA, nodeB, direction, requestedEdgeTypes);
  }

  private long countEdgesBetween(final Snapshot snap, final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
    long total = 0;
    final Iterable<String> types = edgeTypes != null && edgeTypes.length > 0 ?
        Arrays.asList(edgeTypes) : allEdgeTypes(snap);
    for (final String edgeType : types) {
      final long forType = countBetweenForType(snap, nodeA, nodeB, direction, edgeType);
      if (forType < 0)
        return MULTIPLICITY_UNKNOWN; // one unknown type makes the whole count unknown
      total += forType;
    }
    return total;
  }

  /**
   * Computes the exact mean number of parallel edges joining a connected pair of vertices for an edge
   * type, from the CSR forward-adjacency array - see {@link com.arcadedb.graph.GraphTraversalProvider
   * #getMeanEdgesPerConnectedPair}.
   * <p>
   * Returns {@link #MULTIPLICITY_UNKNOWN} when a delta overlay is active (uncommitted-to-CSR edges would
   * be silently missed) or when this view holds no CSR for the type, matching {@link #countEdgesBetween}'s
   * convention. Each node's forward-neighbor slice is sorted (built that way for {@link #hasForwardEdge}'s
   * binary search), so parallel edges to the same target form a contiguous run and the whole type can be
   * measured with a single linear pass - no per-pair lookups.
   * <p>
   * Unlike {@link com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider
   * #calculateMeanEdgesPerConnectedPair}'s sampled estimate, the result here is deliberately not clamped
   * to {@code MAX_MEAN_EDGES_PER_CONNECTED_PAIR} (1000.0): that clamp exists to bound the damage a
   * pathologically clustered *sample* can do to a cost estimate, and this method has no such sampling
   * bias to guard against - it is the type's true population mean.
   */
  @Override
  public double getMeanEdgesPerConnectedPair(final String edgeType) {
    return getMeanEdgesPerConnectedPair(checkBuilt(), edgeType);
  }

  private double getMeanEdgesPerConnectedPair(final Snapshot snap, final String edgeType) {
    if (snap.overlay != null)
      return MULTIPLICITY_UNKNOWN;
    // A type answers for its sub-types too, whose slices this measures one at a time: say unknown rather than guess
    if (expandEdgeType(edgeType).length > 1)
      return MULTIPLICITY_UNKNOWN;

    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    if (csr == null)
      return MULTIPLICITY_UNKNOWN;

    final int totalEdges = csr.getEdgeCount();
    if (totalEdges == 0)
      return 1.0;

    final int[] offsets = csr.getForwardOffsets();
    final int[] neighbors = csr.getForwardNeighbors();

    long distinctPairs = 0;
    final int n = snap.nodeMapping.size();
    for (int node = 0; node < n; node++) {
      final int start = offsets[node];
      final int end = offsets[node + 1];
      if (start == end)
        continue;
      // Sorted slice: a run of equal neighbor ids is one distinct pair with several parallel edges.
      distinctPairs++;
      for (int i = start + 1; i < end; i++)
        if (neighbors[i] != neighbors[i - 1])
          distinctPairs++;
    }

    return distinctPairs == 0 ? 1.0 : (double) totalEdges / distinctPairs;
  }

  /**
   * Counts common neighbors between two nodes, optionally filtered by edge types.
   */
  public int countCommonNeighbors(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
      final String... requestedEdgeTypes) {
    final Snapshot snap = checkBuilt();
    final String[] edgeTypes = resolveEdgeTypes(requestedEdgeTypes);
    int total = 0;
    if (edgeTypes != null && edgeTypes.length > 0) {
      for (final String edgeType : edgeTypes)
        total += countCommonForType(snap, nodeA, nodeB, direction, edgeType);
    } else {
      for (final String edgeType : allEdgeTypes(snap))
        total += countCommonForType(snap, nodeA, nodeB, direction, edgeType);
    }
    return total;
  }

  // --- Property access (per-bucket columnar) ---

  /**
   * Returns the property value for a given node, or null if not set.
   * Mirrors {@code Document.get(String)}.
   */
  public Object getProperty(final int nodeId, final String propertyName) {
    return getProperty(checkBuilt(), nodeId, propertyName);
  }

  private static Object getProperty(final Snapshot snap, final int nodeId, final String propertyName) {
    // Check overlay first (overrides and overflow nodes)
    final DeltaOverlay ov = snap.overlay;
    if (ov != null) {
      final Object override = ov.getPropertyOverride(nodeId, propertyName);
      if (override != DeltaOverlay.UNSET)
        return override;
    }
    // Fall back to base column store
    if (snap.bucketColumns == null || nodeId >= snap.nodeMapping.size())
      return null;
    final long packed = snap.nodeMapping.getBucketIdxAndLocalId(nodeId);
    return snap.bucketColumns[NodeIdMapping.unpackBucketIdx(packed)].getValue(NodeIdMapping.unpackLocalId(packed), propertyName);
  }

  /**
   * Returns the per-bucket column store for direct vectorized access.
   */
  public ColumnStore getBucketColumnStore(final int bucketIdx) {
    final Snapshot snap = checkBuilt();
    return snap.bucketColumns != null ? snap.bucketColumns[bucketIdx] : null;
  }

  /**
   * Returns the column store for a given node's bucket.
   */
  public ColumnStore getColumnStore() {
    final Snapshot snap = checkBuilt();
    if (snap.bucketColumns != null)
      for (final ColumnStore cs : snap.bucketColumns)
        if (cs.getColumnCount() > 0)
          return cs;
    return null;
  }

  // --- Metadata ---

  /**
   * True while pending committed changes are being served from the delta overlay rather than from the base CSR.
   * <p>
   * The predicate a kernel that reads the CSR arrays directly - {@link GraphAlgorithms#dijkstraSingleSource},
   * and {@link #getNeighborView} for the same reason - has to consult before it may believe them: the overlay
   * is where the additions, the deletions and the new vertices are until the next compaction, and the arrays
   * alone are the graph as it stood at the last build. Every method on this class that goes through
   * {@link #getVertices} applies the overlay itself and needs no such check.
   */
  boolean hasActiveOverlay() {
    return hasActiveOverlay(this.snapshot);
  }

  /**
   * The snapshot this view is currently serving, for a caller that has to read several of its parts and needs
   * them to be parts of the same one.
   * <p>
   * Every accessor on this class re-reads the field, which is right for a caller asking one question and wrong
   * for a kernel reading a CSR's offsets, its neighbours and its weight columns in turn: a commit landing
   * between two of those reads would hand it halves of two different graphs, and it would compute a plausible
   * wrong answer out of them rather than fail. Capture once, read everything through it.
   */
  Snapshot captureSnapshot() {
    return checkBuilt();
  }

  /** The snapshot being served, or null before the first build; unlike {@link #captureSnapshot()} it never waits. */
  Snapshot currentSnapshot() {
    return snapshot;
  }

  /**
   * This view fixed at the snapshot it serves now: {@link #captureSnapshot()} for a caller outside this package, a query or
   * an algorithm, behind the provider SPI. Every answer it gives belongs to that one snapshot, its overlay included, however
   * many commits are merged and however many times the view is rebuilt meanwhile (issue #10350). Costs one object: the
   * snapshot is immutable, and pinning only keeps it reachable for as long as the caller holds the result - a long algorithm
   * keeps a superseded base in memory until it ends. A query takes one per statement, shared by its operators, through
   * {@link GraphViewPins} (issue #10415).
   */
  @Override
  public Pinned pinned() {
    return new Pinned(this, checkBuilt());
  }

  /**
   * A {@link GraphAnalyticalView} fixed at one snapshot, see {@link #pinned()}. It reads, and nothing else: building,
   * dropping and the status of the view are the view's own. What does not depend on the snapshot - the types the view
   * covers, how a type expands into the slices of its sub-types - is asked of the view.
   */
  public static final class Pinned implements GraphTraversalProvider {
    private final GraphAnalyticalView view;
    private final Snapshot            snap;

    private Pinned(final GraphAnalyticalView view, final Snapshot snap) {
      this.view = view;
      this.snap = snap;
    }

    /** The snapshot itself, for a kernel of this package that reads its arrays directly. */
    Snapshot snapshot() {
      return snap;
    }

    /**
     * This snapshot's ids renumbered onto a gapless range: the one {@code builder} makes, built once per snapshot and shared by
     * every query that reads it, so the renumbering and the neighbour views it translates are not rebuilt per query (issue
     * #10411).
     */
    public GraphTraversalProvider denseIds(final Supplier<GraphTraversalProvider> builder) {
      final SoftReference<GraphTraversalProvider> cached = snap.denseIds;
      GraphTraversalProvider dense = cached != null ? cached.get() : null;
      if (dense == null) {
        dense = builder.get();
        snap.denseIds = new SoftReference<>(dense);
      }
      return dense;
    }

    @Override
    public Pinned pinned() {
      return this;
    }

    /** The CSR of one concrete edge type in this snapshot, or null when it holds none. */
    public CSRAdjacencyIndex getCSRIndex(final String edgeType) {
      return snap.csrPerType.get(edgeType);
    }

    /** The node mapping of this snapshot's base, which the ids past it extend while an overlay holds new vertices. */
    public NodeIdMapping getNodeMapping() {
      return snap.nodeMapping;
    }

    /** The edge types this snapshot answers for, the ones only its overlay holds included. */
    public Set<String> getEdgeTypes() {
      return edgeTypesOf(snap);
    }

    @Override
    public int getNodeCount() {
      return nodeCountOf(snap);
    }

    @Override
    public int getNodeIdUpperBound() {
      return nodeIdUpperBoundOf(snap);
    }

    @Override
    public boolean isNodeLive(final int nodeId) {
      return view.isNodeLive(snap, nodeId);
    }

    @Override
    public boolean hasPendingChanges() {
      return hasActiveOverlay(snap);
    }

    /** Always: a snapshot that was served once answers for as long as it is pinned, whatever the view does meanwhile. */
    @Override
    public boolean isReady() {
      return true;
    }

    /** Never: a pinned snapshot is already in memory, there is nothing left to restore. */
    @Override
    public boolean isRestoring() {
      return false;
    }

    /**
     * Whether the view this snapshot was pinned from is behind the graph NOW: a status of the view, not of the pinned data,
     * which is as current as it was when pinned. No consumer acts on it once it holds a pin.
     */
    @Override
    public boolean isStale() {
      return view.isStale();
    }

    @Override
    public String getName() {
      return view.getName();
    }

    @Override
    public boolean isReadableBy(final SecurityDatabaseUser user) {
      return view.isReadableBy(user);
    }

    @Override
    public boolean coversVertexType(final String typeName) {
      return view.coversVertexType(typeName);
    }

    @Override
    public boolean coversEdgeType(final String edgeTypeName) {
      return view.coversEdgeType(edgeTypeName);
    }

    @Override
    public int getNodeId(final RID rid) {
      return view.nodeIdOf(snap, rid);
    }

    @Override
    public RID getRID(final int nodeId) {
      return view.ridOf(snap, nodeId);
    }

    @Override
    public int getBucketId(final int nodeId) {
      return bucketIdOf(snap, nodeId);
    }

    @Override
    public Object getNodeIdSpace() {
      return snap.nodeMapping;
    }

    @Override
    public int[] getNeighborIds(final int nodeId, final Vertex.DIRECTION direction, final String... edgeTypes) {
      return view.getVertices(snap, nodeId, direction, edgeTypes);
    }

    @Override
    public String[] resolveEdgeTypes(final String... edgeTypes) {
      return view.resolveEdgeTypes(edgeTypes);
    }

    @Override
    public long getTypesGeneration() {
      return view.getTypesGeneration();
    }

    @Override
    public int[] getNeighborIdsOfSlice(final int nodeId, final Vertex.DIRECTION direction, final String edgeType) {
      return view.getNeighborIdsOfSlice(snap, nodeId, direction, edgeType);
    }

    @Override
    public long countEdgesBetweenInSlice(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
        final String edgeType) {
      return view.countBetweenForType(snap, nodeA, nodeB, direction, edgeType);
    }

    @Override
    public NeighborView getNeighborViewOfSlice(final Vertex.DIRECTION direction, final String edgeType) {
      return GraphAnalyticalView.getNeighborViewOfSlice(snap, direction, edgeType);
    }

    @Override
    public long countEdges(final int nodeId, final Vertex.DIRECTION direction, final String... edgeTypes) {
      return view.countEdges(snap, nodeId, direction, edgeTypes);
    }

    @Override
    public long countAllEdges(final String... edgeTypes) {
      return view.countAllEdges(snap, edgeTypes);
    }

    @Override
    public boolean isConnectedTo(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
        final String... edgeTypes) {
      return view.isConnectedTo(snap, nodeA, nodeB, direction, edgeTypes);
    }

    @Override
    public long countEdgesBetween(final int nodeA, final int nodeB, final Vertex.DIRECTION direction,
        final String... edgeTypes) {
      return view.countEdgesBetween(snap, nodeA, nodeB, direction, edgeTypes);
    }

    @Override
    public Object getProperty(final int nodeId, final String propertyName) {
      return GraphAnalyticalView.getProperty(snap, nodeId, propertyName);
    }

    @Override
    public double getMeanEdgesPerConnectedPair(final String edgeType) {
      return view.getMeanEdgesPerConnectedPair(snap, edgeType);
    }

    @Override
    public String[] getMaterializedEdgeTypes() {
      return materializedEdgeTypesOf(snap);
    }

    @Override
    public boolean hasEdgeProperties() {
      return GraphAnalyticalView.hasEdgeProperties(snap);
    }

    @Override
    public boolean hasEdgeProperty(final String edgeType, final String propertyName) {
      return view.hasEdgeProperty(snap, edgeType, propertyName);
    }

    @Override
    public NodeEdgeWeights edgeWeightsForSlice(final int nodeId, final Vertex.DIRECTION direction, final String edgeType,
        final String propertyName, final double defaultWeight, final IntConsumer edgeCheckpoint) {
      return view.edgeWeightsForSlice(snap, nodeId, direction, edgeType, propertyName, defaultWeight, edgeCheckpoint);
    }

    @Override
    public NeighborView getNeighborView(final Vertex.DIRECTION direction, final String... edgeTypes) {
      return view.getNeighborView(snap, direction, edgeTypes);
    }

    @Override
    public long getNeighborViewBuildCost(final Vertex.DIRECTION direction, final String... edgeTypes) {
      return view.neighborViewBuildCost(snap, direction, edgeTypes);
    }

    @Override
    public long getNeighborViewOfSliceBuildCost(final Vertex.DIRECTION direction, final String edgeType) {
      return GraphAnalyticalView.neighborViewOfSliceBuildCost(snap, direction, edgeType);
    }

    @Override
    public NeighborView getNeighborViewForVisits(final long expectedVisits, final Vertex.DIRECTION direction,
        final String... edgeTypes) {
      return view.neighborViewForVisits(snap, expectedVisits, direction, edgeTypes);
    }

    @Override
    public NeighborView getNeighborViewOfSliceForVisits(final long expectedVisits, final Vertex.DIRECTION direction,
        final String edgeType) {
      return GraphAnalyticalView.neighborViewOfSliceForVisits(snap, expectedVisits, direction, edgeType);
    }

    @Override
    public double getMeanDegree(final Vertex.DIRECTION direction, final String... edgeTypes) {
      return view.meanDegree(snap, direction, edgeTypes);
    }

    @Override
    public void getDegrees(final int[] degrees, final Vertex.DIRECTION direction, final String... edgeTypes) {
      view.getDegrees(snap, degrees, direction, edgeTypes);
    }

    @Override
    public String toString() {
      return "Pinned(" + view.getName() + ")";
    }
  }

  /** {@link #getNodeId(RID)} asked of a captured snapshot. */
  int nodeIdOf(final Snapshot snap, final RID rid) {
    final DeltaOverlay ov = snap.overlay;
    return ov != null ? ov.resolveNodeId(rid, snap.nodeMapping) : snap.nodeMapping.getGlobalId(rid);
  }

  /** {@link #getRID(int)} asked of a captured snapshot; null for an id it does not hold. */
  RID ridOf(final Snapshot snap, final int nodeId) {
    if (nodeId < 0)
      return null;
    if (nodeId >= snap.nodeMapping.size()) {
      final DeltaOverlay ov = snap.overlay;
      return ov != null && nodeId < ov.getNodeIdUpperBound() ? ov.getOverflowRID(nodeId) : null;
    }
    return snap.nodeMapping.getRID(database, nodeId);
  }

  /**
   * {@link #edgeWeightsOf(int, Vertex.DIRECTION, String, double, String...)} asked of a captured snapshot: every slice
   * of {@code edgeTypes} (null: every type the snapshot holds), both directions for BOTH, concatenated. Null when a
   * slice cannot be answered exactly, the same contract as the live form.
   */
  NodeEdgeWeights edgeWeightsOf(final Snapshot snap, final int nodeId, final Vertex.DIRECTION direction,
      final String propertyName, final double defaultWeight, final String[] edgeTypes) {
    final String[] slices = edgeTypes == null || edgeTypes.length == 0 ?
        allEdgeTypes(snap).toArray(new String[0]) :
        resolveEdgeTypes(edgeTypes);
    final boolean out = direction != Vertex.DIRECTION.IN;
    final boolean in = direction != Vertex.DIRECTION.OUT;
    NodeEdgeWeights single = null;
    NodeEdgeWeights[] parts = null;
    int count = 0;
    int degree = 0;
    for (final String slice : slices)
      for (int d = 0; d < 2; d++) {
        if ((d == 0 && !out) || (d == 1 && !in))
          continue;
        final NodeEdgeWeights part;
        if (snap.edgeColumnStores != null && snap.edgeColumnStores.get(slice) == null && !sliceHasEdges(snap, nodeId, slice,
            d == 0))
          part = EMPTY_EDGE_WEIGHTS; // a type with no edges at build time and none since has nothing to price
        else
          part = edgeWeightsForSlice(snap, nodeId, d == 0, slice, propertyName, defaultWeight, null);
        if (part == null)
          return null;
        if (part.neighbors().length == 0)
          continue;
        if (count == 0)
          single = part;
        else {
          if (parts == null) {
            parts = new NodeEdgeWeights[slices.length * 2];
            parts[0] = single;
          }
          parts[count] = part;
        }
        count++;
        degree += part.neighbors().length;
      }
    if (count == 0)
      return EMPTY_EDGE_WEIGHTS;
    if (count == 1)
      return single;
    final int[] neighbors = new int[degree];
    final double[] weights = new double[degree];
    int pos = 0;
    for (int i = 0; i < count; i++) {
      final int length = parts[i].neighbors().length;
      System.arraycopy(parts[i].neighbors(), 0, neighbors, pos, length);
      System.arraycopy(parts[i].weights(), 0, weights, pos, length);
      pos += length;
    }
    return new NodeEdgeWeights(neighbors, weights);
  }

  /** Whether {@code nodeId} has edges of {@code slice} in the given direction, in the base CSR or the overlay. */
  private static boolean sliceHasEdges(final Snapshot snap, final int nodeId, final String slice, final boolean outgoing) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(slice);
    if (csr != null && nodeId < snap.nodeMapping.size()) {
      final int start = outgoing ? csr.outOffset(nodeId) : csr.inOffset(nodeId);
      final int end = outgoing ? csr.outOffsetEnd(nodeId) : csr.inOffsetEnd(nodeId);
      if (end > start)
        return true;
    }
    final DeltaOverlay ov = snap.overlay;
    if (ov == null)
      return false;
    final DeltaOverlay.AddedNeighbors added = ov.getAdded(nodeId, slice, outgoing);
    return added != null && added.nodeIds().length > 0;
  }

  /** {@link #isNodeLive(int)} asked of a captured snapshot. */
  boolean isNodeLive(final Snapshot snap, final int nodeId) {
    if (nodeId < 0)
      return false;
    final DeltaOverlay ov = snap.overlay;
    if (ov == null)
      return nodeId < snap.nodeMapping.size();
    return nodeId < ov.getNodeIdUpperBound() && !ov.isDeleted(nodeId);
  }

  /**
   * True while {@code snap} is known to be on its way out: its edge columns are out of date and the rebuild that repairs
   * them is due, or a build is running.
   */
  boolean isSnapshotBeingReplaced(final Snapshot snap) {
    return hasStaleEdgeColumns(snap) || status == Status.BUILDING || compacting.get();
  }

  ContextConfiguration getDatabaseConfiguration() {
    return database.getConfiguration();
  }

  // --- Contraction hierarchies (issue #9437) ---

  /**
   * Keeps a Customizable Contraction Hierarchy on this view for point-to-point shortest paths weighted by
   * {@code weightProperty} over {@code edgeTypes} (none: every edge type of the view). The weight must be one of the edge
   * properties the view materializes. Returns the existing hierarchy when one with the same weight and types is there.
   * The hierarchy is prepared in the background as soon as the view has a snapshot, and again after every change.
   */
  public ContractionHierarchy addContractionHierarchy(final String weightProperty, final String... edgeTypes) {
    if (edgePropertyFilter == null || !Arrays.asList(edgePropertyFilter).contains(weightProperty))
      throw new IllegalArgumentException("Cannot keep a contraction hierarchy on '" + weightProperty + "': view '" + name
          + "' does not materialize it as an edge property");
    final String[] types = edgeTypes == null || edgeTypes.length == 0 ? null : edgeTypes;
    final ContractionHierarchy hierarchy;
    synchronized (this) {
      for (final ContractionHierarchy existing : contractionHierarchies)
        if (existing.getWeightProperty().equals(weightProperty) && sameTypeSet(existing.getEdgeTypes(), types))
          return existing;
      hierarchy = new ContractionHierarchy(this, weightProperty, types);
      final ContractionHierarchy[] current = contractionHierarchies;
      final ContractionHierarchy[] updated = Arrays.copyOf(current, current.length + 1);
      updated[current.length] = hierarchy;
      contractionHierarchies = updated;
    }
    if (snapshot != null)
      hierarchy.onSnapshotPublished();
    return hierarchy;
  }

  private static boolean sameTypeSet(final String[] a, final String[] b) {
    if (a == null || b == null)
      return a == b;
    return Set.of(a).equals(Set.of(b));
  }

  /** The hierarchy that answers for {@code weightProperty} over exactly {@code edgeTypes} (none: every type), or null. */
  public ContractionHierarchy getContractionHierarchy(final String weightProperty, final String... edgeTypes) {
    for (final ContractionHierarchy hierarchy : contractionHierarchies)
      if (hierarchy.matches(weightProperty, edgeTypes))
        return hierarchy;
    return null;
  }

  public List<ContractionHierarchy> getContractionHierarchies() {
    return List.of(contractionHierarchies);
  }

  boolean hasContractionHierarchies() {
    return contractionHierarchies.length > 0;
  }

  private void notifyContractionHierarchies() {
    for (final ContractionHierarchy hierarchy : contractionHierarchies)
      hierarchy.onSnapshotPublished();
  }

  /**
   * Runs {@code task} on this view's build executor under a build permit, counted as in flight so that
   * {@link #shutdown()} waits for it.
   *
   * @return false when the view is shut down or the executor refused the task
   */
  boolean dispatchBackgroundTask(final Runnable task) {
    if (shutDown)
      return false;
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        BUILD_PERMITS.acquireUninterruptibly();
        try {
          task.run();
        } finally {
          BUILD_PERMITS.release();
          DatabaseContext.INSTANCE.removeCurrentThreadContexts();
          taskCompleted();
        }
      });
      return true;
    } catch (final RejectedExecutionException e) {
      taskCompleted();
      return false;
    }
  }

  /**
   * Every arc of {@code edgeTypes} (null: every type the snapshot holds) with its {@code weightProperty} value, read out
   * of {@code snap} with its overlay applied. An edge without a value weighs {@link EdgeWeight#MISSING}.
   *
   * @return the arcs in the snapshot's dense id space, or null when the snapshot cannot price them exactly (its edge
   * columns are being rebuilt, a slice has no column for the property, or a parallel-edge deletion is ambiguous) or the
   * work was cancelled
   */
  ContractionHierarchy.Input extractWeightedArcs(final Snapshot snap, final String[] edgeTypes, final String weightProperty,
      final BooleanSupplier cancelled) {
    if (snap.edgeColumnStores == null)
      return null;
    final String[] slices = edgeTypes == null ? allEdgeTypes(snap).toArray(new String[0]) : resolveEdgeTypes(edgeTypes);
    final DeltaOverlay ov = snap.overlay;
    final int n = ov != null ? ov.getNodeIdUpperBound() : snap.nodeMapping.size();

    long capacity = 16;
    for (final String slice : slices) {
      final CSRAdjacencyIndex csr = snap.csrPerType.get(slice);
      if (csr != null)
        capacity += csr.getEdgeCount();
    }
    if (ov != null)
      capacity += Math.max(0, ov.getDeltaEdgeCount());
    if (capacity > Integer.MAX_VALUE - 16)
      return null;
    final ArcBuffer arcs = new ArcBuffer((int) capacity);

    for (final String slice : slices) {
      if (hasStaleEdgeColumns(snap, slice))
        return null;
      final CSRAdjacencyIndex csr = snap.csrPerType.get(slice);
      if (ov == null) {
        if (csr == null || csr.getEdgeCount() == 0)
          continue;
        final ColumnStore store = snap.edgeColumnStores.get(slice);
        final Column column = store != null ? store.getColumn(weightProperty) : null;
        if (column == null)
          return null;
        final int[] offsets = csr.getForwardOffsets();
        final int[] neighbors = csr.getForwardNeighbors();
        final int baseNodes = Math.min(n, offsets.length - 1);
        for (int u = 0; u < baseNodes; u++) {
          if ((u & 0xFFFF) == 0 && cancelled != null && cancelled.getAsBoolean())
            return null;
          for (int j = offsets[u], end = offsets[u + 1]; j < end; j++)
            arcs.add(u, neighbors[j], columnWeight(column, j, EdgeWeight.MISSING));
        }
      } else {
        for (int u = 0; u < n; u++) {
          if ((u & 0xFFFF) == 0 && cancelled != null && cancelled.getAsBoolean())
            return null;
          if (ov.isDeleted(u))
            continue;
          final NodeEdgeWeights edges = edgeWeightsForSlice(snap, u, true, slice, weightProperty, EdgeWeight.MISSING, null);
          if (edges == null) {
            // a node with nothing in this slice, base or overlay, is not a reason to refuse the whole graph
            if (!sliceHasEdges(snap, u, slice, true))
              continue;
            return null;
          }
          final int[] neighbors = edges.neighbors();
          final double[] values = edges.weights();
          for (int j = 0; j < neighbors.length; j++)
            arcs.add(u, neighbors[j], values[j]);
        }
      }
    }
    return new ContractionHierarchy.Input(n, arcs.tails, arcs.heads, arcs.weights, arcs.count);
  }

  /** Growable parallel arrays of weighted arcs. */
  private static final class ArcBuffer {
    int[]    tails;
    int[]    heads;
    double[] weights;
    int      count;

    ArcBuffer(final int capacity) {
      tails = new int[capacity];
      heads = new int[capacity];
      weights = new double[capacity];
    }

    void add(final int tail, final int head, final double weight) {
      if (count == tails.length) {
        final int grown = count * 2;
        tails = Arrays.copyOf(tails, grown);
        heads = Arrays.copyOf(heads, grown);
        weights = Arrays.copyOf(weights, grown);
      }
      tails[count] = tail;
      heads[count] = head;
      weights[count++] = weight;
    }
  }


  /**
   * The same question asked of a snapshot a caller has already captured, which is how every method that goes
   * on to read that snapshot must ask it: re-reading the field would let a commit land between the check and
   * the read and hand back base arrays belonging to a snapshot that does have an overlay.
   */
  private static boolean hasActiveOverlay(final Snapshot snap) {
    return snap != null && snap.overlay != null;
  }

  /**
   * Returns the CSR index for a specific edge type, or null if not present.
   */
  public CSRAdjacencyIndex getCSRIndex(final String edgeType) {
    final Snapshot snap = checkBuilt();
    return snap.csrPerType.get(edgeType);
  }

  public Set<String> getEdgeTypes() {
    return edgeTypesOf(checkBuilt());
  }

  private static Set<String> edgeTypesOf(final Snapshot snap) {
    final Collection<String> all = allEdgeTypes(snap);
    return Collections.unmodifiableSet(all instanceof Set<String> set ? set : new LinkedHashSet<>(all));
  }

  public NodeIdMapping getNodeMapping() {
    final Snapshot snap = checkBuilt();
    return snap.nodeMapping;
  }

  public int getNodeCount() {
    return nodeCountOf(checkBuilt());
  }

  private static int nodeCountOf(final Snapshot snap) {
    final DeltaOverlay ov = snap.overlay;
    if (ov != null)
      return ov.getTotalNodeCount();
    return snap.nodeMapping.size();
  }

  /**
   * The exclusive bound of the dense node ID space, which is <b>not</b> {@link #getNodeCount()} while an overlay
   * is active: the overlay retains the slot of every deleted node and allocates the ID of every added one above
   * the base mapping, so the live count shrinks while the largest live ID does not move (issue #6792).
   */
  @Override
  public int getNodeIdUpperBound() {
    return nodeIdUpperBoundOf(checkBuilt());
  }

  private static int nodeIdUpperBoundOf(final Snapshot snap) {
    final DeltaOverlay ov = snap.overlay;
    if (ov != null)
      return ov.getNodeIdUpperBound();
    return snap.nodeMapping.size();
  }

  /**
   * True for a node ID this view still holds, false for the slot of one the overlay has deleted.
   * <p>
   * Deliberately not phrased as "{@link #getRID(int)} answers non-null": a base node the overlay deleted is
   * still in the base mapping, so its RID is still there to be read - it just no longer names a node of this
   * graph. The liveness question has to be asked of the overlay, which is the only thing that knows.
   */
  @Override
  public boolean isNodeLive(final int nodeId) {
    return nodeId >= 0 && isNodeLive(checkBuilt(), nodeId);
  }

  /**
   * True while committed changes are being served from the delta overlay rather than from the base CSR arrays,
   * which is the SPI form of {@link #hasActiveOverlay()} - see there for what a caller must do about it.
   */
  @Override
  public boolean hasPendingChanges() {
    return hasActiveOverlay();
  }

  public int getEdgeCount() {
    final Snapshot snap = checkBuilt();
    int total = 0;
    for (final CSRAdjacencyIndex csr : snap.csrPerType.values())
      total += csr.getEdgeCount();
    final DeltaOverlay ov = snap.overlay;
    if (ov != null)
      total += ov.getDeltaEdgeCount();
    return total;
  }

  public int getEdgeCount(final String edgeType) {
    final Snapshot snap = checkBuilt();
    int total = 0;
    for (final String concrete : expandEdgeType(edgeType)) {
      final CSRAdjacencyIndex csr = snap.csrPerType.get(concrete);
      if (csr != null)
        total += csr.getEdgeCount();
    }
    return total;
  }

  public String getName() {
    return name;
  }

  /**
   * The view's status. An {@code ASYNCHRONOUS} view whose snapshot is READY but behind a commit not merged yet reports
   * STALE (issue #10189), so does a view whose snapshot was found holding the edges (issue #12032) or the vertices (issue #12549) of
   * a type it no longer covers, until the rebuild that finding started replaces it, and so does a view whose base predates a commit that reached the node
   * as pages (issue #12250).
   */
  public Status getStatus() {
    final Status s = status;
    return s == Status.READY && (hasUnmergedAsyncChanges() || holdsLeftTypes(snapshot) || isBehindReplicatedCommits()) ?
        Status.STALE :
        s;
  }

  /** Whether a committed change is not in the view yet: queued for the merge, or dropped by an overflow for a rebuild. */
  private boolean hasUnmergedAsyncChanges() {
    return asyncDeltaLag.get() > 0 || asyncQueueOverflowed.get();
  }

  /**
   * Whether a transaction applied as pages since the scan of the base may be missing from it (issue #12250). The two volatile reads
   * are not one snapshot, and need not be: the count is made after the pages are written and before the entry is reported applied,
   * so what a reader that waited for the entry sees is always counted, and a build publishes its base before its status.
   */
  private boolean isBehindReplicatedCommits() {
    return replicatedCommits.get() != replicatedCommitsInBase;
  }

  /**
   * A transaction reached a bucket the view may read as pages, with no record event and no delta to merge (issue #12250): see
   * {@link GraphAnalyticalViewRegistry#onTransactionApplied}. Called on the thread that applies the replicated log, so it only
   * counts the commit: from now on the view reports STALE and queries take the record path, and an incremental view rebuilds
   * when a query asks for it ({@link #requestRebuildForReplicatedCommits()}), never on this thread. A build in flight sampled
   * the count before its scan, so it publishes behind the commit and the next query asks for one more. An OFF view stays STALE
   * until it is rebuilt, as after a local commit.
   * <p>
   * The first one also deletes the CSR and contraction orders an earlier close persisted: the transaction counter their
   * certificate checks does not move for such a commit, so the next open would restore them as current. Deleted here rather than
   * at the next close, which a crash can skip. A later close persists the view again once a scan has read every commit counted.
   */
  void onReplicatedCommit() {
    if (replicatedCommits.incrementAndGet() == 1 && name != null) {
      GraphAnalyticalViewCSRPersistence.delete(database, name);
      for (final ContractionHierarchy hierarchy : contractionHierarchies)
        CCHOrderPersistence.delete(hierarchy.orderFile());
    }
  }

  /**
   * Rebuilds, off the calling thread, an incremental view whose base is behind on replicated commits, at most once per interval
   * (see {@link #REPLICATED_REBUILD_MIN_INTERVAL_MS}). Only from a READY view: a build in flight takes in what it can and the
   * next query asks again, and a view STALE for another reason already has its rebuild on the way or waits for an explicit one.
   * Takes no monitor: the caller may be a query holding the registry's lock.
   */
  private void requestRebuildForReplicatedCommits() {
    if (updateMode == UpdateMode.OFF || shutDown || status != Status.READY)
      return;
    final Snapshot snap = snapshot;
    final long backoffMs = Math.min(REPLICATED_REBUILD_MAX_INTERVAL_MS,
        REPLICATED_REBUILD_MIN_INTERVAL_MS << Math.min(replicatedRebuildsInARow, 5));
    final long intervalNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(backoffMs, snap != null ? 2 * snap.buildDurationMs : 0L));
    final long now = System.nanoTime();
    if (now - lastReplicatedRebuildNanos < intervalNanos || !replicatedRebuildRequested.compareAndSet(false, true))
      return;
    lastReplicatedRebuildNanos = now;
    // noopengrep: volatile-read-modify-write - only the thread that won replicatedRebuildRequested writes it; a lost update moves the backoff one step (see the field)
    ++replicatedRebuildsInARow;
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        try {
          rebuildAfterPublication();
        } finally {
          replicatedRebuildRequested.set(false);
          DatabaseContext.INSTANCE.removeCurrentThreadContexts();
          taskCompleted();
        }
      });
    } catch (final RejectedExecutionException e) {
      // Shutting down: nothing left to serve
      replicatedRebuildRequested.set(false);
      taskCompleted();
    }
  }

  /**
   * Returns the last build error, or null if the last build succeeded.
   */
  public Throwable getBuildError() {
    return buildError;
  }

  /**
   * The text a status row shows for a build error: its class and message, since the message of an
   * {@link OutOfMemoryError} ("Java heap space") does not say what it is on its own.
   */
  public static String describeBuildError(final Throwable error) {
    if (error == null)
      return null;
    final String message = error.getMessage();
    return message != null ? error.getClass().getSimpleName() + ": " + message : error.getClass().getSimpleName();
  }

  public long getBuildTimestamp() {
    final Snapshot snap = this.snapshot;
    return snap != null ? snap.buildTimestamp : 0;
  }

  public long getBuildDurationMs() {
    final Snapshot snap = this.snapshot;
    return snap != null ? snap.buildDurationMs : 0;
  }

  public boolean isBuilt() {
    return snapshot != null;
  }

  /** Whether the change listeners are armed. Package-private for tests. */
  synchronized boolean hasChangeListeners() {
    return deltaCollector != null;
  }

  /** Whether committed changes to the covered types concern this view: it has a CSR, or a full build is scanning one. */
  boolean isTrackingChanges() {
    return snapshot != null || buildWatch != null || status == Status.BUILDING;
  }

  /**
   * Registers, before its transaction commits, that an edge leaving {@code source} is being created or deleted, so
   * a full build or a compaction in flight can tell whether its scan read the change (issue #8378).
   */
  void watchEdgeSource(final RID source) {
    final BuildWatch watch = buildWatch;
    if (watch != null)
      watch.watchSource(source);
    final BuildWatch compaction = compactionWatch;
    if (compaction != null)
      compaction.watchSource(source);
  }

  /**
   * Returns true when the current CSR was loaded from a persisted file (see #6583) rather than produced by a scan
   * of the graph on this open. Mainly useful for tests and operational visibility (e.g. confirming that a reopen
   * skipped the O(V+E) rebuild).
   */
  public boolean isRestoredFromPersistedCsr() {
    final Snapshot snap = this.snapshot;
    return snap != null && snap.restoredFromDisk;
  }

  /**
   * Whether this provider can be handed to a query right now (see {@link GraphTraversalProviderRegistry#findProvider}).
   * <p>
   * A deferred restore-from-disk (see #6632) reports {@code status == READY} the moment a persisted CSR
   * plausibly applies, before the disk read that actually verifies it has run - a hint, not a promise. Taking
   * that at face value here would let a query commit to this provider and then, inside {@link #checkBuilt()},
   * discover the file is unusable and block through a full {@code O(V+E)} rebuild with no way back to the
   * ordinary path (issue #6641): every {@code checkBuilt()} caller reaches it only after this method has
   * already said yes, so there is nothing left to fall back to once it is in there.
   * <p>
   * While a deferred restore is still pending, this triggers it in the background (a no-op if another caller
   * already has) and reports not-ready for THIS call - exactly the answer an eagerly-marked {@code STALE} view
   * would have given before #6632. The query this call belongs to takes the ordinary path, same as it always
   * did for a genuinely stale view; whichever query asks next sees the resolved outcome (restored from disk,
   * or rebuilt) once the background work completes. Callers that would rather wait for an accelerated first
   * query use {@link #awaitReady} explicitly instead (see {@link com.arcadedb.GlobalConfiguration#GAV_RESTORE_AWAIT_TIMEOUT}).
   * <p>
   * The trigger call runs unconditionally, ahead of reading {@code status}: it is a cheap no-op once nothing
   * is pending (single volatile read), and reading {@code status} afterwards - rather than short-circuiting to
   * {@code false} on {@code pendingDiskRestore} alone - reports the real, resolved state on the rare race
   * where another caller's dispatch settles between the two reads, instead of being needlessly pessimistic.
   */
  public boolean isReady() {
    triggerDeferredDiskRestoreIfPending();
    // A query asking for a view behind on replicated commits is what rebuilds it (issue #12250); this one takes the record path
    if (isBehindReplicatedCommits())
      requestRebuildForReplicatedCommits();
    else if (replicatedRebuildsInARow != 0)
      replicatedRebuildsInARow = 0;
    final Status s = getStatus();
    if (s != Status.READY && (s != Status.STALE || !isUseWhenStale()))
      return false;
    // AN EDGE TYPE ATTACHED TO A LISTED ONE SINCE THE SCAN BRINGS EDGES THE CSR DOES NOT HAVE: NOT SERVED, EVEN STALE (#10214).
    // NOR WHILE THE CSR HOLDS THE EDGES OF A TYPE DROPPED, RENAMED OR DETACHED FROM THE LISTED ONES SINCE (#12032, #12039), OR THE
    // VERTICES OF SUCH A TYPE (#12549)
    return holdsJoinedEdgeTypes() && holdsOnlyCoveredEdgeTypes() && holdsOnlyCoveredVertexTypes();
  }

  /**
   * True from the moment the deferred restore-from-disk is dispatched until it has fully settled, including the
   * rebuild it falls back to when the persisted file turns out to be unusable. A rebuild started by a commit
   * ({@link UpdateMode#ASYNCHRONOUS}) is not a restore and does not raise it.
   */
  @Override
  public boolean isRestoring() {
    return deferredRestoreInFlight;
  }

  @Override
  public boolean isStale() {
    return getStatus() == Status.STALE;
  }

  /**
   * Whether a STALE view still serves queries: the per-view override when one was set, otherwise
   * {@link GlobalConfiguration#GAV_USE_WHEN_STALE} from the database's own configuration (it is {@code SCOPE.DATABASE}).
   */
  public boolean isUseWhenStale() {
    final Boolean override = useWhenStale;
    if (override != null)
      return override;
    return database != null ?
        database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GAV_USE_WHEN_STALE) :
        GlobalConfiguration.GAV_USE_WHEN_STALE.getValueAsBoolean();
  }

  /**
   * @return the per-view override set by {@link #setUseWhenStale}, or {@code null} when the view follows the database's
   * configuration
   */
  public Boolean getUseWhenStaleOverride() {
    return useWhenStale;
  }

  /**
   * Overrides {@link GlobalConfiguration#GAV_USE_WHEN_STALE} for this view only. {@code null} goes back to following
   * the database's configuration.
   */
  public void setUseWhenStale(final Boolean useWhenStale) {
    this.useWhenStale = useWhenStale;
  }

  public boolean isAutoUpdate() {
    return updateMode != UpdateMode.OFF;
  }

  public UpdateMode getUpdateMode() {
    return updateMode;
  }

  /**
   * Changes the update mode at runtime. Re-registers change listeners as needed.
   * Synchronized to prevent a race window where a committing transaction's delta
   * could be lost between unregister and register.
   */
  public synchronized void setUpdateMode(final UpdateMode newMode) {
    if (this.updateMode == newMode)
      return;
    // Re-register listeners: DeltaCollector behavior depends on the mode.
    // Register new listener before unregistering old one to avoid a window
    // where no listener is active and a committing tx's delta is lost.
    final DeltaCollector oldCollector = this.deltaCollector;
    this.updateMode = newMode;
    // Leaving ASYNCHRONOUS: what it queued is merged now, so a SYNCHRONOUS view has no stale window to begin with. On the
    // caller's thread, under the monitor: the backlog is bounded by the queue's cap, and a mode switch is a rare admin call
    mergeQueuedAsyncDeltas();
    if (snapshot != null || buildWatch != null)
      registerChangeListeners();
    if (oldCollector != null)
      detach(oldCollector);
    // An OFF view marked STALE by a commit kept no delta of what it missed: no merge can bring it up to date, so a view that leaves
    // OFF while STALE would stay STALE and unserved, whatever it is committed after, until an explicit REBUILD
    if (newMode != UpdateMode.OFF && status == Status.STALE) {
      LogManager.instance().log(this, Level.INFO, "GraphAnalyticalView '%s': update mode switched to %s while STALE; rebuilding", name,
          newMode);
      followUpRebuildPending = true;
      rebuildAfterPublication();
    }
  }

  public String[] getVertexTypes() {
    return vertexTypes;
  }

  public String[] getEdgeTypeFilter() {
    return edgeTypes;
  }

  public String[] getPropertyFilter() {
    return propertyFilter;
  }

  public String[] getEdgePropertyFilter() {
    return edgePropertyFilter;
  }

  @Override
  public String[] getMaterializedEdgeTypes() {
    return materializedEdgeTypesOf(this.snapshot);
  }

  private static String[] materializedEdgeTypesOf(final Snapshot snap) {
    return snap == null ? null : allEdgeTypes(snap).toArray(new String[0]);
  }

  /**
   * {@inheritDoc}
   * <p>
   * An active delta overlay no longer makes the answer no. It used to: the columns are aligned with the base
   * CSR's forward edge slots, while {@link #getNeighborIds} serves the overlay's view of the node - deleted
   * edges dropped, added ones merged in, the whole list re-sorted - so the n-th neighbour of that list is not
   * the n-th edge of the column store, and the SPI's old positional accessor answered against the wrong one of
   * the two. That accessor is gone (issue #6315): {@link #edgeWeightsForSlice} resolves the alignment here,
   * where the overlay is applied, and pairs every neighbour with its own edge's value before handing the two
   * back together. An added edge, which has no column slot at all, is served from the value the overlay
   * captured for it at commit time.
   * <p>
   * What the answer still turns on is {@link DeltaOverlay#isEdgePropertiesDirty(String)}: a committed change to
   * a base edge's own properties can leave that type's columns holding a value the database no longer has, when the
   * overlay cannot tell which column slot it belongs to - an edge already in the base CSR is addressed by a column
   * slot, and nothing maps that slot back from its RID. An edge that is the only one of its type between its two
   * vertices is the exception: its pair names its slot, so its new values are kept in the overlay and served by
   * {@link #edgeWeightsForSlice} (issue #9437). For any other base-edge update, the rebuild
   * {@link #applyDelta} forces for it is what repairs the columns; until it lands the honest answer is no, the
   * same reading {@link #getMeanEdgesPerConnectedPair} gives when it cannot answer exactly. This method asks
   * the coarse form of that question - is ANY type out of date - because it is itself the coarse question;
   * {@link #hasEdgeProperty} and {@link #edgeWeightsForSlice}, which are asked about one type, ask about that
   * type alone.
   */
  @Override
  public boolean hasEdgeProperties() {
    return hasEdgeProperties(this.snapshot);
  }

  private static boolean hasEdgeProperties(final Snapshot snap) {
    return snap != null && snap.edgeColumnStores != null && !snap.edgeColumnStores.isEmpty()
        && !hasStaleEdgeColumns(snap);
  }

  @Override
  public boolean hasEdgeProperty(final String edgeType, final String propertyName) {
    return hasEdgeProperty(this.snapshot, edgeType, propertyName);
  }

  private boolean hasEdgeProperty(final Snapshot snap, final String edgeType, final String propertyName) {
    if (snap == null || snap.edgeColumnStores == null || hasStaleEdgeColumns(snap, edgeType))
      return false;
    // The columns are per slice: a type with sub-types spans several, which a caller cannot be handed as one
    if (expandEdgeType(edgeType).length > 1)
      return false;
    final ColumnStore edgeColStore = snap.edgeColumnStores.get(edgeType);
    return edgeColStore != null && edgeColStore.getColumn(propertyName) != null;
  }

  /**
   * True when a committed transaction changed one of {@code edgeType}'s edges' properties and the rebuild that
   * repairs its columns has not landed yet. See {@link #hasEdgeProperties()}.
   */
  private static boolean hasStaleEdgeColumns(final Snapshot snap, final String edgeType) {
    return snap.overlay != null && snap.overlay.isEdgePropertiesDirty(edgeType);
  }

  /** True when any edge type's columns are out of date - the coarser question {@link #hasEdgeProperties()} asks. */
  private static boolean hasStaleEdgeColumns(final Snapshot snap) {
    return snap.overlay != null && snap.overlay.isEdgePropertiesDirty();
  }

  /**
   * {@inheritDoc}
   * <p>
   * The neighbours are the ones {@link #getNeighborIds} reports for this type and direction - the same
   * arithmetic, run once here so that each of them can carry its own edge's weight out with it:
   * <ul>
   *   <li>a base edge the overlay has not deleted takes the value of its own forward column slot, which the
   *       walk knows because it is the walk that decided to keep it;</li>
   *   <li>an edge the overlay added takes the value {@link DeltaCollector} captured for it at commit time - it
   *       has no column slot, the columns having been built with the base CSR.</li>
   * </ul>
   * The two are merged and sorted together, exactly as {@link #getNeighborsFromCSR} merges them, with each
   * entry's provenance riding in the low half of the sort key so that no weight can be left behind by the
   * re-sort. That re-sort is what the SPI's old positional accessor was addressing across (issue #6315).
   */
  @Override
  public NodeEdgeWeights edgeWeightsForSlice(final int nodeId, final Vertex.DIRECTION direction,
      final String edgeType, final String propertyName, final double defaultWeight,
      final IntConsumer edgeCheckpoint) {
    // BOTH has no adjacency slice of its own to be aligned with; edgeWeightsOf() splits it before calling here.
    if (direction != Vertex.DIRECTION.OUT && direction != Vertex.DIRECTION.IN)
      return null;
    return edgeWeightsForSlice(checkBuilt(), nodeId, direction, edgeType, propertyName, defaultWeight, edgeCheckpoint);
  }

  private NodeEdgeWeights edgeWeightsForSlice(final Snapshot snap, final int nodeId, final Vertex.DIRECTION direction,
      final String edgeType, final String propertyName, final double defaultWeight, final IntConsumer edgeCheckpoint) {
    // BOTH has no adjacency slice of its own to be aligned with; edgeWeightsOf() splits it before calling here.
    if (direction != Vertex.DIRECTION.OUT && direction != Vertex.DIRECTION.IN)
      return null;
    // Per slice, like hasEdgeProperty(): a type with sub-types cannot be served as one, the caller reads the records
    if (expandEdgeType(edgeType).length > 1)
      return null;
    return edgeWeightsForSlice(snap, nodeId, direction == Vertex.DIRECTION.OUT, edgeType, propertyName, defaultWeight,
        edgeCheckpoint);
  }

  /**
   * {@link #edgeWeightsForSlice(int, Vertex.DIRECTION, String, String, double, IntConsumer)} asked of a snapshot the
   * caller has already captured, for one concrete slice: {@code edgeType} names the slice itself, never a type whose
   * sub-types it should take in.
   */
  NodeEdgeWeights edgeWeightsForSlice(final Snapshot snap, final int nodeId, final boolean outgoing, final String edgeType,
      final String propertyName, final double defaultWeight, final IntConsumer edgeCheckpoint) {
    if (snap.edgeColumnStores == null || hasStaleEdgeColumns(snap, edgeType))
      return null;
    final ColumnStore edgeColStore = snap.edgeColumnStores.get(edgeType);
    if (edgeColStore == null)
      return null;
    final Column column = edgeColStore.getColumn(propertyName);
    if (column == null)
      return null;

    final DeltaOverlay ov = snap.overlay;
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    // A base edge whose value a commit changed answers from the overlay, not from its column slot (issue #9437)
    final BaseValues baseValues = ov != null && ov.hasUpdatedBaseEdgeValues(edgeType) ?
        new BaseValues(ov, edgeType, nodeId, outgoing, indexOfMaterialisedProperty(propertyName)) : null;

    // The base slice this node's edges of this type occupy, as offsets into the CSR's own neighbour array.
    //
    // A missing CSR is not a reason to refuse, unlike in the positional accessor this replaced - that one had
    // to compute an index into the slice and had none without it. Here the base slice is simply empty, which
    // for a node with no base edges of this type is the truth, and the overlay's own additions below are
    // answerable regardless: they carry their values rather than being addressed by a column slot. A type with
    // a column store but no CSR is not a state a build produces (Snapshot builds the two together), and if it
    // ever were, an edge type whose edges all arrived after the build would answer for them exactly rather
    // than sending the caller to the records for nothing.
    int[] baseNeighbors = null;
    int baseStart = 0;
    int baseEnd = 0;
    if (csr != null && nodeId < snap.nodeMapping.size()) {
      baseStart = outgoing ? csr.outOffset(nodeId) : csr.inOffset(nodeId);
      baseEnd = outgoing ? csr.outOffsetEnd(nodeId) : csr.inOffsetEnd(nodeId);
      baseNeighbors = outgoing ? csr.getForwardNeighbors() : csr.getBackwardNeighbors();
    }

    // Incoming edges are listed in backward order while the columns are aligned with the forward one, so
    // without the mapping between the two there is no honest answer for a node that has any.
    final int[] bwdToFwd = outgoing || snap.bwdToFwd == null ? null : snap.bwdToFwd.get(edgeType);
    if (!outgoing && baseEnd > baseStart && bwdToFwd == null)
      return null;

    if (ov == null)
      return baseSliceWeights(column, baseNeighbors, baseStart, baseEnd, outgoing, bwdToFwd, defaultWeight,
          edgeCheckpoint, null);

    final boolean[] deleted = baseEnd > baseStart
        ? deletedSliceMask(baseNeighbors, baseStart, baseEnd, ov, edgeType, nodeId, outgoing) : null;
    // The one thing the overlay cannot resolve. Its deletions are counted per PAIR, which is all the neighbour
    // list needs - drop any one of a pair's parallel edges and the remaining neighbours are the same either way
    // - but not enough to say WHICH of them died, and parallel edges need not weigh the same. The surviving
    // weights would then be a plausible wrong multiset, so the slice is refused and the caller reads the edge
    // records, which know. A pair whose parallel edges were deleted outright is not ambiguous, and neither is
    // the ordinary pair joined by a single edge.
    if (deleted != null && isPartialDeletionOfParallelEdges(baseNeighbors, baseStart, baseEnd, deleted))
      return null;
    // One lookup for both halves: the neighbours and their weights come out of the same index entry.
    final DeltaOverlay.AddedNeighbors added = ov.getAdded(nodeId, edgeType, outgoing);
    final int[] addedNeighbors = added != null ? added.nodeIds() : EMPTY_INT;

    // An overlay somewhere in the graph is not an overlay on THIS node. One unrelated edit keeps an overlay
    // alive until the next compaction, and a full-graph walk would otherwise pay the merge below for every
    // node in it; a node the overlay has neither deleted from nor added to has the base slice for its answer,
    // arrived at by the same arithmetic and byte for byte the same.
    if (deleted == null && addedNeighbors.length == 0)
      return baseSliceWeights(column, baseNeighbors, baseStart, baseEnd, outgoing, bwdToFwd, defaultWeight,
          edgeCheckpoint, baseValues);

    int keptBase = baseEnd - baseStart;
    if (deleted != null)
      for (final boolean d : deleted)
        if (d)
          keptBase--;

    final int degree = keptBase + addedNeighbors.length;
    if (degree == 0)
      return EMPTY_EDGE_WEIGHTS;

    // Deletions but nothing added: the survivors are a subsequence of a sorted slice, so they are already in
    // the order the merge below would have sorted them into. One linear pass, the same one
    // copyBaseExcludingDeleted makes for the neighbour list, with each survivor's column slot read as it goes.
    if (addedNeighbors.length == 0) {
      final int[] keptNeighbors = new int[degree];
      final double[] keptWeights = new double[degree];
      int kept = 0;
      for (int i = baseStart; i < baseEnd; i++) {
        if (deleted[i - baseStart])
          continue;
        if (edgeCheckpoint != null)
          edgeCheckpoint.accept(kept);
        keptNeighbors[kept] = baseNeighbors[i];
        keptWeights[kept] = baseWeight(column, outgoing ? i : bwdToFwd[i], defaultWeight, baseValues, baseNeighbors[i]);
        kept++;
      }
      return new NodeEdgeWeights(keptNeighbors, keptWeights);
    }

    // The neighbours as getNeighborsFromCSR would list them - base survivors then overlay additions, sorted -
    // with each entry's provenance carried through the sort beside it, so no weight can be left behind by the
    // re-sort. CSRBuilder.parallelSort is that exact permutation-carrying sort, already written and already
    // relied upon by the build; a second copy of it here would be one more place for a future fix to miss.
    final int[] neighbors = new int[degree];
    final int[] provenance = new int[degree];
    final int[] baseSlots = keptBase > 0 ? new int[keptBase] : EMPTY_INT;
    final int[] baseOthers = keptBase > 0 && baseValues != null ? new int[keptBase] : null;
    int pos = 0;
    for (int i = baseStart; i < baseEnd; i++) {
      if (deleted != null && deleted[i - baseStart])
        continue;
      baseSlots[pos] = outgoing ? i : bwdToFwd[i];
      if (baseOthers != null)
        baseOthers[pos] = baseNeighbors[i];
      neighbors[pos] = baseNeighbors[i];
      provenance[pos] = pos;
      pos++;
    }
    for (final int addedNeighbor : addedNeighbors) {
      neighbors[pos] = addedNeighbor;
      provenance[pos] = pos;
      pos++;
    }
    CSRBuilder.parallelSort(neighbors, provenance, 0, degree);

    // The property's position in the filter, resolved once for the whole slice rather than per added edge:
    // the overlay stores an added edge's values by that position, in the filter's own order.
    final Object[][] addedProperties = added != null ? added.properties() : null;
    final int propertyIndex = addedProperties == null ? -1 : indexOfMaterialisedProperty(propertyName);

    final double[] weights = new double[degree];
    for (int i = 0; i < degree; i++) {
      if (edgeCheckpoint != null)
        edgeCheckpoint.accept(i);
      final int origin = provenance[i];
      weights[i] = origin < keptBase ?
          baseWeight(column, baseSlots[origin], defaultWeight, baseValues, baseOthers != null ? baseOthers[origin] : -1)
          : overlayWeight(addedProperties, origin - keptBase, propertyIndex, defaultWeight);
    }
    return new NodeEdgeWeights(neighbors, weights);
  }

  /**
   * The answer for a node whose edges of this type and direction are all in the base CSR: the slice verbatim,
   * each neighbour beside the value of its own forward column slot.
   */
  private static NodeEdgeWeights baseSliceWeights(final Column column, final int[] baseNeighbors,
      final int baseStart, final int baseEnd, final boolean outgoing, final int[] bwdToFwd,
      final double defaultWeight, final IntConsumer edgeCheckpoint, final BaseValues baseValues) {
    final int degree = baseEnd - baseStart;
    if (degree == 0)
      return EMPTY_EDGE_WEIGHTS;
    final double[] weights = new double[degree];
    for (int i = 0; i < degree; i++) {
      if (edgeCheckpoint != null)
        edgeCheckpoint.accept(i);
      weights[i] = baseWeight(column, outgoing ? baseStart + i : bwdToFwd[baseStart + i], defaultWeight, baseValues,
          baseNeighbors[baseStart + i]);
    }
    return new NodeEdgeWeights(Arrays.copyOfRange(baseNeighbors, baseStart, baseEnd), weights);
  }

  /** The overlay's new values for the base edges of one node's slice (issue #9437). */
  private record BaseValues(DeltaOverlay overlay, String edgeType, int nodeId, boolean outgoing, int propertyIndex) {
    /** The new values of the edge joining the node to {@code other}, or null when its column slot is current. */
    Object[] of(final int other) {
      return outgoing ? overlay.getUpdatedBaseEdgeValues(edgeType, nodeId, other) :
          overlay.getUpdatedBaseEdgeValues(edgeType, other, nodeId);
    }
  }

  /** A base edge's weight: the overlay's new value when a commit changed it, else its column slot. */
  private static double baseWeight(final Column column, final int slot, final double defaultWeight,
      final BaseValues baseValues, final int other) {
    if (baseValues != null) {
      final Object[] values = baseValues.of(other);
      if (values != null)
        return baseValues.propertyIndex() >= 0 && baseValues.propertyIndex() < values.length
            && values[baseValues.propertyIndex()] instanceof Number number ? number.doubleValue() : defaultWeight;
    }
    return columnWeight(column, slot, defaultWeight);
  }

  /** The position of {@code propertyName} in this view's edge property filter, or -1 if it holds no such name. */
  private int indexOfMaterialisedProperty(final String propertyName) {
    if (edgePropertyFilter == null)
      return -1;
    for (int i = 0; i < edgePropertyFilter.length; i++)
      if (edgePropertyFilter[i].equals(propertyName))
        return i;
    return -1;
  }

  /**
   * Reads one edge's weight out of its column slot, without boxing it on the way.
   * A slot the column has no value for weighs {@code defaultWeight}, the same as an edge that has no value.
   */
  private static double columnWeight(final Column column, final int slot, final double defaultWeight) {
    if (column.isNull(slot))
      return defaultWeight;
    return switch (column.getType()) {
      case DOUBLE -> column.getDouble(slot);
      case INT -> column.getInt(slot);
      case LONG -> column.getLong(slot);
      default -> defaultWeight;
    };
  }

  /** Reads an overlay-added edge's weight out of the values captured for it at commit time. */
  private static double overlayWeight(final Object[][] addedProperties, final int index,
      final int propertyIndex, final double defaultWeight) {
    if (addedProperties == null || propertyIndex < 0 || addedProperties[index] == null)
      return defaultWeight;
    return addedProperties[index][propertyIndex] instanceof Number number ? number.doubleValue() : defaultWeight;
  }

  /**
   * Returns the edge column store for a given edge type (forward-aligned), or null if not configured.
   */
  public ColumnStore getEdgeColumnStore(final String edgeType) {
    final Snapshot snap = checkBuilt();
    return snap.edgeColumnStores != null ? snap.edgeColumnStores.get(edgeType) : null;
  }

  /**
   * Returns the backward-to-forward index mapping for a given edge type, or null if not configured.
   */
  public int[] getBwdToFwdMapping(final String edgeType) {
    final Snapshot snap = checkBuilt();
    return snap.bwdToFwd != null ? snap.bwdToFwd.get(edgeType) : null;
  }

  Database getDatabase() {
    return database;
  }

  public int getCompactionThreshold() {
    return compactionThreshold;
  }

  public void setCompactionThreshold(final int compactionThreshold) {
    this.compactionThreshold = compactionThreshold;
  }

  public int getPropertySampleSize() {
    return propertySampleSize;
  }

  void setPropertySampleSize(final int propertySampleSize) {
    this.propertySampleSize = propertySampleSize;
  }

  public long getMemoryUsageBytes() {
    final Snapshot snap = this.snapshot;
    if (snap == null)
      return 0;
    long total = 0;
    for (final CSRAdjacencyIndex csr : snap.csrPerType.values())
      total += csr.getMemoryUsageBytes();
    if (snap.bucketColumns != null)
      for (final ColumnStore cs : snap.bucketColumns)
        total += cs.getMemoryUsageBytes();
    if (snap.nodeMapping != null)
      total += snap.nodeMapping.getMemoryUsageBytes();
    if (snap.edgeColumnStores != null)
      for (final ColumnStore ecs : snap.edgeColumnStores.values())
        total += ecs.getMemoryUsageBytes();
    if (snap.bwdToFwd != null)
      for (final int[] mapping : snap.bwdToFwd.values())
        total += (long) mapping.length * Integer.BYTES;
    for (final ContractionHierarchy hierarchy : contractionHierarchies)
      total += hierarchy.getMemoryUsageBytes();
    return total;
  }

  /**
   * Returns detailed statistics about this view as a map.
   * Includes vertex/edge counts, memory breakdown, edge types, and overlay state.
   * <p>
   * Asking for the statistics of a view whose restore-from-disk is still pending starts it, as the
   * {@code schema:graphAnalyticalViews} row does ({@link #startPendingRestore}): the view reports BUILDING, with no counts yet,
   * until the restore settles, and never READY with nothing behind it (issue #10575).
   */
  public Map<String, Object> getStats() {
    startPendingRestore();
    final Map<String, Object> stats = new HashMap<>();
    stats.put("name", name);
    stats.put("status", getStatus().name());
    stats.put("updateMode", updateMode.name());

    final Snapshot snap = this.snapshot;
    if (snap == null) {
      stats.put("nodeCount", 0);
      stats.put("edgeCount", 0);
      stats.put("memoryUsageBytes", 0L);
      // A view that never built says why, which is all it has to say (issue #11011)
      final Throwable err = buildError;
      if (err != null)
        stats.put("buildError", describeBuildError(err));
      return stats;
    }

    stats.put("nodeCount", getNodeCount());
    stats.put("edgeCount", getEdgeCount());
    stats.put("buildTimestamp", snap.buildTimestamp);
    stats.put("buildDurationMs", snap.buildDurationMs);

    // Per-edge-type breakdown
    final Map<String, Object> edgeTypeStats = new HashMap<>();
    for (final var entry : snap.csrPerType.entrySet()) {
      final CSRAdjacencyIndex csr = entry.getValue();
      final Map<String, Object> etStat = new HashMap<>();
      etStat.put("edgeCount", csr.getEdgeCount());
      etStat.put("nodeCount", csr.getNodeCount());
      etStat.put("memoryBytes", csr.getMemoryUsageBytes());
      edgeTypeStats.put(entry.getKey(), etStat);
    }
    stats.put("edgeTypes", edgeTypeStats);

    // Memory breakdown
    long csrMemory = 0;
    for (final CSRAdjacencyIndex csr : snap.csrPerType.values())
      csrMemory += csr.getMemoryUsageBytes();
    long columnMemory = 0;
    int propertyCount = 0;
    if (snap.bucketColumns != null) {
      for (final ColumnStore cs : snap.bucketColumns) {
        columnMemory += cs.getMemoryUsageBytes();
        propertyCount = Math.max(propertyCount, cs.getColumnCount());
      }
    }
    long mappingMemory = snap.nodeMapping != null ? snap.nodeMapping.getMemoryUsageBytes() : 0;

    stats.put("memoryUsageBytes", csrMemory + columnMemory + mappingMemory);
    stats.put("csrMemoryBytes", csrMemory);
    stats.put("columnMemoryBytes", columnMemory);
    stats.put("mappingMemoryBytes", mappingMemory);
    stats.put("propertyCount", propertyCount);

    if (vertexTypes != null)
      stats.put("vertexTypes", Arrays.asList(vertexTypes));
    if (edgeTypes != null)
      stats.put("edgeTypeFilter", Arrays.asList(edgeTypes));
    if (propertyFilter != null)
      stats.put("propertyFilter", Arrays.asList(propertyFilter));
    if (edgePropertyFilter != null)
      stats.put("edgePropertyFilter", Arrays.asList(edgePropertyFilter));

    // Edge property memory
    long edgePropMemory = 0;
    int edgePropColumns = 0;
    if (snap.edgeColumnStores != null)
      for (final ColumnStore ecs : snap.edgeColumnStores.values()) {
        edgePropMemory += ecs.getMemoryUsageBytes();
        edgePropColumns += ecs.getColumnCount();
      }
    if (snap.bwdToFwd != null)
      for (final int[] mapping : snap.bwdToFwd.values())
        edgePropMemory += (long) mapping.length * Integer.BYTES;
    if (edgePropMemory > 0) {
      stats.put("edgePropertyMemoryBytes", edgePropMemory);
      stats.put("edgePropertyColumns", edgePropColumns);
    }

    // Overlay state
    final DeltaOverlay ov = snap.overlay;
    if (ov != null) {
      stats.put("overlayActive", true);
      stats.put("overlayOverflowNodes", ov.getOverflowCount());
      stats.put("overlayDeltaEdges", ov.getDeltaEdgeCount());
    } else {
      stats.put("overlayActive", false);
    }

    stats.put("compactionThreshold", compactionThreshold);
    final Throwable err = buildError;
    if (err != null)
      stats.put("buildError", describeBuildError(err));

    final ContractionHierarchy[] hierarchies = contractionHierarchies;
    if (hierarchies.length > 0) {
      final List<Map<String, Object>> hierarchyStats = new ArrayList<>(hierarchies.length);
      for (final ContractionHierarchy hierarchy : hierarchies)
        hierarchyStats.add(hierarchy.getStats());
      stats.put("contractionHierarchies", hierarchyStats);
    }
    return stats;
  }

  // --- Private helpers ---

  private static Snapshot snapshotFromResult(final CSRBuilder.CSRResult result, final long durationMs, final long asOfTransactionId,
      final String[] builtVertexTypes, final String[] builtEdgeTypes, final String[] builtPropertyFilter,
      final String[] builtEdgePropertyFilter) {
    return new Snapshot(result.getCsrPerType(), result.getMapping(), result.getBucketColumns(),
        result.getEdgeColumnStores(), result.getBwdToFwd(),
        null, System.currentTimeMillis(), durationMs, asOfTransactionId, false,
        builtVertexTypes, builtEdgeTypes, builtPropertyFilter, builtEdgePropertyFilter, result.getUncoveredEdgeFreeAsOf(),
        result.getScannedEdgeTypes(), result.getUncoveredWritesMark(), result.getUncoveredEdgeBuckets(), result.getEdgeTypeBuckets());
  }

  /**
   * The database's last committed transaction id, sampled before a CSR scan starts (see {@link
   * Snapshot#asOfTransactionId}). Reading it before {@code database.begin()} for the scan — rather than after — is
   * what makes the certificate sound: whatever the scan reads, it reads no earlier than this point, so "nothing
   * committed since this value" on a later open implies "nothing committed since the scan ran", regardless of the
   * read transaction's own isolation semantics.
   */
  private long currentLastTransactionId() {
    return ((DatabaseInternal) database).getTransactionManager().getLastTransactionId();
  }

  /**
   * Persists the current CSR to disk (see #6583) so the next open can reuse it instead of rescanning the graph,
   * when doing so is both possible and safe:
   * <ul>
   *   <li>the view is named — an anonymous view has no schema definition to restore against on a later open, so
   *       there would be nothing to reload the file for</li>
   *   <li>status is READY with a valid certificate — a STALE view's on-disk certificate would already be
   *       superseded by the very commit that made it STALE, so persisting it would only cost a write that the
   *       next open's certificate check is guaranteed to reject; BUILDING has no completed snapshot yet</li>
   *   <li>the overlay (if any) has no pending changes — the certificate vouches only for the base CSR, so a
   *       SYNCHRONOUS view with buffered overlay deltas would silently drop them if reloaded from this file</li>
   * </ul>
   * Called from {@link #shutdown()} while holding this instance's monitor, after any in-flight build/compaction
   * has settled. Failures are logged and otherwise ignored: the next open simply falls back to a full rebuild,
   * exactly as it always has.
   */
  private void persistCsrIfPossible() {
    // Behind on a replicated commit (issue #12250): the certificate cannot tell, the transaction counter does not move for one
    if (name == null || status != Status.READY || isBehindReplicatedCommits())
      return;
    // The certificate is only sound where TransactionManager.getLastTransactionId() reflects every commit that
    // could have touched the covered types. That holds for a standalone database or an HA leader (the only paths
    // that call getNextTransactionId()), but not for a follower: TransactionManager.applyChanges(), the path
    // replicated commits are applied through, never advances that counter, so a follower's certificate would
    // freeze at whatever value it had when this snapshot was built, then "match" on every later reopen no matter
    // how much further replicated data has landed since - the same failure shape as the lost-recency-marker case,
    // but permanent rather than self-healing. Leader-only mirrors the existing precedent for HA-unsafe derived
    // state (see TimeSeriesMaintenanceScheduler.runMaintenance()) with no compile dependency on the HA module.
    // isFollower() and not this reference's own flags (issue #11021): a view restored at open holds the raw LocalDatabase,
    // built before the server wrapped it for HA, whose isReplicated() is false forever. The same holds for the three below.
    final DatabaseInternal dbInternal = (DatabaseInternal) database;
    if (dbInternal.isFollower())
      return;
    final Snapshot snap = this.snapshot;
    if (snap == null || snap.asOfTransactionId < 0)
      return;
    if (snap.overlay != null && snap.overlay.hasChanges())
      return;
    // Nothing has changed since this exact snapshot was loaded from disk on this open (no overlay changes,
    // per the check above, and a fresh scan always produces a new Snapshot instance) — the file on disk
    // already matches it byte-for-byte, so writing it again would be pure waste.
    if (snap.restoredFromDisk)
      return;
    if (!database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GAV_PERSIST_CSR))
      return;
    try {
      // Written from snap's OWN recorded scope, not this.vertexTypes/edgeTypes/propertyFilter/edgePropertyFilter:
      // the public two-arg build(vertexTypes, edgeTypes) can rescan a named view with a scope narrower than it
      // was constructed with, and those fields (final, never updated) would then describe more than snap actually
      // covers - the header must match what was actually scanned, or a later reopen could restore a snapshot that
      // silently under-covers what the view claims to (#6583 review).
      GraphAnalyticalViewCSRPersistence.save(database, name, snap.vertexTypes, snap.edgeTypes, snap.propertyFilter,
          snap.edgePropertyFilter, snap, snap.scannedEdgeTypes != null ? snap.scannedEdgeTypes.toArray(new String[0]) : null,
          snap.uncoveredWritesMark >= 0 && snap.uncoveredEdgeBuckets != null ? snap.uncoveredEdgeBuckets.toArray() : null,
          snap.edgeTypeBuckets);
    } catch (final OutOfMemoryError | Exception e) {
      // OutOfMemoryError is caught deliberately, matching load()'s equivalent guard: save() assembles the whole
      // CSR payload into one contiguous byte[] (and a second one if encryption is configured) before writing
      // anything, right at shutdown()/database.close() after a build/rescan has already put memory pressure on
      // the JVM. Left uncaught, an OOM here would propagate out of GraphAnalyticalViewRegistry.shutdownAll()'s
      // per-view loop with no try/catch of its own, aborting it and leaking every view after this one in
      // iteration order (unregisterChangeListeners()/GraphTraversalProviderRegistry.unregister() never run for
      // them) - directly contradicting this method's own "failures are logged and otherwise ignored" contract.
      LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': failed to persist CSR to disk", e, name);
    }
  }

  /**
   * Writes the vertex order of every contraction hierarchy prepared on exactly the CSR that {@link #persistCsrIfPossible}
   * persists (or restored), under the same conditions and with the same certificate, so a reopen with nothing committed
   * in between contracts in that order instead of computing a new one (issue #9437). Failures are logged and ignored:
   * the next open just computes the order again.
   */
  private void persistContractionOrdersIfPossible() {
    if (name == null || status != Status.READY || isBehindReplicatedCommits() || contractionHierarchies.length == 0)
      return;
    final DatabaseInternal dbInternal = (DatabaseInternal) database;
    if (dbInternal.isFollower())
      return;
    final Snapshot snap = this.snapshot;
    if (snap == null || snap.asOfTransactionId < 0 || (snap.overlay != null && snap.overlay.hasChanges()))
      return;
    if (!database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GAV_PERSIST_CSR))
      return;
    for (final ContractionHierarchy hierarchy : contractionHierarchies) {
      final int[] order = hierarchy.orderFor(snap);
      if (order == null)
        continue;
      try {
        CCHOrderPersistence.save(database, hierarchy.orderFile(), snap.asOfTransactionId, order);
      } catch (final OutOfMemoryError | Exception e) {
        LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': failed to persist the order of the "
            + "contraction hierarchy on '%s'", e, name, hierarchy.getWeightProperty());
      }
    }
  }

  /**
   * Used by {@link GraphAnalyticalViewBuilder#restoreFromDiskOrBuildAsync} on database open (see #6583,
   * #6632). Before #6632 this eagerly called {@link #tryRestoreFromPersistedCsr()} right here, which reads
   * and deserializes the whole persisted CSR — a real, if bounded, cost (hundreds of ms to ~1s at 10M
   * vertices, per #6632's own measurements) that a session which never queries the view paid for nothing.
   * When a persisted file plausibly applies, this instead marks the view READY without touching the file
   * and defers the actual read to whatever happens first: a real query ({@link #checkBuilt()}) or an
   * explicit {@link #awaitReady} call — so a session that opens and closes without ever touching the view
   * now costs what the no-view baseline costs, not what a restore costs.
   * <p>
   * When no persisted file could plausibly apply — disabled, an HA follower, an unreliable recency signal,
   * or simply nothing on disk — falls back to the unchanged, already-async {@link #buildAsync()}
   * immediately instead of deferring: a full scan is expensive regardless of whether it's queried, so
   * there's nothing to gain by delaying its (already background) start, and every ms of head start
   * shortens how long a soon-arriving query has to wait for it.
   */
  void restoreFromDiskOrBuildAsync() {
    if (mayHavePersistedCsr()) {
      // Order matters: a concurrent reader that observes status==READY (a volatile read) is guaranteed,
      // by plain volatile publish semantics, to also observe every plain write that preceded it on this
      // thread — including pendingDiskRestore — so checkBuilt()/awaitReady() can never see READY paired
      // with a stale pendingDiskRestore=false. Same pattern build() already relies on for snapshot+status.
      pendingDiskRestore = true;
      status = Status.READY;
    } else
      buildAsync();
  }

  /**
   * Cheap, synchronous check: does a persisted CSR file plausibly apply right now? Mirrors every guard in
   * {@link #tryRestoreFromPersistedCsr()} except the (expensive) definition/certificate read — a "yes"
   * here is a hint, not a promise: {@link #tryRestoreFromPersistedCsr()} re-verifies everything itself,
   * from scratch, whenever the deferred restore actually runs, and correctly falls back to a rebuild if
   * anything no longer holds by then (including a commit that landed while the restore was pending, since
   * nothing is watching for one — see {@link #restoreFromDiskOrBuildAsync()}).
   * <p>
   * KEEP IN SYNC with {@link #tryRestoreFromPersistedCsr()}'s own guard clauses (review on PR #6633): a
   * drift between the two can't corrupt data — {@code tryRestoreFromPersistedCsr()} always has the final,
   * authoritative say — but it would either waste a lazy round-trip that immediately falls back to a
   * rebuild, or skip the lazy fast path entirely for a case that would have actually succeeded.
   */
  private boolean mayHavePersistedCsr() {
    if (name == null)
      return false;
    if (!database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GAV_PERSIST_CSR))
      return false;
    final DatabaseInternal dbInternal = (DatabaseInternal) database;
    if (dbInternal.isFollower())
      return false;
    if (!dbInternal.getTransactionManager().isRecencySignalReliable())
      return false;
    return GraphAnalyticalViewCSRPersistence.fileFor(database, name).isFile();
  }

  /**
   * Cheap fast-path check before {@link #dispatchDeferredRestore()}: avoids paying for that method's
   * {@code synchronized} entry (and the monitor contention that would imply under concurrent callers) on
   * every {@link #checkBuilt()}/{@link #awaitReady} call once nothing is pending anymore, which is the
   * overwhelmingly common case after the first caller resolves it.
   */
  private void triggerDeferredDiskRestoreIfPending() {
    if (pendingDiskRestore)
      dispatchDeferredRestore();
  }

  /**
   * Starts the deferred restore-from-disk (see #6632) if one is pending, and returns at once: the view is BUILDING until it
   * settles, READY with its counts once it has. A no-op for a view that is not waiting for one (a single volatile read).
   * <p>
   * For a caller that reads the state of the view rather than using it, such as the {@code schema:graphAnalyticalViews} row
   * (issue #10575): a pending restore reports {@code status == READY} before a byte is read, with no snapshot behind it, and
   * nothing else would ever resolve it for a caller that only looks. Asking for the state is an explicit wait, like
   * {@link #awaitReady}, so it dispatches what that dispatches. For the same reason it checks the edge types the snapshot holds
   * against the schema, which a query asks first otherwise: a READY view holding the edges of a type it no longer covers reads
   * STALE, with the rebuild started, rather than READY with those edges counted (issue #12032), and so does one holding the vertices
   * of such a type (issue #12549).
   */
  public void startPendingRestore() {
    triggerDeferredDiskRestoreIfPending();
    if (status == Status.READY) {
      holdsOnlyCoveredEdgeTypes();
      holdsOnlyCoveredVertexTypes();
    }
  }

  /**
   * Dispatches the deferred restore-or-build (see #restoreFromDiskOrBuildAsync()) exactly once, the first
   * time either {@link #checkBuilt()} or {@link #awaitReady} needs it resolved. A no-op once already
   * dispatched (including by a concurrent caller — the double-checked {@code pendingDiskRestore} flag is
   * the single point of truth for "has this already been kicked off").
   * <p>
   * The whole method is {@code synchronized}, mirroring {@link #buildAsync()} and {@link
   * #onRelevantCommit()} exactly: {@code inFlightTasks.incrementAndGet()} and the executor dispatch happen
   * while still holding {@code this}'s monitor, so {@link #shutdown()}'s {@code awaitInFlightTasks()} can
   * never observe {@code inFlightTasks == 0} in the gap between deciding to dispatch and the counter
   * actually reflecting it — the same race {@code awaitInFlightTasks()}'s own javadoc calls out ("counter is
   * incremented synchronously when a task is scheduled"). An earlier version of this method incremented the
   * counter just outside the synchronized block and reopened exactly that gap (review on PR #6633).
   */
  private synchronized void dispatchDeferredRestore() {
    if (!pendingDiskRestore)
      return;
    pendingDiskRestore = false;
    // Stays true for the FULL chain, including a buildAsync() fallback the dispatched task below waits out
    // itself — not just until the outer task hands off to it — so checkBuilt() only ever waits for work
    // this method actually started, never for an unrelated buildAsync()/onRelevantCommit() rebuild on a
    // brand-new view built directly (which keeps its own documented fail-fast contract unchanged).
    deferredRestoreInFlight = true;
    // See the `generation` field javadoc (issue #6636): captured at dispatch time, before the executor
    // task even queues, so a direct build()/buildAsync() call that runs and completes while this restore
    // is still parked (e.g. waiting on BUILD_PERMITS) correctly supersedes it - even though the restore's
    // own freshness certificate, re-sampled from scratch when it finally runs, would otherwise still
    // "match" (nothing needs to have been committed for a redundant rescan to be dispatched).
    final long myGeneration = ++generation;
    final CountDownLatch latch = new CountDownLatch(1);
    readyLatch = latch;
    status = Status.BUILDING;
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        try {
          BUILD_PERMITS.acquireUninterruptibly();
          final boolean restored;
          try {
            final Runnable beforeRestore = beforeDiskRestoreForTest;
            if (beforeRestore != null)
              beforeRestore.run();
            restored = tryRestoreFromPersistedCsr(myGeneration);
          } finally {
            BUILD_PERMITS.release();
          }
          if (!restored) {
            // No usable file after all (vanished, corrupted, invalidated by a commit that landed while
            // this was pending and unwatched, or superseded by a newer build/restore) — fall back exactly
            // as the eager #6583 path always did. Waited out here (this virtual thread parking costs
            // nothing) rather than left to complete on its own dispatched task, so deferredRestoreInFlight
            // stays true for the fallback's own duration too, not just for the near-instant hand-off to it.
            buildAsync();
            awaitDeferredDiskRestoreSettled();
          }
        } catch (final Exception | Error e) {
          // tryRestoreFromPersistedCsr() only catches around its own load() call, so anything else
          // unexpected (e.g. the database closing mid-check, or the heap running out) would otherwise leave status stuck at
          // BUILDING forever - awaitDeferredDiskRestoreSettled()'s loop would then busy-spin on every
          // future checkBuilt() call (its latch is already counted down, so await() returns instantly,
          // and status never leaves BUILDING to end the loop). The same failBackgroundWork() as buildAsync()'s own catch
          // (issue #11032): a restore that dies with nothing to serve frees the name exactly as a failed build does.
          synchronized (this) {
            if (myGeneration == generation)
              failBackgroundWork(e);
            notifyAll();
          }
          logBuildFailure("Deferred restore", e);
        } finally {
          deferredRestoreInFlight = false;
          latch.countDown();
          taskCompleted();
        }
      });
    } catch (final RejectedExecutionException e) {
      // The same failBackgroundWork() as buildAsync()'s equivalent handler (review on PR #6633, issue #11032): buildError and
      // notifyAll() were missing here once, then the teardown that frees the name, so getBuildError(), isReady()'s
      // STALE+useWhenStale path and a CREATE of the same name answered differently for this rejection path.
      deferredRestoreInFlight = false;
      failBackgroundWork(e);
      notifyAll();
      latch.countDown();
      taskCompleted();
      LogManager.instance().log(this, Level.WARNING,
          "GraphAnalyticalView '%s': deferred restore-from-disk rejected (executor shut down)", name);
    }
  }

  /**
   * Blocks the calling thread until a BUILDING view settles to READY/STALE/NOT_BUILT, with no timeout.
   * Used by {@link #checkBuilt()} (whose caller has no fallback once it is already there) and, internally,
   * by {@link #dispatchDeferredRestore()} itself to wait out its own {@link #buildAsync()} fallback. Tolerant
   * of {@code readyLatch} being swapped mid-wait (e.g. {@link #dispatchDeferredRestore}'s own latch being
   * superseded by a nested {@link #buildAsync()} fallback's own): re-reads both fields together on every
   * iteration, same as {@link #awaitReady}'s loop.
   */
  private void awaitDeferredDiskRestoreSettled() {
    try {
      while (true) {
        final Status currentStatus;
        final CountDownLatch latch;
        synchronized (this) {
          currentStatus = status;
          latch = readyLatch;
        }
        if (currentStatus != Status.BUILDING)
          return;
        latch.await();
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Attempts to load a persisted CSR from disk instead of scanning the graph (see #6583). Returns true and leaves
   * the view READY with the loaded snapshot when a file exists, its definition matches this view's configuration,
   * and its freshness certificate (the database's last committed transaction id at persist time) still matches the
   * database's current last committed transaction id — i.e. nothing was committed in between. Returns false
   * (leaving the view's state untouched) for a missing file, a mismatched definition or certificate, or any read
   * failure, so the caller can fall back to {@link #buildAsync()} exactly as it would have without this path.
   * <p>
   * The guard clauses below are mirrored (cheaply, without the file read) by {@link #mayHavePersistedCsr()} —
   * KEEP THEM IN SYNC (review on PR #6633).
   * <p>
   * {@code expectedGeneration} is {@link #dispatchDeferredRestore()}'s own {@code myGeneration}, captured
   * when it dispatched this restore. Checked right before the write to {@code this.snapshot}/{@code
   * this.status}: a direct {@code build()}/{@code buildAsync()} that ran and completed while this restore
   * was still in flight (e.g. parked on {@code BUILD_PERMITS}, which does not gate {@code build()}) bumps
   * {@link #generation} past this value even when nothing was committed in between - so the certificate
   * above can still "match" a now-superseded snapshot. Returns {@code true} (not {@code false}) in that
   * case: a usable file WAS found, so {@link #dispatchDeferredRestore()} must not additionally trigger a
   * redundant {@link #buildAsync()} fallback on top of the build that already won (issue #6636).
   */
  synchronized boolean tryRestoreFromPersistedCsr(final long expectedGeneration) {
    if (name == null)
      return false;
    if (!database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GAV_PERSIST_CSR))
      return false;
    // Mirrors the same leader-only gate in persistCsrIfPossible(): a follower's certificate can never be trusted
    // (its TransactionManager counter is frozen against replicated commits), so this file - if one even exists,
    // e.g. left over from a promotion/demotion - must never be restored on this node either. Checked before
    // isRecencySignalReliable() purely because it is the cheaper of the two disqualifying checks.
    final DatabaseInternal dbInternal = (DatabaseInternal) database;
    if (dbInternal.isFollower())
      return false;
    // The certificate is a plain equality check against the database's last committed transaction id, which is
    // only sound while that counter's own history is verifiably continuous. If this open couldn't reconstruct it
    // from real evidence (a lost/corrupt recency marker with no WAL left to recover it from - a clean close
    // removes the WAL, so the marker is the sole durable record at that point), the counter silently restarts
    // and will climb back through every value it held before, including one a stale file on disk might still
    // carry as its certificate. Refusing the fast path here until a fresh, trustworthy certificate is written at
    // this session's own close is the same "no manifest reads as unverifiable, not as valid" rule #6106 already
    // established for the vector index's correspondence artifact.
    if (!dbInternal.getTransactionManager().isRecencySignalReliable())
      return false;
    final long currentTxId = currentLastTransactionId();
    final Snapshot restored;
    try {
      restored = GraphAnalyticalViewCSRPersistence.load(database, name, vertexTypes, edgeTypes, propertyFilter,
          edgePropertyFilter, currentTxId, uncoveredEdgeWrites.get());
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': failed to load persisted CSR from disk", e, name);
      return false;
    }
    if (restored == null)
      return false;

    // Reuse whichever latch is already installed rather than publishing a new one: the view is registered
    // before this method runs (directly, as the first status transition on a freshly built view; or via
    // dispatchDeferredRestore(), which installs its own before calling this - see #6632), so a concurrent
    // awaitReady() caller may already be waiting on that installed latch. Counting down a *new* instance
    // instead would leave that caller hanging until its timeout even though the view is READY.
    final CountDownLatch latch = readyLatch;

    if (expectedGeneration != generation) {
      // A direct build()/buildAsync() (or another restore) already completed and published a fresher
      // snapshot while this one was in flight — see this method's javadoc (issue #6636). The file we just
      // loaded is redundant, not wrong; discard it without touching this.snapshot/this.status, but still
      // wake any waiter parked on the latch/monitor this restore itself installed.
      LogManager.instance().log(this, Level.FINE,
          "GraphAnalyticalView '%s': persisted CSR restore discarded (superseded by a newer build/restore)", name);
      this.notifyAll();
      latch.countDown();
      return true;
    }

    ++baseReplacements;
    this.snapshot = restored;
    baseWatch = null;
    // The restored CSR is as of the last commit: a change still queued is in it
    discardQueuedAsyncDeltas();
    this.status = Status.READY;
    notifyContractionHierarchies();
    this.notifyAll();
    latch.countDown();
    invalidateGraphStatisticsCache();
    if (deltaCollector == null)
      registerChangeListeners();

    // A commit to a covered type landing between sampling currentTxId (above) and the listener registration
    // just above this line would be invisible to the restored snapshot (no scan ran to absorb it, unlike
    // buildAsync(), whose real scan runs AFTER its own sample so a racing commit is already captured in what
    // it reads) and invisible to onRelevantCommit()/applyDelta() too (the listeners were not live yet when it
    // happened). This specific few-instruction window is still only defensive - no existing test hits it -
    // but the surrounding claim that this whole method is unreachable outside LocalDatabase.open() no longer
    // holds since #6632 (review on PR #6633): dispatchDeferredRestore()'s background task also calls this
    // method, well after open() has returned and the caller can freely commit against it. The COARSER case -
    // a commit landing before this method is even dispatched, caught by the certificate mismatch in
    // GraphAnalyticalViewCSRPersistence.load() above rather than by this specific check - is genuinely
    // reachable and exercised by csrLazyPendingRestoreCatchesAnInterveningCommitBeforeFirstQuery. Marking
    // STALE here mirrors exactly what onRelevantCommit() does for a real relevant commit under
    // OFF/SYNCHRONOUS mode: conservative, but never wrong.
    if (currentLastTransactionId() != currentTxId) {
      LogManager.instance().log(this, Level.WARNING,
          "GraphAnalyticalView '%s': a commit landed while restoring its CSR from disk; marking it STALE rather than risk missing it",
          name);
      status = Status.STALE;
    }

    LogManager.instance().log(this, Level.INFO,
        "GraphAnalyticalView '%s': restored CSR from disk (asOfTransactionId=%d), skipping full rebuild", name, currentTxId);
    return true;
  }

  private void registerChangeListeners() {
    // A MODE SWITCH ARMS THE NEW COLLECTOR BEFORE IT DROPS THE OLD ONE: NO GAP, SO THE TYPES OF THE FIRST ARMING STILL HOLD
    final boolean firstArming = deltaCollector == null;
    deltaCollector = new DeltaCollector(this);
    database.getEvents().registerListener((AfterRecordCreateListener) deltaCollector);
    database.getEvents().registerListener((AfterRecordUpdateListener) deltaCollector);
    database.getEvents().registerListener((AfterRecordDeleteListener) deltaCollector);
    // A lightweight edge has no record, so its creation reaches no record listener, and GraphBatch writes edges in
    // bulk without record events (issue #9572)
    ((DatabaseInternal) database).getGraphEngine().registerEdgeWriteListener(deltaCollector);
    if (firstArming) {
      // READ AFTER THE LISTENERS ARE ARMED: A TYPE CREATED IN BETWEEN IS COUNTED AS EXISTING, WHICH IS THE SAFE SIDE
      final Set<String> edgeTypeNames = new HashSet<>();
      for (final DocumentType dt : database.getSchema().getTypes())
        if (dt instanceof EdgeType)
          edgeTypeNames.add(dt.getName());
      edgeTypesWhenArmed = edgeTypeNames;
    }
  }

  private void unregisterChangeListeners() {
    if (deltaCollector != null) {
      detach(deltaCollector);
      deltaCollector = null;
    }
  }

  private void detach(final DeltaCollector collector) {
    database.getEvents().unregisterListener((AfterRecordCreateListener) collector);
    database.getEvents().unregisterListener((AfterRecordUpdateListener) collector);
    database.getEvents().unregisterListener((AfterRecordDeleteListener) collector);
    ((DatabaseInternal) database).getGraphEngine().unregisterEdgeWriteListener(collector);
    collector.close();
  }

  /**
   * A {@code GraphBatch} wrote edges of a covered type in bulk, with no record event to report them one by one (issue
   * #9572). {@code OFF} reacts as to any relevant commit. {@code SYNCHRONOUS} and {@code ASYNCHRONOUS} cannot reconcile
   * edges they hold no delta for, so they rebuild; while they do, the view is not READY and queries take the ordinary
   * path, so none is answered without the load.
   */
  void onEdgesWrittenInBulk() {
    if (updateMode == UpdateMode.OFF) {
      onRelevantCommitCallback();
      return;
    }
    // Set before asking for the build: a build already queued or scanning ignores the request, and then publishes STALE
    // and asks for the next one itself
    followUpRebuildPending = true;
    rebuildAfterPublication();
  }

  /**
   * Whether the snapshot a build is about to publish counts, for every pair a lightweight edge change raced its scan on,
   * the edges the graph holds now (issue #9572). Copies of one lightweight edge have no identity, so the reconciliation
   * counts them, and a duplicate of a copy older than the build can make it count one too few; this read is what keeps
   * that from being published READY. Only the raced pairs are read, one walk per source vertex. A commit whose callback
   * has not been delivered yet also reads as a disagreement: that costs a rebuild, never a wrong answer.
   */
  private boolean lightEdgesAgreeWithGraph(final Snapshot snap, final Set<BuildWatch.RacedLightPair> raced) {
    if (raced.isEmpty())
      return true;
    final Map<RID, List<BuildWatch.RacedLightPair>> bySource = new HashMap<>();
    for (final BuildWatch.RacedLightPair pair : raced)
      bySource.computeIfAbsent(pair.source(), k -> new ArrayList<>()).add(pair);

    // The async build reads inside its own transaction; a blocking build may run on a thread that has none
    final boolean ownTransaction = !database.isTransactionActive();
    if (ownTransaction)
      database.begin();
    try {
      for (final Map.Entry<RID, List<BuildWatch.RacedLightPair>> entry : bySource.entrySet()) {
        final Map<String, Map<RID, int[]>> inGraph = new HashMap<>();
        for (final BuildWatch.RacedLightPair pair : entry.getValue()) {
          final String edgeType = edgeTypeOfBucket(pair.edgeTypeBucketId());
          if (edgeType != null)
            inGraph.computeIfAbsent(edgeType, k -> new HashMap<>()).put(pair.target(), new int[1]);
        }
        if (inGraph.isEmpty())
          continue;

        final Vertex source = database.lookupByRID(entry.getKey(), true).asVertex();
        for (final Edge edge : source.getEdges(Vertex.DIRECTION.OUT, inGraph.keySet().toArray(new String[0]))) {
          final Map<RID, int[]> perTarget = inGraph.get(edge.getTypeName());
          final int[] count = perTarget != null ? perTarget.get(edge.getIn()) : null;
          if (count != null)
            count[0]++;
        }

        final int sourceId = nodeIdIn(snap, entry.getKey());
        for (final Map.Entry<String, Map<RID, int[]>> perType : inGraph.entrySet())
          for (final Map.Entry<RID, int[]> perTarget : perType.getValue().entrySet()) {
            final int targetId = nodeIdIn(snap, perTarget.getKey());
            final long inView = sourceId < 0 || targetId < 0 ? 0 :
                countBetweenForType(snap, sourceId, targetId, Vertex.DIRECTION.OUT, perType.getKey());
            if (inView != perTarget.getValue()[0])
              return false;
          }
      }
      return true;
    } catch (final RuntimeException e) {
      // A source deleted since, or any read that fails: the reconciliation cannot be confirmed, so it is not trusted
      LogManager.instance().log(this, Level.FINE, "GraphAnalyticalView '%s': cannot check the lightweight edges against the graph",
          e, name);
      return false;
    } finally {
      if (ownTransaction)
        database.rollback();
    }
  }

  /**
   * Runs {@link #lightEdgesAgreeWithGraph} on the build executor for pairs whose racing change arrived after the
   * publication, and rebuilds the view when the snapshot it serves then disagrees with the graph. Until the check runs
   * the view may serve those pairs one copy off, as briefly as a commit callback takes to be followed by this task.
   */
  private void checkLightEdgesAgainstGraphLater(final Set<BuildWatch.RacedLightPair> raced) {
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        boolean rebuild = false;
        try {
          synchronized (GraphAnalyticalView.this) {
            final Snapshot served = snapshot;
            if (!shutDown && served != null && status == Status.READY && !lightEdgesAgreeWithGraph(served, raced)) {
              LogManager.instance().log(this, Level.FINE,
                  "GraphAnalyticalView '%s': lightweight edges changed during the build could not be reconciled, rebuilding", name);
              followUpRebuildPending = true;
              status = Status.STALE;
              rebuild = true;
            }
          }
          if (rebuild)
            rebuildAfterPublication();
        } finally {
          DatabaseContext.INSTANCE.removeCurrentThreadContexts();
          taskCompleted();
        }
      });
    } catch (final RejectedExecutionException e) {
      // Shutting down: nothing left to serve
      taskCompleted();
    }
  }

  /** The covered edge type a lightweight edge-list entry of this bucket belongs to, or null when the view does not cover it. */
  private String edgeTypeOfBucket(final int bucketId) {
    final DocumentType type = database.getSchema().getTypeByBucketId(bucketId);
    return type != null && coversEdgeType(type.getName()) ? type.getName() : null;
  }

  private static int nodeIdIn(final Snapshot snap, final RID rid) {
    return snap.overlay != null ? snap.overlay.resolveNodeId(rid, snap.nodeMapping) : snap.nodeMapping.getGlobalId(rid);
  }

  private void rebuildAfterPublication() {
    // Reached from the finally of a build that may outlive the view: a dropped or closed view never builds again
    if (shutDown)
      return;
    try {
      buildAsync();
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "GraphAnalyticalView '%s': cannot rebuild after a bulk load, the view stays STALE", e, name);
    }
  }

  /**
   * Entry point of the OFF commit callback, which reports that a commit touched the covered types without collecting what
   * it changed. While a full build is in flight the commit only marks the build's watch, for the build to publish STALE -
   * without taking this instance's monitor, and without dispatching a second scan beside the one in flight (issue #8378).
   */
  void onRelevantCommitCallback() {
    final BuildWatch watch = buildWatch;
    if (watch != null && watch.markRelevantCommit())
      return;
    onRelevantCommit();
  }

  /**
   * A commit touched the covered types and its change was not collected: the view no longer matches the graph. An OFF view
   * stays STALE until it is rebuilt. An incremental view reaches here only from a listener of the mode it had before a
   * switch, and rebuilds, since it has no delta to merge.
   */
  synchronized void onRelevantCommit() {
    // A build in flight would publish READY over this: it publishes STALE instead (issue #8378)
    final BuildWatch watch = buildWatch;
    if (watch != null && watch.markRelevantCommit())
      return;
    this.status = Status.STALE;
    if (updateMode != UpdateMode.OFF) {
      followUpRebuildPending = true;
      rebuildAfterPublication();
    }
  }

  /**
   * Applies a transaction delta to the overlay (SYNCHRONOUS mode). Called from the post-commit callback.
   * If the overlay grows beyond the compaction threshold, triggers a full rebuild in the background.
   * <p>
   * Thread-safety guarantees:
   * <ul>
   *   <li>Synchronized to prevent lost updates from concurrent post-commit callbacks:
   *       two threads reading the same snapshot, merging independently, and last-write-wins</li>
   *   <li>Only one compaction thread runs at a time (AtomicBoolean guard)</li>
   *   <li>Raw TxDeltas are buffered during compaction so they can be re-applied against the
   *       new NodeIdMapping after the swap — this avoids both the cost of a full retry rebuild
   *       and the risk of losing deltas that committed after the CSR scan started</li>
   * </ul>
   */
  synchronized void applyDelta(final TxDelta delta) {
    applyDelta(delta, (Map<String, CSRAdjacencyIndex>) null);
  }

  /**
   * Entry point of the SYNCHRONOUS commit callback. While a full build is in flight the delta is buffered for the
   * build to re-apply on the CSR it publishes (issue #8378). The snapshot the build will replace, if there is one,
   * keeps serving reads meanwhile, so it takes the delta too unless the build publishes first. That merge takes this
   * instance's monitor only for the merge itself: no build scans while holding it, blocking or not (issue #8403).
   */
  void onCommittedDelta(final TxDelta delta) {
    try {
      final BuildWatch watch = buildWatch;
      // The base being served when the delta was buffered: it takes the delta only if still served when merged
      final Snapshot served = snapshot;
      if (watch != null && watch.offer(delta)) {
        if (served != null)
          mergeCommittedDelta(delta, served.csrPerType);
        return;
      }
      mergeCommittedDelta(delta, null);
    } catch (final RuntimeException e) {
      rebuildForUnmergedDelta(e);
    }
  }

  /**
   * A committed change the overlay could not take is not in the view, and the commit gate that called it would only log it and
   * go on: the view would answer from a graph that never existed until the database is reopened (issue #10338). It rebuilds
   * instead, as the asynchronous merge does for a change it cannot merge, and is STALE until that lands.
   * <p>
   * Only a {@link RuntimeException} is a change that cannot be merged: an {@link Error} (out of memory, say) is a JVM that cannot go
   * on, and is left to propagate. A failure that repeats costs one rebuild per failing commit, no more than one at a time since
   * builds coalesce, and each rebuild reads the graph fresh.
   */
  private synchronized void rebuildForUnmergedDelta(final RuntimeException e) {
    // A view that is closing has nothing to rebuild, nor a failure worth a stack trace
    if (shutDown)
      return;
    LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': cannot merge a committed change, rebuilding", e, name);
    // A build in flight publishes its own status: it reads the flag once it has published, and the scan it starts then is after this commit
    if (buildWatch == null)
      status = Status.STALE;
    followUpRebuildPending = true;
    rebuildAfterPublication();
  }

  /** Merges a committed delta now (SYNCHRONOUS), or queues it for the merge off the committing thread (ASYNCHRONOUS). */
  private void mergeCommittedDelta(final TxDelta delta, final Map<String, CSRAdjacencyIndex> bufferedAgainst) {
    if (updateMode != UpdateMode.ASYNCHRONOUS) {
      applyDelta(delta, bufferedAgainst);
      return;
    }
    // Counted before it is queued: from here on the view reports STALE, so the committing thread's next query does not
    // read a snapshot without its own change, unless the view is allowed to serve stale (issue #10189)
    if (asyncDeltaLag.incrementAndGet() > maxQueuedAsyncDeltas) {
      // The merge cannot keep up: this change is left to the rebuild the merge task starts, whose scan reads it. Never
      // waits for the monitor, which the merge holds. The flag is raised before the change stops being counted: the view
      // reports STALE while either says a change is not in it, so it never reads READY without this one
      final boolean first = !asyncQueueOverflowed.getAndSet(true);
      asyncDeltaLag.decrementAndGet();
      if (first)
        LogManager.instance().log(this, Level.WARNING,
            "GraphAnalyticalView '%s': more than %d committed changes waiting to be merged; rebuilding", name, maxQueuedAsyncDeltas);
      scheduleAsyncMerge();
      return;
    }
    try {
      // Read after onCommittedDelta() read the build watch, so a build whose watch was not open then is counted only if it
      // publishes later: its scan started after this commit, and holds it
      asyncDeltas.add(new QueuedDelta(delta, bufferedAgainst, baseReplacements));
    } catch (final RuntimeException | Error e) {
      asyncDeltaLag.decrementAndGet();
      throw e;
    }
    scheduleAsyncMerge();
  }

  /**
   * More committed changes were waiting than the queue holds (see {@link #MAX_PENDING_DELTAS}): holding them all would grow
   * without bound. They are dropped for a rebuild, which reads them from the graph, as a build watch that overflows does.
   * Run by the merge task under this instance's monitor, once per queue-full however many commits found it full.
   */
  private void rebuildForOverflowedQueue() {
    // STALE before the flag goes down, so no reader sees READY between the two
    status = Status.STALE;
    followUpRebuildPending = true;
    discardQueuedAsyncDeltas();
    asyncQueueOverflowed.set(false);
    // A commit that overflowed after the discard is in the scan of this rebuild, which starts after it
    rebuildAfterPublication();
  }

  /**
   * Dispatches the merge of the queued deltas to the build executor, unless one is already queued: one task merges whatever
   * has accumulated, so a stream of small commits costs one task per batch rather than one per commit. It needs no build
   * permit, unlike a scan: a merge is as cheap as the change it merges.
   */
  private void scheduleAsyncMerge() {
    if (!asyncMergeQueued.compareAndSet(false, true))
      return;
    inFlightTasks.incrementAndGet();
    try {
      executeOnWorker(() -> {
        try {
          // One batch per hold of the monitor, until the queue is empty
          while (!shutDown && mergeQueuedAsyncDeltas(ASYNC_MERGE_BATCH))
            Thread.yield();
        } finally {
          asyncMergeQueued.set(false);
          taskCompleted();
          // A delta queued, or an overflow raised, after the last poll found the merge still queued: the next task takes it
          if ((!asyncDeltas.isEmpty() || asyncQueueOverflowed.get()) && !shutDown)
            scheduleAsyncMerge();
          // Last: the next task takes the user its triggers run as from the context
          DatabaseContext.INSTANCE.removeCurrentThreadContexts();
        }
      });
    } catch (final RejectedExecutionException e) {
      asyncMergeQueued.set(false);
      taskCompleted();
      // Shutting down: the lag stays above zero, so the view keeps reporting STALE, which is what it is, and awaitReady()
      // waits to its timeout; shutdown() discards the queue
      LogManager.instance().log(this, Level.FINE, "GraphAnalyticalView '%s': merge of the committed changes rejected (executor shut down)",
          name);
    }
  }

  /** Merges every queued delta, under this instance's monitor. */
  private void mergeQueuedAsyncDeltas() {
    mergeQueuedAsyncDeltas(Integer.MAX_VALUE);
  }

  /**
   * Merges up to {@code max} queued deltas into the overlay, in the order they were queued, exactly as the SYNCHRONOUS
   * callback merges one (issue #10189), and wakes the callers of {@link #awaitReady} once none is left. A delta that cannot
   * be merged leaves the view STALE and rebuilds it: it is not in the overlay, and dropping it would serve a graph that
   * never existed.
   *
   * @return whether deltas are left in the queue
   */
  private synchronized boolean mergeQueuedAsyncDeltas(final int max) {
    if (asyncQueueOverflowed.get()) {
      rebuildForOverflowedQueue();
      return false;
    }
    boolean failed = false;
    QueuedDelta queued;
    for (int merged = 0; merged < max && (queued = asyncDeltas.poll()) != null; ++merged) {
      try {
        // Runs on a GAV worker, as the compaction's own applyDelta() does: the merge works on RIDs and the view's
        // mappings and reads no record. A full build or a restore that published since the commit holds it already
        if (queued.bufferedAgainst() == null && queued.baseReplacementsSeen() != baseReplacements)
          continue;
        applyDelta(queued.delta(), queued.bufferedAgainst());
      } catch (final RuntimeException e) {
        LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': cannot merge a committed change, rebuilding", e, name);
        // Before the lag drops below: the view never reads READY without the change
        status = Status.STALE;
        failed = true;
      } finally {
        asyncDeltaLag.decrementAndGet();
      }
    }
    if (failed) {
      followUpRebuildPending = true;
      status = Status.STALE;
      // Inside a compaction swap too: the rebuild dispatched here bumps the generation, so the swap that called this
      // discards its own result rather than publish a base without the change
      rebuildAfterPublication();
    }
    // The waiters of awaitReady() are woken by the batch that empties the queue, and by any status change a failure or an
    // overflow makes (the rebuild's dispatch, discardQueuedAsyncDeltas()): not by every batch
    final boolean more = !asyncDeltas.isEmpty();
    if (!more)
      notifyAll();
    return more;
  }

  /**
   * Drops the queued deltas, when the base they would be merged into is replaced by one that already holds them. Under this
   * instance's monitor, which the merge holds while it polls, so no delta is half merged.
   */
  private synchronized void discardQueuedAsyncDeltas() {
    while (asyncDeltas.poll() != null)
      asyncDeltaLag.decrementAndGet();
    notifyAll();
  }

  private synchronized void applyDelta(final TxDelta delta, final Map<String, CSRAdjacencyIndex> bufferedAgainst) {
    // Buffered for a build, and the base served when it was buffered has been replaced since: by that build, which
    // re-applied it on the CSR it published, or by one whose scan started after it committed. Merged only while the
    // base it was buffered against is still served, even when another build superseded the one that buffered it
    if (bufferedAgainst != null && (snapshot == null || snapshot.csrPerType != bufferedAgainst))
      return;
    // No CSR to apply it to: after shutdown, from a lingering commit callback. A delta that commits while the first
    // build is in flight never reaches here, it is buffered in the build's watch (issue #8378)
    final Snapshot current = this.snapshot;
    if (current == null)
      return;
    final DeltaOverlay base = current.overlay != null ? current.overlay : new DeltaOverlay(current.nodeMapping.size());
    // Deduplicated against the scan that produced the base while that scan may still be racing a late-delivered
    // commit (issue #8378)
    // Cleared by every path that replaces the base, so it always describes the scan of the one being served
    final BuildWatch watch = baseWatch;
    final DeltaOverlay merged = mergeAgainstBase(base, delta, current.nodeMapping, watch, current.csrPerType);
    this.snapshot = current.withOverlay(merged);
    notifyContractionHierarchies();
    // A lightweight change that raced the scan but was delivered after the publication: checked as publishBuild() checks
    // the ones delivered before it, off this commit callback's thread (issue #9572)
    if (watch != null) {
      final Set<BuildWatch.RacedLightPair> raced = watch.takeRacedLightPairs();
      if (!raced.isEmpty())
        checkLightEdgesAgainstGraphLater(raced);
    }

    // Buffer raw delta during compaction for re-application against the new mapping.
    // TxDelta uses RIDs (not dense IDs), so it can be cleanly re-applied against any mapping.
    if (pendingDeltas != null) {
      if (pendingDeltas.size() >= MAX_PENDING_DELTAS) {
        // Too many deltas accumulated during compaction — the rebuild result would be immediately
        // stale again. Discard the buffer so the compaction thread aborts cleanly on swap.
        LogManager.instance().log(this, Level.WARNING,
            "GraphAnalyticalView '%s': pending delta buffer exceeded %d during compaction, aborting compaction", name, MAX_PENDING_DELTAS);
        pendingDeltas = null;
      } else
        pendingDeltas.add(delta);
    }

    // A change to a base edge's own properties can only be made visible by rebuilding the base columns: the
    // edge is addressed there by a column slot, and nothing maps that slot back from its RID. Force a rebuild
    // regardless of the edge-count threshold; otherwise the change would be silently dropped until the next
    // compaction (#4513). Asked of the merged overlay rather than of the delta because the two are not the
    // same question: an update to an edge the overlay itself holds is applied there and dirties nothing, and
    // that is the ordinary `newEdge(...).save()` (issue #6315). Sticky while the columns are still out of
    // date, so that a rebuild discarded as superseded is retried by the next commit rather than leaving the
    // view unable to serve edge properties until the compaction threshold happens to be crossed.
    final boolean forceRebuild = merged.isEdgePropertiesDirty();

    // A full build in flight replaces this base anyway, re-reading the columns and re-applying every delta it
    // buffered (the dirty edge properties included, see publishBuild()): a compaction beside it would scan the graph
    // a second time, and supersede the build whose caller is waiting for it (issue #8403). Nor does a view that is shut
    // down compact: shutdown() merges what was still queued (issue #10189) after it stopped waiting for its tasks
    if (buildWatch != null || shutDown)
      return;

    if (forceRebuild || (compactionThreshold > 0
        && Math.abs(merged.getDeltaEdgeCount()) + merged.getUpdatedBaseEdgeCount() > compactionThreshold)) {
      // Guard: only one compaction thread at a time
      if (!compacting.compareAndSet(false, true))
        return;

      // Start buffering raw deltas for re-application after the swap
      pendingDeltas = new ArrayList<>();
      // Before the scan: what it reads of every change that may race it, buffered or delivered after the swap
      final BuildWatch compactionScan = openCompactionWatch();

      // See the `generation` field javadoc (issue #6636): captured at dispatch time, deliberately NOT
      // bumped by the synchronous overlay merge just above (or by any applyDelta() call re-entering while
      // this compaction is in flight) - those deltas are buffered and re-applied against this same
      // generation below, cooperatively, not competing with it. A direct build()/buildAsync() dispatched
      // after this compaction started must still win if it finishes first.
      final long myGeneration = ++generation;

      inFlightTasks.incrementAndGet();
      try {
        executeOnWorker(delta, () -> {
          BUILD_PERMITS.acquireUninterruptibly();
          try {
            final long asOfTransactionId = currentLastTransactionId();
            database.begin();
            try {
              final long buildStart = System.currentTimeMillis();
              final CSRBuilder builder = newCSRBuilder();
              builder.setScanObserver(compactionScan);
              final CSRBuilder.CSRResult result = builder.build(vertexTypes, edgeTypes);
              final long durationMs = System.currentTimeMillis() - buildStart;

              // Synchronized swap: capture buffered deltas and re-apply against the new mapping
              synchronized (GraphAnalyticalView.this) {
                // A change committed before the swap and still queued for the asynchronous merge joins the buffered ones
                // now (issue #10189)
                mergeQueuedAsyncDeltas();
                final List<TxDelta> buffered = pendingDeltas;
                pendingDeltas = null;
                closeCompactionWatch(compactionScan);

                if (buffered == null) {
                  // Buffer was aborted (overflow) — keep the current snapshot with its overlay.
                  // The current overlay is still valid and already has all deltas merged.
                  LogManager.instance().log(this, Level.INFO,
                      "GraphAnalyticalView '%s': compaction result discarded (delta buffer overflowed during rebuild)", name);
                } else if (myGeneration != generation) {
                  // Superseded by a newer build/restore (issue #6636): the buffered deltas were already
                  // merged into the pre-compaction overlay by applyDelta() as they arrived, and that
                  // overlay was discarded together with its base snapshot by whatever won instead, so
                  // there is nothing left here to reapply them onto.
                  LogManager.instance().log(this, Level.INFO,
                      "GraphAnalyticalView '%s': compaction result discarded (superseded by a newer build/restore)", name);
                } else {
                  Snapshot fresh = snapshotFromResult(result, durationMs, asOfTransactionId, vertexTypes, edgeTypes, propertyFilter, edgePropertyFilter);
                  // Bound to the fresh CSR, the watch answers for the buffered deltas and for the ones delivered after this
                  // swap, whose transactions may have committed before the scan read them: merged unchecked, an edge the
                  // scan read was counted twice for as long as this base is served
                  final BuildWatch scanWatch = compactionScan.hasWatchedSources() ? compactionScan : null;
                  if (scanWatch != null)
                    scanWatch.bindTo(result.getCsrPerType());

                  // Re-apply any deltas that arrived during the rebuild.
                  // These may not be in the fresh CSR (committed after the CSR scan of their bucket).
                  // Merging against the new mapping resolves RIDs to correct dense IDs.
                  if (!buffered.isEmpty()) {
                    DeltaOverlay overlay = new DeltaOverlay(result.getMapping().size());
                    // Dedup against what the scan read, edge by edge: a buffered delta committed before the scan
                    // crossed its source is already in the new base, so re-merging it blindly would create duplicate
                    // neighbours (adds, issue #4588) or spend an exclusion budget the fresh run cannot pay without
                    // hiding a live parallel edge (deletions, issue #7042)
                    for (final TxDelta d : buffered)
                      overlay = mergeAgainstBase(overlay, d, result.getMapping(), scanWatch, result.getCsrPerType());
                    // A change to a base edge's properties has no overlay representation, so a delta buffered
                    // during this rebuild may not be reflected in the fresh CSR (if it committed after the
                    // relevant bucket was scanned): flag a follow-up rebuild (#4513). Asked of the overlay the
                    // merges arrived at rather than of the deltas that went into them - an update to an edge
                    // the overlay itself holds is applied there and leaves nothing stale, so asking the deltas
                    // would force a rebuild for the ordinary insert, which reports one create and one update
                    // of the same edge (issue #6315).
                    if (overlay.isEdgePropertiesDirty())
                      edgePropRebuildNeeded = true;
                    if (overlay.hasChanges())
                      fresh = fresh.withOverlay(overlay);
                  }

                  this.snapshot = fresh;
                  baseWatch = scanWatch;
                  notifyContractionHierarchies();
                  // The lightweight pairs the re-application reconciled by counting are checked against the graph, as the
                  // ones a full build raced on are (issue #9572)
                  if (scanWatch != null) {
                    final Set<BuildWatch.RacedLightPair> raced = scanWatch.takeRacedLightPairs();
                    if (!raced.isEmpty())
                      checkLightEdgesAgainstGraphLater(raced);
                  }
                }
              }

            } finally {
              if (database.isTransactionActive())
                database.rollback();
            }
          } catch (final Exception | Error e) {
            // An Error too: the deltas would otherwise keep buffering for a swap that never comes (issue #11011). The view
            // keeps serving its snapshot and overlay, which hold every delta merged so far
            synchronized (GraphAnalyticalView.this) {
              pendingDeltas = null;
              closeCompactionWatch(compactionScan);
            }
            if (isBenignShutdownError(e))
              LogManager.instance().log(this, Level.FINE,
                  "Compaction of GraphAnalyticalView '%s' aborted because the database is closing", name);
            else
              LogManager.instance().log(this, Level.WARNING, "Failed to compact GraphAnalyticalView '%s'", e, name);
          } finally {
            BUILD_PERMITS.release();
            compacting.set(false);
            taskCompleted();
            // An edge property update buffered during this rebuild was not reflected in the fresh
            // CSR: schedule a follow-up rebuild now that compaction is released. Converges once
            // edge property updates stop. See issue #4513.
            if (edgePropRebuildNeeded) {
              edgePropRebuildNeeded = false;
              final TxDelta forced = new TxDelta();
              forced.forceEdgePropertyRebuild = true;
              applyDelta(forced);
            }
            // #4956: drop this worker's DatabaseContext entry (see buildAsync). Last statement because
            // applyDelta() above may touch the database on this thread and re-register a context.
            // NOTE: this ordering deliberately DIFFERS from buildAsync/rebuild (which unregister FIRST): here
            // applyDelta(forced) runs synchronously after taskCompleted() and can re-register a context on this
            // same thread, so the unregister must be the true last statement.
            DatabaseContext.INSTANCE.removeCurrentThreadContexts();
          }
        });
      } catch (final RejectedExecutionException e) {
        pendingDeltas = null;
        closeCompactionWatch(compactionScan);
        compacting.set(false);
        taskCompleted();
        LogManager.instance().log(this, Level.WARNING, "GraphAnalyticalView '%s': compaction rejected (executor shut down)", name);
      }
    }
  }

  /**
   * Opens the watch of a compaction being dispatched, before its scan starts, as {@link #openBuildWatch} opens a full build's:
   * every change that may race the scan then has its edge sources registered, so the scan reports what it read of them. The
   * transactions still open registered theirs before the watch existed, and so did the ones whose change is queued for the
   * asynchronous merge, which no longer report them as in flight: both are registered here. Must be called under this
   * instance's monitor, which the asynchronous merge holds while it polls.
   */
  private BuildWatch openCompactionWatch() {
    final BuildWatch watch = new BuildWatch(MAX_PENDING_DELTAS);
    compactionWatch = watch;
    if (deltaCollector != null)
      // Read after publishing the watch, the reverse of the order a transaction writes them in (see openBuildWatch())
      deltaCollector.registerInFlightEdgeSources(watch);
    // Read after the in-flight sources: a transaction queues its change before it stops reporting its sources as in flight
    for (final QueuedDelta queued : asyncDeltas) {
      for (final TxDelta.EdgeDelta ed : queued.delta().addedEdges)
        watch.watchSource(ed.source);
      for (final TxDelta.EdgeDelta ed : queued.delta().deletedEdges)
        watch.watchSource(ed.source);
    }
    return watch;
  }

  /** Stops the registrations of a compaction's watch. Must be called under this instance's monitor. */
  private void closeCompactionWatch(final BuildWatch watch) {
    watch.close();
    if (compactionWatch == watch)
      compactionWatch = null;
  }

  private boolean isConnectedForType(final Snapshot snap, final int nodeA, final int nodeB,
      final Vertex.DIRECTION direction, final String edgeType) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    final DeltaOverlay ov = snap.overlay;
    final boolean nodeAInBase = nodeA < snap.nodeMapping.size();

    // Check base CSR. A pair with parallel edges stays connected as long as at least one of them
    // survives, so the base occurrence count is compared against the overlay's exact deleted count
    // for the pair rather than treating any deletion as removing the whole pair (issue #6769).
    if (csr != null && nodeAInBase) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
        final int[] neighbors = csr.getForwardNeighbors();
        final int[] offsets = csr.getForwardOffsets();
        final int occurrences = equalRangeCount(neighbors, offsets[nodeA], offsets[nodeA + 1], nodeB);
        final int deleted = ov != null ? ov.countDeletedEdges(edgeType, nodeA, nodeB) : 0;
        if (occurrences > deleted)
          return true;
      }
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
        final int[] neighbors = csr.getBackwardNeighbors();
        final int[] offsets = csr.getBackwardOffsets();
        final int occurrences = equalRangeCount(neighbors, offsets[nodeA], offsets[nodeA + 1], nodeB);
        final int deleted = ov != null ? ov.countDeletedEdges(edgeType, nodeB, nodeA) : 0;
        if (occurrences > deleted)
          return true;
      }
    }

    // Check overlay added edges. No filtering against deletedEdgesPerType is needed - or correct - here:
    // that map is the exclusion budget for the BASE CSR run above and holds only deletions of edges the
    // overlay never added itself, because an edge added and then deleted within the same window is
    // withdrawn from the added index at merge time instead (issue #6775). Anything still listed here is
    // live.
    if (ov != null) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
        for (final int neighbor : ov.getAddedOutNeighbors(nodeA, edgeType))
          if (neighbor == nodeB)
            return true;
      }
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
        for (final int neighbor : ov.getAddedInNeighbors(nodeA, edgeType))
          if (neighbor == nodeB)
            return true;
      }
    }
    return false;
  }

  /**
   * Counts the edges of one type joining nodeA to nodeB.
   * <p>
   * A self-loop is held by both adjacency lists of its vertex, so a BOTH walk would see it twice; the
   * backward side is skipped when the two nodes are the same, which is what the OLTP expansion
   * achieves by de-duplicating on edge identity.
   * <p>
   * <b>Why a pair with overlay deletions is now counted exactly rather than answered "unknown".</b> The
   * count is the same arithmetic {@link #isConnectedTo} and {@link #getNeighborIds} already run, only
   * kept as a number instead of collapsed to a boolean: the base CSR's occurrence count for the pair
   * minus the overlay's exact per-pair deleted count (issue #6769), plus the overlay's added occurrences.
   * It became safe once {@link DeltaOverlay#merge} stopped recording a pair deletion for an edge the same
   * overlay window had added (issue #6775) - the deleted count is now exclusively a budget against the
   * BASE run, so there is no double-spend between the two terms and no since-deleted add left to exclude
   * from the second. Answering "unknown" here while {@link #getVertices} happily lists the pair as a live
   * neighbour was the very inconsistency #6775 is about, so the two agree instead.
   * <p>
   * The subtraction is clamped at zero rather than trusted to stay non-negative: a budget wider than the
   * base run is what the remaining overlay gaps can produce, and a negative contribution would corrupt the
   * sum for the OTHER edge types {@link #countEdgesBetween} adds it to. Issue #7042 closed the one that made
   * this reachable in ordinary use - the deletion side of the post-compaction re-application, which used to
   * budget for edges the freshly scanned base had already dropped - and the deletion side now spends a budget
   * only for a deletion the fresh run still carries. Issue #7884 closed the mirror image on the add side, whose
   * dedup was by presence rather than by multiplicity, so a buffered add of a SECOND parallel edge to a pair the
   * fresh base already held one of used to be dropped outright. What is left is #6777's RID reuse. The clamp
   * stays: it costs nothing, and it is the last line between that and a corrupted cross-type sum.
   */
  private long countBetweenForType(final Snapshot snap, final int nodeA, final int nodeB,
      final Vertex.DIRECTION direction, final String edgeType) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    final DeltaOverlay ov = snap.overlay;
    final boolean nodeAInBase = nodeA < snap.nodeMapping.size();
    final boolean selfLoop = nodeA == nodeB;
    final boolean walkForward = direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH;
    final boolean walkBackward = (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH)
        && !(direction == Vertex.DIRECTION.BOTH && selfLoop);

    long count = 0;

    if (csr != null && nodeAInBase) {
      if (walkForward) {
        final int occurrences = equalRangeCount(csr.getForwardNeighbors(), csr.getForwardOffsets()[nodeA],
            csr.getForwardOffsets()[nodeA + 1], nodeB);
        count += Math.max(0, occurrences - (ov != null ? ov.countDeletedEdges(edgeType, nodeA, nodeB) : 0));
      }
      if (walkBackward) {
        final int occurrences = equalRangeCount(csr.getBackwardNeighbors(), csr.getBackwardOffsets()[nodeA],
            csr.getBackwardOffsets()[nodeA + 1], nodeB);
        count += Math.max(0, occurrences - (ov != null ? ov.countDeletedEdges(edgeType, nodeB, nodeA) : 0));
      }
    }

    if (ov != null) {
      if (walkForward)
        for (final int neighbor : ov.getAddedOutNeighbors(nodeA, edgeType))
          if (neighbor == nodeB)
            ++count;
      if (walkBackward)
        for (final int neighbor : ov.getAddedInNeighbors(nodeA, edgeType))
          if (neighbor == nodeB)
            ++count;
    }

    return count;
  }

  /**
   * Returns how many times {@code value} occurs in the sorted range {@code [from, to)}.
   */
  private static int equalRangeCount(final int[] sorted, final int from, final int to, final int value) {
    final int hit = Arrays.binarySearch(sorted, from, to, value);
    if (hit < 0)
      return 0;
    int start = hit;
    while (start > from && sorted[start - 1] == value)
      --start;
    int end = hit + 1;
    while (end < to && sorted[end] == value)
      ++end;
    return end - start;
  }

  /**
   * Counts, per requested direction, the neighbours nodeA and nodeB have in common for one edge type.
   * <p>
   * #6943: this used to read only the base CSR - the one pair accessor on this class that never consulted
   * {@code snap.overlay}, unlike its siblings {@link #isConnectedForType} and {@link #countBetweenForType} - so an
   * overlay-deleted common neighbour stayed counted and an overlay-added one never was. It also omitted the
   * {@code nodeA < snap.nodeMapping.size()} guard both siblings carry, so an overlay-added node id - legal once
   * {@link #getNodeIdUpperBound()} exceeds {@link #getNodeCount()} - indexed {@code offsets[nodeA + 1]} straight
   * past the end of the {@code n+1}-long array.
   * <p>
   * Fixed by delegating to {@link #getNeighborsFromCSR}, the same overlay-aware (added minus deleted, base-CSR
   * bounds already guarded) per-node/per-direction accessor {@link #countDirectional} and {@link #getVertices}
   * already rely on, instead of duplicating that merge logic here. OUT and IN are intersected separately (not
   * merged into one BOTH-direction set first) so a BOTH request still means "common OUT-neighbours plus common
   * IN-neighbours" - the same split the original code and {@link #isConnectedForType}/{@link #countBetweenForType}
   * use - rather than crediting a pair where nodeA reaches C via OUT and nodeB reaches C via IN as a match.
   * <p>
   * {@link #getNeighborsFromCSR} allocates a {@code copyOfRange} per direction per node even on the overwhelmingly
   * common no-overlay case, where a direct CSR intersection needs zero allocation. {@link #countCommonForTypeNoOverlay}
   * keeps that zero-copy path, gated on {@code snap.overlay == null} - the same "fast path when no overlay" split
   * {@link #getNeighborsFromCSR} itself already uses - falling back to the overlay-aware accessor only when an
   * overlay is active or a node id falls outside the base CSR.
   */
  private int countCommonForType(final Snapshot snap, final int nodeA, final int nodeB,
      final Vertex.DIRECTION direction, final String edgeType) {
    final CSRAdjacencyIndex csr = snap.csrPerType.get(edgeType);
    if (csr == null && snap.overlay == null)
      return 0;

    if (snap.overlay == null && csr != null && nodeA < snap.nodeMapping.size() && nodeB < snap.nodeMapping.size())
      return countCommonForTypeNoOverlay(csr, nodeA, nodeB, direction);

    int count = 0;
    if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
      final int[] aOut = getNeighborsFromCSR(snap, csr, nodeA, Vertex.DIRECTION.OUT, edgeType);
      final int[] bOut = getNeighborsFromCSR(snap, csr, nodeB, Vertex.DIRECTION.OUT, edgeType);
      count += sortedIntersectionCount(aOut, 0, aOut.length, bOut, 0, bOut.length);
    }
    if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
      final int[] aIn = getNeighborsFromCSR(snap, csr, nodeA, Vertex.DIRECTION.IN, edgeType);
      final int[] bIn = getNeighborsFromCSR(snap, csr, nodeB, Vertex.DIRECTION.IN, edgeType);
      count += sortedIntersectionCount(aIn, 0, aIn.length, bIn, 0, bIn.length);
    }
    return count;
  }

  /** Zero-copy fast path for {@link #countCommonForType}: no overlay, both nodes in the base CSR. */
  private static int countCommonForTypeNoOverlay(final CSRAdjacencyIndex csr, final int nodeA, final int nodeB,
      final Vertex.DIRECTION direction) {
    int count = 0;
    if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
      final int[] neighbors = csr.getForwardNeighbors();
      final int[] offsets = csr.getForwardOffsets();
      count += sortedIntersectionCount(neighbors, offsets[nodeA], offsets[nodeA + 1],
          neighbors, offsets[nodeB], offsets[nodeB + 1]);
    }
    if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
      final int[] neighbors = csr.getBackwardNeighbors();
      final int[] offsets = csr.getBackwardOffsets();
      count += sortedIntersectionCount(neighbors, offsets[nodeA], offsets[nodeA + 1],
          neighbors, offsets[nodeB], offsets[nodeB + 1]);
    }
    return count;
  }

  private long countDirectional(final Snapshot snap, final CSRAdjacencyIndex csr, final int nodeId,
      final Vertex.DIRECTION direction, final String edgeType) {
    long count = 0;
    final DeltaOverlay ov = snap.overlay;
    final boolean nodeInBase = nodeId < snap.nodeMapping.size();

    if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
      if (nodeInBase)
        count += csr.outDegree(nodeId);
      if (ov != null) {
        count += ov.getAddedOutNeighbors(nodeId, edgeType).length;
        count -= ov.countDeletedOutEdges(nodeId, edgeType);
      }
    }
    if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
      if (nodeInBase)
        count += csr.inDegree(nodeId);
      if (ov != null) {
        count += ov.getAddedInNeighbors(nodeId, edgeType).length;
        count -= ov.countDeletedInEdges(nodeId, edgeType);
      }
    }
    return count;
  }

  private int[] getNeighborsFromCSR(final Snapshot snap, final CSRAdjacencyIndex csr, final int nodeId,
      final Vertex.DIRECTION direction, final String edgeType) {
    final DeltaOverlay ov = snap.overlay;
    final boolean nodeInBase = nodeId < snap.nodeMapping.size();

    // Fast path: no overlay, single direction — return a single copyOfRange (CSR is already sorted)
    if (ov == null && nodeInBase && csr != null && direction != Vertex.DIRECTION.BOTH) {
      if (direction == Vertex.DIRECTION.OUT) {
        final int start = csr.outOffset(nodeId);
        final int end = csr.outOffsetEnd(nodeId);
        return start == end ? EMPTY_INT : Arrays.copyOfRange(csr.getForwardNeighbors(), start, end);
      } else {
        final int start = csr.inOffset(nodeId);
        final int end = csr.inOffsetEnd(nodeId);
        return start == end ? EMPTY_INT : Arrays.copyOfRange(csr.getBackwardNeighbors(), start, end);
      }
    }

    // Fast path: no overlay, BOTH direction — merge two sorted slices without intermediate copies
    if (ov == null && nodeInBase && csr != null) {
      final int outStart = csr.outOffset(nodeId), outEnd = csr.outOffsetEnd(nodeId);
      final int inStart = csr.inOffset(nodeId), inEnd = csr.inOffsetEnd(nodeId);
      final int outLen = outEnd - outStart;
      final int inLen = inEnd - inStart;
      if (outLen == 0 && inLen == 0)
        return EMPTY_INT;
      if (outLen == 0)
        return Arrays.copyOfRange(csr.getBackwardNeighbors(), inStart, inEnd);
      if (inLen == 0)
        return Arrays.copyOfRange(csr.getForwardNeighbors(), outStart, outEnd);
      // Both non-empty: sorted merge into a single result array
      final int[] fwd = csr.getForwardNeighbors();
      final int[] bwd = csr.getBackwardNeighbors();
      final int[] result = new int[outLen + inLen];
      int i = outStart, j = inStart, k = 0;
      while (i < outEnd && j < inEnd)
        result[k++] = fwd[i] <= bwd[j] ? fwd[i++] : bwd[j++];
      while (i < outEnd)
        result[k++] = fwd[i++];
      while (j < inEnd)
        result[k++] = bwd[j++];
      return result;
    }

    // Slow path: overlay is active or node not in base — collect and merge all sources
    int[] baseOut = EMPTY_INT;
    int[] baseIn = EMPTY_INT;
    if (nodeInBase && csr != null) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
        final int start = csr.outOffset(nodeId), end = csr.outOffsetEnd(nodeId);
        if (start < end)
          baseOut = copyBaseExcludingDeleted(csr.getForwardNeighbors(), start, end, ov, edgeType, nodeId, true);
      }
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
        final int start = csr.inOffset(nodeId), end = csr.inOffsetEnd(nodeId);
        if (start < end)
          baseIn = copyBaseExcludingDeleted(csr.getBackwardNeighbors(), start, end, ov, edgeType, nodeId, false);
      }
    }

    // Unlike baseOut/baseIn above, the overlay-added neighbours below need no exclusion pass: the deleted
    // counts are the budget for the base CSR run and hold only deletions of edges the overlay never added,
    // an edge added and then deleted within the same not-yet-compacted window having been withdrawn from
    // the added index at merge time instead (issue #6775).
    int[] ovOut = EMPTY_INT;
    int[] ovIn = EMPTY_INT;
    if (ov != null) {
      if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH)
        ovOut = ov.getAddedOutNeighbors(nodeId, edgeType);
      if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH)
        ovIn = ov.getAddedInNeighbors(nodeId, edgeType);
    }

    final int totalLen = baseOut.length + baseIn.length + ovOut.length + ovIn.length;
    if (totalLen == 0)
      return EMPTY_INT;

    final int[] result = new int[totalLen];
    int pos = 0;
    if (baseOut.length > 0) { System.arraycopy(baseOut, 0, result, pos, baseOut.length); pos += baseOut.length; }
    if (baseIn.length > 0) { System.arraycopy(baseIn, 0, result, pos, baseIn.length); pos += baseIn.length; }
    if (ovOut.length > 0) { System.arraycopy(ovOut, 0, result, pos, ovOut.length); pos += ovOut.length; }
    if (ovIn.length > 0) { System.arraycopy(ovIn, 0, result, pos, ovIn.length); pos += ovIn.length; }
    Arrays.sort(result);
    return result;
  }

  /**
   * Copies the base CSR neighbour slice {@code [start, end)} for {@code nodeId}, skipping any edge that the
   * overlay marks as deleted. For an outgoing slice each neighbour {@code n} represents the edge {@code nodeId -> n};
   * for an incoming slice it represents {@code n -> nodeId}. When no relevant deletions exist the original slice is
   * returned verbatim to keep the no-deletion case allocation-cheap.
   * <p>
   * The slice is sorted, so parallel edges to the same neighbour form a contiguous run; {@link DeltaOverlay
   * #countDeletedEdges} gives the number of THOSE parallel edges the overlay recorded as deleted, and only that
   * many slots of the run are excluded - not the whole run - so deleting one of several parallel edges between a
   * pair leaves the others discoverable instead of masking the whole pair (issue #6769).
   * <p>
   * The caller only reaches this helper on the slow path, which is taken precisely when an overlay is present, so
   * {@code ov} is always non-null here (the {@code ov == null} fast paths in {@link #getNeighborsFromCSR} return earlier).
   */
  private static int[] copyBaseExcludingDeleted(final int[] neighbors, final int start, final int end,
      final DeltaOverlay ov, final String edgeType, final int nodeId, final boolean outgoing) {
    final boolean[] deletedMask = deletedSliceMask(neighbors, start, end, ov, edgeType, nodeId, outgoing);
    if (deletedMask == null)
      return Arrays.copyOfRange(neighbors, start, end);

    int kept = 0;
    for (final boolean deleted : deletedMask)
      if (!deleted)
        kept++;
    if (kept == 0)
      return EMPTY_INT;

    final int[] result = new int[kept];
    int pos = 0;
    for (int i = 0; i < deletedMask.length; i++)
      if (!deletedMask[i])
        result[pos++] = neighbors[start + i];
    return result;
  }

  /**
   * True when the overlay deleted some but not all of a run of parallel edges between the same pair, which
   * leaves no way to tell which of that run's column slots the surviving edges hold. See the call site.
   */
  private static boolean isPartialDeletionOfParallelEdges(final int[] neighbors, final int start, final int end,
      final boolean[] deleted) {
    // The slice is sorted, so a pair's parallel edges are one contiguous run.
    final int len = end - start;
    int runStart = 0;
    while (runStart < len) {
      int runEnd = runStart + 1;
      while (runEnd < len && neighbors[start + runEnd] == neighbors[start + runStart])
        runEnd++;
      int deletedInRun = 0;
      for (int i = runStart; i < runEnd; i++)
        if (deleted[i])
          deletedInRun++;
      if (deletedInRun > 0 && deletedInRun < runEnd - runStart)
        return true;
      runStart = runEnd;
    }
    return false;
  }

  /**
   * Marks which slots of the base slice {@code [start, end)} the overlay has deleted, or returns {@code null}
   * when it has deleted none of them.
   * <p>
   * Shared by {@link #copyBaseExcludingDeleted} and {@link #edgeWeightsForSlice} rather than written out twice:
   * both have to reach the same set of surviving edges, and the second one then reads a column slot per
   * survivor - two spellings of this budget would put those weights on the wrong edges the first time they
   * disagreed, which is the failure mode issue #6315 exists to remove.
   * <p>
   * Single pass over the slice. One {@link DeltaOverlay#countDeletedEdges} lookup per distinct neighbour value
   * (cached for the run), not per slot. The mask is allocated lazily, only once the first deleted edge is
   * found, so the common no-deletion case stays allocation-free.
   */
  private static boolean[] deletedSliceMask(final int[] neighbors, final int start, final int end,
      final DeltaOverlay ov, final String edgeType, final int nodeId, final boolean outgoing) {
    final int len = end - start;
    boolean[] deletedMask = null;
    int runValue = 0;
    int runIndex = 0;
    int runDeletedBudget = 0;
    for (int i = 0; i < len; i++) {
      final int n = neighbors[start + i];
      if (i == 0 || n != runValue) {
        runValue = n;
        runIndex = 0;
        runDeletedBudget = outgoing ? ov.countDeletedEdges(edgeType, nodeId, n) : ov.countDeletedEdges(edgeType, n, nodeId);
      }
      final boolean deleted = runIndex < runDeletedBudget;
      runIndex++;
      if (deleted) {
        if (deletedMask == null)
          deletedMask = new boolean[len];
        deletedMask[i] = true;
      }
    }
    return deletedMask;
  }

  /**
   * Checks the view is built and returns a consistent snapshot for the caller to use.
   * All public methods should capture this once and use it throughout their execution.
   * <p>
   * If the view is still a deferred restore-from-disk (see #6632), a real query is the other legitimate
   * trigger for it (alongside an explicit {@link #awaitReady} call): unlike a caller that merely polls
   * {@link #getStatus()}, this method's caller has no OLTP fallback once it is already here, so this
   * blocks (no timeout — same contract {@link #build()} already has for a cold view) until the deferred
   * work resolves one way or another.
   * <p>
   * Gates the wait on {@code deferredRestoreInFlight} rather than on {@code pendingDiskRestore}: the latter
   * is a "has this been dispatched yet" flag that {@link #triggerDeferredDiskRestoreIfPending} clears for
   * every caller the instant the FIRST one dispatches it, not a "is work still in flight" flag. Gating on
   * it directly would let a second, concurrent caller land here after dispatch but before completion, see
   * {@code pendingDiskRestore == false}, and fall straight through to the exception below despite the view
   * being legitimately mid-restore rather than actually broken. Gating on plain {@code status == BUILDING}
   * instead would fix that but over-reach: it would also make this method block, with no timeout, for a
   * brand-new view whose {@link #buildAsync()} was called directly and hasn't completed yet — a real,
   * unrelated (and, per that method's own javadoc, documented as non-blocking) scenario this fix has no
   * business changing. {@code deferredRestoreInFlight} stays true for the exact duration of the work THIS
   * mechanism started (including a {@link #buildAsync()} fallback if the restore itself turns out unusable —
   * see {@link #dispatchDeferredRestore()}), so it correctly waits for that and only that.
   */
  private Snapshot checkBuilt() {
    Snapshot snap = this.snapshot;
    if (snap == null) {
      triggerDeferredDiskRestoreIfPending(); // no-op if not applicable, or another thread already dispatched it
      if (deferredRestoreInFlight)
        awaitDeferredDiskRestoreSettled();
      snap = this.snapshot;
    }
    if (snap == null) {
      final Throwable failure = buildError;
      if (failure != null)
        // A FAILED view says why, rather than that nobody built it (issue #11011)
        throw new IllegalStateException(
            "GraphAnalyticalView '" + name + "' failed to build (" + describeBuildError(failure) + "). Rebuild it", failure);
      throw new IllegalStateException("GraphAnalyticalView has not been built yet. Call build() first.");
    }
    return snap;
  }

  /**
   * Test-only hook: saturates the shared, JVM-wide {@link #BUILD_PERMITS} semaphore so any subsequently
   * dispatched async build/restore/compaction task blocks right before it starts its scan or disk read,
   * letting a test deterministically land a direct {@link #build()}/{@link #buildAsync()} call while that
   * task is in flight but stalled. Must be paired with {@link #releaseAllBuildPermitsForTest()} in a
   * {@code finally} block: forkCount=1 runs this module's tests in a single, sequential JVM, but a leaked
   * acquisition would still starve every later test in that JVM of build permits.
   */
  static void acquireAllBuildPermitsForTest() {
    BUILD_PERMITS.acquireUninterruptibly(MAX_CONCURRENT_BUILDS);
  }

  /** Test-only hook: lowers the number of committed changes an ASYNCHRONOUS view queues before it rebuilds instead. */
  void setMaxQueuedAsyncDeltasForTest(final int max) {
    this.maxQueuedAsyncDeltas = max;
  }

  /** Test-only hook: releases the permits taken by {@link #acquireAllBuildPermitsForTest()}. */
  static void releaseAllBuildPermitsForTest() {
    BUILD_PERMITS.release(MAX_CONCURRENT_BUILDS);
  }

  /**
   * Test-only hook: run by a full build's publication right after its watch closed, under this instance's monitor, while the
   * watch is still the one a commit callback finds.
   */
  void setAfterBuildWatchClosedForTest(final Runnable hook) {
    this.afterBuildWatchClosedForTest = hook;
  }

  /** Test-only hook: run by a full build right before its scan starts, outside this instance's monitor. */
  void setBeforeBuildScanForTest(final Runnable hook) {
    this.beforeBuildScanForTest = hook;
  }

  /** Test-only hook: run as a build's watch is published, before its listeners are armed, which may throw from there. */
  /**
   * Test-only hook: runs in the deferred restore's task right before the persisted file is read, where a {@link Error} it
   * throws reaches the task's own handler as a failure inside the read would (issue #11032).
   */
  void setBeforeDiskRestoreForTest(final Runnable hook) {
    this.beforeDiskRestoreForTest = hook;
  }

  void setAfterBuildWatchOpenedForTest(final Runnable hook) {
    this.afterBuildWatchOpenedForTest = hook;
  }

  /** Test-only hook: bounds how long {@link #shutdown()} waits for in-flight builds before it proceeds. */
  void setShutdownAwaitMsForTest(final long millis) {
    this.shutdownAwaitMs = millis;
  }

  /** Test-only hook: exposes {@link #deferredRestoreInFlight} so a test can poll for the dispatch. */
  boolean isDeferredRestoreInFlightForTest() {
    return deferredRestoreInFlight;
  }

  private static int sortedIntersectionCount(final int[] a, int startA, final int endA,
      final int[] b, int startB, final int endB) {
    int count = 0;
    while (startA < endA && startB < endB) {
      final int va = a[startA];
      final int vb = b[startB];
      if (va == vb) {
        count++;
        startA++;
        startB++;
      } else if (va < vb)
        startA++;
      else
        startB++;
    }
    return count;
  }
}
