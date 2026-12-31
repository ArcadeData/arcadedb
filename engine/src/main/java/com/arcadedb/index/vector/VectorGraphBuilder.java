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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.IndexMaintenanceReads;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.vector.LSMVectorIndex.DeltaVectorEntry;
import com.arcadedb.index.vector.LSMVectorIndex.GraphBuildCallback;
import com.arcadedb.index.vector.LSMVectorIndex.GraphBuildStart;
import com.arcadedb.index.vector.LSMVectorIndex.LiveSetReplay;
import com.arcadedb.index.vector.LSMVectorIndex.VectorEntryForGraphBuild;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import java.io.IOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.IntStream;

/**
 * Builds the graph of one {@link LSMVectorIndex} from scratch: reads the live vectors from the pages, validates and preloads them,
 * runs jvector, and has the index publish and persist the result. It owns the pool the build runs on and the task in flight.
 * <p>
 * It reaches the index only through methods. {@code graphBuildLock} is held by the caller, and the index lock is taken only by the
 * methods of the index that publish something, so every write to the resident graph stays there. The creation of the pool locks the
 * index instance, the monitor it has always shared with {@link LSMVectorIndex#onSuperseded()} and {@link VectorRebuildScheduler}.
 * Its logs go to the index's logger. Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorGraphBuilder {
  private static final VectorTypeSupport VTS = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  // DOT_PRODUCT is the fast path for cosine on already-normalized data, and JVector documents unit length as its
  // precondition. How many ordinals a rebuild samples to notice that the precondition is not met, and how far a
  // magnitude may drift from 1 before it counts as violated (float accumulation over a few thousand dimensions
  // moves the last digits, so an exact comparison would flag correctly normalized data).
  private static final int    UNIT_VECTOR_SAMPLE_SIZE  = 1_000;
  private static final double UNIT_MAGNITUDE_TOLERANCE = 0.01;
  // Squared bounds, so the sample costs one multiply-add per component and no square root at all.
  private static final double MIN_UNIT_MAGNITUDE_SQUARED = (1.0 - UNIT_MAGNITUDE_TOLERANCE) * (1.0 - UNIT_MAGNITUDE_TOLERANCE);
  private static final double MAX_UNIT_MAGNITUDE_SQUARED = (1.0 + UNIT_MAGNITUDE_TOLERANCE) * (1.0 + UNIT_MAGNITUDE_TOLERANCE);
  /** {@link ForkJoinPool} rejects anything above this, so a configured graph-build width is clamped to it. */
  private static final int MAX_GRAPH_BUILD_PARALLELISM = 0x7fff;

  private final LSMVectorIndex index;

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

  // The build cache the last graph build ran with, in vectors (issue #11497): reported by getStats(), so a build the heap
  // gate cut down to a smaller cache can be told apart from one that ran with what the configuration asks for.
  private volatile int     lastGraphBuildCacheSize = 0;

  // Same idea for the DOT_PRODUCT unit-length warning: an ingest crosses the rebuild threshold every time the
  // pending set grows by a fraction of the graph, so a million-row load rebuilds a hundred-odd times and would
  // otherwise repeat the same warning on each of them. Set only when the warning is actually emitted, so an index
  // that starts out normalized and later is not still gets told once.
  private final    AtomicBoolean                 nonUnitVectorsReported   = new AtomicBoolean();

  // Run by a full rebuild between reading the live set from the pages and publishing it, so a test can commit in between
  private volatile Runnable afterLiveSetReadForTest;
  // Run by a full rebuild between parsing the pages and the cross-check of the live set against the records, so a test can commit
  // a record the pages lack while the records already show it
  private volatile Runnable afterPagesParsedForTest;
  // Run by a graph build right after it took its build pool and before it submits anything to it, so a test can close the index
  // in between (issue #14000)
  private volatile Runnable afterBuildPoolTakenForTest;
  // Run by a storeVectorsInGraph build between publishing the on-heap graph and swapping in the on-disk one (issue #12380)
  private volatile Runnable beforeOnDiskGraphSwapForTest;

  VectorGraphBuilder(final LSMVectorIndex index) {
    this.index = index;
  }

  void buildGraphFromScratchExclusively(final GraphBuildCallback graphCallback, final boolean compactDataFile,
      final boolean releaseResidentGraphFirst, final int buildCacheCapacityCap) {
    final GraphBuildCallback progress = graphCallback == null ? null : (phase, processed, total, accesses) ->
        IndexMaintenanceReads.runApplicationCode(index.getDatabase(),
            () -> graphCallback.onGraphBuildProgress(phase, processed, total, accesses));
    IndexMaintenanceReads.run(index.getDatabase(),
        () -> buildFromScratch(progress, compactDataFile, releaseResidentGraphFirst, buildCacheCapacityCap));
  }

  private void buildFromScratch(final GraphBuildCallback graphCallback, final boolean compactDataFile,
      final boolean releaseResidentGraphFirst, final int buildCacheCapacityCap) {
    // Everything below reads the location index, and the id snapshot a few lines down reads the id sequence the
    // load derives from it, so materialise it up front (issue #6722) rather than at whichever of those happens to
    // come first. A snapshot taken against an unmaterialised sequence would be 0, and every vector id would then
    // compare as "added after this build started" and be dropped from the delta scan.
    index.vectorIndex();
    index.deriveDimensionsFromData();

    if (releaseResidentGraphFirst)
      index.releaseResidentGraphBeforeBuild();

    final GraphBuildRun run = startGraphBuildRun(graphCallback, compactDataFile, buildCacheCapacityCap);
    final int[] vectorIds = readAndPublishLiveSet(run);
    if (!validateAndPreload(run, vectorIds))
      return;

    try {
      // Build the graph index using JVector 4.0 API (WITHOUT holding our lock - JVector uses parallel threads)
      LogManager.instance()
          .log(index, Level.INFO,
              "Building JVector graph index with " + run.vectors.size() + " vectors for index: " + index.getName());

      final BuildScoreProvider scoreProvider = createBuildScoreProvider(run);
      final ImmutableGraphIndex builtGraph = buildGraph(run, scoreProvider);

      // Before the write lock, so neither the O(V+E) walk nor the vector reads stall concurrent searches
      final int[] unreachableOrdinals = index.findUnreachableOrdinals(builtGraph);
      final List<DeltaVectorEntry> unreachableEntries = collectUnreachable(run, unreachableOrdinals);

      index.publishBuiltGraph(builtGraph, run.activeVectorIds, run.deltaSnapshotId, run.mutationsAtBuildStart, unreachableOrdinals,
          unreachableEntries);
      persistBuiltGraph(run, builtGraph);

      LogManager.instance().log(index, Level.INFO, "Built graph for index: " + index.getName());

    } catch (final CancellationException e) {
      // releaseBackgroundResources() is this exception's only source, by two routes: it cancels the insertion task
      // directly (issue #5872), and its pool shutdownNow() interrupts the workers, whose next vector read then
      // throws this rather than feeding the builder a sentinel (issue #7432). Either way it sets valid = false
      // first, so isValid() is always false by the time this runs. Expected shutdown, not a build failure: no
      // SEVERE log, and IndexException would misreport it as one.
      LogManager.instance().log(index, Level.INFO, "Graph build for index %s cancelled: index is closing", index.getName());
      throw e;
    } catch (final RejectedExecutionException e) {
      // The same close, one step earlier (issue #14000): releaseBackgroundResources() shut the build pool down after this build
      // took it and before it submitted its next task, so the pool refuses the task instead of cancelling it. That close sets
      // valid = false before its shutdownNow(), so on an invalid index this is the expected shutdown of the branch above; a pool
      // refusing work on a valid index is a build failure and is reported as one.
      if (index.isMarkedValid()) {
        LogManager.instance().log(index, Level.SEVERE, "Error building graph from scratch", e);
        throw new IndexException("Error building graph from scratch", e);
      }
      LogManager.instance().log(index, Level.INFO, "Graph build for index %s cancelled: index is closing", index.getName());
      final CancellationException cancelled = new CancellationException("Graph build for index " + index.getName() + " cancelled: index is closing");
      cancelled.initCause(e);
      throw cancelled;
    } catch (final Exception e) {
      LogManager.instance().log(index, Level.SEVERE, "Error building graph from scratch", e);
      throw new IndexException("Error building graph from scratch", e);
    } finally {
      // The published graph keeps the build reader reachable through jvector's score provider (issue #11747): its vectors go
      // now, after the persistence above read through it, rather than staying beside the search cache with the graph
      if (run.vectors instanceof final ArcadePageVectorValues buildReader)
        buildReader.releaseBuildVectors();
    }
  }

  /**
   * What the phases of one graph build hand to each other. A value only one phase needs stays local to that phase, and the live
   * set read from the pages is never kept here: it must be garbage before the graph is allocated. Never captured by anything handed
   * to jvector either, since the published graph keeps its score provider reachable (issue #11747).
   */
  private static final class GraphBuildRun {
    /** Where the build reports its progress: the caller's callback, or the throttled log when there is none. */
    final GraphBuildCallback           progress;
    final boolean                      compactDataFile;
    /** The most vectors the build cache may hold, or 0 (or less) for no cap (issue #11497). */
    final int                          buildCacheCapacityCap;
    /** The mutations this build pays off: subtracted from the counter when its graph is published. */
    final int                          mutationsAtBuildStart;
    /** The first vector id this build does not cover. */
    int                                deltaSnapshotId;
    /** Entries parsed from the pages, tombstones included. */
    int                                entriesRead;
    /** Whether a compaction rewrote the data file, which publishes the location index with it. */
    boolean                            locationIndexPublished;
    /** The vector id of every ordinal of the graph, ascending. */
    int[]                              activeVectorIds;
    RandomAccessVectorValues           vectors;
    /**
     * What jvector's builder reads through. The same reader as {@link #vectors} unless the build keeps quantized rows
     * (issue #10543), whose vectors are shared scratch that the persistence must not be handed.
     */
    RandomAccessVectorValues           buildVectors;
    /** The rows {@link #buildVectors} reads, or null when it reads float vectors. */
    QuantizedBuildVectors              quantizedRows;
    /** The product quantization the build scored with, or null when it used exact scores. Set with the two fields below. */
    ProductQuantization                pq;
    PQVectors                          pqVectors;
    LSMVectorIndexPQFile.CodebookStats pqStats;

    GraphBuildRun(final GraphBuildCallback progress, final boolean compactDataFile, final int buildCacheCapacityCap,
        final int deltaSnapshotId, final int mutationsAtBuildStart) {
      this.progress = progress;
      this.compactDataFile = compactDataFile;
      this.buildCacheCapacityCap = buildCacheCapacityCap;
      this.deltaSnapshotId = deltaSnapshotId;
      this.mutationsAtBuildStart = mutationsAtBuildStart;
    }
  }

  private GraphBuildRun startGraphBuildRun(final GraphBuildCallback graphCallback, final boolean compactDataFile,
      final int buildCacheCapacityCap) {
    final GraphBuildStart start = index.snapshotGraphBuildStart();

    // Always have a progress reporter: if caller didn't provide one, log throttled progress every ~5s
    return new GraphBuildRun(graphCallback != null ? graphCallback : throttledBuildProgressLog(), compactDataFile,
        buildCacheCapacityCap, start.nextVectorId(), start.mutations());
  }

  private GraphBuildCallback throttledBuildProgressLog() {
    final long[] lastLogTimeMs = { System.currentTimeMillis() };
    final int[] lastLoggedProcessed = { -1 };
    return (phase, processedNodes, totalNodes, vectorAccesses) -> {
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
          LogManager.instance().log(index, Level.INFO,
              "Graph build %s: %d/%d (vector accesses=%d, heap=%.1f/%.1fMB, offheap=%.1fMB, files=%.1fMB [%s])",
              phase, processedNodes, totalNodes, vectorAccesses,
              diagnostics.heapUsedMb(), diagnostics.heapMaxMb(), diagnostics.offHeapMb(),
              diagnostics.totalFilesMb(), diagnostics.fileBreakdown);
        } else {
          LogManager.instance().log(index, Level.INFO,
              "Graph build %s: %d/%d (vector accesses=%d)", phase, processedNodes, totalNodes, vectorAccesses);
        }
        lastLogTimeMs[0] = now;
        lastLoggedProcessed[0] = processedNodes;
      }
    };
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
    return index.getDatabase().getConfiguration().getValueAsBoolean(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_DIAGNOSTICS);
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
        index.mutable() != null && index.mutable().getComponentFile() != null ? Path.of(index.mutable().getComponentFile().getFilePath()) :
            null);
    final LSMVectorIndexGraphFile gf = index.getGraphFile();
    final long graphFileBytes = safeFileSize(
        gf != null && gf.getComponentFile() != null ?
            Path.of(gf.getComponentFile().getFilePath()) : null);
    final long pqFileBytes = safeFileSize(index.productQuantization().pqFile() != null ? index.productQuantization().pqFile().getFilePath() : null);
    final long compactedFileBytes = safeFileSize(
        index.compactedSubIndex() != null && index.compactedSubIndex().getComponentFile() != null ?
            Path.of(index.compactedSubIndex().getComponentFile().getFilePath()) :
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
   * Settles which vectors the build is about: reads them from the pages, recovers the ones the pages lack, rewrites the data file
   * when compacting, and publishes the location index. The live set does not outlive this method.
   *
   * @return the ids of the live vectors, ascending
   */
  private int[] readAndPublishLiveSet(final GraphBuildRun run) {
    final LiveSetReplay replay = readLiveSetFromPages(run);
    final IntHashSet mintedIds = recoverFromDocuments(replay.byRid);
    recoverFromLocationIndex(replay.byRid);
    compactFromLiveSet(run, replay);
    return publishLiveSet(run, replay.byRid, mintedIds);
  }

  private LiveSetReplay readLiveSetFromPages(final GraphBuildRun run) {
    // CRITICAL FIX: Collect vectors DIRECTLY from pages instead of from vectorIndex.
    // This avoids race conditions where concurrent replication adds entries to vectorIndex
    // that don't yet exist on disk pages. We iterate pages and read what's actually persisted.
    final LiveSetReplay replay = new LiveSetReplay(Math.max(16, index.vectorIndex().size() * 4 / 3));
    final int[] totalEntriesRead = { 0 };
    final int[] filteredDeletedVectors = { 0 };

    final DatabaseInternal database = index.getDatabase();

    // Read from compacted sub-index if it exists, then from the mutable one: pages are parsed in write order, so
    // merging them with "the entry of highest id wins, ties go to the later one" reproduces the LSM read semantics.
    // A tombstone carries the SAME id as the entry it kills, which is why ties must go to the later entry: dropping
    // tombstones here (as this loop used to do) left every deleted RID in the live set, so the next rebuild put the
    // deleted vectors back into the graph and into the location index.
    // Strict when compacting (issue #7045): a page the parser cannot read to the end is cut short - every entry from
    // the failing one to the end of that page silently missing from the result - and a rebuild survives that thanks
    // to the recovery phases that follow. A compaction does not: it rewrites the data file from this very set and then
    // reclaims the source, so a truncated set here would be shipped as the whole live set and the vectors it lacks
    // would be gone for good. Fail the compaction instead, before any file is created or replaced.
    if (index.compactedSubIndex() != null) {
      LSMVectorIndexPageParser.parsePages(database, index.compactedSubIndex().getFileId(), index.compactedSubIndex().getTotalPages(),
          index.getPageSize(), true, run.compactDataFile, entry -> {
            totalEntriesRead[0]++;
            if (entry.deleted)
              filteredDeletedVectors[0]++;
            replay.accept(entry, true);
          });
    }

    // Read from mutable index (its entries are newer than the compacted ones)
    LSMVectorIndexPageParser.parsePages(database, index.getFileId(), index.getTotalPages(), index.getPageSize(), false, run.compactDataFile,
        entry -> {
      totalEntriesRead[0]++;
      if (entry.deleted)
        filteredDeletedVectors[0]++;
      replay.accept(entry, false);
    });

    // Build ordinal mapping from deduplicated vectors read directly from pages
    final int[] activeVectorIds = replay.byRid.values().stream().mapToInt(v -> v.vectorId).sorted().toArray();

    // Log statistics
    if (filteredDeletedVectors[0] > 0)
      LogManager.instance().log(index, Level.INFO,
          "Graph build from pages: %d total entries, %d deleted, %d active for graph",
          totalEntriesRead[0], filteredDeletedVectors[0], activeVectorIds.length);

    run.entriesRead = totalEntriesRead[0];

    final Runnable afterPagesParsed = afterPagesParsedForTest;
    if (afterPagesParsed != null)
      afterPagesParsed.run();
    return replay;
  }

  /**
   * Adds the vectors of the records the pages know nothing about, when the pages yielded far fewer vectors than the bucket has
   * records.
   *
   * @return the ids minted for them, empty when there was nothing to recover
   */
  private IntHashSet recoverFromDocuments(final Map<RID, VectorEntryForGraphBuild> ridToLatestVector) {
    final DatabaseInternal database = index.getDatabase();

    // The ids the document scan below minted for records the index knows nothing about. Unlike every other id of the live set they
    // are known to no location index, so no commit can tombstone them by RID: the publish has to judge them (issue #13148).
    final IntHashSet mintedIds = new IntHashSet();

    // SECONDARY DEFENSE (issue #3722): Cross-check page-parsed vectors against actual document count.
    // If pages have corrupted entries (e.g., old-format tombstones), the parser may miss many vectors.
    // In that case, fall back to scanning documents directly to rebuild the vector list.
    if (index.getMetadata().associatedBucketId != -1) {
      try {
        final Bucket bucket = database.getSchema().getBucketById(index.getMetadata().associatedBucketId);
        final long docCount = database.countBucket(bucket.getName());
        if (!index.documentScanFoundNothing() && ridToLatestVector.size() < docCount * 8 / 10) {
          // FINE: an index on a property only some records carry gets here too, and the scan finds nothing to recover there
          // (issue #11938). What it does recover is reported after it, at WARNING.
          LogManager.instance().log(index, Level.FINE,
              """
              Page-parsed vectors (%d) significantly less than document count (%d) for index %s. \
              Falling back to document scan to recover missing vectors.""",
              ridToLatestVector.size(), docCount, index.getName());
          final int pageParsed = ridToLatestVector.size();

          // Scan all documents in the associated bucket to find vectors missing from the page-parsed set
          final String vectorProp =
              index.vectorPropertyName();
          final VectorLocationIndex scanLocations = index.vectorIndex();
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
                  final float[] vector = VectorUtils.toFloatArray(vectorObj, index.getMetadata().encoding);
                  // what put() refuses stays out of the graph too: a NaN or Infinity component, left out by the build that met
                  // it (issue #10938), has a NaN distance to every other vector
                  if (vector.length == index.getMetadata().dimensions && !index.isUnscorable(vector) && VectorUtils.isFinite(vector)) {
                    final int syntheticId = index.allocateVectorId();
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

          LogManager.instance().log(index, Level.INFO,
              "After document scan fallback: %d active vectors for graph build (was %d from pages only)",
              ridToLatestVector.size(), pageParsed);
          // Only a minted id is a vector the pages lost: a record taken over from the location index is a commit in flight
          // (issue #13148), which neither calls for a WARNING nor for the scan to run again on the next build
          if (mintedIds.isEmpty())
            index.skipDocumentScanUntilReload();
          else
            LogManager.instance().log(index, Level.WARNING,
                "Document scan of index %s recovered %d vectors missing from its pages (%d parsed, %d records in the bucket)",
                index.getName(), mintedIds.size(), pageParsed, docCount);
        }
      } catch (final Exception e) {
        LogManager.instance().log(index, Level.WARNING,
            "Document count cross-check failed for index %s: %s", index.getName(), e.getMessage());
      }
    }
    return mintedIds;
  }

  /** Adds the vectors the in-memory location index holds and neither the pages nor the document scan yielded. */
  private void recoverFromLocationIndex(final Map<RID, VectorEntryForGraphBuild> ridToLatestVector) {
    // TERTIARY DEFENSE (issue #3722): Cross-check against in-memory vectorIndex.
    // The vectorIndex contains entries from pages loaded at startup PLUS entries added via put().
    // If page parsing missed vectors (corruption, stale page count, etc.) but they exist in
    // the in-memory vectorIndex, recover them. This catches cases where the document scan
    // fallback could not trigger (e.g., typeName is null, countType failed, or the type has
    // multiple buckets making the count comparison unreliable).
    // It runs after a document scan too: a commit still between its replay and its publication has its vector in the
    // in-memory index only, and neither its pages nor its record are visible to the scan (issue #11962). Left out of the
    // live set, publishLiveSet() would drop its location along with it.
    final VectorLocationIndex recoveryLocations = index.vectorIndex();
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
        LogManager.instance().log(index, Level.WARNING,
            "Recovered %d vectors from in-memory index (page-parsed: %d, in-memory: %d) for index %s",
            ridToLatestVector.size() - pageParsedCount, pageParsedCount, inMemorySize, index.getName());
    }
  }

  /** Leaves out what a load would not keep and, when compacting, rewrites the data file. Lets the held-off commits go on. */
  private void compactFromLiveSet(final GraphBuildRun run, final LiveSetReplay replay) {
    final boolean leftRecordsOut = index.collapseToWhatALoadKeeps(replay);

    // COMPACTION (issue #5516 follow-up): the live set just computed IS the compacted content of this index, so
    // when the caller asked for a compaction the data file is rewritten here, from the very same set the graph is
    // about to be built on. Doing it in the rebuild instead of in a separate compactor is what keeps the two from
    // disagreeing on what "live" means. Entries are re-pointed at the new file by it, so everything downstream
    // (validation, preload, vectorIndex re-sync, graph build) transparently uses the compacted file.
    // A completed rewrite already re-published the location index against the new file, inside the critical section
    // that swapped it - re-publishing an identical copy after it would only reopen the window it closed (issue #5568).
    // Not when records were just left out: rewriting the data file from the collapsed set would erase the losers'
    // entries from the pages, and with them the only evidence of how two records came to share an id.
    if (run.compactDataFile && leftRecordsOut)
      LogManager.instance().log(index, Level.WARNING,
          "Compaction of index %s did not rewrite its data file: records were left out for sharing a vector id, and "
              + "rewriting would erase them from the pages. Run CHECK DATABASE FIX to rebuild the index",
          index.getName());
    run.locationIndexPublished = run.compactDataFile && !leftRecordsOut && index.rewriteDataFileWithLiveEntries(
        replay.byRid.values());
    if (run.locationIndexPublished) {
      // (The file lock is held here: it was taken by this build, or by a caller that holds it for the whole build.)
      // The rewrite renumbered every vector and reset the id sequence to the dense count, so the snapshot the build started with is a
      // high-water mark of ids that no longer exist: kept, it would trim as "already in the graph" the ids the next commits
      // hand out below it (issue #9071). Nothing has been committed since the pages were read, so the current sequence is the
      // first id this build does not cover.
      run.deltaSnapshotId = index.nextVectorIdUnderReadLock();
    }
    // The file is final now, and the commits held off since the pages were read can go on: the ids they hand out continue
    // the dense sequence the rewrite just set
    index.releaseCompactionFileLock();
  }

  /** Publishes the live set as the location index of this index and answers the ids to build the graph over, ascending. */
  private int[] publishLiveSet(final GraphBuildRun run, final Map<RID, VectorEntryForGraphBuild> ridToLatestVector,
      final IntHashSet mintedIds) {
    // Rebuild ordinal mapping (may have changed after document scan fallback)
    final int[] finalActiveVectorIdsFromPages = ridToLatestVector.values().stream()
        .mapToInt(v -> v.vectorId).sorted().toArray();

    final Runnable afterLiveSetRead = afterLiveSetReadForTest;
    if (afterLiveSetRead != null)
      afterLiveSetRead.run();

    return index.publishLiveSetLocations(ridToLatestVector, finalActiveVectorIdsFromPages, run.locationIndexPublished,
        run.deltaSnapshotId, run.entriesRead, mintedIds);
  }

  /** The working set of the validation: what it reads into, what it keeps, and how far it got. Gone when the phase ends. */
  private static final class BuildValidation {
    final String                       vectorProperty;
    final boolean                      inlineQuantization;
    final int                          cacheSize;
    /** The most vectors to put in {@link #cache}. */
    final int                          preloadBudget;
    /** The locations the build reads through, a location index of its own. */
    final VectorLocationIndex          snapshot;
    final VectorCache                  cache;
    /** Where the quantized rows are kept, or null when the build reads float vectors. */
    final QuantizedBuildVectors        quantizedRows;
    /** Scratch for a row that does not end up in {@link #quantizedRows}, null without it. */
    final byte[]                       row;
    final float[]                      floats;
    final float[]                      scales = new float[2];
    final Map<Integer, VectorFloat<?>> deltaById;
    /** The ids kept so far, the first {@link #validCount} of them. */
    final int[]                        validIds;
    int                                validCount;
    int                                preloaded;
    int                                skipped;

    BuildValidation(final String vectorProperty, final boolean inlineQuantization, final int cacheSize, final int preloadBudget,
        final VectorLocationIndex snapshot, final VectorCache cache, final QuantizedBuildVectors quantizedRows, final byte[] row,
        final float[] floats, final Map<Integer, VectorFloat<?>> deltaById, final int[] validIds) {
      this.vectorProperty = vectorProperty;
      this.inlineQuantization = inlineQuantization;
      this.cacheSize = cacheSize;
      this.preloadBudget = preloadBudget;
      this.snapshot = snapshot;
      this.cache = cache;
      this.quantizedRows = quantizedRows;
      this.row = row;
      this.floats = floats;
      this.deltaById = deltaById;
      this.validIds = validIds;
    }
  }

  /**
   * Keeps the vectors that can be read and scored, warms the build cache with them, and opens the readers the build goes through.
   *
   * @return false when no vector is left: the index is published without a graph and the build is over
   */
  private boolean validateAndPreload(final GraphBuildRun run, final int[] vectorIds) {
    // CRITICAL FIX: Validate vectors before building graph to filter out deleted documents
    // When a document is deleted, getVector() returns null which breaks JVector index building
    final BuildValidation validation = planBuildValidation(run, vectorIds.length);

    // Progress tracking for validation phase
    final int totalVectorsToValidate = vectorIds.length;
    int validatedCount = 0;
    final long VALIDATION_PROGRESS_INTERVAL = 1000;

    final VectorLocationIndex buildLocations = index.vectorIndex();
    for (int vectorId : vectorIds) {
      final long offsetAndFlag = buildLocations.getOffsetAndFlag(vectorId);
      if (offsetAndFlag != VectorLocationIndex.ABSENT) {
        final RID vectorRid = buildLocations.getRid(vectorId);
        final boolean locationIsCompacted = VectorLocationIndex.isCompactedOf(offsetAndFlag);
        final long locationOffset = VectorLocationIndex.offsetOf(offsetAndFlag);
        if (vectorRid == null)
          continue;

        // CRITICAL FIX: When INT8/BINARY quantization is enabled, vectors are stored in index pages, not documents
        // Skip expensive document validation and trust the page data we already read
        // NOTE: PRODUCT quantization does NOT store vectors in pages - it uses a separate PQ file built AFTER
        // graph construction
        // So for PRODUCT, we must read from documents just like NONE
        if (validation.quantizedRows != null)
          validateQuantizedRow(validation, vectorId, vectorRid, locationIsCompacted, locationOffset);
        else if (validation.inlineQuantization)
          validateInlineVector(validation, vectorId, vectorRid, locationIsCompacted, locationOffset);
        else
          validateDocumentVector(validation, vectorId, vectorRid, locationIsCompacted, locationOffset);
      }

      // Report validation progress
      validatedCount++;
      if (run.progress != null && validatedCount % VALIDATION_PROGRESS_INTERVAL == 0) {
        run.progress.onGraphBuildProgress("validating", validatedCount, totalVectorsToValidate, 0);
      }
    }

    // Final validation progress report
    if (run.progress != null && validatedCount > 0) {
      run.progress.onGraphBuildProgress("validating", validatedCount, totalVectorsToValidate, 0);
    }

    if (validation.skipped > 0) {
      LogManager.instance()
          .log(index, Level.INFO, "Filtered out %d vectors with deleted/invalid documents during graph build",
              validation.skipped);
    }

    // Use validated vector IDs instead of unfiltered ones
    // IMPORTANT: Must be sorted to match the ordinal order used when loading from disk. They are already: vectorIds is
    // ascending and the loop above keeps its order. The quantized rows were committed in that order, so for them a
    // different one would be a different graph, and sorting the ids afterwards would not move the rows with them.
    final int[] filteredVectorIds =
        validation.validCount == validation.validIds.length ? validation.validIds :
            Arrays.copyOf(validation.validIds, validation.validCount);
    for (int i = 1; i < filteredVectorIds.length; i++)
      if (filteredVectorIds[i - 1] > filteredVectorIds[i]) {
        if (validation.quantizedRows != null)
          throw new IllegalStateException("The vector ids of index " + index.getName() + " are not ascending at ordinal " + i);
        Arrays.sort(filteredVectorIds);
        break;
      }
    run.activeVectorIds = filteredVectorIds;

    if (filteredVectorIds.length == 0) {
      index.publishEmptyGraph(filteredVectorIds, run.mutationsAtBuildStart);
      return false;
    }

    if (validation.quantizedRows != null)
      logQuantizedBuildStore(validation.quantizedRows, filteredVectorIds.length, validation.vectorProperty);
    else
      LogManager.instance().log(index, Level.INFO,
          "Building graph with %d vectors using property '%s' (cache enabled: size=%d of %d)",
          filteredVectorIds.length, validation.vectorProperty, validation.cacheSize, filteredVectorIds.length);

    // Create lazy-loading vector values that reads vectors from documents or index pages (if quantized), over
    // the cache the validation phase above already warmed in place. That is what lets JVector's parallel
    // ForkJoinPool threads resolve a vector without a DatabaseContext of their own for lookupByRID.
    final ArcadePageVectorValues pageVectors = ArcadePageVectorValues.forGraphBuild(index.getDatabase(), index.getMetadata().dimensions,
        validation.vectorProperty,
        validation.snapshot,  // Use immutable snapshot
        run.activeVectorIds, index,  // Pass LSM index reference for quantization support
        validation.cache  // already holds the preloadBudget vectors read during validation
    );

    run.vectors = pageVectors;
    run.quantizedRows = validation.quantizedRows;
    if (validation.quantizedRows != null) {
      run.buildVectors = QuantizedBuildVectorValues.create(validation.quantizedRows, index.getMetadata().quantizationType,
          run.activeVectorIds.length, index.getMetadata().dimensions, nonResidentRows(validation.snapshot, run.activeVectorIds));
      index.metrics().setGraphBuildQuantizedResident(validation.quantizedRows.size());
    } else {
      run.buildVectors = pageVectors;
      index.metrics().setGraphBuildQuantizedResident(0L);
    }

    reportNonUnitVectorsOnDotProduct(pageVectors, run.activeVectorIds.length);

    // The ordinal map is NOT published here (issue #8862): graphIndex is still the previous graph, and a search
    // walking it would resolve its ordinals through the new map. It goes out with the new graph, in publishBuiltGraph().
    index.markGraphMutable();
    return true;
  }

  /** Sizes the build cache, charges it, and allocates what the validation works on. */
  private BuildValidation planBuildValidation(final GraphBuildRun run, final int expectedSize) {
    // Create a SNAPSHOT of vectorIndex for JVector to use safely
    // The snapshot is a location index of its own, not a Map of location objects: it used to cost the same ~90
    // bytes per vector the live index used to cost, allocated in full for the whole duration of the build and on
    // top of the live index (issue #5588).
    final VectorLocationIndex vectorLocationSnapshot = new VectorLocationIndex(Math.max(16, expectedSize));

    // Issue #3144: for inline-quantized indexes (INT8/BINARY) the graph builder reads vectors
    // straight from index pages on any thread (getImmutablePage needs no DatabaseContext). Document-based
    // indexes (NONE/PRODUCT) still need a full preload because JVector's worker threads cannot lookupByRID
    // without a transaction context bound to the thread. Both kinds of index now share the same heap-percent
    // cache budget (issue #7146); this flag only changes how a miss is resolved, not how large the cache is.
    final boolean inlineQuantization = index.getMetadata().quantizationType == VectorQuantizationType.INT8
        || index.getMetadata().quantizationType == VectorQuantizationType.BINARY;
    // ORDERING: the budget is a share of the heap ceiling, then capped at currently AVAILABLE heap
    // (issues #6503 / #7146), so this must stay AFTER releaseResidentGraphBeforeBuild(), the first
    // phase of the build. On the close path that phase has already dropped the old graph, the search cache and the pooled
    // searchers, so the available-heap cap no longer counts them. Run before it,
    // this would shrink the build cache of a close-path rebuild to make room for memory it is in the act of freeing.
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
    synchronized (VectorSearchCaches.SEARCH_CACHE_SIZING_LOCK) {
      final int computedBuildCacheSize = index.computeGraphBuildCacheCapacity(expectedSize);
      graphBuildCacheSize = run.buildCacheCapacityCap > 0 ?
          Math.min(computedBuildCacheSize, run.buildCacheCapacityCap) : computedBuildCacheSize;

      // Issue #10543: an INT8/BINARY corpus that this budget cannot hold as float vectors is kept as the quantized rows
      // the pages store, which are a quarter (INT8) to a thirty-second (BINARY) of the size, and the build reads the
      // rest from the pages into a scratch vector. Floats are the worse use of the same budget for a corpus that does
      // not fit: a miss dequantized into a new array that was published into the cache, evicting another, and at
      // 13.8M x 768 that churn pinned the heap at 17-24 GB and slowed the build to one vector every five seconds.
      // A corpus the float cache does hold is left alone: its vectors are read with no dequantization at all.
      quantizedCapacity = inlineQuantization && graphBuildCacheSize < expectedSize
          ? index.quantizedBuildCapacity(graphBuildCacheSize, expectedSize) : 0;

      // Published before the validation fills the cache, so a search cache sized or grown on another index of the
      // database from now on is charged what this build is about to take
      index.chargeGraphBuildCache(index.graphBuildCachePlannedBytes(graphBuildCacheSize, quantizedCapacity, expectedSize));
    }
    lastGraphBuildCacheSize = graphBuildCacheSize;
    // Never preload more than the cache can hold: the surplus used to be read, boxed and then dropped.
    final int preloadBudget = Math.min(expectedSize, graphBuildCacheSize);

    final QuantizedBuildVectors quantizedBuildStore = quantizedCapacity > 0 ?
        QuantizedBuildVectors.create(index.getMetadata().quantizationType, index.getMetadata().dimensions, quantizedCapacity) : null;
    // Reused by every candidate that does not end up in the store, and for the reconstruction that checks one
    final byte[] validationRow = quantizedBuildStore != null ?
        new byte[QuantizedBuildVectors.rowBytes(index.getMetadata().quantizationType, index.getMetadata().dimensions)] : null;
    final float[] validationFloats = quantizedBuildStore != null ? new float[index.getMetadata().dimensions] : null;

    // Warm the build cache in place rather than through an intermediate map. The validation loop reads
    // every vector anyway; collecting them into a HashMap first and copying that into the cache afterwards held
    // both at once at the peak of the build, for a boxed key, a map node and a table slot per vector that
    // VectorHeapBudget.bytesPerCachedVector() does not account for. Sizing the cache from the heap ceiling
    // (issue #7146) makes that intermediate copy scale with the corpus, so it is the wrong moment to be paying
    // ~50 extra bytes a vector immediately before the graph itself is allocated.
    // Same fallback forGraphBuild() applied when it allocated the cache itself, so a non-positive capacity still
    // yields the flat default rather than a one-slot cache. A build that keeps quantized rows has no use for the
    // float cache beyond the few vectors the persistence reads by name.
    final VectorCache buildCache = new VectorCache(quantizedBuildStore != null ?
        LSMVectorIndex.SMALL_BUILD_CACHE_SIZE :
        graphBuildCacheSize <= 0 ? ArcadePageVectorValues.DEFAULT_CACHE_SIZE : graphBuildCacheSize);
    // Ids of the vectors the build keeps, in the order of vectorIds, which is ascending. A primitive array: this used
    // to be a List<Integer> that was then sorted into a second boxed copy, about a gigabyte of garbage at the 13.8M
    // vectors of issue #10543, allocated at the moment the build is about to claim the heap for its graph.
    final int[] validVectorIds = new int[expectedSize];

    // Index the delta buffer by vector id so the document-based validation can reuse the vectors it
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
      // Deliberately NOT one critical section with the deltaSnapshotId/mutationsAtBuildStart pair taken
      // when the build starts, and it does not need to be (PR #8001 review). That pair has to describe ONE instant
      // because the two answers are compared against each other. This map is only a CACHE: it saves the
      // validation below a record read it can perform perfectly well itself. A writer landing between the two
      // sections can append an entry this map misses, and the validation then reads that vector back instead of
      // finding it here; it can delete one, and the validation finds the id tombstoned and skips it. Neither
      // changes what the build produces - only how it got there.
      deltaSnapshotById = index.deltaPayloadsById();
    }

    return new BuildValidation(index.vectorPropertyName(), inlineQuantization, graphBuildCacheSize, preloadBudget, vectorLocationSnapshot,
        buildCache, quantizedBuildStore, validationRow, validationFloats, deltaSnapshotById, validVectorIds);
  }

  /** An INT8/BINARY vector of a corpus kept as quantized rows. */
  private void validateQuantizedRow(final BuildValidation validation, final int vectorId, final RID vectorRid,
      final boolean locationIsCompacted, final long locationOffset) {
    // The row is copied from the page straight into the store (or, once the store is full, into a row that
    // only serves to validate it), so a vector costs no allocation however many the corpus holds.
    try {
      final boolean keep = validation.quantizedRows.hasRoom();
      final byte[] target = keep ? validation.quantizedRows.writableChunk() : validation.row;
      final int targetOffset = keep ? validation.quantizedRows.writableOffset() : 0;
      final int status = index.readQuantizedRowFromOffset(locationOffset, locationIsCompacted, target, targetOffset,
          validation.scales);
      if (status != LSMVectorIndex.ROW_OK || isUnscorableRow(target, targetOffset, validation.scales, validation.floats))
        validation.skipped++;
      else {
        validation.snapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
        validation.validIds[validation.validCount++] = vectorId;
        // Committed in the order of the ids, which is the order of the ordinals the graph is built over
        if (keep)
          validation.quantizedRows.commit(validation.scales[0], validation.scales[1]);
      }
    } catch (final Exception e) {
      // Error reading quantized vector - skip. The reader logs its own failures; this keeps whatever else got here
      LogManager.instance().log(index, Level.FINE, "Skipping vector %d of index %s during the graph build: %s", vectorId,
          index.getName(), e.getMessage());
      validation.skipped++;
    }
  }

  /**
   * Whether a quantized row reconstructs to a vector this index cannot score against, which is what
   * {@link LSMVectorIndex#isUnscorable(float[])} asks of the float vector the old build produced for it.
   *
   * @param scratch a float array of the index's width to reconstruct into
   */
  private boolean isUnscorableRow(final byte[] row, final int offset, final float[] scales, final float[] scratch) {
    if (index.getMetadata().similarityFunction == VectorSimilarityFunction.EUCLIDEAN)
      return false; // the origin is a regular point there
    if (index.getMetadata().quantizationType == VectorQuantizationType.INT8)
      QuantizedBuildVectors.dequantizeInt8(row, offset, index.getMetadata().dimensions, scales[0], scales[1], scratch);
    else
      QuantizedBuildVectors.dequantizeBinary(row, offset, index.getMetadata().dimensions, scales[0], scratch);
    return index.isUnscorable(scratch);
  }

  /** An INT8/BINARY vector of a corpus the float cache holds. */
  private void validateInlineVector(final BuildValidation validation, final int vectorId, final RID vectorRid,
      final boolean locationIsCompacted, final long locationOffset) {
    // With INT8/BINARY quantization: vectors are in index pages, document validation not needed
    // Just validate that we can read the quantized vector
    try {
      final float[] vector = index.readVectorFromOffset(locationOffset, locationIsCompacted);
      if (vector != null && vector.length == index.getMetadata().dimensions) {
        if (!index.isUnscorable(vector)) {
          validation.snapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
          validation.validIds[validation.validCount++] = vectorId;
          // Only warm the cache up to the budget; the rest are re-read from index pages
          // lazily during the build (issue #3144).
          if (validation.preloaded < validation.preloadBudget) {
            validation.cache.put(vectorId, VTS.createFloatVector(vector));
            validation.preloaded++;
          }
        } else
          validation.skipped++;
      } else
        // Could not read quantized vector - skip
        validation.skipped++;
    } catch (final Exception e) {
      // Error reading quantized vector - skip
      validation.skipped++;
    }
  }

  /** A vector that lives in its record only. */
  private void validateDocumentVector(final BuildValidation validation, final int vectorId, final RID vectorRid,
      final boolean locationIsCompacted, final long locationOffset) {
    // Without quantization the vector only lives in the document, so every vector costs one record
    // read plus one on-heap copy. The delta buffer already holds the converted vector for everything
    // ingested since the last rebuild - which under sustained ingestion is most of what this rebuild is
    // absorbing - so reuse those instances instead of re-reading and re-copying them (issue #5391).
    // Delta entries are keyed by the same monotonic vector id the pages carry, and an update removes
    // the old entry and adds a new id, so a hit here can never be a stale version of the vector.
    final VectorFloat<?> fromDelta = validation.deltaById.get(vectorId);
    if (fromDelta != null) {
      if (fromDelta.length() == index.getMetadata().dimensions && !index.isUnscorable(fromDelta)) {
        validation.snapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
        validation.validIds[validation.validCount++] = vectorId;
        if (validation.preloaded < validation.preloadBudget) {
          validation.cache.put(vectorId, fromDelta);
          validation.preloaded++;
        }
      }
    } else {
      // Without quantization: validate by reading from document.
      try {
        final Record record = IndexMaintenanceReads.lookupByRID(index.getDatabase(), vectorRid);

        final Document doc = (Document) record;
        final Object vectorObj = doc.get(validation.vectorProperty);

        if (vectorObj != null) {
          final float[] vector = VectorUtils.toFloatArray(vectorObj, index.getMetadata().encoding);

          // what put() refuses stays out of the graph too: a NaN or Infinity component, left out by the build that met
          // it (issue #10938), has a NaN distance to every other vector
          if (vector.length == index.getMetadata().dimensions && !index.isUnscorable(vector) && VectorUtils.isFinite(vector)) {
            validation.snapshot.addOrUpdate(vectorId, locationIsCompacted, locationOffset, vectorRid, false);
            validation.validIds[validation.validCount++] = vectorId;
            if (validation.preloaded < validation.preloadBudget) {
              validation.cache.put(vectorId, VTS.createFloatVector(vector));
              validation.preloaded++;
            }
          }
        }

      } catch (final RecordNotFoundException e) {
        // Document was deleted - skip this vector
        validation.skipped++;
      } catch (final Exception e) {
        // Other errors - skip this vector
        validation.skipped++;
      }
    }
  }

  /**
   * Says what a build over quantized rows holds in memory, and, when that is not the whole corpus, what holding all of
   * it would take: the rest is read from the pages, which is slower and is the one thing an operator can change.
   */
  private void logQuantizedBuildStore(final QuantizedBuildVectors store, final int vectors, final String vectorProp) {
    final long bytesPerVector = QuantizedBuildVectors.bytesPerVector(index.getMetadata().quantizationType, index.getMetadata().dimensions);
    final long residentMB = store.ramBytes() / (1024 * 1024);

    if (store.size() >= vectors) {
      LogManager.instance().log(index, Level.INFO,
          "Building graph with %d vectors using property '%s' (all kept as %s rows in memory: %d MB, read from the heap "
              + "and not from the index pages)", vectors, vectorProp, index.getMetadata().quantizationType, residentMB);
      return;
    }

    final long neededMB = vectors * bytesPerVector / (1024 * 1024);
    final long maxHeap = Math.max(1L, VectorHeapBudget.maxHeapBytes());
    final long percentNeeded = Math.min(90L, (vectors * bytesPerVector * 100 + maxHeap - 1) / maxHeap);
    final String knob = index.getGraphBuildCacheSize() > 0 ? GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_SIZE.getKey()
        : GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT.getKey();
    LogManager.instance().log(index, Level.INFO,
        "Building graph with %d vectors using property '%s' (%d of them kept as %s rows in memory: %d MB; the other %d are "
            + "read from the index pages, which is slower). Keeping all of them needs about %d MB: raise %s%s",
        vectors, vectorProp, store.size(), index.getMetadata().quantizationType, residentMB, vectors - store.size(), neededMB, knob,
        index.getGraphBuildCacheSize() > 0 ? "" : " to at least " + percentNeeded + " (percent of the heap ceiling)");
  }

  /** Reads, for a graph build, the ordinals its {@link QuantizedBuildVectors} did not have the room for. */
  private QuantizedBuildVectorValues.NonResidentRows nonResidentRows(final VectorLocationIndex snapshot,
      final int[] ordinalToVectorId) {
    return (ordinal, row, scales) -> {
      final long offsetAndFlag = snapshot.getOffsetAndFlag(ordinalToVectorId[ordinal]);
      if (offsetAndFlag == VectorLocationIndex.ABSENT)
        return false;
      if (index.readQuantizedRowFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag), VectorLocationIndex.isCompactedOf(offsetAndFlag),
          row, 0, scales) != LSMVectorIndex.ROW_OK)
        return false;
      index.metrics().incrementVectorFetchFromQuantized();
      return true;
    };
  }

  /**
   * Warns once when a {@code DOT_PRODUCT} index is being built over vectors that are not unit length.
   * <p>
   * {@code VectorSimilarityFunction.DOT_PRODUCT} scores {@code (1 + dot(a, b)) / 2} and documents unit length as its
   * precondition: it exists as the cheap path for cosine on data that is already normalized. Honour it and the raw dot
   * product stays in {@code [-1, 1]}, so the score stays in {@code [0, 1]} and zero is a genuine floor, which is what
   * {@link VectorScorers#UNREADABLE_NODE_SCORE} relies on to keep an unreadable node from outranking a real one. Break it and the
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
    if (index.getMetadata().similarityFunction != VectorSimilarityFunction.DOT_PRODUCT || nonUnitVectorsReported.get())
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

    LogManager.instance().log(index, Level.WARNING,
        "Vector index '%s' uses DOT_PRODUCT but %d of the %d sampled vectors (%d%%) are not unit length. DOT_PRODUCT is "
            + "defined only for normalized vectors, so search quality is degraded: normalize the vectors on ingest or "
            + "recreate the index with COSINE. This is reported once per index",
        index.getName(), nonUnit, sampled, nonUnit * 100 / sampled);
  }

  /** What the build scores with. Trains the product quantization first when the index has one and enough vectors for it. */
  private BuildScoreProvider createBuildScoreProvider(final GraphBuildRun run) {
    // Create BuildScoreProvider for index construction.
    // When PRODUCT quantization is enabled, use PQ-accelerated build: compute PQ first, then build graph
    // using PQ scores (zero disk I/O during graph construction, ~10-50x faster).
    final BuildScoreProvider scoreProvider;

    if (index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT && index.productQuantization().isPQTrainable(run.vectors.size())) {
      LogManager.instance().log(index, Level.INFO,
          "PQ-accelerated graph build: computing PQ codebooks before graph construction for index: %s", index.getName());
      final long pqStart = System.currentTimeMillis();

      // Keeps the codebook of the previous build while it fits, and encodes only the vectors it has no code for (issue
      // #10847). An ordinal whose vector cannot be read yields the placeholder, not null, and encoding that would put a
      // PQ code carrying the placeholder's own direction into the table: it gets the all-zero code, "no information
      // here", which keeps the code array dense (issue #5558).
      final VectorProductQuantization.PQEncoding encoding = index.productQuantization().encodeProductQuantization(run.vectors, run.activeVectorIds);
      run.pq = encoding.quantization();
      run.pqVectors = encoding.codes();
      run.pqStats = encoding.stats();

      LogManager.instance().log(index, Level.INFO,
          "PQ computed in %d ms (%d vectors, %d encoded, %d subspaces). Using PQ scores for graph build.",
          System.currentTimeMillis() - pqStart, run.pqVectors.count(), run.pqVectors.count() - encoding.reused(),
          run.pq.getSubspaceCount());

      scoreProvider = pqBuildScoreProvider(run.pqVectors);
    } else {
      if (index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT)
        LogManager.instance().log(index, Level.INFO,
            "Index %s holds %d vectors, fewer than the %d configured PQ clusters: building the graph with exact scores and "
                + "without PQ. A later rebuild will enable PQ once the index is large enough (issue #5417)",
            index.getName(), run.vectors.size(), index.getMetadata().pqClusters);

      scoreProvider = buildScoreProvider(run.buildVectors);
    }
    return scoreProvider;
  }

  /**
   * The score provider a PQ-accelerated graph build scores with: jvector's
   * {@link BuildScoreProvider#pqBuildScoreProvider(VectorSimilarityFunction, PQVectors)} for every similarity but EUCLIDEAN,
   * and {@link EuclideanPQScores#buildScoreProvider(PQVectors)} for that one (issue #15216): jvector's PQ score
   * {@code 1 / (1 + d^2)} saturates where its exact one did, so the build walk and the diversity pruning would tie on it.
   */
  private BuildScoreProvider pqBuildScoreProvider(final PQVectors codes) {
    if (index.getMetadata().similarityFunction != VectorSimilarityFunction.EUCLIDEAN)
      return BuildScoreProvider.pqBuildScoreProvider(index.getMetadata().similarityFunction, codes);
    return EuclideanPQScores.buildScoreProvider(codes);
  }

  /**
   * The score provider a graph build scores with: jvector's
   * {@link BuildScoreProvider#randomAccessScoreProvider(RandomAccessVectorValues, VectorSimilarityFunction)} for every
   * similarity but EUCLIDEAN, and {@link LSMVectorIndex#euclideanBuildScoreProvider(RandomAccessVectorValues)} for that one (issue
   * #14155). The build walks and diversifies on these scores, so scoring it on jvector's {@code 1 / (1 + d^2)} would
   * build a graph whose edges tie wherever the search ties.
   */
  private BuildScoreProvider buildScoreProvider(final RandomAccessVectorValues buildVectors) {
    if (index.getMetadata().similarityFunction != VectorSimilarityFunction.EUCLIDEAN)
      return BuildScoreProvider.randomAccessScoreProvider(buildVectors, index.getMetadata().similarityFunction);
    return LSMVectorIndex.euclideanBuildScoreProvider(buildVectors);
  }

  /** Builds the graph with jvector, holding no lock, and gives the quantized rows of the build back. */
  private ImmutableGraphIndex buildGraph(final GraphBuildRun run, final BuildScoreProvider scoreProvider) {
    // Build the graph index (parallel operation - no lock held)
    // Use a dedicated pool so we can cancel building on shutdown via shutdownNow()
    final ForkJoinPool buildPool = getOrCreateGraphBuildPool();
    final Runnable afterBuildPoolTaken = afterBuildPoolTakenForTest;
    if (afterBuildPoolTaken != null)
      afterBuildPoolTaken.run();
    final ImmutableGraphIndex builtGraph;
    // Not a try-with-resources: releaseBackgroundResources()'s fallback (issue #5872) can force the
    // insertionTask.join() below to unblock with a CancellationException while a straggler worker is still
    // legitimately inside builder.addGraphNode() - a try-with-resources would still call builder.close() on
    // its way out in that case, which is exactly the close()-vs-in-flight-worker race that fallback exists
    // alongside. close() is called explicitly on every other exit below, and deliberately skipped on that one.
    final GraphIndexBuilder builder = new GraphIndexBuilder(
        scoreProvider,
        index.getMetadata().dimensions,
        index.getMetadata().maxConnections,  // M parameter (graph degree)
        index.getMetadata().beamWidth,       // efConstruction (construction search depth)
        index.getMetadata().neighborOverflowFactor,    // neighbor overflow factor (default: 1.2)
        index.getMetadata().alphaDiversityRelaxation,  // alpha diversity relaxation (default: 1.2)
        index.getMetadata().addHierarchy,
        true,            // enable concurrent updates
        buildPool,       // simdExecutor - dedicated pool for cancellation support
        buildPool);      // parallelExecutor
    try {
      builtGraph = insertAndOptimize(run, builder, buildPool);
      LogManager.instance().log(index, Level.INFO, "JVector graph index built successfully");
    } catch (final CancellationException e) {
      // Do not close(): see the comment where builder is constructed above. Verified against jvector
      // 4.0.0-rc.9 that every GraphIndexBuilder this engine constructs backs onto OnHeapGraphIndex, whose
      // View.close() is a documented no-op ("No resources to close"), so this leaks nothing beyond ordinary
      // heap objects (a handful of per-thread GraphSearcher entries) that GC reclaims once unreferenced - not
      // a file handle or native/off-heap resource. Skip regardless of today's implementation detail: it is a
      // defensive choice this engine cannot rely on jvector to preserve across versions.
      throw e;
    } catch (final AssertionError e) {
      LogManager.instance().log(index, Level.SEVERE, "JVector assertion failed during graph build (dimensions=%d, vectors=%d): %s",
          index.getMetadata().dimensions, run.vectors.size(), e.getMessage());
      closeGraphBuilderQuietly(builder);
      throw e;
    } catch (final Throwable t) {
      closeGraphBuilderQuietly(builder);
      throw t;
    }
    closeGraphBuilderQuietly(builder);

    // Nothing reads the quantized rows again - the unreachable-node scan and the persistence go through the
    // page reader - and they can be most of the heap, so they go back before the graph is written, not at the
    // end of the build. Only on this path: a cancelled build leaves them to the collector, since a worker that has
    // not noticed yet may still be reading. Here the insertion and the cleanup have both returned and the builder is
    // closed, so no reader can still be live.
    if (run.quantizedRows != null)
      run.quantizedRows.release();
    return builtGraph;
  }

  /** Inserts every vector, then refines the graph, reporting the progress of both. */
  private ImmutableGraphIndex insertAndOptimize(final GraphBuildRun run, final GraphIndexBuilder builder,
      final ForkJoinPool buildPool) {
    final int totalNodes = run.vectors.size();
    final GraphBuildCallback progress = run.progress;
    final ImmutableGraphIndex builtGraph;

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
      if (progress == null)
        return;
      synchronized (progressLock) {
        progress.onGraphBuildProgress(phase, processedNodes, total, vectorAccesses);
      }
    };

    // Start progress monitoring thread if callback provided
    final Thread progressMonitor;
    final AtomicBoolean buildComplete = new AtomicBoolean(false);
    if (progress != null) {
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
          LogManager.instance().log(index, Level.WARNING,
              "Error in graph build progress monitor: " + e.getMessage());
        }
      }, "JVector-Progress-Monitor-" + index.getName());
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
      final Supplier<RandomAccessVectorValues> vectorSupplier = run.buildVectors.threadLocalSupplier();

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
      LogManager.instance().log(index, Level.INFO,
          "Graph insertion completed for index %s: %d vectors inserted in %d ms with %d build threads. "
              + "Starting the optimization phase (neighbor refinement and degree enforcement)",
          index.getName(), totalNodes, insertElapsed, buildPool.getParallelism());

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
      LogManager.instance().log(index, Level.INFO,
          "Graph optimization completed for index %s in %d ms (insertion %d ms, total %d ms)",
          index.getName(), System.currentTimeMillis() - cleanupStart, insertElapsed,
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
    return builtGraph;
  }

  /** The delta entries that keep the vectors of {@code unreachableOrdinals} searchable. */
  private List<DeltaVectorEntry> collectUnreachable(final GraphBuildRun run, final int[] unreachableOrdinals) {
    // The build occasionally leaves a node with a full out-degree and no in-edges, which no beam search can reach
    // at any efSearch (issue #5615). Collect those vectors here, before the write lock, so neither the O(V+E)
    // walk nor the vector reads stall concurrent searches; they are re-queued into the delta buffer at the publish and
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
    //    recorded in the graph manifest and re-queued by the load path, which is what makes a reopened
    //    session serve them exactly the way this one does.
    final List<DeltaVectorEntry> unreachableEntries = new ArrayList<>();
    for (final int ordinal : unreachableOrdinals) {
      if (ordinal >= run.activeVectorIds.length)
        continue;
      final int vectorId = run.activeVectorIds[ordinal];
      // Anything at or past the snapshot is already carried over by the trim at the publish; re-adding it here would
      // score the same vector twice in the delta scan.
      if (vectorId >= run.deltaSnapshotId)
        continue;
      final RID vectorRid = index.vectorIndex().getRid(vectorId);
      if (vectorRid == null)
        continue;
      // getVector() resolves the location through the build snapshot and never returns null: an unreadable
      // ordinal comes back as the sentinel, which would pair a real RID with a meaningless distance in the
      // delta scan. The location check above cannot stand in for this - it reads the live index, not the
      // snapshot, and says nothing about the six document-read failures that also yield the sentinel.
      final VectorFloat<?> vector = run.vectors.getVector(ordinal);
      if (vector == null || (run.vectors instanceof final ArcadePageVectorValues pageValues
          && pageValues.isDeletedSentinel(vector)))
        continue;
      unreachableEntries.add(new DeltaVectorEntry(vectorId, vectorRid, vector));
    }
    if (!unreachableEntries.isEmpty())
      LogManager.instance().log(index, Level.WARNING,
          "Graph build left %d of %d vectors unreachable for index %s: serving them from the delta scan, and "
              + "recording them in the graph manifest so a reopened session serves them the same way (issue "
              + "#7190). A later rebuild does not repair this - a Vamana build orphans a fresh set - so the count "
              + "does not converge downwards", unreachableEntries.size(), run.activeVectorIds.length, index.getName());
    return unreachableEntries;
  }

  /**
   * Writes the published graph to its file and certifies it. A failure is logged and swallowed: the index keeps working without a
   * persisted graph.
   */
  private void persistBuiltGraph(final GraphBuildRun run, final ImmutableGraphIndex builtGraph) {
    final DatabaseInternal database = index.getDatabase();

    // COMPACT INDEX just renamed this index (rewriteDataFileWithLiveEntries sets indexName to the new
    // mutable's name), but getOrCreateGraphFile() only derives a fresh path when graphFile is null: left
    // alone, it would silently overwrite the pre-compaction graph file in place, still registered under a
    // name discoverAndLoadGraphFile() can no longer find on the next open - the one orphan and one avoidable
    // rebuild issue #6495's fix otherwise still leaves behind. Dropping the reference here, immediately
    // before it is read, makes the persist step below register a fresh file under the CURRENT name instead,
    // so the very next open finds it - zero rebuilds, zero orphans - exactly like the mutable/compacted
    // components a compaction replaces. Unlike those two, the stale file is NOT torn down here:
    // it stays the only usable persisted graph until the replacement is CERTIFIED (graphCertified, set once
    // writeGraphManifest() has vouched for committed pages), not merely once getOrCreateGraphFile() hands
    // back an empty file object. A write or commit failure in between restores this reference instead (see
    // the catch block below and the graphCertified check further down), so a failed persist still leaves
    // something usable on disk rather than nothing.
    final LSMVectorIndexGraphFile staleGraphFileFromCompaction = run.locationIndexPublished ? index.getGraphFile() : null;
    if (staleGraphFileFromCompaction != null)
      index.replaceGraphFile(null);

    // Persist graph to disk IMMEDIATELY in its own transaction
    // This ensures the graph is available on next database open (fast restart)
    final LSMVectorIndexGraphFile gf = index.getOrCreateGraphFile();
    if (gf == null && staleGraphFileFromCompaction != null)
      // getOrCreateGraphFile() could not create a replacement at all: keep serving this session from the
      // stale, pre-compaction file rather than losing the graph outright. It stays orphaned under its old
      // name, exactly as before this change, and is picked up again the next time something finds graphFile
      // null.
      index.replaceGraphFile(staleGraphFileFromCompaction);
    if (gf != null) {
      final int totalNodes = index.getGraphIndex().getIdUpperBound();
      LogManager.instance().log(index, Level.FINE, "Writing vector graph to disk for index: %s (nodes=%d)",
          index.getName(), totalNodes);

      // Report persistence phase start
      if (run.progress != null)
        run.progress.onGraphBuildProgress("persisting", 0, totalNodes, 0);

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
      final long chunkSizeMB = index.getTxChunkSize();

      // Every commit below - the per-chunk ones and the final one - waits for the vecgraph file lock on the
      // bulk budget rather than on the interactive one (issue #7361). It has to: an ordinary insert commit takes
      // that file's lock too, because LSMVectorIndex.getFileIds() puts the companion graph file in every one of
      // its lock sets (#4937), so under a live ingest this persist queues behind the loader routinely. On the
      // 5s interactive default one such wait discarded a graph build that had cost 27 minutes, to spare a wait
      // of about seven seconds.
      final long commitLockTimeout = index.getGraphPersistCommitLockTimeout();

      final TransactionContext[] persistTransaction = new TransactionContext[1];
      database.begin();
      persistTransaction[0] = database.getTransaction();
      persistTransaction[0].setUseWALForThisTransaction(false);
      persistTransaction[0].setCommitLockTimeout(commitLockTimeout);

      final ChunkCommitCallback chunkCallback = bytesWritten -> {
        LogManager.instance().log(index, Level.INFO,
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
        index.productQuantization().dropPersistedProductQuantizationBeforeGraphWrite();
        gf.writeGraph(index.getGraphIndex(), run.vectors, chunkSizeMB, chunkCallback, run.pq, run.pqVectors);

        // Report persistence completion
        if (run.progress != null) {
          run.progress.onGraphBuildProgress("persisting", totalNodes, totalNodes, 0);
        }

        // Commit the transaction to persist graph pages
        database.commit();
        persistTransaction[0] = null;
        LogManager.instance().log(index, Level.FINE, "Vector graph persisted and committed for index: %s",
            index.getName());

        // Only now that the pages are committed may the manifest vouch for them (issue #6106). Written after the
        // commit and never before: a manifest that outlived a persist which did not complete would be the one
        // thing able to certify a graph nobody built. And only once the pages are on the disk: they were committed
        // without the WAL, so a kill before the asynchronous flush wrote them would leave the manifest vouching for
        // pages that are not there (issue #11238). Uncertified, the manifest refuses the pages, rather than leaving none
        // (which the next open would read as "unverifiable" and judge by node count), and the graph is rebuilt.
        final boolean graphOnDisk = index.isOnDisk(gf);
        final Long certifiedFingerprint = graphOnDisk ? index.writeGraphManifest(gf, run.activeVectorIds) : null;
        if (!graphOnDisk)
          gf.getManifest().markUnusable("graph pages not on the disk yet");
        graphCertified = graphOnDisk;
        // Identity, not a flag: if graphIndex was replaced since publish, admitByDemotingResidentGraph() compares
        // this reference against the then-resident graph and finds no match. Only a graph the disk holds can be demoted
        // to it and read back later.
        if (graphCertified)
          index.certifyPersistedGraphSource(builtGraph);

        // The replacement is certified now, so the stale pre-compaction file it supersedes is safe to drop -
        // outside any lock, because a reader that already captured it must be able to finish (see
        // dropReplacedComponent()). Doing this only now, rather than as soon as gf existed, is what keeps a
        // write or commit failure above from deleting the one persisted graph the index still has. An uncertified
        // replacement (its pages not on the disk yet) keeps it too, and the catch below can still fall back to it.
        if (staleGraphFileFromCompaction != null && graphCertified)
          index.dropReplacedGraphFile(staleGraphFileFromCompaction, gf);

        // When storeVectorsInGraph is enabled, reload the graph as OnDiskGraphIndex so the
        // current session benefits from inline vector storage immediately. This is safe because
        // the transaction has been committed above, so all graph pages are flushed and visible.
        if (index.getMetadata().storeVectorsInGraph)
          reloadGraphFromDisk(gf);

        // Persist Product Quantization if PRODUCT quantization is enabled
        if (index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT && index.productQuantization().pqFile() != null)
          persistBuildQuantization(run, certifiedFingerprint);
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
            index.replaceGraphFile(staleGraphFileFromCompaction);
            index.dropReplacedGraphFile(gf, staleGraphFileFromCompaction);
          }
        }
        // THE EXCEPTION IS THE THROWABLE OF THE CALL, NOT A SURPLUS FORMAT ARGUMENT: THE STACK TRACE GOES WHEREVER THE
        // SEVERE LINE GOES, WHERE IT USED TO BE PRINTED ONLY BEHIND A DEBUG FLAG NOTHING EVER SET (#9984)
        LogManager.instance().log(index, Level.SEVERE,
            "PERSIST: Failed to persist graph for %s (nodes=%d, storeVectorsInGraph=%b, txStatus=%s): %s - %s",
            e,
            index.getName(),
            totalNodes,
            index.getMetadata().storeVectorsInGraph,
            persistStatus,
            e.getClass().getSimpleName(),
            e.getMessage());
        // Don't throw - allow the index to continue working, just won't have persisted graph
      }
    } else {
      LogManager.instance().log(index, Level.SEVERE, "PERSIST: graphFile is NULL, cannot persist graph for index: %s", index.getName());
    }
  }

  /** Swaps the resident graph for the persisted one, which carries its vectors inline. A failure keeps the in-memory graph. */
  private void reloadGraphFromDisk(final LSMVectorIndexGraphFile gf) {
    try {
      final OnDiskGraphIndex diskGraph = gf.loadGraph();
      if (diskGraph != null) {
        final Runnable beforeSwap = beforeOnDiskGraphSwapForTest;
        if (beforeSwap != null)
          beforeSwap.run();
        index.publishPersistedGraph(diskGraph);
        LogManager.instance().log(index, Level.INFO,
            "Graph reloaded as OnDiskGraphIndex with inline vectors for index: %s", index.getName());
      }
    } catch (final Exception e) {
      LogManager.instance().log(index, Level.WARNING,
          "Could not reload graph as OnDiskGraphIndex (will use in-memory graph): %s: %s",
          e.getClass().getSimpleName(), e.getMessage());
    }
  }

  /** Persists the product quantization this build scored with, or trains one now when it scored without. */
  private void persistBuildQuantization(final GraphBuildRun run, final Long certifiedFingerprint) {
    if (run.pq != null && run.pqVectors != null) {
      // PQ was already computed for accelerated graph build — just persist it
      LogManager.instance().log(index, Level.INFO,
          "Persisting PQ computed during accelerated graph build for index: %s", index.getName());
      index.persistProductQuantization(run.pq, run.pqVectors, run.activeVectorIds, certifiedFingerprint, run.pqStats);
    } else {
      index.productQuantization().buildAndPersistPQ(run.vectors, run.activeVectorIds,
          run.vectors.size() == run.activeVectorIds.length ? certifiedFingerprint : null);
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
      LogManager.instance().log(index, Level.FINE, "Error closing graph builder for index %s: %s", index.getName(), e.getMessage());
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
  ForkJoinPool getOrCreateGraphBuildPool() {
    synchronized (index) {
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
        LogManager.instance().log(index, Level.WARNING,
            "Vector index %s will build its graph with %d threads on %d available cores. Graph construction is "
                + "CPU-bound, so oversubscribing it makes the build slower, not faster: lower %s unless the core count "
                + "is deliberately understated for this process",
            index.getName(), wanted, cores, GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_PARALLELISM.getKey());

      pool = new ForkJoinPool(wanted);
      graphBuildPool = pool;
      return pool;
    }
  }

  /**
   * @return the configured graph-build pool width, or the automatic one (all cores but one) when unset. A configured
   * value is clamped to what {@link ForkJoinPool} accepts, so a typo in the setting cannot turn every rebuild into an
   * {@code IllegalArgumentException} from the pool constructor.
   */
  int computeGraphBuildParallelism() {
    final int configured = index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_PARALLELISM);
    if (configured > 0)
      return Math.min(configured, MAX_GRAPH_BUILD_PARALLELISM);
    return Math.max(1, Runtime.getRuntime().availableProcessors() - 1);
  }

  /** Cancels the build running on the pool, if any. */
  void shutDownGraphBuildPool() {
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
        // enough to reach here. Give operators the same visibility the stop of the async rebuild thread
        // already gives them: this pool (and whatever it is still running) may keep going in the background
        // after close() returns.
        LogManager.instance().log(index, Level.WARNING,
            "Graph build pool for index %s did not terminate within 5s of close(); a worker may keep running "
                + "in the background after close() returned", index.getName());
      }
    }
  }

  void setAfterLiveSetReadForTest(final Runnable hook) {
    afterLiveSetReadForTest = hook;
  }

  void setAfterPagesParsedForTest(final Runnable hook) {
    afterPagesParsedForTest = hook;
  }

  void setAfterBuildPoolTakenForTest(final Runnable hook) {
    afterBuildPoolTakenForTest = hook;
  }

  void setBeforeOnDiskGraphSwapForTest(final Runnable hook) {
    beforeOnDiskGraphSwapForTest = hook;
  }

  /** The pool graph builds run on, or null before the first build created it (issue #14000). */
  ForkJoinPool getGraphBuildPoolForTest() {
    return graphBuildPool;
  }

  void setRunningBuildForTest(final ForkJoinPool pool, final ForkJoinTask<?> task) {
    graphBuildPool = pool;
    graphBuildActiveTask = task;
  }

  int lastGraphBuildCacheSize() {
    return lastGraphBuildCacheSize;
  }
}
