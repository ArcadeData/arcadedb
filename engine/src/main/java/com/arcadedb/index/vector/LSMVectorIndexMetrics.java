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

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Holds all metrics and counters for LSMVectorIndex operations.
 * Provides thread-safe tracking of:
 * - Operation counts (search, insert, rebuild, compaction)
 * - Vector fetch sources (quantized, documents, graph)
 * - Latency tracking (search, insert)
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LSMVectorIndexMetrics {

  // Operation counters
  private final AtomicLong searchOperations = new AtomicLong(0);
  private final AtomicLong insertOperations = new AtomicLong(0);
  private final AtomicLong graphRebuildCount = new AtomicLong(0);
  private final AtomicLong compactionCount = new AtomicLong(0);
  // Queries the graph search could not fill, which then walked every ordinal. A full scan per query is the most
  // expensive thing this index does, and until now it was only a log line (issue #5558). Counts the plain k-NN path
  // only, which is the only one with a fallback to count: the grouped and PQ paths deliberately have none.
  private final AtomicLong bruteForceScans = new AtomicLong(0);
  // Queries answered by the pre-filter plan (issue #6502, extended to the groupBy and PQ-approximate paths by issue
  // #6514): the RID allow-list was narrow enough that scoring it directly was chosen up front, in place of the HNSW
  // graph walk. Unlike bruteForceScans this is not a fallback - it is the cheaper of the two plans available for a
  // given search path (exact on the plain and groupBy paths, PQ-approximate on the PQ path), picked before any
  // graph traversal ran. Shared across all three paths; a query on any of them can bump this counter.
  private final AtomicLong preFilterSearches = new AtomicLong(0);
  // Graph walks set up to score on the PQ codes fused into the nodes of the graph file (jvector FusedPQ, the fusedPQ index
  // setting), on the exact path and on the ungrouped PQ path that SQL and openCypher take alike (issue #10713; groupBy keeps
  // its exact walk). Counted when the walk's score provider is built, so a walk that then fails is still counted. Zero on an
  // index whose graph file carries no fused codes, so it says whether the bytes the setting costs on disk are read.
  private final AtomicLong fusedPQWalks = new AtomicLong(0);
  // Grouped searches (vector.neighbors with groupBy) that ran out of candidate budget before they could open `limit`
  // distinct groups, so the caller got a correct but short answer. Finding the limit-th nearest group costs however
  // many candidates the data puts between it and the query, which no fixed budget can guarantee (issue #5761), so
  // this is the signal to raise efSearch on the index or the query.
  //
  // Issue #6559: this counter is deliberately narrow - it fires ONLY when the walk stopped because the candidate
  // budget ran out while the graph still had more to give. It must NOT fire when the reachable graph (or, on the
  // pre-filter plan, the allow-list) was exhausted on its own: a corpus that genuinely holds fewer than `limit`
  // distinct groupBy values, or an allow-list that cannot reach `limit` groups, trips that on every query forever and
  // "raise efSearch" cannot manufacture a group that does not exist. See groupedSearchesGroupsUnavailable for that
  // case.
  private final AtomicLong groupedSearchesShortOfLimit = new AtomicLong(0);
  // Grouped searches that came back with fewer than `limit` distinct groups because the reachable graph (or the
  // allow-list, on the pre-filter plan) ran out on its own - not because a fixed candidate budget cut the walk short.
  // Raising efSearch cannot help here: there is nothing further to find. A steady, non-zero rate is expected and
  // requires no action when the groupBy cardinality is genuinely below `limit`. It is also the signal issue #6559
  // item 4 asked for: a grouped query that comes up short for a reason other than "the cap is doing its job" - e.g. a
  // degraded graph after a corrupted rebuild (issue #3722) - shows up here rather than nowhere at all, since a
  // grouped search deliberately skips the brute-force fallback the plain k-NN path uses to self-heal from that case.
  private final AtomicLong groupedSearchesGroupsUnavailable = new AtomicLong(0);
  // Grouped searches that merged at least one row out of the delta buffer into their answer (issue #6501). Before
  // that issue the grouped path skipped the buffer outright, so a groupBy query silently answered from the corpus as
  // of the last graph rebuild while the same query without groupBy returned the newer rows; the merge is what closed
  // that, and this counter is what makes it visible. A number that tracks the query rate means the graph is
  // persistently behind the write rate and every grouped query is paying a linear scan of the buffer for it -
  // deltaVectorsCount says how long that scan is, and a lower vectorIndex.mutationsBeforeRebuild or
  // rebuildGraphRatio is what shortens it.
  private final AtomicLong groupedSearchesMergingDelta = new AtomicLong(0);
  // Times a persisted graph was reused on the strength of its node count alone, because it carries no manifest
  // saying which records it was built over (issue #6106) - a graph written by a version older than the manifest, or
  // one restored from a backup, which does not carry the sidecar. Non-zero means this index is still being judged by
  // the weaker comparison; REBUILD INDEX, or any graph persist, writes a manifest and takes it off that path.
  private final AtomicLong unverifiedGraphReuses = new AtomicLong(0);
  // Online rebuild cycles declined because the estimated peak footprint did not fit the available heap (issue
  // #6503). Deferring is the intended outcome - the alternative is an OutOfMemoryError - but it is not free: the
  // graph stays as stale as the delta buffer is long, so every query pays a longer brute-force scan over it. A
  // number that keeps climbing is the signal to give the JVM more heap, lower graphBuildCacheMaxHeapPercent, or
  // split the index; one that climbed once and stopped is a transient the next trigger already recovered from.
  private final AtomicLong rebuildsDeferredForMemory = new AtomicLong(0);
  // Online rebuilds that were admitted only because the resident on-heap graph was swapped for its persisted
  // on-disk twin, so the build no longer had to fit beside a second full graph (issue #7260). Each one costs
  // searches a page read per visited node until the rebuild publishes its replacement, which is the price of not
  // deferring - and of a delta buffer that grows without bound.
  private final AtomicLong residentGraphDemotions = new AtomicLong(0);
  // Searches that had to build this index's graph from scratch and found no JVM-wide rebuild permit free, so they
  // queued for one instead of rebuilding alongside every other index at once (issue #7814). A query that waits is
  // the gate working: the alternative it replaces is N large builds on N request threads, which is what pinned a
  // 39 GB heap at its ceiling and had the node restarted under it. A number that climbs on every reopen says the
  // indexes of this database are all resolving their graphs at once - raising maxConcurrentRebuilds trades heap
  // for that latency, and persisting a graph (REBUILD INDEX before the restart) removes the build entirely.
  private final AtomicLong searchRebuildsQueuedForPermit = new AtomicLong(0);
  // Of those, the ones that gave up waiting after rebuildPermitTimeoutMs and built WITHOUT a permit, because a
  // search cannot be answered without a graph (issue #7814). This is the only remaining unbounded case, so a
  // non-zero value means some other index has been holding a permit for at least that timeout - almost always a
  // rebuild that is stuck rather than slow - and concurrent builds were unbounded for as long as it lasted.
  private final AtomicLong searchRebuildsWithoutPermit = new AtomicLong(0);
  // Searches whose from-scratch build did not fit the heap with its full build cache, and that were built with a smaller
  // one instead (issue #11497). The cache only saves the build page reads, so a smaller one makes the build slower, never
  // wrong: a value that climbs says the heap is tight whenever these indexes resolve their graphs, and the builds are paying
  // for it in time.
  private final AtomicLong searchRebuildsWithReducedCache = new AtomicLong(0);
  // Searches refused because the graph they needed did not fit the heap even with the smallest build cache and every
  // evictable page handed back (issue #11497). Each one failed a query with a retryable error rather than building on a
  // heap that full, which is what ended in an OutOfMemoryError taking the whole server down. Any non-zero value is the
  // signal to give the JVM more heap, find what holds it, or persist the graph (REBUILD INDEX) so no search has to build it.
  private final AtomicLong searchRebuildsRefusedForMemory = new AtomicLong(0);
  // Searches whose from-scratch build was small enough to be exempt from the JVM-wide rebuild permit, but which had
  // to take one anyway because the aggregate of small builds ALREADY in flight had spent the process-wide budget
  // (issue #7930). The exemption is a per-build test - a thousand vectors cannot threaten the heap - and says
  // nothing about how many such builds run at once, which is what this bounds: a database of hundreds of small
  // vector indexes reopening together used to start hundreds of concurrent builds. A steady non-zero value means
  // exactly that shape of database, and persisting the graphs (REBUILD INDEX before the restart) removes the builds
  // entirely; a raised maxConcurrentRebuilds widens both the permit and this budget together.
  private final AtomicLong smallRebuildsOverBudget = new AtomicLong(0);
  // Times a stale persisted graph (more live vectors than it covers, no deletions) was reused as a prefix instead
  // of being discarded for a synchronous full rebuild on the calling search thread (issue #6655). Each one traded
  // a blocking rebuild sized to the whole index for an immediate answer plus a background rebuild; the gap
  // vectors stay searchable meanwhile through the delta buffer they were queued into.
  private final AtomicLong stalePrefixGraphReuses = new AtomicLong(0);
  // Times a persisted graph was reused although some of its nodes answer for vectors that have since been deleted,
  // instead of being discarded for the full rebuild any single tombstone used to force on reopen (issue #7842).
  // Each one traded an O(index size) rebuild on the calling search thread for a load plus a filtered walk; the dead
  // nodes are charged to mutationsSinceRebuild, so the ordinary threshold folds them out on its own schedule.
  private final AtomicLong graphReusesWithTombstonedNodes = new AtomicLong(0);
  private final AtomicLong graphLoadsFromOrdinalMap = new AtomicLong(0);
  // Delta segments cut out of the delta buffer (issue #13954), the cuts the segment build pool refused because every one of its
  // threads was busy (retried by the next write, the buffer meanwhile grows past the segment size), and the time the cuts took
  private final AtomicLong segmentCuts = new AtomicLong(0);
  private final AtomicLong segmentCutsSkipped = new AtomicLong(0);
  private final AtomicLong segmentCutTimeMs = new AtomicLong(0);
  // Merges of the smallest segments into one once there are more than maxSegments, and segments a full rebuild dropped because
  // its new main graph covers every vector they held
  private final AtomicLong segmentMerges = new AtomicLong(0);
  private final AtomicLong segmentsDroppedByRebuild = new AtomicLong(0);
  // Segments the open dropped: unreadable, built for another index, or covered by the main graph loaded from disk
  private final AtomicLong segmentsDroppedAtOpen = new AtomicLong(0);
  // Searches that read at least one published segment, and the rows the segments offered them to merge (issue #13954). A search
  // reads every segment, so segmentSearches tracks the search rate while segments exist; segmentHits per search says how much of
  // an answer comes from vectors no full rebuild has absorbed yet
  private final AtomicLong segmentSearches = new AtomicLong(0);
  private final AtomicLong segmentHits = new AtomicLong(0);
  // Graph walks of a segment (a first walk or a resumption, per segment) and allow-list reads of the segments member by member: what
  // the segments cost the searches that read them
  private final AtomicLong segmentWalks = new AtomicLong(0);
  private final AtomicLong segmentMemberReads = new AtomicLong(0);

  // Vector fetch source tracking
  private final AtomicLong vectorFetchFromQuantized = new AtomicLong(0);
  private final AtomicLong vectorFetchFromDocuments = new AtomicLong(0);
  private final AtomicLong vectorFetchFromGraph = new AtomicLong(0);

  // How many vectors the LAST graph build kept as quantized rows in memory instead of re-reading them from the index
  // pages (issue #10543). 0 when the build held float vectors in its cache, or read everything from the pages. A gauge,
  // not a counter: it describes one build, and the next one replaces it.
  private volatile long graphBuildQuantizedResident = 0L;

  // Latency tracking (cumulative)
  private final AtomicLong searchLatencyMs = new AtomicLong(0);
  private final AtomicLong insertLatencyMs = new AtomicLong(0);

  // Operation tracking methods

  void addSegmentCut(final long elapsedMs) {
    segmentCuts.incrementAndGet();
    segmentCutTimeMs.addAndGet(elapsedMs);
  }

  void incrementSegmentMerges() {
    segmentMerges.incrementAndGet();
  }

  void addSegmentsDroppedByRebuild(final int dropped) {
    segmentsDroppedByRebuild.addAndGet(dropped);
  }

  void addSegmentsDroppedAtOpen(final int dropped) {
    segmentsDroppedAtOpen.addAndGet(dropped);
  }

  void incrementSegmentCutsSkipped() {
    segmentCutsSkipped.incrementAndGet();
  }

  void addSegmentSearch(final int hits) {
    segmentSearches.incrementAndGet();
    segmentHits.addAndGet(hits);
  }

  void addSegmentWalks(final int walks) {
    segmentWalks.addAndGet(walks);
  }

  void incrementSegmentMemberReads() {
    segmentMemberReads.incrementAndGet();
  }

  void incrementSearchOperations() {
    searchOperations.incrementAndGet();
  }

  void incrementInsertOperations() {
    insertOperations.incrementAndGet();
  }

  void incrementInsertOperations(final int count) {
    insertOperations.addAndGet(count);
  }

  void incrementGraphRebuildCount() {
    graphRebuildCount.incrementAndGet();
  }

  void incrementCompactionCount() {
    compactionCount.incrementAndGet();
  }

  void incrementBruteForceScans() {
    bruteForceScans.incrementAndGet();
  }

  void incrementPreFilterSearches() {
    preFilterSearches.incrementAndGet();
  }

  void incrementFusedPQWalks() {
    fusedPQWalks.incrementAndGet();
  }

  void incrementGroupedSearchesShortOfLimit() {
    groupedSearchesShortOfLimit.incrementAndGet();
  }

  void incrementGroupedSearchesGroupsUnavailable() {
    groupedSearchesGroupsUnavailable.incrementAndGet();
  }

  void incrementGroupedSearchesMergingDelta() {
    groupedSearchesMergingDelta.incrementAndGet();
  }

  void incrementUnverifiedGraphReuses() {
    unverifiedGraphReuses.incrementAndGet();
  }

  void incrementRebuildsDeferredForMemory() {
    rebuildsDeferredForMemory.incrementAndGet();
  }

  void incrementResidentGraphDemotions() {
    residentGraphDemotions.incrementAndGet();
  }

  void incrementSearchRebuildsQueuedForPermit() {
    searchRebuildsQueuedForPermit.incrementAndGet();
  }

  void incrementSearchRebuildsWithoutPermit() {
    searchRebuildsWithoutPermit.incrementAndGet();
  }

  void incrementSearchRebuildsWithReducedCache() {
    searchRebuildsWithReducedCache.incrementAndGet();
  }

  void incrementSearchRebuildsRefusedForMemory() {
    searchRebuildsRefusedForMemory.incrementAndGet();
  }

  void incrementSmallRebuildsOverBudget() {
    smallRebuildsOverBudget.incrementAndGet();
  }

  void incrementStalePrefixGraphReuses() {
    stalePrefixGraphReuses.incrementAndGet();
  }

  void incrementGraphLoadsFromOrdinalMap() {
    graphLoadsFromOrdinalMap.incrementAndGet();
  }

  void incrementGraphReusesWithTombstonedNodes() {
    graphReusesWithTombstonedNodes.incrementAndGet();
  }

  // Vector fetch source tracking methods

  void incrementVectorFetchFromQuantized() {
    vectorFetchFromQuantized.incrementAndGet();
  }

  void incrementVectorFetchFromDocuments() {
    vectorFetchFromDocuments.incrementAndGet();
  }

  void incrementVectorFetchFromGraph() {
    vectorFetchFromGraph.incrementAndGet();
  }

  void setGraphBuildQuantizedResident(final long vectors) {
    graphBuildQuantizedResident = vectors;
  }

  // Latency tracking methods

  void addSearchLatency(final long latencyMs) {
    searchLatencyMs.addAndGet(latencyMs);
  }

  void addInsertLatency(final long latencyMs) {
    insertLatencyMs.addAndGet(latencyMs);
  }

  // Getters for statistics

  long getSearchOperations() {
    return searchOperations.get();
  }

  long getInsertOperations() {
    return insertOperations.get();
  }

  long getGraphRebuildCount() {
    return graphRebuildCount.get();
  }

  long getCompactionCount() {
    return compactionCount.get();
  }

  long getBruteForceScans() {
    return bruteForceScans.get();
  }

  long getPreFilterSearches() {
    return preFilterSearches.get();
  }

  long getFusedPQWalks() {
    return fusedPQWalks.get();
  }

  long getGroupedSearchesShortOfLimit() {
    return groupedSearchesShortOfLimit.get();
  }

  long getGroupedSearchesGroupsUnavailable() {
    return groupedSearchesGroupsUnavailable.get();
  }

  long getGroupedSearchesMergingDelta() {
    return groupedSearchesMergingDelta.get();
  }

  long getVectorFetchFromQuantized() {
    return vectorFetchFromQuantized.get();
  }

  long getVectorFetchFromDocuments() {
    return vectorFetchFromDocuments.get();
  }

  long getVectorFetchFromGraph() {
    return vectorFetchFromGraph.get();
  }

  long getGraphBuildQuantizedResident() {
    return graphBuildQuantizedResident;
  }

  long getSearchLatencyMs() {
    return searchLatencyMs.get();
  }

  long getInsertLatencyMs() {
    return insertLatencyMs.get();
  }

  /**
   * Get average search latency in milliseconds.
   */
  long getAvgSearchLatencyMs() {
    final long ops = searchOperations.get();
    return ops > 0 ? searchLatencyMs.get() / ops : 0L;
  }

  /**
   * Get average insert latency in milliseconds.
   */
  long getAvgInsertLatencyMs() {
    final long ops = insertOperations.get();
    return ops > 0 ? insertLatencyMs.get() / ops : 0L;
  }

  /**
   * Populate a map with all metrics for getStats().
   */
  void populateStats(final Map<String, Long> stats) {
    stats.put("searchOperations", searchOperations.get());
    stats.put("insertOperations", insertOperations.get());
    stats.put("graphRebuildCount", graphRebuildCount.get());
    stats.put("bruteForceScans", bruteForceScans.get());
    stats.put("preFilterSearches", preFilterSearches.get());
    stats.put("fusedPQWalks", fusedPQWalks.get());
    stats.put("groupedSearchesShortOfLimit", groupedSearchesShortOfLimit.get());
    stats.put("groupedSearchesGroupsUnavailable", groupedSearchesGroupsUnavailable.get());
    stats.put("groupedSearchesMergingDelta", groupedSearchesMergingDelta.get());
    stats.put("unverifiedGraphReuses", unverifiedGraphReuses.get());
    stats.put("rebuildsDeferredForMemory", rebuildsDeferredForMemory.get());
    stats.put("residentGraphDemotions", residentGraphDemotions.get());
    stats.put("searchRebuildsQueuedForPermit", searchRebuildsQueuedForPermit.get());
    stats.put("searchRebuildsWithoutPermit", searchRebuildsWithoutPermit.get());
    stats.put("searchRebuildsWithReducedCache", searchRebuildsWithReducedCache.get());
    stats.put("searchRebuildsRefusedForMemory", searchRebuildsRefusedForMemory.get());
    stats.put("smallRebuildsOverBudget", smallRebuildsOverBudget.get());
    stats.put("stalePrefixGraphReuses", stalePrefixGraphReuses.get());
    stats.put("graphReusesWithTombstonedNodes", graphReusesWithTombstonedNodes.get());
    stats.put("graphLoadsFromOrdinalMap", graphLoadsFromOrdinalMap.get());
    stats.put("compactionCount", compactionCount.get());
    stats.put("segmentCuts", segmentCuts.get());
    stats.put("segmentCutsSkipped", segmentCutsSkipped.get());
    stats.put("segmentCutTimeMs", segmentCutTimeMs.get());
    stats.put("segmentMerges", segmentMerges.get());
    stats.put("segmentsDroppedByRebuild", segmentsDroppedByRebuild.get());
    stats.put("segmentsDroppedAtOpen", segmentsDroppedAtOpen.get());
    stats.put("segmentSearches", segmentSearches.get());
    stats.put("segmentHits", segmentHits.get());
    stats.put("segmentWalks", segmentWalks.get());
    stats.put("segmentMemberReads", segmentMemberReads.get());

    stats.put("vectorFetchFromQuantized", vectorFetchFromQuantized.get());
    stats.put("vectorFetchFromDocuments", vectorFetchFromDocuments.get());
    stats.put("vectorFetchFromGraph", vectorFetchFromGraph.get());
    stats.put("graphBuildQuantizedResident", graphBuildQuantizedResident);

    stats.put("avgSearchLatencyMs", getAvgSearchLatencyMs());
    stats.put("avgInsertLatencyMs", getAvgInsertLatencyMs());
  }

  /**
   * Reset all metrics to zero.
   */
  void reset() {
    searchOperations.set(0);
    insertOperations.set(0);
    graphRebuildCount.set(0);
    bruteForceScans.set(0);
    preFilterSearches.set(0);
    fusedPQWalks.set(0);
    groupedSearchesShortOfLimit.set(0);
    groupedSearchesGroupsUnavailable.set(0);
    groupedSearchesMergingDelta.set(0);
    unverifiedGraphReuses.set(0);
    rebuildsDeferredForMemory.set(0);
    residentGraphDemotions.set(0);
    searchRebuildsQueuedForPermit.set(0);
    searchRebuildsWithoutPermit.set(0);
    searchRebuildsWithReducedCache.set(0);
    searchRebuildsRefusedForMemory.set(0);
    smallRebuildsOverBudget.set(0);
    stalePrefixGraphReuses.set(0);
    graphReusesWithTombstonedNodes.set(0);
    graphLoadsFromOrdinalMap.set(0);
    compactionCount.set(0);
    segmentCuts.set(0);
    segmentCutsSkipped.set(0);
    segmentCutTimeMs.set(0);
    segmentMerges.set(0);
    segmentsDroppedByRebuild.set(0);
    segmentsDroppedAtOpen.set(0);
    segmentSearches.set(0);
    segmentHits.set(0);
    segmentWalks.set(0);
    segmentMemberReads.set(0);
    vectorFetchFromQuantized.set(0);
    vectorFetchFromDocuments.set(0);
    vectorFetchFromGraph.set(0);
    graphBuildQuantizedResident = 0L;
    searchLatencyMs.set(0);
    insertLatencyMs.set(0);
  }
}
