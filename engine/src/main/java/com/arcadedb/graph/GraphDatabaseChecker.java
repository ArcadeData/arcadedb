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
package com.arcadedb.graph;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.RepairTransaction;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseOperationInProgressException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.InterleavedIterator;
import com.arcadedb.utility.LongHashSet;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.ProgressCallback;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.logging.Level;

/**
 * Check graph integrity. If fix mode is enabled, it tries to fix the graph by removing corrupted records and
 * reconnecting edges.
 *
 * @author Luca Garulli (l.garulli@arcadedata.it)
 */
public class GraphDatabaseChecker {
  /** Test-only override of {@link #orphanRelinkBudget()}, 0 in production (#10741). */
  static volatile long orphanRelinkBudgetForTesting = 0;

  private final DatabaseInternal  database;
  private final GraphEngine       graphEngine;
  /**
   * The transaction every pass of this checker makes its repairs in, and the only thing that knows whether the pass
   * running right now still OWNS one (issue #6342). Shared with {@code LocalBucket.check(fix)} - see
   * {@link RepairTransaction} for the batching rule and for why ownership cannot be asked of the thread.
   * <p>
   * ONE per checker rather than one per pass: the three passes never overlap ({@link #finishPass} clears the
   * ownership flag before any other can begin one), and its budget is a database-scoped setting read once here rather
   * than per repaired record, which would put a configuration lookup on the per-record path for a value that cannot
   * change under a running check.
   */
  private final RepairTransaction repairTx;
  /**
   * Adjacency-entry budget of {@link AdjacencyProbeCache} (issue #6062), read once per checker for the same reason
   * as {@link #repairTx}'s own budget: it is a database-scoped setting and cannot change under a running check.
   */
  private final int               adjacencyCacheEntries;

  // Progress reporting (issue #5372): the step identity (name/index/totalSteps) is assigned by the caller
  // (DatabaseChecker owns the step plan); this class emits within-step done/total, throttled to integer
  // percentage changes so the scan hot loops never pay for the callback.
  private ProgressCallback progress;
  private String           progressStepName;
  private int              progressStepIndex;
  private int              progressTotalSteps;
  private long             progressDone;
  private long             progressTotal;
  private int              lastReportedPct;

  /** Null when the database has no links (#15819). */
  private LinkedEdgesCheck linkedEdges;

  /** Makes the scans collect the edges between this database and its linked ones, for {@link #finishLinkedEdges()}. */
  public GraphDatabaseChecker collectLinkedEdges(final boolean fix, final Consumer<String> warnings) {
    linkedEdges = new LinkedEdgesCheck(database, fix, warnings);
    return this;
  }

  /** @param collector the checker that collects for all the scans of a run, null for none */
  public GraphDatabaseChecker setLinkedEdgesCollector(final GraphDatabaseChecker collector) {
    linkedEdges = collector != null ? collector.linkedEdges : null;
    return this;
  }

  /**
   * To be called on the collector once the scans, and their repairs, are over: compares the edges that did not match again, and repairs them.
   *
   * @return the counters for the result of the check
   */
  public Map<String, Long> finishLinkedEdges() {
    linkedEdges.finish();
    return Map.of("linkedEdgesChecked", linkedEdges.getChecked(), "linkedEdgesNotChecked", linkedEdges.getUnchecked(), "brokenLinkedEdges",
        linkedEdges.getBroken(), "repairedLinkedEdges", linkedEdges.getRepaired());
  }

  public GraphDatabaseChecker(DatabaseInternal database) {
    this.database = database;
    this.graphEngine = database.getGraphEngine();
    this.repairTx = new RepairTransaction(database, RepairTransaction.configuredBatchPages(database));
    this.adjacencyCacheEntries = database.getConfiguration()
        .getValueAsInteger(GlobalConfiguration.CHECK_DATABASE_ADJACENCY_CACHE_ENTRIES);
  }

  /**
   * Publishes what the back-reference probes of one pass cost (issue #6062), so the answer to "why is CHECK DATABASE
   * still slow on this database" is in the result rather than in a profiler.
   * <p>
   * {@code adjacencyProbes} is how many back-reference questions the pass asked - two per edge, structurally.
   * {@code adjacencyProbeListWalks} is how many walks of an adjacency list answering them took: it used to equal the
   * probe count, and now grows with the number of DISTINCT lists instead. It can exceed the probe count on a list
   * the cache cannot represent, which walks twice on its first probe and once thereafter - see
   * {@link AdjacencyProbeCache#getListWalks()}. {@code adjacencyEntriesScanned} is the entries those walks visited,
   * which is the number that was quadratic in a hub's degree.
   */
  private static void putProbeCounters(final Map<String, Object> stats, final AdjacencyProbeCache probeCache) {
    stats.put("adjacencyProbes", probeCache.getProbes());
    stats.put("adjacencyProbeListWalks", probeCache.getListWalks());
    stats.put("adjacencyEntriesScanned", probeCache.getEntriesScanned());
  }

  /** Installs the progress receiver and this checker's step identity in the caller's step plan. */
  public GraphDatabaseChecker setProgress(final ProgressCallback progress, final String stepName, final int stepIndex,
      final int totalSteps) {
    this.progress = progress;
    this.progressStepName = stepName;
    this.progressStepIndex = stepIndex;
    this.progressTotalSteps = totalSteps;
    return this;
  }

  /** Starts a (sub-)phase of the current step, emitting it immediately so pollers see the transition. */
  private void progressBegin(final String name, final long total) {
    if (progress == null)
      return;
    progressStepName = name;
    progressDone = 0;
    progressTotal = total;
    lastReportedPct = -1;
    progress.onProgress(progressStepName, progressStepIndex, progressTotalSteps, 0, total);
  }

  /** One unit of work done; emits only when the integer percentage changes. */
  private void progressTick() {
    if (progress == null)
      return;
    ++progressDone;
    if (progressTotal > 0 && progressDone > progressTotal)
      progressDone = progressTotal; // COUNT DRIFT (concurrent writes, placeholders): clamp, never report over 100%
    final int pct = progressTotal > 0 ? (int) (progressDone * 100 / progressTotal) : (int) (progressDone >>> 13);
    if (pct != lastReportedPct) {
      lastReportedPct = pct;
      progress.onProgress(progressStepName, progressStepIndex, progressTotalSteps, progressDone, progressTotal);
    }
  }

  /** Emits the current phase as finished (done == total). */
  private void progressComplete() {
    if (progress == null)
      return;
    if (progressTotal > 0)
      progressDone = progressTotal;
    progress.onProgress(progressStepName, progressStepIndex, progressTotalSteps, progressDone,
        progressTotal > 0 ? progressTotal : progressDone);
  }

  /**
   * Collects every edge-list segment reachable from any vertex's OUT/IN chains (classic chunks, stripe
   * directories, stripe chains and generation-0 chains of promoted super-nodes) and deletes the segments in
   * the dedicated edge-list buckets that are NOT reachable (issue #5375). Orphans are left behind when a
   * broken chain is rebuilt from the surviving edge records, or by historical bugs. MUST only run on a FULL
   * check (no type/bucket filter): a partial walk would classify the unwalked vertices' segments as orphans.
   * Like the rest of fix mode, assumes no concurrent writers - run it in a maintenance window.
   * <p>
   * DATA-SAFETY GUARANTEES (both failure modes here delete live data, so they are guarded rather than left to
   * the caller):
   * <ul>
   *   <li>the segment buckets are identified from the SCHEMA - the engine-created {@code _out_edges}/
   *   {@code _in_edges} bucket of every vertex bucket and every vertex type's super-node stripe pool - never by
   *   matching bucket names alone (see {@link #collectEdgeSegmentBucketIds()}); a user data bucket whose name
   *   merely collides with the naming scheme is therefore never scanned or deleted;</li>
   *   <li>the reclaim FAILS CLOSED: if in phase 1 any vertex record could not be loaded OR its edge chain could
   *   not be fully walked (a segment read failed ANYWHERE along a live chain - unreadable head, or a mid-chain
   *   chunk lookup that threw), that chain's live tail is missing from the reachable set, so the whole deletion
   *   phase is skipped (nothing is deleted) rather than risk destroying it. The skip is DELIBERATELY
   *   database-wide (one unwalkable vertex blocks reclaim everywhere), not scoped to the affected type: a
   *   vertex's segments can land in any edge-list bucket, so a narrower scope cannot be proven safe. Scoping it
   *   is a possible future refinement.</li>
   * </ul>
   * <p>
   * Known limitation (matching the corrupted-records pattern in the vertex/edge checks): the whole reachable set
   * (a position entry for EVERY reachable segment across the database, which dominates memory on a large healthy
   * graph) and the orphan RID list are held in memory and the delete runs inside one transaction, so an extreme
   * database grows them unbounded. Batched commits + a segment-count-bounded reachable set are the mitigation
   * before this is safe on the very large deployments the feature targets. Phase 1 is also a SECOND full vertex
   * scan (the preceding {@code checkVertices} already scanned them all): the reachable set could instead be
   * accumulated during that pass to halve the vertex-scan cost of a full fix - deferred, since keeping the
   * reclaim self-contained is worth the extra pass on an already-damaged database run in a maintenance window.
   * <p>
   * DELIBERATELY ALWAYS-ON: this runs on every full-scope fix, even a no-repair run that reclaims zero segments
   * (a healthy large graph still pays the scans + reachable set). That is intentional - orphans also come from
   * historical bugs, not only from a rebuild in THIS run, so gating on "did we rebuild a chain this run" would
   * never sweep a database that is otherwise clean. An explicit opt-in (e.g. a {@code FIX RECLAIM} keyword) is
   * the alternative if the always-on cost proves unwelcome; left always-on for now.
   */
  public Map<String, Object> reclaimOrphanedEdgeSegments(final int verboseLevel, final int maxWarnings) {
    // Warnings only: this pass reports, it never flags a record corrupted, so the corrupted cap is irrelevant.
    final CheckReport report = new CheckReport(maxWarnings, maxWarnings, verboseLevel);
    final Map<String, Object> stats = new HashMap<>();

    final Map<Integer, LongHashSet> reachable = new HashMap<>();
    long totalVertices = 0;
    final List<DocumentType> vertexTypes = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes())
      if (type instanceof LocalVertexType) {
        vertexTypes.add(type);
        totalVertices += database.countType(type.getName(), false);
      }

    long orphans = 0;
    long reclaimed = 0;

    beginPass();
    boolean completed = false;
    try {
      // PHASE 1: walk every vertex's chains and mark every reachable segment. LongHashSet keyed by position
      // per bucket keeps the footprint primitive-sized (same approach as the external-property orphan scan).
      // FAIL CLOSED: a vertex we cannot walk leaves its live segments unmarked, so ANY walk failure disables
      // the deletion phase entirely - deleting then would treat live data as garbage.
      final AtomicBoolean reachabilityComplete = new AtomicBoolean(true);
      progressBegin("Reclaiming orphaned edge segments - collecting reachable segments", totalVertices);
      for (final DocumentType type : vertexTypes)
        database.scanType(type.getName(), false, record -> {
          progressTick();
          try {
            final VertexInternal vertex = (VertexInternal) record.asVertex(true);
            // Walk BOTH directions (no short-circuit) so every readable segment is still marked, but a read
            // failure on EITHER chain fails the whole reclaim closed - the chain is live, so an unmarked tail
            // must not be deleted as an orphan.
            final boolean outComplete = markReachableSegments(vertex.getOutEdgesHeadChunk(), reachable);
            final boolean inComplete = markReachableSegments(vertex.getInEdgesHeadChunk(), reachable);
            if (!outComplete || !inComplete) {
              reachabilityComplete.set(false);
              report.warn("vertex " + record.getIdentity()
                  + " edge chain could not be fully walked during the orphan reclaim (a segment read failed); "
                  + "the reclaim will be skipped to avoid deleting live data");
            }
          } catch (final Exception e) {
            // DEFENSIVE TWIN of the scan error callback below: a vertex's edge-pointer prefix is validated at
            // record construction, so a truncated/corrupt vertex normally fails to load inside the scan and
            // surfaces through that callback; this catches any residual failure of asVertex here. Same effect.
            reachabilityComplete.set(false);
            report.warn("vertex " + record.getIdentity() + " could not be walked during the orphan reclaim (error: " + describe(e)
                    + ")");
          }
          return true;
        }, (rid, exception) -> {
          // A vertex record that cannot even be loaded during the scan is the same fail-closed case: its
          // segments were never marked, so the deletion phase must not run.
          reachabilityComplete.set(false);
          report.warn("vertex " + rid + " could not be loaded during the orphan reclaim (error: " + describe(exception) + ")");
          return true;
        });

      if (reachabilityComplete.get()) {
        // PHASE 2: scan ONLY the internal edge-list buckets the graph engine created for the vertices (derived
        // from the schema, never matched by name), and delete anything not marked reachable.
        progressBegin("Reclaiming orphaned edge segments - scanning segment buckets", -1);
        final List<RID> orphansToDelete = new ArrayList<>();
        for (final Integer bucketId : collectEdgeSegmentBucketIds()) {
          final Bucket b = database.getSchema().getBucketById(bucketId);
          final LongHashSet reachableInBucket = reachable.get(bucketId);
          b.scan((rid, view) -> {
            progressTick();
            if (reachableInBucket == null || !reachableInBucket.contains(rid.getPosition()))
              orphansToDelete.add(rid);
            return true;
          }, null);
        }
        orphans = orphansToDelete.size();

        for (final RID orphan : orphansToDelete) {
          try {
            deleteCorruptedRecord(orphan);
            ++reclaimed;
            commitRepairBatchIfFull();
          } catch (final RecordNotFoundException e) {
            // ALREADY GONE
          } catch (final Exception e) {
            report.warn("orphaned edge segment " + orphan + " could not be reclaimed (error: " + describe(e) + ")");
          }
        }
      } else {
        report.warn("orphaned edge segment reclaim skipped: the reachability walk did not complete (one or more vertices "
                + "could not be walked); no segments were deleted to avoid destroying live data");
      }

      if (verboseLevel > 0)
        for (final String warning : report.warnings)
          LogManager.instance().log(this, Level.WARNING, "- " + warning);

      completed = true;

    } finally {
      stats.put("orphanedEdgeSegments", orphans);
      stats.put("orphanedEdgeSegmentsReclaimed", reclaimed);
      stats.put("warnings", report.warnings);
      stats.put("totalWarnings", report.totalWarnings);
      finishPass(completed);
    }

    progressComplete();
    return stats;
  }

  /**
   * Removes one record this checker decided is beyond repair, and pays the bucket-counter debt that comes with it.
   * <p>
   * {@code LocalBucket.deleteRecord} does NOT touch {@code cachedRecordCount}, and that counter - not a scan - is
   * what {@code count(*)} and {@code countType()} answer from. Every caller that deletes through the bucket
   * therefore owes the matching {@code updateBucketRecordDelta(-1)}, the same accounting
   * {@code LocalDatabase.cascadeDeleteExternalValues} and {@code DatabaseChecker}'s document arm do.
   * <p>
   * Missing it was invisible on a type-wide run, which is why it survived: {@code DatabaseChecker.checkBuckets}
   * recomputes every bucket counter afterwards and repaired the drift as a side effect. The RECORD scope
   * deliberately skips the database-wide passes, so there the type simply kept over-reporting the deleted record
   * for good. Pinned by {@code CheckDatabaseRecordScopeTest#aRecordScopedFixKeepsTheCachedRecordCountConsistent}
   * and its edge twin.
   * <p>
   * Shared by all three delete sites in this class - the vertex arm, the edge arm and the orphan-segment reclaim -
   * rather than repeated: they were byte-identical copies, and the rule is the thing that must not drift apart
   * again. The reclaim's edge-list buckets belong to no type, so nothing user-facing reads their counter today;
   * it goes through here anyway, because "which buckets have a reader" is not a distinction worth encoding in
   * three places.
   *
   * @throws com.arcadedb.exception.RecordNotFoundException if the record is already gone - callers decide whether
   *                                                        that is worth reporting
   */
  private void deleteCorruptedRecord(final RID rid) {
    final Bucket bucket = database.getSchema().getBucketById(rid.getBucketId());
    // LocalBucket.deleteCorruptedRecord escalates to a force delete for a structurally broken chunk chain, which a
    // plain delete cannot clear (#4932). Without it the RECORD scope reported "error on delete" and left the record
    // in place: the bucket-wide pass that force-deletes it (LocalBucket.check) is one of the database-wide passes
    // that scope skips. The instanceof rather than a cast keeps a non-local Bucket implementation on the plain
    // delete instead of failing outright, since the escalation is a repair nicety, not a precondition.
    if (bucket instanceof LocalBucket localBucket)
      localBucket.deleteCorruptedRecord(rid);
    else
      bucket.deleteRecord(rid);
    database.getTransaction().updateBucketRecordDelta(rid.getBucketId(), -1);
  }

  /**
   * Commits the repair so far and opens the next transaction once it has dirtied
   * {@link GlobalConfiguration#CHECK_DATABASE_REPAIR_BATCH_PAGES} pages (issue #6128).
   * <p>
   * Without this the repair of one type - every reconnected edge and every deleted record - was one transaction,
   * and on a replicated database one Raft log entry. {@code RaftTransactionBroker.replicateTransaction} submits it
   * whole and {@code RaftGroupCommitter.submitAndWait} rejects anything above
   * {@code min(appendBufferSize, grpcMessageSizeMax)} with a {@code ReplicatedEntryTooLargeException}, which is not
   * a {@code NeedRetryException} and so is never retried: a repair large enough to matter ran for hours and was
   * then rolled back whole. A schema entry has had a splitter since #4743; a transaction entry has none.
   * <p>
   * PAGES, not repaired records: the entry carries page images, and how many records a repair touched says nothing
   * about how many distinct pages it dirtied. {@code TransactionContext.getModifiedPages()} counts both modified
   * and newly-created pages, which is exactly what the WAL will hold.
   * <p>
   * PRECONDITION ON CALL SITES, because the budget silently stops bounding anything if it is broken: whatever a
   * call site does between two checks must land in {@code modifiedPages}/{@code newPages} by the time the next
   * check runs. Pending INDEX entries do not - {@code TransactionContext} keeps {@code indexChanges} separately
   * (its own {@code hasChanges()} ORs the two) and materialises them into pages only in {@code commit1stPhase},
   * which is after this check. Every current call site is safe on that count: a raw {@code bucket.deleteRecord}
   * and an {@code getOrCreateEdgeList(...).add(...)} maintain no type index. A future call site that performs
   * index-maintained updates would accumulate a backlog invisible here and could overshoot the budget by the whole
   * of it, so bound that by entry count as well before adding one.
   * <p>
   * WHAT THIS CHANGES, stated plainly because it is a semantic change and not only a performance one: a repair is
   * no longer all-or-nothing. A failure part-way through now leaves the earlier batches committed. That is the
   * behaviour a multi-type run has always had - {@code check()} commits each type before starting the next - so
   * this makes one type behave like the whole run rather than inventing a new semantics; and the alternative on a
   * replicated database is not an atomic repair but no repair at all. Set the budget to 0 to get the single
   * transaction back.
   * <p>
   * Only ever called BETWEEN units of repair work, never inside a {@code scanType}/{@code scan} callback:
   * {@code LocalDatabase.scanType} holds the database read lock and owns an implicit transaction for the length of
   * the scan, so committing under it would commit a transaction the scan believes it still owns. Every call site
   * here is therefore in a post-scan apply or delete loop, which is also where the page volume actually is.
   * <p>
   * WHAT THAT LEAVES UNBOUNDED, named rather than implied. #6136 moved the two repairs that used to write from
   * inside the scan - the {@code connectOutgoingEdge}/{@code connectIncomingEdge} back-reference fix-up and
   * {@link #resetChain} - into {@link #applyPendingLinks} and {@link #applyPendingChainResets}, which are post-scan
   * loops and therefore inside this budget. ONE in-scan write remains: the {@code in.remove()}/{@code out.remove()}
   * that prunes a dangling adjacency entry, in both {@link #checkIncomingEdges} and {@link #checkOutgoingEdges}.
   * It is not deferrable in the way the others were - the removal is made through the chunk iterator's live
   * position, and replaying it afterwards would mean re-walking the list per pruned entry, turning a linear pass
   * into a quadratic one - and it is the mildest of the three: it rewrites a chunk page the walk is already
   * reading and never allocates a new one, where the back-reference fix-up appended to a FAR vertex's list and
   * could allocate a chunk per repair. Still unbounded in principle, so a database whose damage is overwhelmingly
   * dangling entries in very many distinct chunks can exceed the budget by that much.
   * <p>
   * A SOFT ceiling: the check happens between units, so a transaction can exceed the budget by whatever the unit in
   * flight dirties. Leave headroom when tuning it close to the replicated-entry limit.
   * <p>
   * WHY THIS WORKS UNDER AN OUTER TRANSACTION, which is the linchpin and not obvious: {@code CHECK DATABASE} runs
   * through the HTTP handler, which wraps the command in its own transaction, so these are NESTED begin/commit
   * pairs. They are not savepoints. {@code DatabaseContext.DatabaseContextTL.pushTransaction} gives each one a
   * genuinely separate {@code TransactionContext}, and {@code commit()} runs the full
   * {@code commit1stPhase}/{@code commit2ndPhase} on THAT context - a real WAL write and, under HA, a real
   * replication round trip. If nesting deferred the write to the outermost commit instead, this whole change would
   * be inert: the repair would still reach Raft as one entry.
   * <p>
   * FAILURE PATH: a batch commit that throws propagates to the caller and leaves no transaction open on the
   * thread - {@code commit()} disposes its context even when the write fails, so the checker does not have to roll
   * back after it. Batches already committed stay committed, which is the semantic change stated above. Pinned by
   * {@code CheckDatabaseRepairBatchFailureTest}. Every OTHER way the body of a pass can throw is what
   * {@link #finishPass} exists for (issue #6342).
   */
  private void commitRepairBatchIfFull() {
    repairTx.commitBatchIfFull();
  }

  /**
   * Opens the transaction ONE pass makes its repairs in, nested inside whatever the caller has open.
   * <p>
   * Every pass of this class - {@link #checkVertices}, {@link #checkEdges} and
   * {@link #reclaimOrphanedEdgeSegments} - is bracketed by this and {@link #finishPass}, and the pairing is the whole
   * of issue #6342: the passes used to commit as the LAST statement of their {@code try}, with a {@code finally} that
   * filled in the returned counters and nothing else, so any exception raised in the body before that line left the
   * transaction the pass had opened OPEN on the thread. Under the HTTP handler, which always has one of its own open,
   * the handler's cleanup {@code rollback()} then popped the pass's nested transaction and left the handler's -
   * exactly backwards. Embedded, with no outer transaction, the next user of the thread inherited an in-flight
   * transaction from a repair that had already failed.
   */
  private void beginPass() {
    repairTx.begin();
  }

  /**
   * Ends the transaction the pass opened, if it still holds one: committing it when the pass ran to its end, rolling
   * the batch in flight back when it did not. See {@link RepairTransaction} for why "still holds one" is a flag rather
   * than {@code database.isTransactionActive()} - under an outer transaction that question answers yes for someone
   * else's.
   */
  private void finishPass(final boolean completed) {
    repairTx.finish(completed);
  }

  /**
   * The file-ids of the internal edge-list buckets the graph engine created for the registered vertex types: the
   * {@code _out_edges}/{@code _in_edges} bucket of every vertex bucket, and every vertex type's super-node stripe
   * pool. DERIVED FROM THE SCHEMA, never by matching bucket names blindly, so a user data bucket whose name
   * collides with the edge-list naming scheme is never treated as reclaimable. A bucket that IS owned by a type
   * is user data by definition and is excluded - the same collision guard {@link StripedEdgeList#ensureStripePool}
   * uses, since the engine's edge-list buckets are created standalone ({@code schema.createBucket}) and belong to
   * no type.
   */
  private Set<Integer> collectEdgeSegmentBucketIds() {
    final Schema schema = database.getSchema();
    final Set<Integer> ids = new HashSet<>();
    final int configuredStripes = database.getConfiguration().getValueAsInteger(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES);
    for (final DocumentType type : schema.getTypes()) {
      if (!(type instanceof LocalVertexType))
        continue;
      for (final Bucket vb : type.getBuckets(false)) {
        addSegmentBucketIfInternal(ids, InternalBucketNaming.outEdgesBucketName(vb.getName()));
        addSegmentBucketIfInternal(ids, InternalBucketNaming.inEdgesBucketName(vb.getName()));
      }
      // Super-node stripe pool (per type), walked by StripedEdgeList.getStripePool like the type's drop and rename.
      // NOTE: the bound is the LIVE GRAPH_SUPERNODE_STRIPES, not the size persisted at promotion. A pool is walked past
      // it as long as it stays contiguous; buckets past a gap beyond it are simply not scanned - never deleted, and
      // their live segments are still marked via the phase-1 directory walk - so orphans there just leak; not a
      // data-loss path.
      for (final Bucket stripe : StripedEdgeList.getStripePool(schema, type.getName(), configuredStripes))
        if (stripe != null)
          addSegmentBucketIfInternal(ids, stripe.getName());
    }
    return ids;
  }

  /**
   * Adds the named bucket's file-id to {@code ids} only when it exists AND is not owned by a type. A type-owned
   * bucket is user data that merely collides with the edge-list naming scheme and must never be reclaimed.
   */
  private void addSegmentBucketIfInternal(final Set<Integer> ids, final String bucketName) {
    final Schema schema = database.getSchema();
    if (!schema.existsBucket(bucketName))
      return;
    final Bucket b = schema.getBucketByName(bucketName);
    if (schema.getTypeByBucketId(b.getFileId()) != null)
      return; // USER DATA BUCKET colliding with the naming scheme
    ids.add(b.getFileId());
  }

  /**
   * Issue #9266: called where an edge list was found unreadable. When the list is headed by a stripe directory this
   * release cannot read - a placement hash version it does not support, a truncated header or body - the directory
   * is reported as a per-record finding ({@code unreadableStripeDirectories}) with the reason in the warning, rather
   * than leaving the operator to decode a {@code DatabaseMetadataException} message.
   * <p>
   * Nothing else changes for it: the caller has already reported the list and, in fix mode, registered the vertex for
   * a rebuild from the surviving edge records - the same repair as for any unreadable chain, and the only one that
   * cannot lose an edge, since the directory itself cannot be decoded. The superseded directory and its stripe chains
   * become unreachable and are reclaimed by the orphan segment pass of a full-scope fix.
   * <p>
   * Costs one raw read of the head record, only on the failure path.
   */
  private void noteUnreadableStripeDirectory(final RID vertex, final RID head, final CheckReport report) {
    if (head == null)
      return;
    final String problem = describeUnreadableStripeDirectory(head);
    // The warning follows the set: once the corrupted cap is reached a new directory is neither retained nor warned
    // about, the same cap every other per-record finding of this class honours.
    if (problem != null && CollectionUtils.addBounded(report.unreadableStripeDirectories, report.maxCorrupted, head)
        .isFirstSighting())
      report.warn("vertex " + vertex + " edge list head " + head + " is a stripe directory this release cannot read: it " + problem);
  }

  /**
   * Reads the raw record (no {@code RecordFactory}, whose directory constructor would throw) and answers why it is an
   * unreadable stripe directory, or {@code null} when it is not a stripe directory at all, is a readable one, or
   * cannot be read even raw - the generic warning the caller already emitted covers those.
   */
  private String describeUnreadableStripeDirectory(final RID head) {
    try {
      final Binary raw = database.getSchema().getBucketById(head.getBucketId()).getRecord(head).copyOfContent();
      if (raw.size() < 1 || raw.getByte(0) != StripeDirectory.RECORD_TYPE)
        return null;
      return StripeDirectory.describeUnreadableContent(raw);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Cannot read the raw edge list head %s to classify it: %s", null, head, e);
      return null;
    }
  }

  /**
   * Marks every segment reachable from the given head: a classic chain, or a stripe directory + all its chains.
   *
   * @return false when a segment read FAILED mid-walk (unreadable head, or a chunk lookup threw) so the chain
   * could not be fully accounted for. The caller must then FAIL CLOSED (skip the deletion phase): the chain is
   * currently referenced by a live vertex, so a read error here - unlike genuine corruption the earlier
   * checkVertices rebuild already re-attached - may leave live tail segments unmarked, and deleting them would
   * destroy live data. A healthy chain always returns true.
   */
  private boolean markReachableSegments(final RID head, final Map<Integer, LongHashSet> reachable) {
    if (head == null)
      return true;
    final Record headRecord;
    try {
      headRecord = database.lookupByRID(head, true);
    } catch (final Exception e) {
      // UNREADABLE HEAD: cannot account for this vertex's segments - fail closed rather than risk deleting them.
      return false;
    }
    if (headRecord instanceof StripeDirectory directory) {
      mark(reachable, head);
      boolean complete = true;
      for (int g = 0; g < directory.getGenerationCount(); g++)
        for (int s = 0; s < directory.getStripes(g); s++)
          // Do NOT short-circuit: keep marking the readable stripe chains, just remember the walk was incomplete.
          if (!markChain(directory.getHead(g, s), reachable))
            complete = false;
      return complete;
    }
    return markChain(head, reachable);
  }

  /**
   * Walks a classic chunk chain marking every chunk; stops on cycles and unreadable chunks.
   *
   * @return false when a chunk lookup THREW (a broken/unreadable tail), leaving the rest of the chain unmarked;
   * true when the whole chain was walked (including a cyclic chain fully covered before the cycle guard fired).
   */
  private boolean markChain(final RID head, final Map<Integer, LongHashSet> reachable) {
    RID current = head;
    while (current != null) {
      if (!mark(reachable, current))
        return true; // ALREADY VISITED: cyclic chain fully covered (not a read failure) - guards infinite loop
      try {
        current = ((EdgeSegment) database.lookupByRID(current, true)).getPreviousRID();
      } catch (final Exception e) {
        return false; // BROKEN/UNREADABLE TAIL: cannot confirm the rest of the chain - fail closed
      }
    }
    return true;
  }

  /** @return true when the RID was newly marked as reachable. */
  private boolean mark(final Map<Integer, LongHashSet> reachable, final RID rid) {
    return reachable.computeIfAbsent(rid.getBucketId(), k -> new LongHashSet()).add(rid.getPosition());
  }

  public Map<String, Object> checkVertices(final String typeName, final boolean fix, final int verboseLevel) {
    return checkVertices(typeName, fix, verboseLevel, Integer.MAX_VALUE, Integer.MAX_VALUE);
  }

  public Map<String, Object> checkVertices(final String typeName, final boolean fix, final int verboseLevel,
      final int maxWarnings, final int maxCorrupted) {
    return checkVertices(typeName, null, fix, verboseLevel, maxWarnings, maxCorrupted);
  }

  /**
   * #5680: same check restricted to {@code scopedRecords} when it is non-null - the {@code CHECK DATABASE RECORD}
   * scope. The per-vertex work and the fix (rebuilding the adjacency from the surviving edge records) are
   * identical; only the enumeration changes, from two passes over every bucket of the type to a lookup per listed
   * RID. That is what makes "one vertex's edge chain is broken, so the vertex cannot be deleted" repairable
   * without paying a full type scan - the strict delete path in {@code GraphEngine.deleteVertex} names this
   * command in its error message.
   * <p>
   * The edge-record scan inside {@link #collectEdgesToReconnect} is NOT scoped: rebuilding an adjacency means finding
   * every surviving edge that points at the vertex, and no index maps endpoints back to edges. So the scoped run
   * saves the vertex passes, not the edge pass.
   * <p>
   * #5764/#5773 - both arms materialise each record EXACTLY ONCE, which is not obvious from the shapes and is the
   * reason the type-wide arm no longer opens with a raw bucket scan of its own. The scoped arm materialises through
   * {@code LocalDatabase.lookupByRID}; the type-wide arm through {@code LocalDatabase.scanType}, whose callback does
   * the same {@code newImmutableRecord(type, rid, view)} from the same raw page view that {@code lookupByRID} builds
   * from {@code bucket.getRecord(rid).copyOfContent()}. Both then hand the record to the shared
   * {@code checkConnectivity}, which opens with the same {@code asVertex(true)} whose {@code loadContent} flag forces
   * the buffer decode. No corruption shape reaches one enumeration but not the other: {@code LocalBucket.getRecord}
   * and {@code LocalBucket.scan} resolve placeholders and multi-page chains identically and skip the same slot
   * markers. Pinned by {@code CheckDatabaseRecordScopeTest.theScopedAndTypeWideRunsAgreeOnAGenuinelyCorruptedRecord}.
   * <p>
   * #5773 - what the dropped type-wide first pass did, and why removing it detects strictly no less. It scanned the
   * buckets, built each record with {@code newImmutableRecord} and called {@code asVertex(true)}, flagging a failure
   * of either. The surviving {@code scanType} pass does the FIRST of those inside {@code LocalBucket.scan}'s per-slot
   * {@code try}, so a construction failure is routed to the {@code errorRecordCallback} below (which warns and flags
   * the record), and the SECOND inside {@code checkConnectivity}'s {@code catch (Throwable)}, which warns and flags
   * it likewise. The dropped pass in fact saw LESS: it passed a {@code null} error callback, so a failure inside the
   * bucket machinery itself (placeholder resolution, a multi-page chain read) was only logged, never reported.
   * <p>
   * What removing it is and is not worth, MEASURED rather than assumed - the record-materialisation count halves,
   * but materialisation is not what the step spends its time on. On a warm 200k-vertex / 200k-edge graph with no
   * super-node, the per-type steps went 173 ms -> 162 ms (vertices) and 155 ms -> 142 ms (edges), about 7% each; a
   * full {@code CHECK DATABASE} went 509 ms -> 472 ms. The pass is cheap because {@code asVertex(true)} only parses
   * the edge pointers, not the properties. The real reasons to drop it are that it was provably redundant and that
   * it emitted a "vertex/edge <rid> cannot be loaded, REMOVING IT" warning on runs without {@code FIX}, which
   * remove nothing - and a duplicate warning per corrupt record besides. Pinned by
   * {@code CheckDatabaseSinglePassTest}.
   */
  public Map<String, Object> checkVertices(final String typeName, final Collection<RID> scopedRecords,
      final boolean fix, final int verboseLevel, final int maxWarnings, final int maxCorrupted) {
    final AtomicLong autoFix = new AtomicLong();
    final CheckReport report = new CheckReport(maxWarnings, maxCorrupted, verboseLevel);
    // Every repair this scan decides on, applied AFTER it under the page budget (issue #6136) - see RepairPlan.
    final RepairPlan plan = new RepairPlan(database);
    final Map<RID, Long> missingReferences = new HashMap<>();
    final Map<RID, String> missingReferenceErrors = new HashMap<>();
    /** Records this run actually removed, surfaced as {@code deletedRecordsAfterFix}. */
    final Set<RID> deletedRecords = new LinkedHashSet<>();
    /** Adjacency entries this run re-linked, of either kind - see the {@code reconnectedEdges} stat (issue #6136). */
    long reconnectedEdges = 0;
    /**
     * Answers the "does the far vertex point back?" probe without re-walking the same list once per incident edge
     * (issue #6062). Scoped to this pass: the images it holds are only valid while the lists are not written to, and
     * the repairs this pass plans are applied after the scan, with the cache dropped first.
     */
    final AdjacencyProbeCache probeCache = new AdjacencyProbeCache(graphEngine, adjacencyCacheEntries);

    final Map<String, Object> stats = new HashMap<>();

    beginPass();
    boolean completed = false;
    try {
      // The connectivity check of ONE vertex: shared by the type-wide scan and the RECORD-scoped enumeration.
      final Consumer<Record> checkConnectivity = record -> {
        progressTick();
        try {
          final Vertex vertex = record.asVertex(true);

          final RID vertexIdentity = vertex.getIdentity();

          // No longer re-assigned from the two checks: neither of them writes the vertex any more (#6136), so the
          // saved mutable copy they used to hand back does not exist and the immutable one stays current.
          checkOutgoingEdges(fix, vertex, vertexIdentity, plan, missingReferences, missingReferenceErrors, report,
              probeCache);

          checkIncomingEdges(fix, vertex, vertexIdentity, plan, missingReferences, missingReferenceErrors, report,
              probeCache);

        } catch (final Throwable e) {
          report.warn("vertex " + record.getIdentity() + " cannot be loaded (error: " + describe(e) + ")");
          report.corrupt(record.getIdentity());
        }
      };

      if (scopedRecords != null) {
        progressBegin(progressStepName, scopedRecords.size());

        for (final RID rid : scopedRecords) {
          try {
            checkConnectivity.accept(database.lookupByRID(rid, true));
          } catch (final RecordNotFoundException e) {
            // A RID that simply is not there is NOT corruption, and the difference is expensive: a record flagged
            // corrupted puts its BUCKET into affectedBuckets, and CHECK DATABASE ... FIX then drops and rebuilds
            // every index on that bucket - a full bucket scan. Since the RECORD scope exists to be hand-typed
            // after a failed delete, a typo'd or already-deleted RID would otherwise buy exactly the cost the
            // scope was reached for. Reported, not repaired.
            progressTick();
            report.warn("vertex " + rid + " does not exist");
          } catch (final Exception e) {
            // Exception, not Throwable, so an Error raised by the LOOKUP (OOM, StackOverflow) is not recorded as
            // "this record is corrupt" and does not have fix mode delete a healthy record. Scope of that, stated
            // honestly: the shared consumer below still catches Throwable around the connectivity check itself,
            // matching the type-wide path, so an Error raised in THERE is still flagged. Narrowing that one would
            // change the type-wide behaviour too, which is not this change's business.
            progressTick();
            report.warn("vertex " + rid + " cannot be loaded (error: " + describe(e) + ")");
            report.corrupt(rid);
          }
        }
      } else {
        // ONE FULL PASS OVER THE TYPE (#5773): progress total is the record count. countType reads the maintained
        // bucket counters (no scan), so sizing the total is negligible.
        progressBegin(progressStepName, database.countType(typeName, false));

        database.scanType(typeName, false, record -> {
          checkConnectivity.accept(record);
          return true;
        }, (rid, exception) -> {
          progressTick();
          report.warn("vertex " + rid + " cannot be loaded (error: " + describe(exception) + ")");
          report.corrupt(rid);
          return true;
        });
      }

      progressComplete();

      // NOTHING PROBES AFTER THIS POINT, and everything below writes to the very lists the images describe: drop
      // them rather than reason about which repair invalidates which image.
      probeCache.clear();

      if (fix) {
        reconnectedEdges = applyRepairPlan(plan, report);

        for (final RID rid : report.corruptedRecords) {
          if (rid == null)
            continue;

          try {
            deleteCorruptedRecord(rid);
            // Counted AFTER the delete returns, not before it is attempted (issue #6128). autoFix is what an
            // operator reads to decide whether a run did anything, so it must not include a repair that failed -
            // and the failure here is routine rather than exotic: an adjacency list still naming an EDGE record
            // that is gone flags that RID (the "edge not found" arm of the walk above), and its delete therefore
            // always raises RecordNotFoundException. One such entry used to report a repair that never happened.
            autoFix.incrementAndGet();
            // Reported, not only counted: an operator reads deletedRecordsAfterFix to learn WHICH records a repair
            // removed, and until this arm populated it the answer depended on which pass happened to do the delete -
            // a broken-chain record was listed (LocalBucket.check removed it) and every other corrupt record was not.
            // Bounded by the same cap as report.corruptedRecords, which this iterates.
            deletedRecords.add(rid);
          } catch (final RecordNotFoundException e) {
            // IGNORE IT
          } catch (final Throwable e) {
            report.warn("Cannot fix the record " + rid + ": error on delete (error: " + e.getMessage() + ")");
          }
          commitRepairBatchIfFull();
        }
      }

      if (verboseLevel > 0)
        for (final String warning : report.warnings)
          LogManager.instance().log(this, Level.WARNING, "- " + warning);

      completed = true;

    } finally {
      putRepairCounters(stats, autoFix.get(), report.prunedDanglingEntries, reconnectedEdges);
      putProbeCounters(stats, probeCache);
      stats.put("deletedRecordsAfterFix", deletedRecords);
      stats.put("corruptedRecords", report.corruptedRecords);
      stats.put("unreadableStripeDirectories", report.unreadableStripeDirectories);
      stats.put("duplicateLightEdges", report.duplicateLightEdges);
      stats.put("salvagedLightEdges", report.salvagedLightEdges);
      stats.put("recoveredLightEdges", report.recoveredLightEdges);
      stats.put("unsalvageableEdgeLists", report.unsalvageableEdgeLists);
      stats.put("invalidLinks", report.invalidLinks);
      stats.put("warnings", report.warnings);
      stats.put("totalWarnings", report.totalWarnings);
      stats.put("totalCorruptedRecords", report.totalCorrupted);
      stats.put("missingReferences", missingReferences);
      stats.put("missingReferenceErrors", missingReferenceErrors);
      finishPass(completed);
    }

    return stats;
  }

  /**
   * Performs every repair the vertex scan planned, in the ONE order that is correct (issue #6136).
   * <p>
   * ORDER IS LOAD-BEARING. The chains are dropped FIRST: {@code getOrCreateEdgeList} appends to whatever head
   * pointer it finds, so re-linking a vertex whose unreadable chain is still attached would append to the damaged
   * list instead of building a fresh one. Then the surviving edge records are collected, and only then is anything
   * written into a list - by which point every list being rebuilt is empty.
   * <p>
   * Both kinds of link go through the same apply loop, because an entry rebuilt from a surviving edge record and a
   * back-reference the far vertex was missing are the same write: add (edge, other endpoint) to a list. They are
   * counted and reported apart for the reason given on {@link RepairPlan}.
   *
   * @return how many adjacency entries were re-linked, of either kind
   */
  private long applyRepairPlan(final RepairPlan plan, final CheckReport report) {
    applyPendingChainResets(plan, report);

    if (!plan.reconnectOutEdges.isEmpty() || !plan.reconnectInEdges.isEmpty()) {
      collectEdgesToReconnect(plan, report);
      // #10406: BEFORE ANY LIST IS WRITTEN, SO THE LISTS BEING REBUILT ARE READ EMPTY
      collectLightEdgeFarCopies(plan);
    }

    final long rebuiltOut = applyPendingLinks(plan.rebuiltOutLinks, Vertex.DIRECTION.OUT, null, report);
    if (rebuiltOut > 0)
      report.warn("reconnected " + rebuiltOut + " outgoing edges");

    final long rebuiltIn = applyPendingLinks(plan.rebuiltInLinks, Vertex.DIRECTION.IN, null, report);
    if (rebuiltIn > 0)
      report.warn("reconnected " + rebuiltIn + " incoming edges");

    // #10377: the lightweight edges read out of the dropped lists. Counted apart from the rebuilt ones because they were
    // not rebuilt from a record - there is none - but carried over from the list itself.
    report.salvagedLightEdges = applyPendingLinks(plan.salvagedOutLinks, Vertex.DIRECTION.OUT, null, report)
        + applyPendingLinks(plan.salvagedInLinks, Vertex.DIRECTION.IN, null, report);
    if (report.salvagedLightEdges > 0)
      report.warn("carried over " + report.salvagedLightEdges + " lightweight edges from the edge lists that were rebuilt");

    if (plan.carriedOverLinkedEdges > 0)
      report.warn("carried over " + plan.carriedOverLinkedEdges + " edges stored in linked databases from the edge lists that were rebuilt");

    // #10406: THE LIGHTWEIGHT EDGES OF THE UNREADABLE PARTS, REBUILT FROM THEIR COPIES IN THE FAR ENDPOINTS' LISTS
    report.recoveredLightEdges = applyPendingLinks(plan.recoveredOutLinks, Vertex.DIRECTION.OUT, null, report)
        + applyPendingLinks(plan.recoveredInLinks, Vertex.DIRECTION.IN, null, report);
    if (report.recoveredLightEdges > 0)
      report.warn("rebuilt " + report.recoveredLightEdges
          + " lightweight edges of the edge lists that were rebuilt from their copies in the far endpoints' lists");

    final long backRefs = applyPendingLinks(plan.backRefOutLinks, Vertex.DIRECTION.OUT, plan.reconnectOutEdges, report)
        + applyPendingLinks(plan.backRefInLinks, Vertex.DIRECTION.IN, plan.reconnectInEdges, report);
    if (backRefs > 0)
      report.warn("re-linked " + backRefs + " edges that were not connected from the other side");

    return rebuiltOut + rebuiltIn + backRefs;
  }

  /**
   * Plans one back-reference, unless this walk of THIS list already planned one for the same edge (issue #6136).
   * <p>
   * The de-duplication is needed because the repair is deferred: the {@code isConnectedTo} probe that used to
   * suppress a second attempt answered on a list the previous repair had already written to, and now it answers on
   * the pre-repair list. So a list naming the same edge twice - itself corruption, and reported as such - would
   * plant two back-references where one used to be planted. It is scoped to the one list because that is the only
   * scope in which the duplicate can arise: across vertices the planned entries differ in the endpoint they
   * record, which is exactly what the probe distinguished too.
   * <p>
   * Shared by {@link #checkIncomingEdges} and {@link #checkOutgoingEdges} rather than copied into each: the two
   * drifting apart is what produced the bug {@link #handleDanglingEdgeListEntry} exists to fix.
   *
   * @param seen the caller's set, created on first use so a healthy list never allocates one
   *
   * @return the set to keep, whether it was just created or was already there
   */
  private static EdgeIdentitySet planBackReference(EdgeIdentitySet seen, final PendingLinks target,
      final RID farVertex, final RID edge, final RID nearVertex) {
    if (seen == null)
      seen = new EdgeIdentitySet();
    if (seen.add(edge))
      target.add(farVertex, edge, nearVertex);
    return seen;
  }

  /**
   * Drops the unreadable chains the scan decided to rebuild (issue #6136, item 2). Every {@link #resetChain} call
   * site used to do this from inside the {@code scanType} callback, one vertex record write per damaged chain and
   * none of them inside the page budget; every one of those sites ALSO registered its vertex in one of the two
   * reconnect sets, so those sets already were the complete list and deferring the write needs no new state.
   * <p>
   * Deferring it changes what the REST of the scan observes about an already-visited vertex, and the two places
   * that can see the difference both improve: a far vertex whose list is unreadable answers the
   * {@code isConnectedTo} probe with an exception instead of a silent empty list, and the probe's handler already
   * treats that as "register it for a rebuild" (the set membership test that follows is what decides, and it is
   * unchanged); and the "current vertex points at ANOTHER vertex's list" test at the head-chunk comparison now
   * sees the shared chunk it is looking for rather than the {@code null} an earlier reset had already written,
   * which is the case that test exists to catch.
   * <p>
   * A vertex registered for BOTH directions is loaded and saved twice. Left as two passes rather than merged
   * through a union map: the second load reads the first one's uncommitted image, so both nulls survive, and the
   * two writes land on the same page - the merge would buy a map allocation and no page.
   */
  private void applyPendingChainResets(final RepairPlan plan, final CheckReport report) {
    // A LIST THAT KEEPS ITS HEAD IS NOT REBUILT: WHAT IS STILL IN IT WOULD BE THERE TWICE
    plan.reconnectOutEdges.removeIf(rid -> !resetChain(rid, Vertex.DIRECTION.OUT, plan, report));
    plan.reconnectInEdges.removeIf(rid -> !resetChain(rid, Vertex.DIRECTION.IN, plan, report));
  }

  /**
   * Collects the surviving edge records that belong in the chains being rebuilt. NOTE: this is a FULL scan of
   * every edge type, even when a single vertex needs reconnection - acceptable because it runs only in fix mode on
   * an already-damaged database, and the pre-existing reconnect path had the same cost. A rebuilt entry may still
   * point to a far endpoint vertex that no longer exists (the edge record survives, its target does not): that is
   * the same behaviour as before and the {@code checkEdges} pass reports it.
   * <p>
   * Collects RIDs, not records: the {@code ArrayList<Edge>} this used to fill held a fully materialised edge per
   * entry and was the second unbounded accumulation #6136 names - see {@link PendingLinks}.
   */
  private void collectEdgesToReconnect(final RepairPlan plan, final CheckReport report) {
    // BROWSE ALL THE EDGES AND COLLECT THE ONES PART OF THE RECONNECTION
    final List<EdgeType> edgeTypes = new ArrayList<>();
    for (DocumentType schemaType : database.getSchema().getTypes()) {
      if (schemaType instanceof EdgeType t)
        edgeTypes.add(t);
    }

    progressBegin(progressStepName == null ? "Rebuilding edge lists" : progressStepName + " - rebuilding edge lists", -1);

    for (EdgeType edgeType : edgeTypes) {
      final boolean bidirectional = edgeType.isBidirectional();
      // Scan with an error callback: on a damaged database an unreadable edge record must not abort the whole
      // rebuild - it is skipped (checkEdges reports/deletes it), the surviving records still reconnect.
      database.scanType(edgeType.getName(), false, record -> {
        progressTick();
        try {
          final Edge e = record.asEdge(true);
          if (report.corruptedRecords.contains(e.getIdentity()))
            // ABOUT TO BE DELETED BY THE FIX: re-adding it would rebuild a dangling entry
            return true;
          if (plan.reconnectOutEdges.contains(e.getOut()))
            plan.rebuiltOutLinks.add(e.getOut(), e.getIdentity(), e.getIn());
          // A unidirectional edge is never stored in the target's IN list: rebuilding it there would invent
          // adjacency that never existed.
          if (bidirectional && plan.reconnectInEdges.contains(e.getIn()))
            plan.rebuiltInLinks.add(e.getIn(), e.getIdentity(), e.getOut());
        } catch (final Exception e) {
          warnUnreadableEdgeDuringRebuild(report, record.getIdentity(), e);
        }
        return true;
      }, (rid, exception) -> {
        warnUnreadableEdgeDuringRebuild(report, rid, exception);
        return true;
      });
    }
  }

  /**
   * Writes the planned adjacency entries, committing every {@code arcadedb.checkDatabaseRepairBatchPages} dirtied
   * pages. This is the loop the in-scan repairs of #6136 were moved into: it is a post-scan apply, so
   * {@link #commitRepairBatchIfFull()} is legal here in a way it never was inside the scan.
   *
   * @param skipVertices when non-null, vertices whose whole list is being rebuilt from the surviving edge records:
   *                     a back-reference planned for one of them is dropped rather than written, because the
   *                     rebuild re-creates the entry anyway. The set can still grow AFTER the entry was planned -
   *                     a later vertex in the same scan can register this one - which is why the test is repeated
   *                     here against its final contents instead of being left to the one made during the scan.
   *
   * @return how many entries were actually written
   */
  private long applyPendingLinks(final PendingLinks pending, final Vertex.DIRECTION direction,
      final Set<RID> skipVertices, final CheckReport report) {
    long applied = 0;
    for (int i = 0; i < pending.size(); i++) {
      final RID vertexRID = pending.vertex(i);
      if (skipVertices != null && skipVertices.contains(vertexRID))
        continue;

      final RID edgeRID = pending.edge(i);
      if (report.corruptedRecords.contains(edgeRID) || report.corruptedRecords.contains(vertexRID)
          || report.corruptedRecords.contains(pending.other(i)))
        // ABOUT TO BE DELETED BY THE FIX - the edge, or either endpoint: re-linking it would build a dangling entry, or
        // write into a list about to go. Same guard the rebuild scan applies, repeated here because the corrupted set also
        // keeps growing while the scan runs.
        continue;

      try {
        // getOrCreateEdgeList dispatches on the head record type, so promoted (striped) vertices work too
        graphEngine.relinkEdgeListEntry(database.lookupByRID(vertexRID, true).asVertex(true), direction, edgeRID,
            pending.other(i));
        ++applied;
      } catch (final RecordNotFoundException e) {
        // The vertex is gone - another arm of this same run deleted it - so there is no list to link into.
        report.warn("vertex " + vertexRID + " no longer exists, edge " + edgeRID + " was not re-linked to it");
      } catch (final Exception e) {
        report.warn("vertex " + vertexRID + " could not be re-linked to edge " + edgeRID + " (error: " + describe(e) + ")");
      }
      commitRepairBatchIfFull();
    }
    return applied;
  }

  private static void warnUnreadableEdgeDuringRebuild(final CheckReport report, final Object rid,
      final Throwable error) {
    report.warn("edge " + rid + " could not be read during the edge-list rebuild, skipping it (error: " + describe(error) + ")");
  }

  /**
   * Marks a {@link ClassCastException} thrown specifically by casting THIS list entry's {@code edgeRID} to an
   * {@code Edge} (a vertex wrongly linked into the adjacency list by an older build), as distinct from a
   * {@code ClassCastException} that can be thrown later in the same {@code try} block while processing a
   * DIFFERENT RID - the sibling-entry rescan ({@code nextEntry.getFirst().asEdge(true)}) or the far-vertex
   * resolution ({@code edge.getIn()/getOut().asVertex(false)}). Only the former means "this list entry is
   * simply dangling, the record it points at is fine": the latter means some OTHER record is unreadable while
   * {@code edgeRID} itself already cast to a real edge, which is genuine corruption and must keep falling into
   * the generic handler that flags the record for deletion in FIX mode.
   */
  private static final class DanglingEdgeListEntryException extends RuntimeException {
    DanglingEdgeListEntryException(final ClassCastException cause) {
      super(cause);
    }
  }

  /**
   * Prunes the adjacency entry the walk stands on. {@code remove()} deletes the edge the entry names and, when that
   * delete fails, keeps the entry and lets the failure out (#9779). For this repair the entry IS the damage, so when the
   * edge cannot be deleted because something else around it is broken, the entry is still taken out, as the iterator
   * did before #9779. What says nothing about the entry is not damage and propagates: a refused delete, a retryable
   * conflict (a lock timeout included), a timeout, a database closed or read only under the check, a concurrent operation.
   * <p>
   * A delete that failed half way (the far endpoint disconnected, the record not yet freed) leaves that much applied in
   * the repair transaction. That is trusted, as every other repair here is: the walk goes on over the entries that remain,
   * and a far endpoint left without its back-reference is what the back-reference arm of this same check repairs.
   */
  private static void pruneEntry(final Iterator<Pair<RID, RID>> entries, final RID edgeRID, final CheckReport report) {
    try {
      entries.remove();
    } catch (final SecurityException | NeedRetryException | TimeoutException | DatabaseIsClosedException
                   | DatabaseIsReadOnlyException | DatabaseOperationInProgressException e) {
      throw e;
    } catch (final RuntimeException e) {
      final EdgeVertexIterator list = chainIteratorOf(entries);
      if (list == null)
        throw e;
      report.warn("edge " + edgeRID + " could not be deleted, removing its entry only (error: " + describe(e) + ")");
      list.removeEntryKeepingEdge();
    }
  }

  /**
   * The per-chain iterator that returned the entry the walk stands on (#10377). On the classic layout the walk IS that
   * iterator; on a promoted super-node it is a {@link MultiIterator} over the stripe chains, possibly through an
   * {@link InterleavedIterator}, and the entry has to be unlinked from the chain it came from.
   *
   * @return null when the walk is not built from {@link EdgeVertexIterator}s, so the entry cannot be unlinked on its own
   */
  private static EdgeVertexIterator chainIteratorOf(Iterator<?> entries) {
    while (true) {
      if (entries instanceof EdgeVertexIterator list)
        return list;
      if (entries instanceof MultiIterator<?> multi)
        entries = multi.getLastReturnedSource();
      else if (entries instanceof InterleavedIterator<?> interleaved)
        entries = interleaved.getLastSource();
      else
        return null;
    }
  }

  /**
   * A LIGHTWEIGHT entry (negative position) whose bucket id no longer resolves to a type: the edge type was dropped
   * while the entry was still in the list (UNSAFE, or a version before the DROP TYPE guard of #10923, #11142). There is no
   * record behind it and no type to read it with, so every reader and {@code delete()} of the vertex fails on it.
   */
  private boolean isStaleLightweightEntry(final RID edgeRID) {
    return edgeRID.getPosition() < 0 && database.getSchema().getTypeByBucketId(edgeRID.getBucketId()) == null;
  }

  /**
   * A LIGHTWEIGHT entry whose other endpoint is gone (issue #12249): left on the surviving vertex by a delete that did not
   * disconnect it, such as {@code DROP TYPE ... UNSAFE} of the other endpoint's vertex type. A record-backed edge in that state
   * is found through its record ({@link #loadEndpointVertex}); a lightweight one has no record, so the vertex the entry names is
   * probed directly: one slot of one page per lightweight entry, read through the transaction.
   * <p>
   * Asked of the bucket, as {@link GhostEdgeReporter#edgeRecordExists} does, and not of {@code Database.existsRecord}: the vertex
   * is never handed out, so the probe must not need a READ_RECORD grant that the check itself does not need, and a grant
   * refusal must not read as a damaged list. A bucket that no longer exists answers "gone". A vertex of a linked database (issue #15819)
   * is asked of that database, and is not missing when it cannot be asked.
   */
  private boolean isLightEdgeEndpointMissing(final RID edgeRID, final RID endpoint) {
    if (edgeRID.getPosition() >= 0)
      return false;
    if (RID.linkOf(endpoint.getBucketId()) > 0)
      return linkedEdges != null && linkedEdges.isLightEdgeDestinationMissing(endpoint);
    final Bucket bucket = database.getSchema().getBucketByIdIfExists(endpoint.getBucketId());
    if (bucket == null)
      return true;
    return !(bucket instanceof LocalBucket local ? local.isRecordPresent(endpoint) : bucket.existsRecord(endpoint));
  }

  /**
   * Reported as the not-found endpoint of a record-backed edge is ({@link #loadEndpointVertex}): a warning, the missing
   * reference tracked and {@code invalidLinks} counted, and NEITHER the lightweight RID (it names no record) NOR the endpoint
   * flagged corrupt, which would drop and rebuild every index of the bucket for a RID that is simply not there.
   */
  private static void reportMissingLightEdgeEndpoint(final CheckReport report, final RID edgeRID, final RID vertexIdentity,
      final RID endpoint, final Map<RID, Long> missingReferences, final Map<RID, String> missingReferenceErrors) {
    report.warn("vertex " + vertexIdentity + " lists a lightweight edge in bucket " + edgeRID.getBucketId() + " to the vertex "
        + endpoint + " that is not found (deleted?)");
    trackMissingReference(missingReferences, missingReferenceErrors, report.maxWarnings, endpoint,
        "Record " + endpoint + " not found");
    ++report.invalidLinks;
  }

  private static void reportStaleLightweightEntry(final CheckReport report, final RID edgeRID, final RID vertexIdentity) {
    report.warn("vertex " + vertexIdentity + " lists a lightweight edge in bucket " + edgeRID.getBucketId()
        + " whose edge type no longer exists");
    ++report.invalidLinks;
  }

  private static Edge asEdgeOrDanglingEntry(final RID edgeRID) {
    try {
      return edgeRID.asEdge(true);
    } catch (final ClassCastException e) {
      throw new DanglingEdgeListEntryException(e);
    }
  }

  /**
   * Shared by the {@code DanglingEdgeListEntryException} catch in both {@link #checkIncomingEdges} and
   * {@link #checkOutgoingEdges}: the record loaded fine, only the (Edge) cast on {@code edgeRID} failed. Drop
   * just the dangling LIST entry and NEVER schedule the pointed-to record for deletion - fix mode raw-deletes
   * every {@code corruptedRecords} RID with {@code bucket.deleteRecord}, which would destroy that valid record
   * and bypass graph-aware cleanup (a deleted vertex would leave its OWN edges dangling, cascading the
   * damage). Report it and repair the list, nothing else. Extracted so the two copies - drifting apart is
   * exactly what caused the bug this handler fixes - cannot go out of sync again.
   */
  private static void handleDanglingEdgeListEntry(final CheckReport report, final RID edgeRID,
      final DanglingEdgeListEntryException e, final boolean fix) {
    report.warn("edge " + edgeRID + " error on loading (error: " + describe(e.getCause()) + ")"
            + (fix ? ", dropping the dangling list entry (record preserved)" : ""));
    ++report.invalidLinks;
  }

  private void checkIncomingEdges(final boolean fix, final Vertex vertex, final RID vertexIdentity,
      final RepairPlan plan, final Map<RID, Long> missingReferences, final Map<RID, String> missingReferenceErrors,
      final CheckReport report, final AdjacencyProbeCache probeCache) {
    final Set<RID> reconnectInEdges = plan.reconnectInEdges;
    final Set<RID> reconnectOutEdges = plan.reconnectOutEdges;

    // Already condemned by an EARLIER vertex's far-endpoint probe: nothing here can improve on a list that is
    // about to be dropped and rebuilt from the surviving edge records, and walking it can make things worse -
    // an entry pointing at an edge that belongs to another vertex is diagnosed as a corrupt EDGE and deleted in
    // fix mode, destroying a record the rebuild would have re-linked. Before #6136 this was implicit and
    // scan-order dependent: resetChain ran inside the scan, so a vertex condemned before its own turn arrived
    // with a null head chunk and fell out at the guard below, while the same vertex reached first was walked in
    // full. Deferring the write made the skip explicit, which also makes it deterministic.
    if (fix && reconnectInEdges.contains(vertexIdentity))
      return;

    if (((VertexInternal) vertex).getInEdgesHeadChunk() != null) {
      EdgeLinkedList inEdges = null;
      try {
        inEdges = graphEngine.getEdgeHeadChunk((VertexInternal) vertex, Vertex.DIRECTION.IN);
      } catch (Exception e) {
        // IGNORE IT: HANDLED AS AN UNREADABLE LIST BELOW
      }

      if (inEdges == null) {
        final RID headChunkRID = ((VertexInternal) vertex).getInEdgesHeadChunk();
        report.warn("vertex " + vertexIdentity + " in edges record " + headChunkRID
            + " is not valid" + (fix ? ", rebuilding the edge list from the surviving edge records" : ""));
        noteUnreadableStripeDirectory(vertexIdentity, headChunkRID, report);
        if (fix)
          reconnectInEdges.add(vertexIdentity);
      } else {
        Iterator<Pair<RID, RID>> in = null;
        // Back-references already planned WHILE WALKING THIS ONE LIST (issue #6136). Deferring the repair means a
        // second entry for the same edge no longer sees the first one's write, and the isConnectedTo probe that
        // used to suppress it answers on the pre-repair list; without this a list that names the same edge twice -
        // itself corruption, and reported as such - would plant two back-references where one used to be planted.
        // Scoped to the list because that is the only scope in which the duplicate can arise: across vertices the
        // planned entries differ in the endpoint they record, which is exactly what the probe distinguished too.
        // Lazily created, so a healthy list never pays for it.
        EdgeIdentitySet plannedBackRefs = null;
        boolean chainBroken = false;
        String chainError = null;
        try {
          in = inEdges.entryIterator();
        } catch (final Exception e) {
          chainBroken = true;
          chainError = describe(e);
        }

        while (in != null) {
          try {
            // hasNext() HOPS ONTO THE NEXT CHUNK OF THE LINKED LIST, so an unreadable chunk fails HERE, not in
            // next(). Before this guard the failure escaped the walk, the scan callback flagged the whole VERTEX
            // as corrupted and fix mode deleted it: the vertex was lost over a repairable adjacency list.
            if (!in.hasNext())
              break;
          } catch (final Exception e) {
            chainBroken = true;
            chainError = describe(e);
            break;
          }
          try {
            final Pair<RID, RID> current = in.next();
            final RID edgeRID = current.getFirst();
            final RID vertexRID = current.getSecond();

            boolean removeEntry = false;

            if (edgeRID == null) {
              report.warn("outgoing edge null from vertex " + vertexIdentity);
              removeEntry = true;
              ++report.invalidLinks;
            } else if (vertexRID == null) {
              report.warn("outgoing vertex null from vertex " + vertexIdentity);
              report.corrupt(edgeRID);
              removeEntry = true;
              ++report.invalidLinks;
            } else if (RID.linkOf(edgeRID.getBucketId()) > 0) {
              // #15819: AN EDGE OF A LINKED DATABASE
              if (linkedEdges != null)
                linkedEdges.pointer(edgeRID, vertexIdentity);
              continue;
            } else if (isStaleLightweightEntry(edgeRID)) {
              reportStaleLightweightEntry(report, edgeRID, vertexIdentity);
              removeEntry = true;
            } else if (isLightEdgeEndpointMissing(edgeRID, vertexRID)) {
              // LIGHTWEIGHT EDGE with no record to validate, whose other endpoint is gone (issue #12249)
              reportMissingLightEdgeEndpoint(report, edgeRID, vertexIdentity, vertexRID, missingReferences,
                  missingReferenceErrors);
              removeEntry = true;
            } else {
              if (edgeRID.getPosition() < 0)
                // LIGHTWEIGHT EDGE
                continue;

              try {
                final Edge edge = asEdgeOrDanglingEntry(edgeRID);

                VertexInternal inVertex = null;

                if (edge.getOut() == null || !edge.getOut().isValid()) {
                  report.warn("edge " + edgeRID + " has an invalid outgoing link " + edge.getIn());
                  report.corrupt(edgeRID);
                  removeEntry = true;
                  ++report.invalidLinks;
                } else {
                  // #5777: one shared arm for all four endpoint loads in this class - see loadEndpointVertex.
                  inVertex = loadEndpointVertex(edge, edgeRID, Vertex.DIRECTION.OUT, report, missingReferences,
                      missingReferenceErrors);
                  if (inVertex == null)
                    // An adjacency entry naming an edge whose far endpoint is unusable is pruned, exactly as both
                    // catch arms this replaces did.
                    removeEntry = true;
                }

                if (!edge.getIn().equals(vertexIdentity)) {
                  report.warn("edge " + edgeRID + " has an incoming link " + edge.getIn() + " different from expected " + vertexIdentity);

                  // CHECK ALL INCOMING EDGES
                  int totalEdges = 0;
                  int totalEdgesOk = 0;
                  int totalEdgesError = 0;
                  int totalEdgesErrorFromSameVertex = 0;
                  final Iterator<Pair<RID, RID>> inEdgeIterator = inEdges.entryIterator();
                  while (inEdgeIterator.hasNext()) {
                    final Pair<RID, RID> nextEntry = inEdgeIterator.next();

                    ++totalEdges;

                    final RID edgeIn = nextEntry.getFirst().asEdge(true).getIn();
                    if (edgeIn.equals(vertexIdentity))
                      ++totalEdgesOk;
                    else if (edgeIn.equals(edge.getIn()))
                      ++totalEdgesErrorFromSameVertex;
                    else
                      ++totalEdgesError;
                  }
                  report.warn("edge " + edgeRID + " has an incoming link " + edge.getOut() + " different from expected " + vertexIdentity
                          + ". Found " + totalEdges + " edges, of which " + totalEdgesOk + " are correct, "
                          + totalEdgesErrorFromSameVertex + " are from the same vertex and " + totalEdgesError + " are different");

                  if (totalEdges == totalEdgesErrorFromSameVertex) {
                    // ORIGINAL OUT VERTEX POINTER MUST BE WRONG, CHECKING
                    final VertexInternal wrongInVertex = (VertexInternal) edge.getIn().asVertex(false);
                    if (((VertexInternal) vertex).getInEdgesHeadChunk().equals(wrongInVertex.getInEdgesHeadChunk())) {
                      // CURRENT VERTEX POINTS TO ANOTHER LINKED LIST. SEARCHING FOR ITS CORRECT LINKED LIST LATER.
                      // Mutate ONLY in fix mode: a plain check must stay read-only.
                      if (fix) {
                        reconnectInEdges.add(vertexIdentity);
                        // #10377: THE LIST IS ANOTHER VERTEX'S, SO ITS LIGHTWEIGHT ENTRIES ARE NOT THIS ONE'S TO CARRY OVER
                        plan.foreignInLists.add(vertexIdentity);
                      }

                      // SKIP THE REST OF THE EDGES
                      break;
                    } else {
                      report.corrupt(edgeRID);
                      removeEntry = true;
                      ++report.invalidLinks;
                    }
                  } else {
                    report.corrupt(edgeRID);
                    removeEntry = true;
                    ++report.invalidLinks;
                  }

                } else if (!edge.getOut().equals(vertexRID)) {
                  report.warn("edge " + edgeRID + " has an outgoing link " + edge.getOut() + " different from expected " + vertexRID);
                  report.corrupt(edgeRID);
                  removeEntry = true;
                  ++report.invalidLinks;
                }

                if (((EdgeType) edge.getType()).isBidirectional() && inVertex != null) {
                  Boolean connected = null;
                  try {
                    // Same question isConnectedTo(vertexIdentity, OUT, type) answered, memoised per list (#6062).
                    connected = probeCache.isConnectedTo(inVertex, Vertex.DIRECTION.OUT, vertexIdentity,
                        edge.getTypeName());
                  } catch (final Exception probeError) {
                    // The FAR vertex's OUT list is unreadable: never blame this edge record for it (before this
                    // guard the probe failure flagged the edge as corrupted and fix mode deleted a VALID edge).
                    // Register the far vertex so its list is rebuilt from the surviving edge records instead.
                    if (reconnectOutEdges.add(inVertex.getIdentity())) {
                      report.warn("vertex " + inVertex.getIdentity() + " outgoing edge list is unreadable (error: "
                              + describe(probeError) + ")" + (fix ? ", rebuilding it from the surviving edge records" : ""));
                      noteUnreadableStripeDirectory(inVertex.getIdentity(), inVertex.getOutEdgesHeadChunk(), report);
                    }
                  }
                  if (connected != null && !connected && !reconnectOutEdges.contains(inVertex.getIdentity())) {
                    report.warn("edge " + edgeRID + " was not connected from the incoming vertex " + edge.getOut() + " to the vertex "
                            + vertexIdentity);
                    // PLANNED, not written (issue #6136): this is the repair that wrote one far vertex per defective
                    // edge from inside the scan, where nothing could commit. Same write, applied afterwards under
                    // the page budget - connectOutgoingEdge is getOrCreateEdgeList(v, OUT).add(edge, target).
                    if (fix)
                      plannedBackRefs = planBackReference(plannedBackRefs, plan.backRefOutLinks,
                          inVertex.getIdentity(), edge.getIdentity(), vertexIdentity);
                  }
                }

              } catch (final RecordNotFoundException e) {
                report.warn("edge " + edgeRID + " not found");
                report.corrupt(edgeRID);
                removeEntry = true;
                ++report.invalidLinks;
              } catch (final DanglingEdgeListEntryException e) {
                handleDanglingEdgeListEntry(report, edgeRID, e, fix);
                removeEntry = true;
              } catch (final Exception e) {
                // UNKNOWN ERROR ON LOADING - also catches a ClassCastException thrown while processing a
                // DIFFERENT RID than edgeRID (the sibling-entry rescan or the far-vertex resolution above):
                // edgeRID itself already cast fine, so this IS genuine corruption, not a dangling list entry.
                report.warn("edge " + edgeRID + " error on loading (error: " + describe(e) + ")");
                report.corrupt(edgeRID);
                removeEntry = true;
              }
            }

            if (fix && removeEntry) {
              pruneEntry(in, edgeRID, report);
              // EVERY image, not just this vertex's (#6062). The remove is not local to the list being walked:
              // EdgeVertexIterator.remove() DELETES the edge record first, and GraphEngine.deleteEdge takes the
              // edge out of BOTH endpoints' lists - so a prune here can change a list this cache holds an image of,
              // for a vertex the walk has not reached and through an endpoint pair a corrupt entry may misreport.
              // Naming the affected lists exactly would mean trusting the very pointers the prune is happening
              // because of, so the whole cache goes instead: prunes are repairs on a damaged database, and paying
              // one rebuild each is the price of the probe never answering from a list that no longer exists that
              // way. The worst case - damage that is overwhelmingly dangling entries - is no slower than it was
              // before this cache existed.
              probeCache.clear();
              // Pruning a dangling list entry IS a repair, and counting it is what keeps autoFix meaning "repairs
              // performed" now that it no longer counts deletes that failed (issue #6128). Without this an operator
              // who ran FIX over a database whose only damage was dangling references - the commonest shape, since
              // the far record is usually already gone - would read autoFix = 0 and conclude nothing was done.
              ++report.prunedDanglingEntries;
            }
          } catch (Exception e) {
            // UNKNOWN ERROR WHILE WALKING THE LIST: the chain is unreliable, rebuild it below
            chainBroken = true;
            chainError = describe(e);
            break;
          }
        }

        if (chainBroken) {
          report.warn("error on loading incoming edges from vertex " + vertexIdentity + " (error: " + chainError + ")"
                  + (fix ? ", rebuilding the edge list from the surviving edge records" : ""));
          if (fix)
            reconnectInEdges.add(vertexIdentity);
        }
      }
    }
  }

  private void checkOutgoingEdges(final boolean fix, final Vertex vertex, final RID vertexIdentity,
      final RepairPlan plan, final Map<RID, Long> missingReferences, final Map<RID, String> missingReferenceErrors,
      final CheckReport report, final AdjacencyProbeCache probeCache) {
    final Set<RID> reconnectOutEdges = plan.reconnectOutEdges;
    final Set<RID> reconnectInEdges = plan.reconnectInEdges;

    // See the twin in checkIncomingEdges: a list already condemned by an earlier vertex's probe is skipped, which
    // is what the immediate resetChain used to achieve by leaving a null head chunk behind (issue #6136).
    if (fix && reconnectOutEdges.contains(vertexIdentity))
      return;

    // CHECK THE EDGE IS CONNECTED FROM THE OTHER SIDE
    if (((VertexInternal) vertex).getOutEdgesHeadChunk() != null) {
      EdgeLinkedList outEdges = null;
      try {
        outEdges = graphEngine.getEdgeHeadChunk((VertexInternal) vertex, Vertex.DIRECTION.OUT);
      } catch (Exception e) {
        // IGNORE IT: HANDLED AS AN UNREADABLE LIST BELOW
      }

      if (outEdges == null) {
        final RID headChunkRID = ((VertexInternal) vertex).getOutEdgesHeadChunk();
        report.warn("vertex " + vertexIdentity + " out edges record " + headChunkRID
            + " is not valid" + (fix ? ", rebuilding the edge list from the surviving edge records" : ""));
        noteUnreadableStripeDirectory(vertexIdentity, headChunkRID, report);
        if (fix)
          reconnectOutEdges.add(vertexIdentity);
      } else {
        Iterator<Pair<RID, RID>> out = null;
        // Lazily created: only a vertex that actually has lightweight edges pays for it.
        EdgeIdentitySet seenLightEdges = null;
        // Per-list de-duplication of the planned back-references - see the twin in checkIncomingEdges (#6136).
        EdgeIdentitySet plannedBackRefs = null;
        boolean chainBroken = false;
        String chainError = null;
        try {
          out = outEdges.entryIterator();
        } catch (final Exception e) {
          chainBroken = true;
          chainError = describe(e);
        }

        while (out != null) {
          try {
            // hasNext() HOPS ONTO THE NEXT CHUNK OF THE LINKED LIST, so an unreadable chunk fails HERE, not in
            // next(). Before this guard the failure escaped the walk, the scan callback flagged the whole VERTEX
            // as corrupted and fix mode deleted it: the vertex was lost over a repairable adjacency list.
            if (!out.hasNext())
              break;
          } catch (final Exception e) {
            chainBroken = true;
            chainError = describe(e);
            break;
          }
          try {
            final Pair<RID, RID> current = out.next();
            final RID edgeRID = current.getFirst();
            final RID vertexRID = current.getSecond();

            boolean removeEntry = false;

            VertexInternal outVertex = null;

            if (edgeRID == null) {
              report.warn("outgoing edge null from vertex " + vertexIdentity);
              removeEntry = true;
              ++report.invalidLinks;
            } else if (vertexRID == null) {
              report.warn("outgoing vertex null from vertex " + vertexIdentity);
              report.corrupt(edgeRID);
              removeEntry = true;
              ++report.invalidLinks;
            } else if (RID.linkOf(edgeRID.getBucketId()) > 0) {
              // #15819: AN EDGE OF A LINKED DATABASE. NONE STARTS FROM A VERTEX OF THIS ONE
              continue;
            } else if (isStaleLightweightEntry(edgeRID)) {
              reportStaleLightweightEntry(report, edgeRID, vertexIdentity);
              removeEntry = true;
            } else if (isLightEdgeEndpointMissing(edgeRID, vertexRID)) {
              // LIGHTWEIGHT EDGE with no record to validate, whose other endpoint is gone (issue #12249). An arm of this chain
              // and not a check inside the try below: that try reads a failure as corruption of edgeRID, and a lightweight
              // RID names no record. A failed probe is an unreliable list, as in checkIncomingEdges.
              reportMissingLightEdgeEndpoint(report, edgeRID, vertexIdentity, vertexRID, missingReferences,
                  missingReferenceErrors);
              removeEntry = true;
            } else {
              try {
                if (edgeRID.getPosition() < 0) {
                  // LIGHTWEIGHT EDGE: there is no record to validate. What CAN go wrong is the same edge appearing
                  // twice - a lightweight edge is the triple (type, out, in), so two entries with the same edge-type
                  // bucket and the same destination are one edge stored twice. That state is reachable because the
                  // uniqueness check is opt-in (it is O(degree)), and it is harmless to read, but it makes
                  // traversals yield the edge twice and makes delete() need repeating.
                  //
                  // Reported, never auto-fixed. The duplicate exists in the source vertex's OUT list and in the
                  // target's IN list, which are walked in separate passes, so collapsing one side here could leave
                  // the two sides holding different counts - a worse state than the one being repaired. Removing
                  // the extra copy is a one-line application fix (delete the edge once per copy).
                  if (seenLightEdges == null)
                    seenLightEdges = new EdgeIdentitySet();

                  if (!seenLightEdges.add(new LightEdgeRID(vertex.getDatabase(), edgeRID.getBucketId(), vertexIdentity,
                      vertexRID)))
                    // Counted, not warned: warnings mean "something is wrong with this database", and a duplicate
                    // lightweight edge is a modelling advisory, not damage. It reads fine, it just yields the edge
                    // twice. Counted once per duplicated EDGE - only the OUT lists are scanned, and every edge
                    // appears in exactly one of them, so the IN side would only double the same finding.
                    ++report.duplicateLightEdges;
                  continue;
                }

                final Edge edge = asEdgeOrDanglingEntry(edgeRID);

                if (edge.getIn() == null || !edge.getIn().isValid()) {
                  report.warn("edge " + edgeRID + " has an invalid incoming link " + edge.getIn());
                  report.corrupt(edgeRID);
                  removeEntry = true;
                  ++report.invalidLinks;
                } else if (RID.linkOf(edge.getIn().getBucketId()) == 0) {
                  // #5777: the twin of the checkIncomingEdges arm, now the same code rather than a copy of it.
                  outVertex = loadEndpointVertex(edge, edgeRID, Vertex.DIRECTION.IN, report, missingReferences,
                      missingReferenceErrors);
                  if (outVertex == null)
                    removeEntry = true;
                }

                if (!edge.getOut().equals(vertexIdentity)) {
                  // CHECK ALL OUT EDGES
                  int totalEdges = 0;
                  int totalEdgesOk = 0;
                  int totalEdgesError = 0;
                  int totalEdgesErrorFromSameVertex = 0;

                  final Iterator<Pair<RID, RID>> outEdgesIterator = outEdges.entryIterator();
                  while (outEdgesIterator.hasNext()) {
                    final Pair<RID, RID> nextEntry = outEdgesIterator.next();

                    ++totalEdges;

                    final RID edgeOut = nextEntry.getFirst().asEdge(true).getOut();
                    if (edgeOut.equals(vertexIdentity))
                      ++totalEdgesOk;
                    else if (edgeOut.equals(edge.getOut()))
                      ++totalEdgesErrorFromSameVertex;
                    else
                      ++totalEdgesError;
                  }
                  report.warn("edge " + edgeRID + " has an outgoing link " + edge.getOut() + " different from expected " + vertexIdentity
                          + ". Found " + totalEdges + " edges, of which " + totalEdgesOk + " are correct, "
                          + totalEdgesErrorFromSameVertex + " are from the same vertex and " + totalEdgesError + " are different");

                  if (totalEdges == totalEdgesErrorFromSameVertex) {
                    // ORIGINAL OUT VERTEX POINTER MUST BE WRONG, CHECKING
                    final VertexInternal wrongOutVertex = (VertexInternal) edge.getOut().asVertex(false);
                    if (((VertexInternal) vertex).getOutEdgesHeadChunk().equals(wrongOutVertex.getOutEdgesHeadChunk())) {
                      // CURRENT VERTEX POINTS TO ANOTHER LINKED LIST. SEARCHING FOR ITS CORRECT LINKED LIST LATER.
                      // Mutate ONLY in fix mode: a plain check must stay read-only.
                      if (fix) {
                        reconnectOutEdges.add(vertexIdentity);
                        // #10377: THE LIST IS ANOTHER VERTEX'S, SO ITS LIGHTWEIGHT ENTRIES ARE NOT THIS ONE'S TO CARRY OVER
                        plan.foreignOutLists.add(vertexIdentity);
                      }

                      // SKIP THE REST OF THE EDGES
                      break;

                    } else {
                      report.corrupt(edgeRID);
                      removeEntry = true;
                      ++report.invalidLinks;
                    }
                  } else {
                    report.corrupt(edgeRID);
                    removeEntry = true;
                    ++report.invalidLinks;
                  }

                } else if (!edge.getIn().equals(vertexRID)) {
                  report.warn("edge " + edgeRID + " has an incoming link " + edge.getIn() + " different from expected " + vertexRID);
                  report.corrupt(edgeRID);
                  removeEntry = true;
                  ++report.invalidLinks;
                }

                if (((EdgeType) edge.getType()).isBidirectional() && outVertex != null) {
                  // CHECK THE EDGE IS CONNECTED FROM THE OTHER SIDE
                  Boolean connected = null;
                  try {
                    // See the twin in checkIncomingEdges: memoised per list rather than re-walked per edge (#6062).
                    connected = probeCache.isConnectedTo(outVertex, Vertex.DIRECTION.IN, vertexIdentity,
                        edge.getTypeName());
                  } catch (final Exception probeError) {
                    // The FAR vertex's IN list is unreadable: never blame this edge record for it (before this
                    // guard the probe failure flagged the edge as corrupted and fix mode deleted a VALID edge).
                    // Register the far vertex so its list is rebuilt from the surviving edge records instead.
                    if (reconnectInEdges.add(outVertex.getIdentity())) {
                      report.warn("vertex " + outVertex.getIdentity() + " incoming edge list is unreadable (error: "
                              + describe(probeError) + ")" + (fix ? ", rebuilding it from the surviving edge records" : ""));
                      noteUnreadableStripeDirectory(outVertex.getIdentity(), outVertex.getInEdgesHeadChunk(), report);
                    }
                  }
                  if (connected != null && !connected && !reconnectInEdges.contains(outVertex.getIdentity())) {
                    report.warn("edge " + edgeRID + " was not connected from the outgoing vertex " + edge.getIn() + " back to the vertex "
                            + vertexIdentity);
                    // PLANNED, not written - see the twin in checkIncomingEdges (issue #6136), including why the
                    // per-list de-duplication is needed now that the probe no longer sees the previous repair.
                    if (fix)
                      plannedBackRefs = planBackReference(plannedBackRefs, plan.backRefInLinks,
                          outVertex.getIdentity(), edgeRID, vertexIdentity);
                  }
                }

              } catch (final RecordNotFoundException e) {
                report.warn("edge " + edgeRID + " not found");
                report.corrupt(edgeRID);
                removeEntry = true;
                ++report.invalidLinks;
              } catch (final DanglingEdgeListEntryException e) {
                handleDanglingEdgeListEntry(report, edgeRID, e, fix);
                removeEntry = true;
              } catch (final Exception e) {
                // UNKNOWN ERROR ON LOADING - also catches a ClassCastException thrown while processing a
                // DIFFERENT RID than edgeRID (the sibling-entry rescan or the far-vertex resolution above):
                // edgeRID itself already cast fine, so this IS genuine corruption, not a dangling list entry.
                report.warn("edge " + edgeRID + " error on loading (error: " + describe(e) + ")");
                report.corrupt(edgeRID);
                removeEntry = true;
              }
            }

            if (fix && removeEntry) {
              pruneEntry(out, edgeRID, report);
              // See the twin in checkIncomingEdges: the prune deletes the edge record, so it can change any list
              // this cache holds an image of, and every image is dropped rather than guessed at (#6062).
              probeCache.clear();
              // See the twin in checkIncomingEdges: a pruned dangling entry is a repair and is counted as one.
              ++report.prunedDanglingEntries;
            }

          } catch (Exception e) {
            // UNKNOWN ERROR WHILE WALKING THE LIST: the chain is unreliable, rebuild it below
            chainBroken = true;
            chainError = describe(e);
            break;
          }
        }

        if (chainBroken) {
          report.warn("error on loading outgoing edges from vertex " + vertexIdentity + " (error: " + chainError + ")"
                  + (fix ? ", rebuilding the edge list from the surviving edge records" : ""));
          if (fix)
            reconnectOutEdges.add(vertexIdentity);
        }
      }
    }
  }

  /**
   * Nulls the vertex's head-chunk pointer for the given direction, dropping the unreadable chain so the
   * adjacency can be rebuilt from the surviving edge records by {@link #collectEdgesToReconnect}. Each edge record
   * stores its own out/in vertex RIDs, so losing the linked list does not lose a record-backed edge.
   * <p>
   * #10377: it DOES lose a LIGHTWEIGHT edge, which has no record and lives only in the two adjacency lists. So before the
   * pointer is nulled, the lightweight entries of the list are read out of every part of it that can still be read and
   * re-added after the rebuild (see {@link #salvageLightEdges}). A list that turns out to be another vertex's (the
   * "points to another linked list" arm) is not read: its entries are not this vertex's edges.
   * <p>
   * Takes a RID and re-loads: since #6136 this only ever runs AFTER the scan that decided on it, so there is no
   * live vertex object to hand it. Loaded with content - {@code modify()} copies whatever the immutable holds, so
   * a lazily-loaded one would save the properties away.
   *
   * @return false when the list was given back its head, because the entries nothing else in this database has could not be carried over.
   *     When the head cannot be given back either the error is raised, and the pass rolls the batch back with the drop of the list
   */
  private boolean resetChain(final RID vertexRID, final Vertex.DIRECTION direction, final RepairPlan plan,
      final CheckReport report) {
    final boolean out = direction == Vertex.DIRECTION.OUT;
    final PendingLinks lightLinks = new PendingLinks(database);
    final PendingLinks linkedInLinks = new PendingLinks(database);
    RID inHead = null;
    boolean dropped = false;
    try {
      final Vertex vertex = database.lookupByRID(vertexRID, true).asVertex(true);
      final boolean readInFull = !(out ? plan.foreignOutLists : plan.foreignInLists).contains(vertexRID)
          && salvageLightEdges((VertexInternal) vertex, direction, lightLinks, linkedInLinks, report);
      if (!out && !readInFull && linkedEdges != null)
        linkedEdges.incomingListLost(vertexRID);

      inHead = ((VertexInternal) vertex).getInEdgesHeadChunk();
      final MutableVertex mutable = vertex.modify();
      if (direction == Vertex.DIRECTION.OUT)
        mutable.setOutEdgesHeadChunk(null);
      else
        mutable.setInEdgesHeadChunk(null);
      mutable.save();
      dropped = true;
    } catch (final RecordNotFoundException e) {
      // The vertex is gone - another arm of this same run deleted it - so there is no chain left to drop.
    } catch (final Exception e) {
      report.warn("vertex " + vertexRID + " " + direction + " edge list could not be dropped for rebuild (error: "
          + describe(e) + ")");
    }

    boolean rebuild = true;
    if (dropped) {
      // #15819: IN THE BATCH THAT DROPS THE LIST. NOTHING ELSE IN THIS DATABASE HAS THEM, SO A CHECK STOPPED IN BETWEEN WOULD LOSE THEM
      rebuild = carryOverLinkedEdges(vertexRID, inHead, linkedInLinks, plan, report);
      if (rebuild) {
        final PendingLinks salvaged = out ? plan.salvagedOutLinks : plan.salvagedInLinks;
        for (int i = 0; i < lightLinks.size(); i++)
          salvaged.add(lightLinks.vertex(i), lightLinks.edge(i), lightLinks.other(i));
      }
    }
    commitRepairBatchIfFull();
    return rebuild;
  }

  /**
   * Links the entries of {@code links} into the incoming list of the vertex, that was just emptied. When one cannot be, the list gets
   * {@code head}, the one it had, back in the same batch: the next check finds it as this one did.
   */
  private boolean carryOverLinkedEdges(final RID vertexRID, final RID head, final PendingLinks links, final RepairPlan plan,
      final CheckReport report) {
    try {
      long carried = 0;
      for (int i = 0; i < links.size(); i++) {
        if (report.corruptedRecords.contains(vertexRID))
          break;
        graphEngine.relinkEdgeListEntry(database.lookupByRID(vertexRID, true).asVertex(true), Vertex.DIRECTION.IN, links.edge(i), links.other(i));
        ++carried;
      }
      plan.carriedOverLinkedEdges += carried;
      return true;
    } catch (final RuntimeException e) {
      report.warn("vertex " + vertexRID + " IN edge list is not rebuilt: an edge stored in a linked database could not be carried over (error: "
          + describe(e) + ")");
      final MutableVertex mutable = database.lookupByRID(vertexRID, true).asVertex(true).modify();
      mutable.setInEdgesHeadChunk(head);
      mutable.save();
      return false;
    }
  }

  /**
   * Reads the LIGHTWEIGHT entries out of the list about to be dropped, into {@code target}, for {@link #resetChain} (#10377).
   * <p>
   * Best effort by construction: the list is being dropped because it cannot be read reliably. Every chain is read on its
   * own - the single chain of the classic layout, each stripe chain of a promoted one - and a chain that fails is read up
   * to where it fails, so a lost stripe or chunk costs only the entries it held. What could not be read is reported and
   * counted in {@code unsalvageableEdgeLists}: a lightweight edge stored there has no record anywhere and is lost, and
   * the run must not read as if it had repaired everything.
   * <p>
   * An entry whose lightweight type no longer exists is not carried over: it is the stale entry the walk would have
   * pruned anyway.
   * <p>
   * #15819: so are the entries of the incoming list whose edge is stored in a linked database, into {@code linkedTarget}: the rebuild scans
   * the edge records of this database only.
   *
   * @return whether the list could be read in full
   */
  private boolean salvageLightEdges(final VertexInternal vertex, final Vertex.DIRECTION direction, final PendingLinks target,
      final PendingLinks linkedTarget, final CheckReport report) {
    final RID vertexRID = vertex.getIdentity();
    final Schema schema = database.getSchema();
    // THE FIRST FAILURE IS KEPT FOR THE WARNING: IT NAMES THE CHUNK OR STRIPE THAT COULD NOT BE READ
    final Exception firstError = graphEngine.readEdgeListEntries(vertex, direction, (edgeRID, other) -> {
      if (edgeRID != null && other != null && RID.linkOf(edgeRID.getBucketId()) > 0)
        linkedTarget.add(vertexRID, edgeRID, other);
      else if (edgeRID != null && other != null && edgeRID.getPosition() < 0 && schema.getTypeByBucketId(edgeRID.getBucketId()) != null)
        target.add(vertexRID, edgeRID, other);
    });

    if (firstError != null) {
      ++report.unsalvageableEdgeLists;
      // #10406: A BIDIRECTIONAL ONE IS REBUILT FROM ITS COPY IN THE FAR ENDPOINT'S LIST, SEE collectLightEdgeFarCopies
      report.warn("vertex " + vertexRID + " " + direction + " edge list could not be read in full before the rebuild (error: "
          + describe(firstError) + "): a lightweight edge of a unidirectional type stored in its unreadable part has no record "
          + "nor any other copy to rebuild it from and is lost");
    }
    return firstError == null;
  }

  /**
   * Plans the LIGHTWEIGHT edges of the lists being rebuilt that neither the edge records nor the readable part of the
   * dropped lists could give back (#10406). A lightweight edge of a bidirectional type is stored in both endpoints' lists,
   * so the copy in the far endpoint's list rebuilds it. The far copies come from two places:
   * <ul>
   * <li>the lists of every vertex that are not being rebuilt ({@link GraphEngine#forEachLightEdgeFarCopy});</li>
   * <li>what {@link #salvageLightEdges} carried over from the dropped lists, which that walk does not read: a copy sitting
   * in the readable part of another list being rebuilt.</li>
   * </ul>
   * Planned with multiplicity, per (vertex, direction, edge type, neighbour): a lightweight type that is not unique can
   * link the same pair more than once, and the readable part of the dropped list may already hold some of those copies.
   * The far side holds every copy that was stored, the readable part only some, so the list ends up with the larger of
   * the two counts: what the far side holds beyond what was carried over is planned here.
   * <p>
   * Costs a full adjacency walk of the side that can answer, which is why it runs in fix mode only and only when a list is
   * being rebuilt. The tallies are bounded by the lightweight edges of the lists being rebuilt, not by the graph: the walk
   * hands over only the entries that name one of those vertices.
   */
  private void collectLightEdgeFarCopies(final RepairPlan plan) {
    final Map<TransactionContext.LightEdgeEntry, LightEdgeTally> tallies = new HashMap<>();

    // WHAT THE READABLE PARTS ALREADY CARRY OVER
    tallyCarriedOver(plan.salvagedOutLinks, true, tallies);
    tallyCarriedOver(plan.salvagedInLinks, false, tallies);

    // THE FAR COPIES IN THE LISTS THAT ARE STILL THERE
    graphEngine.forEachLightEdgeFarCopy(plan.reconnectOutEdges, plan.reconnectInEdges,
        (vertex, direction, edgeRID, farVertex) -> tallyFarCopy(tallies, vertex, direction == Vertex.DIRECTION.OUT, edgeRID,
            farVertex));

    // THE FAR COPIES CARRIED OVER FROM ANOTHER LIST BEING REBUILT: AN ENTRY (edge, v) OF x's DROPPED IN LIST IS THE EDGE
    // v -> x, WHICH v's OUT LIST NEEDS AS (edge, x); ONE OF y's DROPPED OUT LIST, OF A BIDIRECTIONAL TYPE, IS y -> v FOR v's IN LIST
    final Schema schema = database.getSchema();
    for (int i = 0; i < plan.salvagedInLinks.size(); i++) {
      final RID v = plan.salvagedInLinks.other(i);
      if (plan.reconnectOutEdges.contains(v))
        tallyFarCopy(tallies, v, true, plan.salvagedInLinks.edge(i), plan.salvagedInLinks.vertex(i));
    }
    for (int i = 0; i < plan.salvagedOutLinks.size(); i++) {
      final RID v = plan.salvagedOutLinks.other(i);
      final RID edgeRID = plan.salvagedOutLinks.edge(i);
      if (plan.reconnectInEdges.contains(v) && schema.getTypeByBucketId(edgeRID.getBucketId()) instanceof EdgeType type
          && type.isBidirectional())
        tallyFarCopy(tallies, v, false, edgeRID, plan.salvagedOutLinks.vertex(i));
    }

    for (final Map.Entry<TransactionContext.LightEdgeEntry, LightEdgeTally> e : tallies.entrySet()) {
      final LightEdgeTally tally = e.getValue();
      final TransactionContext.LightEdgeEntry entry = e.getKey();
      final PendingLinks target = entry.out() ? plan.recoveredOutLinks : plan.recoveredInLinks;
      for (int i = tally.carriedOver; i < tally.farCopies; i++)
        target.add(entry.vertex(), tally.edgeRID, entry.neighbour());
    }
  }

  private static void tallyCarriedOver(final PendingLinks carriedOver, final boolean out,
      final Map<TransactionContext.LightEdgeEntry, LightEdgeTally> tallies) {
    for (int i = 0; i < carriedOver.size(); i++) {
      final RID edgeRID = carriedOver.edge(i);
      tallies.computeIfAbsent(
          new TransactionContext.LightEdgeEntry(carriedOver.vertex(i), out, edgeRID.getBucketId(), carriedOver.other(i)),
          k -> new LightEdgeTally(edgeRID)).carriedOver++;
    }
  }

  private static void tallyFarCopy(final Map<TransactionContext.LightEdgeEntry, LightEdgeTally> tallies, final RID vertex,
      final boolean out, final RID edgeRID, final RID farVertex) {
    tallies.computeIfAbsent(new TransactionContext.LightEdgeEntry(vertex, out, edgeRID.getBucketId(), farVertex),
        k -> new LightEdgeTally(edgeRID)).farCopies++;
  }

  /** How many copies of one lightweight (vertex, direction, type, neighbour) each source holds, see {@link #collectLightEdgeFarCopies}. */
  private static final class LightEdgeTally {
    final RID edgeRID;
    int       carriedOver;
    int       farCopies;

    LightEdgeTally(final RID edgeRID) {
      this.edgeRID = edgeRID;
    }
  }

  public Map<String, Object> checkEdges(final String typeName, final boolean fix, final int verboseLevel) {
    return checkEdges(typeName, fix, verboseLevel, Integer.MAX_VALUE, Integer.MAX_VALUE);
  }

  public Map<String, Object> checkEdges(final String typeName, final boolean fix, final int verboseLevel,
      final int maxWarnings, final int maxCorrupted) {
    return checkEdges(typeName, null, fix, verboseLevel, maxWarnings, maxCorrupted);
  }

  public Map<String, Object> checkEdges(final String typeName, final Collection<RID> scopedRecords,
      final boolean fix, final int verboseLevel, final int maxWarnings, final int maxCorrupted) {
    return checkEdges(typeName, scopedRecords, fix, false, verboseLevel, maxWarnings, maxCorrupted);
  }

  /**
   * #5680: same check restricted to {@code scopedRecords} when it is non-null - the {@code CHECK DATABASE RECORD}
   * scope. Per-edge work is identical; only the enumeration changes, from two passes over every bucket of the
   * type to a lookup per listed RID.
   * <p>
   * #6090 - THE BACK-REFERENCE PROBE IS DIRECTION-AWARE, and what it finds is now reported rather than folded into
   * one opaque number. The scan already visited every edge record and already asked both endpoints whether their
   * adjacency list names it; both answers were thrown away into {@code missingReferenceBack}, a counter that
   * cannot be read because a healthy UNIDIRECTIONAL edge is legitimately absent from its target's IN list and
   * bumps it by 1, while a genuinely orphaned bidirectional edge bumps it by 2.
   * <p>
   * Which side is allowed to hold no reference is a property of the EDGE TYPE:
   * <ul>
   *   <li>the OUT vertex's OUT list must name the edge, for every edge type there is - an edge absent from it is
   *   unreachable by an outgoing traversal, which is a defect in all cases;</li>
   *   <li>the IN vertex's IN list must name it only when the type is BIDIRECTIONAL. For a unidirectional type the
   *   absence is the design.</li>
   * </ul>
   * An edge neither side names is an ORPHAN EDGE RECORD: {@code countType()} counts it, no traversal reaches it.
   * That is the finding {@code unreachableEdgeRecords} counts and {@code unreachableEdgeRecordsFound} names.
   * <p>
   * {@code missingReferenceBack} is deliberately UNCHANGED - still one bump per side that holds no reference,
   * still both probes run - so anything parsing today's result keeps reading the same number. The new keys are
   * additive.
   * <p>
   * CONSERVATIVE BY CONSTRUCTION, because {@code deleteOrphans} turns the finding into a deletion: an edge is
   * called unreachable only when BOTH probes positively established the absence. A far endpoint that could not be
   * loaded, or whose list could not be walked, leaves the edge unclassified - the first is already reported as a
   * dangling link, and the second is left to {@code checkVertices}, which runs after this pass and rebuilds the
   * chain from the surviving edge records. Neither may be answered by deleting the record that repair reads from.
   *
   * @param deleteOrphans when true (and {@code fix} is on), an edge record no adjacency list references is flagged
   *                      corrupted and removed by the repair loop below, which also puts its bucket into the
   *                      caller's {@code affectedBuckets} so the indexes on it are rebuilt. NEVER implied by
   *                      {@code fix}: see {@code CheckDatabaseStatement} for why it is its own clause
   */
  public Map<String, Object> checkEdges(final String typeName, final Collection<RID> scopedRecords,
      final boolean fix, final boolean deleteOrphans, final int verboseLevel, final int maxWarnings,
      final int maxCorrupted) {
    final AtomicLong autoFix = new AtomicLong();
    final AtomicLong missingReferenceBack = new AtomicLong();
    // The three #6090 counters below, and the two above, are AtomicLong for CAPTURE, not for concurrency. This
    // scan is strictly single-threaded - CheckReport says so on its own plain-long fields, and the sets beside
    // these are not thread-safe either - but they are incremented from inside the checkEndpoints lambda, and a
    // local a lambda mutates has to be a mutable box. CheckReport could drop its atomics precisely because they
    // became FIELDS of an object; these are locals of the method, so a box is what there is. Do not read them as
    // a claim that anything here runs in parallel.
    /** #6090: edge records reachable from NO adjacency list - the orphan count. Exact, never capped. */
    final AtomicLong unreachableEdgeRecords = new AtomicLong();
    /** #6090: edges absent from their OUT vertex's OUT list. A defect for every edge type. */
    final AtomicLong edgesMissingOutReference = new AtomicLong();
    /** #6090: BIDIRECTIONAL edges absent from their IN vertex's IN list. Not a defect for a unidirectional type. */
    final AtomicLong edgesMissingInReference = new AtomicLong();
    /**
     * #6090: the RIDs behind {@code unreachableEdgeRecords}, so an operator can answer "which ones?" without
     * re-deriving them from a full traversal. Bounded by the same cap as the corrupted set - the count beside it
     * stays exact.
     */
    final Set<RID> unreachableEdgeRecordsFound = new LinkedHashSet<>();
    // CheckReport keeps corruptedRecords as a Set (matching checkVertices) so the same RID flagged on both sides of
    // an edge is recorded once, and totalCorrupted - which counts only genuinely new entries, see
    // CollectionUtils.addBounded - stays aligned with its size.
    final CheckReport report = new CheckReport(maxWarnings, maxCorrupted, verboseLevel);
    final Map<RID, Long> missingReferences = new HashMap<>();
    final Map<RID, String> missingReferenceErrors = new HashMap<>();
    // Vertices whose edge LIST failed to walk during the back-reference probe: warned once each (a broken
    // super-node chain is referenced by millions of edges), never flagged corrupted - see the probe guards.
    final Set<RID> unreadableListVertices = new HashSet<>();
    /** Records this run actually removed, surfaced as {@code deletedRecordsAfterFix}. */
    final Set<RID> deletedRecords = new LinkedHashSet<>();
    /**
     * Answers "does this endpoint's list name the edge?" without re-walking the same list once per incident edge
     * (issue #6062). Safe for the whole scan: this pass writes nothing while it scans - the deletes happen in the
     * repair loop below, after the cache is dropped.
     */
    final AdjacencyProbeCache probeCache = new AdjacencyProbeCache(graphEngine, adjacencyCacheEntries);
    /**
     * #10741: under a plain {@code FIX}, the adjacency entries that make every ORPHAN EDGE RECORD reachable again - its
     * OUT vertex's OUT list and, for a bidirectional type, its IN vertex's IN list. Applied after the scan, like every
     * other repair of this checker. Null when nothing is relinked: no {@code FIX}, or {@code DELETE ORPHANS} asked for
     * the records to go.
     */
    final PendingLinks orphanOutLinks = fix && !deleteOrphans ? new PendingLinks(database) : null;
    final PendingLinks orphanInLinks = fix && !deleteOrphans ? new PendingLinks(database) : null;
    // BOUNDED: AN INTERRUPTED BULK LOAD CAN LEAVE TENS OF MILLIONS OF ORPHANS, AND THE PLAN COSTS UP TO 72 BYTES EACH. ONE RUN
    // RELINKS AT MOST THIS MANY; THE REST STAY ORPHANS, REPORTED, FOR THE NEXT FIX, WHICH FINDS ONLY THEM
    final long orphanRelinkBudget = orphanRelinkBudget();
    final AtomicLong orphansLeftForTheNextRun = new AtomicLong();
    long relinkedOrphanEdgeRecords = 0;
    long relinkedOrphanEntries = 0;

    final Map<String, Object> stats = new HashMap<>();

    beginPass();
    boolean completed = false;

    try {
      // The endpoint check of ONE edge: shared by the type-wide scan and the RECORD-scoped enumeration.
      final Consumer<Record> checkEndpoints = record -> {
        progressTick();
        final RID edgeRID = record.getIdentity();

        try {
          final Edge edge = record.asEdge(true);

          if (edge == null) {
            report.warn("edge " + edgeRID + " cannot be loaded");
            report.corrupt(edgeRID);

          } else if (edge.getIn() == null || !edge.getIn().isValid()) {
            report.warn("edge " + edgeRID + " has an invalid incoming link " + edge.getIn());
            report.corrupt(edgeRID);
            ++report.invalidLinks;

          } else if (edge.getOut() == null || !edge.getOut().isValid()) {
            report.warn("edge " + edgeRID + " has an invalid outgoing link " + edge.getOut());
            report.corrupt(edgeRID);
            ++report.invalidLinks;

          } else {
            // #6090: the two probes below record WHAT THEY ESTABLISHED, not just that something was missing.
            // "Probed" means the far vertex loaded and its list was walked to a conclusion; only then may the
            // absence be believed. See the class-level note on why that distinction is load-bearing here.
            boolean outProbed = false;
            boolean outUnreferenced = false;
            boolean inProbed = false;
            boolean inUnreferenced = false;

            // #5777: BOTH endpoints go through the same arm, so the two sides cannot report the same finding
            // differently again. This one used to flag the missing IN vertex corrupted where the OUT arm below
            // flagged only the edge - see loadEndpointVertex for which of the two was right and why.
            // A vertex of a linked database (issue #15819) is compared apart: that database may be unavailable, and a fix must not
            // delete the edges into it for that
            final boolean linkedDestination = RID.linkOf(edge.getIn().getBucketId()) > 0;
            if (linkedDestination && linkedEdges != null)
              linkedEdges.edge(edge);
            final VertexInternal inVertex = linkedDestination ? null :
                loadEndpointVertex(edge, edgeRID, Vertex.DIRECTION.IN, report, missingReferences, missingReferenceErrors);

            if (inVertex != null)
              try {
                // Memoised per list (#6062). A vertex with no IN list at all answers false, exactly as the
                // inEdges == null arm this replaces did, and an unreadable one still throws into the guard below.
                final boolean referenced = probeCache.containsEdge(inVertex, Vertex.DIRECTION.IN, edgeRID);
                inProbed = true;
                if (!referenced) {
                  // LEGITIMATE FOR A UNIDIRECTIONAL EDGE TYPE, a defect for a bidirectional one - which is why the
                  // raw counter below cannot be read as a defect count and #6090 added ones that can. Bumped here
                  // unconditionally, exactly as before, so its published meaning does not shift under existing
                  // readers; the classification happens once both sides have answered.
                  missingReferenceBack.incrementAndGet();
                  inUnreferenced = true;
                }
              } catch (final Exception e) {
                // The vertex record is FINE but its edge LIST is unreadable: neither the edge nor the vertex is
                // at fault, so NOTHING is flagged corrupted here (before this guard the vertex was deleted by
                // fix mode over its broken chain). checkVertices runs after this phase and rebuilds the list
                // from the surviving edge records.
                if (unreadableListVertices.add(inVertex.getIdentity())) {
                  report.warn("vertex " + inVertex.getIdentity() + " incoming edge list is unreadable (error: " + describe(e)
                          + "), left to the vertex check to rebuild");
                  noteUnreadableStripeDirectory(inVertex.getIdentity(), inVertex.getInEdgesHeadChunk(), report);
                }
              }

            final VertexInternal outVertex = loadEndpointVertex(edge, edgeRID, Vertex.DIRECTION.OUT, report,
                missingReferences, missingReferenceErrors);

            if (outVertex != null)
              try {
                // See the incoming side: memoised per list rather than re-walked per edge (#6062).
                final boolean referenced = probeCache.containsEdge(outVertex, Vertex.DIRECTION.OUT, edgeRID);
                outProbed = true;
                if (!referenced) {
                  // ALWAYS A DEFECT, for every edge type: no outgoing traversal can reach the record. Same
                  // unconditional bump of the legacy counter as the incoming side, for the same reason.
                  missingReferenceBack.incrementAndGet();
                  outUnreferenced = true;
                }
              } catch (final Exception e) {
                // Same as the incoming side: an unreadable LIST is not a corrupted edge or vertex.
                if (unreadableListVertices.add(outVertex.getIdentity())) {
                  report.warn("vertex " + outVertex.getIdentity() + " outgoing edge list is unreadable (error: " + describe(e)
                          + "), left to the vertex check to rebuild");
                  noteUnreadableStripeDirectory(outVertex.getIdentity(), outVertex.getOutEdgesHeadChunk(), report);
                }
              }

            // #6090: classify what the two probes established, and report it.
            if (outProbed && outUnreferenced) {
              edgesMissingOutReference.incrementAndGet();

              // UNREACHABLE means BOTH lists were walked and neither names the record - required even for a
              // unidirectional type, whose IN list is not expected to name the edge at all. NOT because the flag
              // can be flipped under us: LocalEdgeType.bidirectional is final, unlike lightweight/unique, so
              // ALTER TYPE cannot change it. It is because "no list references this record" is the claim the
              // deletion rests on, and only a walk can establish it - a type dropped and recreated over the same
              // data, or an entry an older build left in an IN list, both make the record reachable while the
              // schema says it should not be. Costs one probe that already ran for missingReferenceBack anyway.
              if (inProbed && inUnreferenced) {
                unreachableEdgeRecords.incrementAndGet();
                CollectionUtils.addBounded(unreachableEdgeRecordsFound, maxCorrupted, edgeRID);
                report.warn("edge " + edgeRID + " is an ORPHAN RECORD: the outgoing vertex " + edge.getOut()
                    + " does not reference it from its OUT list" + (isBidirectional(edge) ?
                    " and neither does the incoming vertex " + edge.getIn() + " from its IN list" :
                    ", and the type is unidirectional so the incoming vertex " + edge.getIn() + " holds no reference "
                        + "either") + ", so no traversal reaches it"
                    + (!fix ?
                    " (run CHECK DATABASE FIX to relink it, or CHECK DATABASE FIX DELETE ORPHANS to remove it)" :
                    deleteOrphans ? ", removing it" :
                        orphanOutLinks.size() < orphanRelinkBudget ? ", relinking it" : ", left for the next CHECK DATABASE FIX"));
                if (fix && deleteOrphans)
                  // Flagged corrupted ONLY under the explicit opt-in: that is what hands the RID to the repair
                  // loop below AND puts its bucket into the caller's affectedBuckets, so the raw bucket delete
                  // used there does not leave the edge type's indexes pointing at a record that is gone.
                  report.corrupt(edgeRID);
                else if (fix && orphanOutLinks.size() >= orphanRelinkBudget)
                  orphansLeftForTheNextRun.incrementAndGet();
                else if (fix) {
                  // #10741: THE RECORD NAMES BOTH ENDPOINTS, AND BOTH ARE LIVE VERTICES WHOSE LISTS WERE WALKED, SO
                  // LINKING IT BACK LOSES NOTHING: IT ONLY MAKES TRAVERSAL AGREE WITH countType() AND A SCAN OF THE
                  // TYPE, WHICH ALREADY RETURN IT. WHETHER IT IS WHAT A KILLED GraphBatch COMMITTED BEFORE close() LINKED
                  // IT, OR AN EDGE OF A VERTEX THAT LOST ITS HEAD-CHUNK POINTER, THE RECORD IS THE ADJACENCY
                  orphanOutLinks.add(outVertex.getIdentity(), edgeRID, inVertex.getIdentity());
                  if (isBidirectional(edge))
                    orphanInLinks.add(inVertex.getIdentity(), edgeRID, outVertex.getIdentity());
                }
              } else
                // DELIBERATELY NOT SUPPRESSED for an edge the endpoint checks above already flagged corrupted (a
                // dangling link whose OUT list happens not to name it either): the two findings are different -
                // "its target is gone" and "its source does not list it" - and the second is what tells an
                // operator the adjacency is damaged too, rather than only the far end. Reachable only when both
                // hold, so it is not a warning per dangling edge.
                report.warn("edge " + edgeRID + " is not referenced back by its outgoing vertex " + edge.getOut()
                    + ": it is missing from that vertex's OUT list");
            }

            // A bidirectional edge absent from its target's IN list is a defect even when the OUT side is intact -
            // an incoming traversal misses it. Reported apart from the orphan case, which already named both sides.
            if (inProbed && inUnreferenced && isBidirectional(edge)) {
              edgesMissingInReference.incrementAndGet();
              if (!(outProbed && outUnreferenced))
                report.warn("edge " + edgeRID + " is not referenced back by its incoming vertex " + edge.getIn()
                    + ": it is missing from that vertex's IN list");
            }
          }

        } catch (final Throwable e) {
          report.warn("edge " + record.getIdentity() + " cannot be loaded (error: " + describe(e) + ")");
          report.corrupt(edgeRID);
        }
      };

      if (scopedRecords != null) {
        progressBegin(progressStepName, scopedRecords.size());

        for (final RID rid : scopedRecords) {
          try {
            checkEndpoints.accept(database.lookupByRID(rid, true));
          } catch (final RecordNotFoundException e) {
            // See the vertex arm: a missing RID is reported, never flagged corrupted, so FIX does not rebuild
            // this bucket's indexes over what is usually just a stale or mistyped RID.
            progressTick();
            report.warn("edge " + rid + " does not exist");
          } catch (final Exception e) {
            // See the vertex arm, including what that guard does and does not cover.
            progressTick();
            report.warn("edge " + rid + " cannot be loaded (error: " + describe(e) + ")");
            report.corrupt(rid);
          }
        }
      } else {
        // ONE FULL PASS OVER THE TYPE (#5773): progress total is the record count. See checkVertices for why the
        // record-type scan that used to precede this detected nothing the endpoint pass misses.
        progressBegin(progressStepName, database.countType(typeName, false));

        database.scanType(typeName, false, record -> {
          checkEndpoints.accept(record);
          return true;
        }, (rid, exception) -> {
          progressTick();
          report.warn("edge " + rid + " cannot be loaded (error: " + describe(exception) + ")");
          report.corrupt(rid);
          return true;
        });
      }

      progressComplete();

      // NOTHING PROBES AFTER THIS POINT and the repair loop deletes records: drop the images (#6062).
      probeCache.clear();

      if (fix) {
        if (orphanOutLinks != null) {
          // #10741: BEFORE THE DELETES, WHICH NEVER TOUCH THESE RECORDS (NOT FLAGGED CORRUPTED WITHOUT DELETE ORPHANS);
          // applyPendingLinks SKIPS AN EDGE ANOTHER FINDING FLAGGED, SO NO ENTRY IS BUILT TO A RECORD ABOUT TO GO
          relinkedOrphanEdgeRecords = applyPendingLinks(orphanOutLinks, Vertex.DIRECTION.OUT, null, report);
          relinkedOrphanEntries = relinkedOrphanEdgeRecords + applyPendingLinks(orphanInLinks, Vertex.DIRECTION.IN, null, report);
          if (relinkedOrphanEdgeRecords > 0)
            report.warn("relinked " + relinkedOrphanEdgeRecords + " orphan edge records to their vertices");
          if (orphansLeftForTheNextRun.get() > 0)
            report.warn(orphansLeftForTheNextRun.get() + " more orphan edge records were left for the next run, to bound the "
                + "memory of this one: run CHECK DATABASE FIX again to relink them");
        }

        for (final RID rid : report.corruptedRecords) {
          if (rid == null)
            continue;

          try {
            deleteCorruptedRecord(rid);
            // Counted AFTER the delete returns, not before it is attempted (issue #6128). autoFix is what an
            // operator reads to decide whether a run did anything, so it must not include a repair that failed -
            // and the failure here is routine rather than exotic. It used to be so by construction: a dangling
            // edge flagged its ABSENT endpoint alongside itself, whose delete could never succeed, so one
            // dangling edge reported two repairs. #5777 stopped flagging an endpoint that is merely not there,
            // and what remains is the ordinary race - the record this pass read and flagged is gone by the time
            // the repair loop reaches it.
            autoFix.incrementAndGet();
            // Reported, not only counted: an operator reads deletedRecordsAfterFix to learn WHICH records a repair
            // removed, and until this arm populated it the answer depended on which pass happened to do the delete -
            // a broken-chain record was listed (LocalBucket.check removed it) and every other corrupt record was not.
            // Bounded by the same cap as report.corruptedRecords, which this iterates.
            deletedRecords.add(rid);
          } catch (final RecordNotFoundException e) {
            // IGNORE IT
          } catch (final Throwable e) {
            report.warn("Cannot fix the record " + rid + ": error on delete (error: " + e.getMessage() + ")");
          }
          commitRepairBatchIfFull();
        }
      }

      if (verboseLevel > 0)
        for (final String warning : report.warnings)
          LogManager.instance().log(this, Level.WARNING, "- " + warning);

      completed = true;

    } finally {
      // Same sum as the vertex arm, and prunedDanglingEntries is structurally ZERO here: pruning happens in
      // checkIncomingEdges/checkOutgoingEdges, which only checkVertices calls. Kept rather than simplified to
      // autoFix.get() so the two arms report autoFix identically, and so an edge arm that one day does prune -
      // #5777 changed exactly this arm's handling of endpoints - cannot silently stop counting it. Do not read
      // it as evidence that this arm prunes today. reconnectedEdges counts the adjacency entries this arm re-linked,
      // which are those of the orphan edge records a plain FIX relinks (#10741).
      putRepairCounters(stats, autoFix.get(), report.prunedDanglingEntries, relinkedOrphanEntries);
      // #10741: the RECORDS behind those entries - one per orphan relinked, whatever its direction - the number to read
      // against unreachableEdgeRecords
      stats.put("relinkedOrphanEdgeRecords", relinkedOrphanEdgeRecords);
      stats.put("orphanEdgeRecordsLeftToRelink", orphansLeftForTheNextRun.get());
      putProbeCounters(stats, probeCache);
      stats.put("deletedRecordsAfterFix", deletedRecords);
      stats.put("corruptedRecords", report.corruptedRecords);
      stats.put("unreadableStripeDirectories", report.unreadableStripeDirectories);
      stats.put("invalidLinks", report.invalidLinks);
      stats.put("missingReferenceBack", missingReferenceBack.get());
      // #6090: the readable form of the counter above - see the method Javadoc for what each one means.
      stats.put("unreachableEdgeRecords", unreachableEdgeRecords.get());
      stats.put("edgesMissingOutReference", edgesMissingOutReference.get());
      stats.put("edgesMissingInReference", edgesMissingInReference.get());
      stats.put("unreachableEdgeRecordsFound", unreachableEdgeRecordsFound);
      stats.put("warnings", report.warnings);
      stats.put("totalWarnings", report.totalWarnings);
      stats.put("totalCorruptedRecords", report.totalCorrupted);
      stats.put("missingReferences", missingReferences);
      stats.put("missingReferenceErrors", missingReferenceErrors);
      finishPass(completed);
    }

    return stats;
  }

  /**
   * How many orphan edge records one {@code FIX} run relinks (#10741): what a tenth of the heap holds at the 72 bytes a
   * bidirectional orphan takes in the plan, and never less than 100,000.
   */
  static long orphanRelinkBudget() {
    final long forTesting = orphanRelinkBudgetForTesting;
    if (forTesting > 0)
      return forTesting;
    return Math.max(100_000L, Runtime.getRuntime().maxMemory() / 10 / 72);
  }

  /**
   * Publishes what a repair run did: the {@code autoFix} total both arms have always reported, plus the per-kind
   * breakdown behind it (issue #6136, item 3).
   * <p>
   * {@code autoFix} keeps its meaning for every existing reader - it is the count of repair ACTIONS, records
   * removed plus dangling adjacency entries pruned - and the breakdown says which arms it decomposes into.
   * {@code reconnectedEdges} is deliberately OUTSIDE that sum: a rebuilt chain has never contributed to
   * {@code autoFix}, and folding it in would change every number a current run reports.
   * <p>
   * One helper rather than the same four lines in both arms, so a reader never has to check whether they still
   * agree - the drift the {@code #5777} comment in {@code checkEdges} is guarding against from the other side.
   */
  private static void putRepairCounters(final Map<String, Object> stats, final long removedRecords,
      final long prunedDanglingEntries, final long reconnectedEdges) {
    stats.put("autoFix", removedRecords + prunedDanglingEntries);
    stats.put("removedRecords", removedRecords);
    stats.put("prunedDanglingEntries", prunedDanglingEntries);
    stats.put("reconnectedEdges", reconnectedEdges);
  }

  /**
   * Whether the edge's own type stores a back-reference in the target vertex's IN list (issue #6090).
   * <p>
   * Read from the RECORD's type rather than from the {@code typeName} the scan was given: the {@code RECORD} scope
   * hands this method edges of several types in one call, and a per-record answer is free anyway - {@code getType()}
   * is a field read on the materialised document, not a schema lookup.
   * <p>
   * Defaults to TRUE for anything that is not an {@link EdgeType}, which is the conservative direction: a
   * bidirectional type is the one whose IN list is expected to name the edge, so an unexpected type shape produces
   * a reported defect rather than a silently accepted absence.
   */
  private static boolean isBidirectional(final Edge edge) {
    return !(edge.getType() instanceof EdgeType edgeType) || edgeType.isBidirectional();
  }

  /**
   * Loads ONE endpoint vertex of {@code edge} and reports what happened. The single arm every endpoint probe in
   * this class goes through - the two in {@code checkEdges}, and the far-endpoint probe of
   * {@code checkIncomingEdges}/{@code checkOutgoingEdges} (issue #5777).
   * <p>
   * IT EXISTS BECAUSE THE FOUR COPIES DIVERGED. They were the same fifteen lines with the direction swapped, and
   * one of them - {@code checkEdges}' incoming side - additionally flagged the MISSING VERTEX corrupted where its
   * outgoing twin flagged only the edge. Nothing distinguished the two cases: an edge dangling on its IN side and
   * an edge dangling on its OUT side are the same finding and the same repair, and the unknown-error arms beside
   * them were symmetric in the opposite direction, which is what a copy-paste divergence looks like rather than a
   * decision. One arm cannot drift from itself.
   * <p>
   * THE POLICY IT SETTLES, and why the outgoing side was the right one:
   * <ul>
   *   <li>NOT FOUND ({@link RecordNotFoundException}) - the edge is flagged, the endpoint is NOT. A RID that
   *   simply is not there is not corruption, and the difference is expensive: a record flagged corrupted puts its
   *   BUCKET into {@code affectedBuckets}, and {@code CHECK DATABASE ... FIX} then drops and rebuilds every index
   *   on that bucket - a full bucket scan per index. Flagging the absent endpoint therefore had a dangling-edge
   *   sweep after a bulk delete rebuild the indexes of every vertex bucket the deleted vertices lived in, and
   *   bought nothing for it: the repair loop's {@code deleteRecord} on a RID that is not there raises
   *   {@link RecordNotFoundException} and is ignored, so no repair was ever performed on the strength of the
   *   flag. It is the same rule the {@code RECORD} scope already applies to a hand-typed RID that does not
   *   resolve, and the same rule #5680/#5764 settled. Nothing else consumes {@code corruptedRecords}: it becomes
   *   {@code affectedBuckets} in {@code DatabaseChecker.check()} and the delete list here, and neither wants a
   *   phantom. The operator still learns about the missing vertex through {@code trackMissingReference}, which is
   *   the mechanism built for it and which collapses "one missing supernode" into a single line naming the
   *   reference count instead of one line per incident edge.</li>
   *   <li>UNLOADABLE (anything else) - BOTH are flagged. Here the record IS there and could not be read, which is
   *   corruption by the same definition, and rebuilding the indexes on its bucket is exactly what a corrupt record
   *   in that bucket calls for.</li>
   * </ul>
   * {@code invalidLinks} keeps the split it already had - counted for a not-found endpoint, not for an unloadable
   * one - because that number is published and this change is about what gets REPAIRED, not about renumbering
   * what gets reported.
   * <p>
   * The {@link VertexInternal} cast sits INSIDE the guard, as two of the four copies already had it: a record in a
   * vertex bucket that does not materialise as one is a load failure, and letting the {@link ClassCastException}
   * out to be caught further away as something else would describe it worse.
   *
   * @param direction {@link Vertex.DIRECTION#IN} or {@link Vertex.DIRECTION#OUT}, naming which endpoint to load.
   *                  {@link Vertex.DIRECTION#BOTH} is rejected rather than folded into one of them: an edge has one
   *                  endpoint per direction, so "both" names no single record to return and a caller that passes it
   *                  has a bug that silently reading the OUT side would hide
   *
   * @return the endpoint vertex, or {@code null} when it could not be loaded - the caller decides what that means
   * for the adjacency entry it is walking, which is the only thing that legitimately differs between the two
   * families of caller (the list walkers prune the entry, the edge scan has no entry to prune)
   */
  private static VertexInternal loadEndpointVertex(final Edge edge, final RID edgeRID, final Vertex.DIRECTION direction,
      final CheckReport report, final Map<RID, Long> missingReferences, final Map<RID, String> missingReferenceErrors) {
    // Every constant spelled out and NO default: the switch is visibly exhaustive, and a constant added to
    // DIRECTION one day fails to compile here instead of being swallowed into a catch-all arm.
    final boolean incoming = switch (direction) {
      case IN -> true;
      case OUT -> false;
      case BOTH -> throw new IllegalArgumentException(
          "Cannot load a single endpoint of edge " + edgeRID + " for direction " + direction);
    };
    final RID endpoint = incoming ? edge.getIn() : edge.getOut();
    final String side = incoming ? "incoming" : "outgoing";

    try {
      return (VertexInternal) (incoming ? edge.getInVertex() : edge.getOutVertex()).asVertex(true);
    } catch (final RecordNotFoundException e) {
      report.warn("edge " + edgeRID + " points to the " + side + " vertex " + endpoint + " that is not found (deleted?)");
      trackMissingReference(missingReferences, missingReferenceErrors, report.maxWarnings, endpoint, describe(e));
      report.corrupt(edgeRID);
      ++report.invalidLinks;
    } catch (final Exception e) {
      // UNKNOWN ERROR ON LOADING
      report.warn("edge " + edgeRID + " points to the " + side + " vertex " + endpoint + " which cannot be loaded (error: "
              + describe(e) + ")");
      trackMissingReference(missingReferences, missingReferenceErrors, report.maxWarnings, endpoint, describe(e));
      report.corrupt(edgeRID);
      report.corrupt(endpoint);
    }
    return null;
  }

  /**
   * Returns the exception message, or the exception's simple class name when the message is {@code null} (e.g. a
   * {@link NullPointerException}). Without this, CHECK DATABASE prints an undiagnosable "error: null" for any failure
   * whose exception carries no message, which makes triaging a corrupted/diverged replica impossible.
   */
  static String describe(final Throwable e) {
    final String msg = e.getMessage();
    return msg != null ? msg : e.getClass().getSimpleName();
  }

  /**
   * Records that {@code target} (a vertex an edge points to) could not be loaded, accumulating a per-target reference
   * count instead of emitting one line per dangling edge. A single missing supernode can be referenced by millions of
   * edges; this collapses that fan-out into "vertex X could not be loaded, referenced by N edge(s)". The distinct-target
   * set is bounded by {@code maxTracked} to keep memory in check (counts for already-tracked targets keep incrementing).
   * <p>
   * "MISSING" IS THE COMMON CASE, NOT THE ONLY ONE. {@link #loadEndpointVertex} calls this for BOTH of its failure
   * arms, so an entry can also be a target that is right there and could not be DECODED. The distinction is not lost -
   * {@code missingReferenceErrors} carries the exception text per target, and only the absent ones leave the target
   * unflagged - but a consumer reading {@code missingReferences} alone must not take the key to mean "this record no
   * longer exists". Longstanding behaviour, spelled out here rather than changed: the map is the operator's
   * "which far records did edges fail to reach", and both shapes belong in it.
   */
  private static void trackMissingReference(final Map<RID, Long> missingReferences, final Map<RID, String> missingReferenceErrors,
      final int maxTracked, final RID target, final String error) {
    if (target == null)
      return;
    if (missingReferences.containsKey(target))
      missingReferences.merge(target, 1L, Long::sum);
    else if (missingReferences.size() < maxTracked) {
      missingReferences.put(target, 1L);
      missingReferenceErrors.put(target, error);
    }
  }

  /**
   * The repairs a vertex scan DECIDED on but deliberately did not perform, so that every write leaves the scan and
   * lands in a loop {@link #commitRepairBatchIfFull()} can bound (issue #6136, item 2).
   * <p>
   * Before this, the two checks wrote from inside the {@code scanType} callback - one vertex record per
   * {@link #resetChain} and one adjacency entry per edge "not connected from the other side" - and nothing could
   * commit under them, because {@code LocalDatabase.scanType} holds the database read lock and the chunk iterator
   * being walked would not survive a commit. A database with a very large number of edges in that state therefore
   * still accumulated one oversized transaction and hit the {@code ReplicatedEntryTooLargeException} that #6131
   * removed everywhere else.
   * <p>
   * The two RID sets were already here doing half of this: EVERY {@code resetChain} call site also registered its
   * vertex in one of them, so the set of lists to rebuild IS the set of chains to reset, and deferring the reset
   * costs no extra memory at all. Only the back-reference fix-up needed an accumulator, and it is a
   * {@link PendingLinks} rather than a collection of records for the reason stated there.
   */
  private static final class RepairPlan {
    /** Vertices whose OUT list must be dropped and rebuilt from the surviving edge records. */
    final Set<RID>     reconnectOutEdges = new HashSet<>();
    /** Vertices whose IN list must be dropped and rebuilt from the surviving edge records. */
    final Set<RID>     reconnectInEdges  = new HashSet<>();
    /** OUT-list entries rebuilt from the surviving edge records, for the vertices in {@link #reconnectOutEdges}. */
    final PendingLinks rebuiltOutLinks;
    /** IN-list entries rebuilt from the surviving edge records, for the vertices in {@link #reconnectInEdges}. */
    final PendingLinks rebuiltInLinks;
    /**
     * Back-references the OUT list of an otherwise healthy far vertex was missing. Kept apart from the rebuilt
     * links rather than merged into them, even though the write is identical, because the two are reported
     * separately: "reconnected N outgoing edges" has always meant "a broken chain was rebuilt from N edge records"
     * and folding a different repair into that number would change what an existing report says.
     */
    final PendingLinks backRefOutLinks;
    /** Back-references the IN list of an otherwise healthy far vertex was missing. */
    final PendingLinks backRefInLinks;
    /**
     * #10377: LIGHTWEIGHT edges read out of the OUT lists about to be dropped. They have no record, so the rebuild from
     * the edge records cannot bring them back; these are re-added beside it instead.
     */
    final PendingLinks salvagedOutLinks;
    /** #10377: LIGHTWEIGHT edges read out of the IN lists about to be dropped. */
    final PendingLinks salvagedInLinks;
    /** The entries of the dropped incoming lists whose edge is stored in a linked database (#15819) */
    /** #15819: edges of linked databases carried over from a dropped list, written back as it is dropped. */
    long               carriedOverLinkedEdges;
    /**
     * #10406: LIGHTWEIGHT edges of the dropped OUT lists that the readable part could not carry over, rebuilt from their
     * copies in the far endpoints' IN lists.
     */
    final PendingLinks recoveredOutLinks;
    /** #10406: the IN counterpart of {@link #recoveredOutLinks}, rebuilt from the far endpoints' OUT lists. */
    final PendingLinks recoveredInLinks;
    /**
     * #10377: vertices in {@link #reconnectOutEdges} because their head pointer names ANOTHER vertex's list. The entries of
     * that list are not theirs, so none is carried over.
     */
    final Set<RID>     foreignOutLists  = new HashSet<>();
    /** #10377: the IN counterpart of {@link #foreignOutLists}. */
    final Set<RID>     foreignInLists   = new HashSet<>();

    RepairPlan(final DatabaseInternal database) {
      rebuiltOutLinks = new PendingLinks(database);
      rebuiltInLinks = new PendingLinks(database);
      backRefOutLinks = new PendingLinks(database);
      backRefInLinks = new PendingLinks(database);
      salvagedOutLinks = new PendingLinks(database);
      salvagedInLinks = new PendingLinks(database);
      recoveredOutLinks = new PendingLinks(database);
      recoveredInLinks = new PendingLinks(database);
    }
  }

  /**
   * What a check run reports: the retained warning messages and the retained corrupted RIDs, each with its own cap
   * and its own running total.
   * <p>
   * #5773 bundled the two collections with their caps and totals because they are ONE policy - both go through
   * {@link CollectionUtils#addBounded}, which is where the retain-and-de-duplicate rule is documented - and because
   * threading them as loose parameters is what made {@link #checkIncomingEdges} and {@link #checkOutgoingEdges}
   * take fourteen and fifteen arguments (now eight each). There is no behaviour here that was not previously in the
   * two static helpers this replaces; the value is that a caller can no longer pair one run's warnings with
   * another's cap.
   * <p>
   * The caps are separate parameters rather than one because the callers pass different REMAINING budgets for the
   * two collections (see {@code DatabaseChecker.checkScopedRecords}), even though both derive from that class's
   * single {@code maxWarnings} setting.
   */
  private static final class CheckReport {
    final LinkedHashSet<String> warnings         = new LinkedHashSet<>();
    final LinkedHashSet<RID>    corruptedRecords = new LinkedHashSet<>();
    /**
     * #9266: stripe directories this release cannot read (unknown placement hash version, truncated header or
     * body), one entry per directory RID. Deliberately NOT {@link #corruptedRecords}: fix mode raw-deletes every RID
     * there, and the record the operator needs back is the vertex whose list it heads, which is rebuilt from the
     * surviving edge records instead. Bounded by the corrupted cap.
     */
    final LinkedHashSet<RID>    unreadableStripeDirectories = new LinkedHashSet<>();
    // PLAIN longs, not AtomicLong: a check run is single-threaded (scanType walks sequentially) and the sets beside
    // them are not thread-safe either, so an atomic counter here would advertise a concurrency this class does not
    // have and cannot support. They were atomics only because the previous shape passed them as parameters, which
    // a mutable holder is the Java way to do; as fields of one object they no longer need to be.
    long                        totalWarnings;
    long                        totalCorrupted;
    // Uncapped run counters, here for the same reason: they are per-run accumulators every helper needs and
    // nothing else does. checkEdges leaves duplicateLightEdges at zero and does not publish it, as before.
    long                        invalidLinks;
    long                        duplicateLightEdges;
    /**
     * Dangling adjacency-list entries this run PRUNED (issue #6128). Folded into the reported {@code autoFix}
     * alongside the records actually deleted, because both are repairs the run performed and {@code autoFix} is the
     * one number an operator reads to decide whether it did anything. Lives here rather than as another parameter
     * for the same reason the counters above do: every helper that prunes needs it and nothing else does.
     * <p>
     * So {@code autoFix} counts REPAIR ACTIONS, not corruption instances, and the difference is visible: one edge
     * that is both listed in an adjacency chain and corrupt as a record contributes a prune AND a delete, because
     * those are two distinct writes to two distinct pages. An operator reading the number as "how many broken
     * things were there" will over-count; it answers "how many repairs did this run perform". The alternative -
     * counting defects instead - would need the arms to agree on what one defect IS across a dangling entry, a
     * corrupt record and a rebuilt chain, which they cannot without collapsing information the warnings carry.
     */
    long                        prunedDanglingEntries;
    /** #10377: lightweight edges carried over from a dropped list into its rebuild, see {@code salvageLightEdges}. */
    long                        salvagedLightEdges;
    /**
     * #10406: lightweight edges of a dropped list's unreadable part, rebuilt from their copies in the far endpoints' lists,
     * see {@code collectLightEdgeFarCopies}.
     */
    long                        recoveredLightEdges;
    /**
     * #10377: dropped lists that could not be read in full, so any lightweight edge in the unreadable part was lost. The
     * number of such edges is unknowable - they were stored nowhere else - so the LISTS are counted.
     */
    long                        unsalvageableEdgeLists;
    final int                   maxWarnings;
    final int                   maxCorrupted;
    /**
     * Only used to decide whether a message the cap forced us to DROP is still logged. #5773: the two
     * {@code addWarning} twins disagreed here - this one logged unconditionally while
     * {@code DatabaseChecker.addWarning} gated on the same flag - so a caller asking for silence got it from one and
     * not the other. Aligned on honouring it: a caller passing 0 asked for no logging, and the retained set plus
     * {@code totalWarnings} still tell it how many were dropped.
     */
    final int                   verboseLevel;

    CheckReport(final int maxWarnings, final int maxCorrupted, final int verboseLevel) {
      this.maxWarnings = maxWarnings;
      this.maxCorrupted = maxCorrupted;
      this.verboseLevel = verboseLevel;
    }

    /**
     * Records a warning, and LOGS it when the cap meant it could not be retained - so a capped run does not lose
     * the message silently, unless the caller asked for silence with {@code verboseLevel == 0}.
     * <p>
     * #5773: {@code totalWarnings} used to count OCCURRENCES while {@code DatabaseChecker} publishes the retained
     * warnings as a {@code Set}, so two findings rendering to the same message (a vertex with two null entries in
     * its edge list, say) collapsed to one line and counted two - the total exceeded the retained size on a run
     * nowhere near its cap, which is exactly what makes a total useless. Both sides now answer "distinct messages",
     * so an uncapped run has {@code totalWarnings == warnings.size()} and a capped one reports how many it could
     * not keep.
     */
    void warn(final String message) {
      final CollectionUtils.BoundedAdd outcome = CollectionUtils.addBounded(warnings, maxWarnings, message);
      if (!outcome.isFirstSighting())
        return;
      if (outcome == CollectionUtils.BoundedAdd.DROPPED && verboseLevel > 0)
        LogManager.instance().log(GraphDatabaseChecker.class, Level.WARNING, message);
      ++totalWarnings;
    }

    /** Flags a record as corrupted under the same bounded, de-duplicating rule {@link #warn} uses. */
    void corrupt(final RID rid) {
      if (CollectionUtils.addBounded(corruptedRecords, maxCorrupted, rid).isFirstSighting())
        ++totalCorrupted;
    }
  }
}
