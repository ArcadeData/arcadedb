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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.DeferredReadEvents;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.PageManager;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.BetweenCondition;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.logging.Level;
import java.util.stream.Collectors;

import static com.arcadedb.query.sql.executor.IndexEntryStream.isRepeatableRead;
import static com.arcadedb.query.sql.executor.IndexEntryStream.noCommitSince;

/**
 * Loads the records the index entries of the previous step point to.
 * <p>
 * Built with a {@link ScanFallback}, the step does not trust the planner's choice of the index blindly (issue #8333).
 * The planner picks an index whenever its condition matches, but fetching most of a type through an index is one
 * random page access per record: cheap while the type fits the page cache, far slower than a plain scan once it does
 * not. So before loading anything the step reads the index entries alone - no record is touched - through a
 * {@link PhysicalOrderRidFetcher}, and:
 * <ul>
 *   <li>once more of them match than {@link com.arcadedb.GlobalConfiguration#QUERY_INDEX_MAX_SELECTIVITY} of the
 *   records the target buckets hold, it drops the index and serves the rows from a scan of the type filtered by the
 *   index condition, which is exactly the plan the statement gets without the index;</li>
 *   <li>otherwise it loads the matching records in physical order (bucket, then position), so the pages are swept
 *   forward once instead of visited in key order.</li>
 * </ul>
 * The decision is taken per execution, with the parameters bound, so a plan cached for {@code WHERE x > ?} serves a
 * selective value with the index and a non-selective one with the scan. The planner only builds the fallback when the
 * index order is not what the statement relies on and the scan is guaranteed to answer the same rows.
 * <p>
 * Both branches run in parallel where a scan would (issue #8333 on top of #8523): the scan is the parallel scan of the
 * type, and the physical-order load is cut in slices of the sorted record addresses that the workers of a parallel scan
 * load each, through their bucket, every page read once. An aggregation downstream runs in those workers too, with
 * the conditions the index does not answer, see {@link ParallelAggregationSource}. The threshold falls with the
 * workers the scan would run on, since the index entries are read by one thread whatever the parallelism.
 * <p>
 * A lookup of a hash index with a DECIMAL or DOUBLE key has a {@link ScanFallback} of another kind ({@code looseLookup}): the type is scanned
 * when, and only when, the value looked up is one that equals several keys (a DOUBLE or a FLOAT on a DECIMAL key, a FLOAT on a DOUBLE
 * one), which such an index cannot find (issues #15853 and #15884).
 *
 * Created by luigidellaquila on 16/03/17.
 */
public class GetValueFromIndexEntryStep extends AbstractExecutionStep implements ParallelAggregationSource {
  /**
   * What the step needs to replace the index search with a scan of the type.
   *
   * @param typeName    the type the planner targets (scanned polymorphically, like the index buckets are)
   * @param bucketNames the buckets the planner narrowed the target to, or null for all the type's buckets
   * @param keyFilter   the conditions the index search answers, to evaluate on every scanned record instead
   * @param looseLookup whether the scan is for the values the index cannot answer ({@link FetchFromIndexStep#missesEqualKeys}),
   *                    rather than for a range that holds a large share of the type
   */
  public record ScanFallback(String typeName, Set<String> bucketNames, WhereClause keyFilter, boolean looseLookup) {
    ScanFallback copy() {
      return new ScanFallback(typeName, bucketNames, keyFilter.copy(), looseLookup);
    }
  }

  enum Strategy {INDEX_ORDER, PHYSICAL_ORDER, PHYSICAL_ORDER_CHUNKED, SCAN}

  // The entries a SKIP asks the index step for at once, see skipUnloaded()
  private static final int    SKIP_BATCH               = 1_000;

  private final List<Integer>     filterBucketIds;
  private final ScanFallback      scanFallback;
  // The record ids other indexes name for the same AND block, which an entry must be among to have its record loaded (#13289)
  private final IndexIntersection intersection;
  // The statement has an ORDER BY and no sort step: the rows are served in the order of the entries, or not at all (#16020)
  private final boolean           indexSuppliesOrder;

  // runtime: plain fields, unlike the per-thread state of Cypher's NodeIndexRangeScan, because a cached SQL plan is
  // copied for every execution (ExecutionPlanCache.get()) while a cached Cypher operator is shared by all of them
  private ResultSet                   prevResult = null;
  // The rows of a point lookup, loaded against one committed state (#9369), and the entries read past what that takes
  private ArrayDeque<Result>          consistentRows;
  private DeferredReadEvents          deferredReadEvents;
  private boolean                     consistentTried;
  private final ArrayDeque<Result>    pendingEntries = new ArrayDeque<>();
  private boolean                     prevExhausted;
  // Rows a range scan recovered for an entry whose record could not be loaded (#9369), served before the next entry
  private final ArrayDeque<Result>    recovered      = new ArrayDeque<>();
  // The rows of the streaming path of a point lookup (#9902) and of an ordered read (#16020), created by stream(). Kept on the step, not
  // on the page of rows syncPull() returns: a page ends where the consumer stops pulling, not where a key does
  private IndexEntryStream<Result>    stream;
  // An ordered read that can be resumed (#16020), decided at its first entry
  private Boolean                     orderedRead;
  // The bounds of the stream, lowered by tests
  int                                 trackedRidsPerKey = IndexEntryStream.MAX_TRACKED_RIDS_PER_KEY;
  int                                 maxResumes        = IndexEntryStream.MAX_RESUMES;
  // The rows of a range checked because a commit published since its entries were read (#11790)
  private long                        verifiedRows;
  private Strategy                    strategy;
  private PhysicalOrderRidFetcher     fetcher;
  private FetchFromTypeWithFilterStep scanStep;
  private long                        scanThreshold;
  private long                        matchedEntries;
  // A physical-order load shared by the workers of a parallel scan, one round per chunk of the range: decided once
  // per execution, like the strategy
  private boolean                     parallelDecided;
  private ParallelTypeScan            parallelRound;
  private int                         parallelRounds;
  // The entries ran out while a SKIP passed over them, see skipUnloaded()
  private boolean                     skipRanOut;
  // A physical-order load reads every entry before it loads a record (issue #11790): the condition of the seek a loaded record
  // is held to once a commit published since the entries were read, null when it cannot be checked on the record, and the
  // publication sequence the entries were read from
  private FetchFromIndexStep.SeekCheck loadSeekCheck;
  private long                        loadEntriesSequence;
  // The records are checked even when no commit was published since, see FetchFromIndexStep.readsOlderPins()
  private boolean                     loadOlderPins;
  // Whether the last readAndLoad() met an entry whose record it could not load
  private boolean                     pointLookupDangling;
  // Whether the last readAndLoad() left out an entry whose record holds another key: its slot was reused (#15998)
  private boolean                     pointLookupReplaced;
  // Whether a streamed read has served or skipped a row: until then it can start over on the current pages of the index (#15998)
  private boolean                     streamStarted;
  private boolean                     streamRestarted;
  // Whether readAndLoad() logs an entry whose record it could not load as dangling
  private boolean                     warnDangling   = true;

  /**
   * @param context         the execution context
   * @param filterBucketIds only extract values from these clusters. Pass null if no filtering is needed
   */
  public GetValueFromIndexEntryStep(final CommandContext context, final List<Integer> filterBucketIds) {
    this(context, filterBucketIds, null);
  }

  /**
   * @param scanFallback when not null, the step may serve the rows from a scan or in physical order instead of in index
   *                     order, see the class comment. Requires the previous step to be a {@link FetchFromIndexStep}
   */
  public GetValueFromIndexEntryStep(final CommandContext context, final List<Integer> filterBucketIds,
      final ScanFallback scanFallback) {
    this(context, filterBucketIds, scanFallback, null);
  }

  /**
   * @param intersection when not null, an entry is dropped before its record is loaded when the other indexes of the intersection do
   *                     not all name its record (issue #13289, see {@link IndexIntersection}). Requires the previous step to be a
   *                     {@link FetchFromIndexStep}
   */
  public GetValueFromIndexEntryStep(final CommandContext context, final List<Integer> filterBucketIds,
      final ScanFallback scanFallback, final IndexIntersection intersection) {
    this(context, filterBucketIds, scanFallback, intersection, false);
  }

  /**
   * @param indexSuppliesOrder whether the statement relies on the order of the index for its ORDER BY, no sort step following. Such a read
   *                           serves a record at the position of the key it holds only (issue #16020, see
   *                           {@link IndexEntryStream#orderedRow})
   */
  public GetValueFromIndexEntryStep(final CommandContext context, final List<Integer> filterBucketIds,
      final ScanFallback scanFallback, final IndexIntersection intersection, final boolean indexSuppliesOrder) {
    super(context);
    this.filterBucketIds = filterBucketIds;
    this.scanFallback = scanFallback;
    this.intersection = intersection;
    this.indexSuppliesOrder = indexSuppliesOrder;
  }

  /** Whether the plan relies on the order this step serves the rows in. Surfaced for tests. */
  boolean isIndexSuppliesOrder() {
    return indexSuppliesOrder;
  }

  /** How many times an ordered read reopened the index after the last key it served (issue #16020). Surfaced for tests. */
  int getResumes() {
    return stream == null ? 0 : stream.getResumes();
  }

  /** The intersection that filters the entries, or null. Surfaced for tests. */
  IndexIntersection getIntersection() {
    return intersection;
  }

  /**
   * Read-only access to the bucket-id constraint applied to index entries (or {@code null}
   * when no constraint is active and every value passes through). Surfaced for tests that
   * need to verify partition-aware bucket pruning narrowed the per-bucket sub-index set.
   */
  public List<Integer> getFilterBucketIds() {
    return filterBucketIds;
  }

  public ScanFallback getScanFallback() {
    return scanFallback;
  }

  /**
   * How the last execution served the rows, or null before it started. Surfaced for tests.
   */
  Strategy getStrategy() {
    return strategy;
  }

  /** Rows of a point lookup checked against their key because a commit overlapped the lookup (#9902). Surfaced for tests. */
  long getVerifiedRows() {
    return verifiedRows + (stream == null ? 0 : stream.getVerifiedRows());
  }

  /** Entries of a point lookup whose record was gone or no longer held the key. Surfaced for tests. */
  long getLostEntries() {
    return stream == null ? 0 : stream.getLostEntries();
  }

  /** How many times a key of a point lookup was read again for the entries it lost. Surfaced for tests. */
  long getKeyRereads() {
    return stream == null ? 0 : stream.getKeyRereads();
  }

  /** Entries lost to a commit whose key was not read again for them, see {@link IndexEntryStream#startReread}. Surfaced for tests. */
  long getUnsettledEntries() {
    return stream == null ? 0 : stream.getUnsettledEntries();
  }

  /** The index entries those reads returned. Surfaced for tests. */
  long getRereadEntries() {
    return stream == null ? 0 : stream.getRereadEntries();
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final ExecutionStepInternal prevStep = checkForPrevious();

    if (strategy == null)
      chooseStrategy(context, prevStep);

    return switch (strategy) {
      case SCAN -> scanStep.syncPull(context, nRecords);
      case PHYSICAL_ORDER, PHYSICAL_ORDER_CHUNKED -> {
        if (!parallelDecided) {
          parallelDecided = true;
          parallelRound = planRound(context, true);
        }
        // Once parallel, always: after the last round the fetcher still holds the last chunk, which a sequential
        // page would serve a second time
        yield parallelRounds > 0 ? parallelPhysicalOrderResultSet(context, nRecords) : physicalOrderResultSet(context, nRecords);
      }
      case INDEX_ORDER -> indexOrderResultSet(context, prevStep, nRecords);
    };
  }

  /**
   * Plans the parallel aggregation of this execution's rows (issue #8333 on top of #8523): the index entries are read
   * first, as for a sequential execution, then a range served by a scan hands the aggregation to the parallel scan of
   * the type, and one served in physical order has its records loaded by the workers of a parallel scan, a slice of
   * the sorted addresses each, chunk after chunk when the range is too large to hold at once.
   */
  @Override
  public ParallelTypeScan planParallelAggregation(final CommandContext context) {
    if (strategy != null || scanFallback == null || !ParallelTypeScan.isAllowed(context))
      return null;

    chooseStrategy(context, checkForPrevious());
    parallelDecided = true;
    return switch (strategy) {
      case SCAN -> scanStep.planParallelAggregation(context);
      case PHYSICAL_ORDER, PHYSICAL_ORDER_CHUNKED -> planRound(context, true);
      case INDEX_ORDER -> null;
    };
  }

  @Override
  public ParallelTypeScan nextParallelAggregationRound(final CommandContext context) {
    return strategy == Strategy.PHYSICAL_ORDER_CHUNKED && fetcher.nextChunk() ? planRound(context, false) : null;
  }

  /**
   * Whether an execution starting now would run in parallel: never known before the index entries are read, so an
   * EXPLAIN does not claim it; a PROFILE shows how the execution went.
   */
  @Override
  public boolean wouldRunInParallel(final CommandContext context) {
    return false;
  }

  /**
   * Plans the parallel load of the records of the fetcher's current chunk, in physical order: the sorted addresses of
   * every bucket are cut in slices a worker loads each.
   *
   * @param first whether this is the first chunk, which decides for the whole execution: it goes parallel only where
   *              parallel scans are allowed and when it is large enough to share. A later chunk always does, the
   *              execution being parallel already: its entries are loaded, and answering null would drop them
   *
   * @return the scan, or null when the load stays sequential: parallel scans are not allowed here, or the first chunk
   * is too small to share
   */
  private ParallelTypeScan planRound(final CommandContext context, final boolean first) {
    final DatabaseInternal database = context.getDatabase();
    final int entriesPerUnit = ParallelTypeScan.entriesPerUnit(database, fetcher.getBufferedRids());
    // Counted before the units are built: building them hands the entries that are not record addresses over, which
    // a sequential load then would not serve
    if (first && (!ParallelTypeScan.isAllowed(context)
        || fetcher.slices(entriesPerUnit, null) + (fetcher.hasPassThrough() ? 1 : 0) < 2))
      return null;

    final ParallelTypeScan round = ParallelTypeScan.ofUnits(context, scanFallback.typeName(),
        unitsOfCurrentChunk(context, entriesPerUnit));
    if (round != null)
      ++parallelRounds;
    return round;
  }

  /**
   * The units the fetcher's current chunk is loaded in by a parallel scan: a slice of at most {@code entriesPerUnit}
   * sorted positions of one bucket each, in physical order, then the entries that are not record addresses.
   */
  private List<PhysicalOrderSliceStep> unitsOfCurrentChunk(final CommandContext context, final int entriesPerUnit) {
    final List<PhysicalOrderSliceStep> units = new ArrayList<>();
    // A worker evaluates the seek through its own context, on its own copy of the condition
    fetcher.slices(entriesPerUnit, (bucketId, positions, from, to) -> units.add(
        PhysicalOrderSliceStep.ofPositions(context, bucketId, positions, from, to, loadRecheck())));
    final List<Object> passThrough = fetcher.takePassThrough();
    if (passThrough != null)
      units.add(PhysicalOrderSliceStep.ofEntries(context, passThrough, GetValueFromIndexEntryStep::toResult));
    return units;
  }

  /**
   * The rows of a physical-order load shared by the workers of a parallel scan, in the order the sequential load serves
   * them: round after round, each one the parallel scan of a chunk of the range.
   */
  private ResultSet parallelPhysicalOrderResultSet(final CommandContext context, final int nRecords) {
    return new ResultSet() {
      ResultSet page    = parallelRound != null ? parallelRound.pull(context, nRecords) : null;
      int       fetched = 0;

      @Override
      public boolean hasNext() {
        while (fetched < nRecords && parallelRound != null) {
          if (page.hasNext())
            return true;
          // The page stopped short of what was asked: this round has no row left. Every unit of it has ended, so the
          // next chunk can take over the arrays its slices read
          parallelRound.close();
          parallelRound = fetcher.nextChunk() ? planRound(context, false) : null;
          if (parallelRound != null)
            page = parallelRound.pull(context, nRecords - fetched);
        }
        return false;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        fetched++;
        return page.next();
      }
    };
  }

  private ResultSet indexOrderResultSet(final CommandContext context, final ExecutionStepInternal prevStep, final int nRecords) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {

      public boolean finished = false;

      Result nextItem = null;
      int    fetched  = 0;

      @Override
      public boolean hasNext() {
        if (fetched >= nRecords || finished)
          return false;

        if (nextItem == null)
          fetchNextItem();

        return nextItem != null;

      }

      @Override
      public Result next() {
        if (fetched >= nRecords || finished)
          throw new NoSuchElementException();

        if (nextItem == null)
          fetchNextItem();

        if (nextItem == null)
          throw new NoSuchElementException();

        final Result result = nextItem;
        nextItem = null;
        fetched++;
        // The index fetch before this step left $current on the index entry it emitted ({key, rid}), and hasNext() reads ahead to
        // the next one: the row handed on becomes $current here, as in every other fetch step, so a LET subquery reads its outer
        // record through $parent.$current (issue #12301)
        context.setVariable("current", result);
        return result;
      }

      private void fetchNextItem() {
        nextItem = null;
        if (finished)
          return;

        if (!recovered.isEmpty()) {
          nextItem = recovered.pollFirst();
          return;
        }

        if (!consistentTried && prevStep instanceof FetchFromIndexStep indexStep && indexStep.isPointLookup()) {
          consistentTried = true;
          consistentRows = fireReadEvents(loadPointLookup(context, indexStep, nRecords, guard), guard);
        }
        if (consistentRows != null) {
          nextItem = consistentRows.pollFirst();
          if (nextItem == null)
            finished = true;
          return;
        }

        while (!finished) {
          // Every pass loads a record. The entries a chunk read ahead (pendingEntries) or a re-read found do not come through
          // the index step's own check, so a terminated statement or one past its deadline is stopped here (#9893)
          guard.check();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (stream != null && stream.isRereading()) {
              // The entries the key holds now, after its own ran out with some lost to a commit (#9902). Only a point lookup
              // and an ordered read lose entries, so the previous step is a FetchFromIndexStep here and in the re-reads below
              nextItem = stream.nextRereadRow(guard);
              if (nextItem != null) {
                streamStarted = true;
                return;
              }
              continue;
            }

            final Result val = nextEntry(context, prevStep, nRecords);
            if (val == null) {
              if (stream == null || !stream.hasLostEntries() || !stream.startReread(guard))
                finished = true;
              continue;
            }

            final Object finalVal = val.getProperty("rid");
            if (!passesFilters(finalVal))
              continue;

            if (prevStep instanceof FetchFromIndexStep indexStep && finalVal instanceof RID rid) {
              final Object key = val.getProperty("key");
              if (isOrderedRead(indexStep, key)) {
                if (stream.hasLostEntriesBefore(key)) {
                  // The entries of the key ran out with some lost to a commit: what replaced them comes before the next key
                  pendingEntries.addFirst(val);
                  stream.startReread(guard);
                  continue;
                }
                nextItem = stream.orderedRow(rid, (Object[]) key, guard);
              } else if (restartOnStaleIndex(context, indexStep, rid, key))
                continue;
              else if (indexStep.isPointLookup()) {
                if (!FetchFromIndexStep.isEntryOf(key, stream.currentKey())) {
                  if (stream.hasLostEntries()) {
                    // The entries of the key ran out with some lost to a commit: settle them before moving to the next key
                    pendingEntries.addFirst(val);
                    if (!stream.startReread(guard))
                      stream.startKey(indexStep.lookupKeyOf(key));
                    continue;
                  }
                  stream.startKey(indexStep.lookupKeyOf(key));
                }
                nextItem = stream.pointLookupRow(rid);
              } else {
                nextItem = toResult(finalVal, context);
                if (nextItem == null) {
                  // A range scan reads its entries as it goes, so only an entry whose record is gone is reconciled (#9369). A row
                  // found again is held to the range too: its RID may now name a record a commit wrote outside it (issue #11790)
                  for (final Result row : fireReadEvents(new ArrayDeque<>(reconcile(indexStep, key, rid, context, guard)), guard))
                    if (rangeRowStillMatches(indexStep, row, key))
                      recovered.add(row);
                  nextItem = recovered.pollFirst();
                } else if (!isOneState((DatabaseInternal) context.getDatabase(), indexStep)
                    && !rangeRowStillMatches(indexStep, nextItem, key)) {
                  // A commit since the scan began moved the record out of the range (issue #11790): the entry is stale
                  nextItem = null;
                }
              }
            } else
              nextItem = toResult(finalVal, context);
            if (nextItem != null) {
              streamStarted = true;
              return;
            }
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }
    };
  }

  /**
   * Passes over up to {@code n} of the rows this step serves next without loading their records, for a SKIP that throws them away
   * (issue #11954). Only a range read in index order: a point lookup settles its entries against one committed state
   * ({@link #loadPointLookup}), and a physical-order load or a scan serves the rows in another order than the entries. Each entry is
   * judged by {@link IndexEntrySkip}; the first one it cannot judge without its record stops the skip and is served as before, the
   * caller discarding what is left of the SKIP from the rows.
   *
   * @param typeFilter the FILTER ITEMS BY TYPE after this step, whose decision a row passed over must have, or null
   *
   * @return the rows passed over
   */
  int skipUnloaded(final CommandContext context, final int n, final FilterByTypeStep typeFilter) {
    final ExecutionStepInternal prevStep = checkForPrevious();
    if (strategy == null)
      chooseStrategy(context, prevStep);
    if (strategy != Strategy.INDEX_ORDER || !(prevStep instanceof FetchFromIndexStep indexStep) || indexStep.isPointLookup()
        || !recovered.isEmpty() || stream != null && stream.isRereading())
      return 0;

    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      final WorkGuard guard = WorkGuard.forCommandDeadline(context);
      final IndexEntrySkip judge = IndexEntrySkip.of(context.getDatabase(), typeFilter);
      int skipped = 0;
      for (int entries = 0; skipped < n; ++entries) {
        guard.checkPeriodically(entries);
        final Result entry = nextEntry(context, prevStep, Math.min(n - skipped, SKIP_BATCH));
        if (entry == null) {
          skipRanOut = true;
          break;
        }
        final Object value = entry.getProperty("rid");
        if (!passesFilters(value))
          continue;
        final Object key = entry.getProperty("key");
        final boolean ordered = isOrderedRead(indexStep, key);
        IndexEntrySkip.Verdict verdict = value instanceof RID rid ? judge.verdict(rid) : IndexEntrySkip.Verdict.LOAD;
        // Once a commit published since the scan began, an entry may name a record that commit moved out of the range (issue
        // #11790): only its record can tell, so it is loaded and held to the range as the rows are. Asked AFTER the slot was read,
        // as the load path asks it after the record was loaded: a commit that lands between the two leaves the record there, and
        // asked before, the entry would be counted as a row
        if (verdict != IndexEntrySkip.Verdict.LOAD && !isOneState((DatabaseInternal) context.getDatabase(), indexStep))
          verdict = IndexEntrySkip.Verdict.LOAD;
        if (verdict == IndexEntrySkip.Verdict.LOAD) {
          pendingEntries.addFirst(entry);
          break;
        }
        if (verdict == IndexEntrySkip.Verdict.ROW) {
          ++skipped;
          if (ordered)
            // a row passed over is one served: it must not count again if a commit moves it ahead
            stream.servedInOrder(null, (RID) value, (Object[]) key);
        }
      }
      streamStarted |= skipped > 0;
      return skipped;
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /** Whether the entries ran out during {@link #skipUnloaded}, rather than the skip stopping at an entry to load. */
  boolean skipRanOut() {
    return skipRanOut;
  }

  /** The next index entry: one set aside first, then the previous step's, or null once both ran out. */
  private Result nextEntry(final CommandContext context, final ExecutionStepInternal prevStep, final int nRecords) {
    if (!pendingEntries.isEmpty())
      return pendingEntries.pollFirst();
    if (prevResult == null) {
      prevResult = prevStep.syncPull(context, nRecords);
      prevExhausted = !prevResult.hasNext();
    }
    // Only a page that comes back empty ends the entries: one that stops short of nRecords may not be the last
    while (!prevResult.hasNext()) {
      if (prevExhausted)
        return null;
      prevResult = prevStep.syncPull(context, nRecords);
      prevExhausted = !prevResult.hasNext();
    }
    return prevResult.next();
  }

  /**
   * Whether the rows are served in the order of the ORDER BY from entries whose key can be checked on the record (issue #16020). Decided
   * once: the entries of one search all have the same shape.
   */
  private boolean isOrderedRead(final FetchFromIndexStep indexStep, final Object key) {
    if (orderedRead == null) {
      orderedRead = indexSuppliesOrder && indexStep.canResumeAfter(key);
      stream(indexStep).setOrdered(orderedRead);
    }
    return orderedRead;
  }

  /**
   * Starts a streamed read over when the first record it would serve holds another key than its entry (issue #15998): the transaction
   * pinned the page of the index before the record of the entry was deleted and its slot given to a new one. The pages of the index are
   * released and the entries read again, so the row at the head of an ordered read is the first one, not the record that took the slot.
   * Once, and only while no row was served: a row handed out cannot be taken back, and past the first the entries are judged one by one.
   */
  private boolean restartOnStaleIndex(final CommandContext context, final FetchFromIndexStep indexStep, final RID rid, final Object key) {
    if (streamStarted || streamRestarted || !indexStep.readsOlderPins())
      return false;
    final Result row = toResult(rid, context, false);
    if (row == null || stream.mayHoldKey(row, key))
      return false;
    streamRestarted = true;
    stream.unpinIndex();
    restartLookup(indexStep);
    stream.forgetKey();
    return true;
  }

  private boolean rangeRowStillMatches(final FetchFromIndexStep indexStep, final Result row, final Object entryKey) {
    ++verifiedRows;
    return row.getElement().map(record -> indexStep.isStillInRange(record, entryKey)).orElse(true);
  }

  /** Records of the lost entries of the key whose page a REPEATABLE_READ transaction releases when the key is read again. Surfaced for tests. */
  int getTrackedStaleRids() {
    return stream == null ? 0 : stream.getTrackedStaleRids();
  }

  /**
   * Waits for a commit or a replicated apply that is publishing to end before a key is read again, so the replacement of a record
   * found deleted is among the entries the re-read finds (#11755). The page-manager lock a local commit publishes under does not
   * cover the replicated apply of a replica, so the publication is first waited out without a lock, in bounded waits with the guard
   * checked between them. A publication still open after them is then waited out through the page-manager lock, which a local
   * commit holds for its whole publication however long it lasts (a synchronous flush writes its pages inside it), as it was before
   * #11755. The lock cannot deadlock a reader that holds file locks in its transaction: a committer takes it last and acquires
   * nothing under it, and nothing is run under it here. A replicated apply that outlasts the waits leaves the sequence odd, and every
   * row of the re-read is then checked against the key ({@link IndexEntryStream#nextRereadRow}).
   */
  static void awaitPublicationBeforeReread(final PageManager pageManager, final WorkGuard guard) {
    long sequence = pageManager.awaitPublicationEnd(ConsistentKeyLookup.PUBLICATION_WAIT_NANOS);
    for (int wait = 1; (sequence & 1) != 0 && wait < ConsistentKeyLookup.MAX_ATTEMPTS; wait++) {
      guard.check();
      sequence = pageManager.awaitPublicationEnd(ConsistentKeyLookup.PUBLICATION_WAIT_NANOS);
    }
    if ((sequence & 1) != 0)
      pageManager.executeInLock(() -> null);
  }

  /** The stream that judges the entries of the step, one per execution. */
  private IndexEntryStream<Result> stream(final FetchFromIndexStep indexStep) {
    if (stream == null)
      stream = new IndexEntryStream<>(context.getDatabase(), new StepSearch(indexStep));
    return stream;
  }

  /** The search of the previous step, as {@link IndexEntryStream} reads it. */
  private final class StepSearch implements IndexEntryStream.Search<Result> {
    private final FetchFromIndexStep indexStep;

    private StepSearch(final FetchFromIndexStep indexStep) {
      this.indexStep = indexStep;
    }

    @Override
    public String indexName() {
      return indexStep.indexName;
    }

    @Override
    public List<Integer> indexFileIds() {
      return indexStep.indexFileIds();
    }

    @Override
    public long entriesSequence() {
      return indexStep.entriesSequence();
    }

    @Override
    public boolean readsOlderPins() {
      return indexStep.readsOlderPins();
    }

    @Override
    public boolean accepts(final RID rid) {
      return passesFilters(rid);
    }

    @Override
    public Result load(final RID rid) {
      return toResult(rid, context, false);
    }

    @Override
    public Document recordOf(final Result row) {
      return row.getElement().orElse(null);
    }

    @Override
    public List<RID> lookupKeyAgain(final Object key, final WorkGuard guard) {
      return indexStep.lookupKeyAgain(key, guard);
    }

    @Override
    public boolean mayHoldEntryKey(final Document record, final Object[] entryKey) {
      return indexStep.mayHoldEntryKey(record, entryKey);
    }

    @Override
    public boolean isFoundBySearch(final Document record, final Object[] entryKey) {
      return indexStep.isFoundBySearch(record, entryKey);
    }

    @Override
    public void resumeFrom(final Object[] entryKey) {
      restartLookup(indexStep);
      indexStep.resumeFrom(entryKey);
    }

    @Override
    public int trackedRidsPerKey() {
      return trackedRidsPerKey;
    }

    @Override
    public int maxResumes() {
      return maxResumes;
    }

    @Override
    public boolean isKeyOf(final Document record, final Object key) {
      return indexStep.isKeyOf(record, key);
    }

    @Override
    public boolean mayBeKeyOf(final Document record, final Object key) {
      return indexStep.mayBeKeyOf(record, key);
    }
  }

  /**
   * Whether the entries of the step and the records loaded now are of one committed state: no commit was published since the step
   * started, and the transaction held no older page then (#15998).
   */
  private static boolean isOneState(final DatabaseInternal database, final FetchFromIndexStep indexStep) {
    return !indexStep.readsOlderPins() && noCommitSince(database, indexStep.entriesSequence());
  }

  /**
   * Whether a record of a range loaded in physical order is still a row of it (issue #11790): the RIDs were all read before the
   * first record was loaded, so a commit published since then may have moved the record out of the range. Checked only then.
   */
  private boolean keepsLoaded(final Record record, final CommandContext context) {
    if (loadSeekCheck == null || !(record instanceof Document document)
        || !loadOlderPins && noCommitSince(context.getDatabase(), loadEntriesSequence))
      return true;
    ++verifiedRows;
    return loadSeekCheck.matches(document, context);
  }

  /** {@link #keepsLoaded} for a slice a worker of a parallel scan loads, or null when the seek cannot be checked on the record. */
  private BiPredicate<Record, CommandContext> loadRecheck() {
    if (loadSeekCheck == null)
      return null;
    final FetchFromIndexStep.SeekCheck check = loadSeekCheck.copy();
    final long sequence = loadEntriesSequence;
    final boolean olderPins = loadOlderPins;
    return (record, workerContext) -> !(record instanceof Document document)
        || !olderPins && noCommitSince(workerContext.getDatabase(), sequence)
        || check.matches(document, workerContext);
  }

  private ResultSet physicalOrderResultSet(final CommandContext context, final int nRecords) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      Result nextItem = null;
      int    fetched  = 0;

      @Override
      public boolean hasNext() {
        if (fetched >= nRecords)
          return false;
        if (nextItem == null)
          nextItem = nextInPhysicalOrder(context, guard);
        return nextItem != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result result = nextItem;
        nextItem = null;
        fetched++;
        // The index entries were read before the first record was loaded, so $current still names the last entry (issue #12301)
        context.setVariable("current", result);
        return result;
      }
    };
  }

  private Result nextInPhysicalOrder(final CommandContext context, final WorkGuard guard) {
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      Object entry;
      while ((entry = fetcher.nextRecord(context.getDatabase())) != null) {
        guard.checkPeriodically((int) ++rowCount);
        final Result result = entry instanceof Record record ?
            (keepsLoaded(record, context) ? new ResultInternal(record) : null) :
            toResult(entry, context);
        if (result != null)
          return result;
      }
      return null;
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /**
   * Reads the index entries alone, without loading a record, until either they run out or more of them match than
   * the scan threshold. See the class comment.
   */
  private void chooseStrategy(final CommandContext context, final ExecutionStepInternal prevStep) {
    if (scanFallback != null && scanFallback.looseLookup() && prevStep instanceof FetchFromIndexStep indexStep
        && indexStep.missesEqualKeys(context)) {
      startScan(context);
      return;
    }

    // The other indexes of an intersection are read before any entry of the search is, so that every path below drops the entries
    // they do not name: the physical-order load and the share of the type it counts included
    if (intersection != null && prevStep instanceof FetchFromIndexStep indexStep) {
      final long begin = context.isProfiling() ? System.nanoTime() : 0;
      try {
        intersection.resolve(context, indexStep);
      } finally {
        if (context.isProfiling())
          cost += System.nanoTime() - begin;
      }
    }

    // The threshold is a share of the records the target buckets hold, so it needs them named: the planner always does
    // when it builds a fallback, and a step without buckets keeps the index order
    if (scanFallback == null || scanFallback.looseLookup() || !(prevStep instanceof FetchFromIndexStep indexStep)
        || filterBucketIds == null) {
      strategy = Strategy.INDEX_ORDER;
      return;
    }

    // The threshold falls with the workers the scan would run on: the index entries are read by one thread whatever
    // the parallelism, so the more the scan is split the sooner it wins
    final long scanThreshold = PhysicalOrderRidFetcher.scanThreshold(context.getDatabase(), filterBucketIds,
        ParallelTypeScan.plannedWorkers(context.getDatabase(), filterBucketIds));
    if (scanThreshold < 0 || !keysAreScalars(context)) {
      strategy = Strategy.INDEX_ORDER;
      return;
    }

    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      final boolean[] firstPass = { true };
      fetcher = new PhysicalOrderRidFetcher(() -> {
        // The first pass reads the plan's own index step; a second one, for a range too large to buffer, a fresh copy
        final FetchFromIndexStep step;
        if (firstPass[0]) {
          firstPass[0] = false;
          step = indexStep;
        } else
          step = (FetchFromIndexStep) indexStep.copy(context);
        return new IndexStepSource(step, context);
      }, scanThreshold);

      switch (fetcher.start(WorkGuard.forCommandDeadline(context))) {
      case SCAN -> {
        this.scanThreshold = scanThreshold;
        fetcher = null;
        startScan(context);
      }
      case PHYSICAL_ORDER -> strategy = Strategy.PHYSICAL_ORDER;
      case PHYSICAL_ORDER_CHUNKED -> strategy = Strategy.PHYSICAL_ORDER_CHUNKED;
      }
      if (fetcher != null) {
        // Sampled by the first pass, before it read an entry. The chunks a later pass reads are held to it too: that checks a
        // record a commit between the passes changed, never skips one a commit since its own pass changed
        loadSeekCheck = indexStep.seekCheck();
        loadEntriesSequence = indexStep.entriesSequence();
        loadOlderPins = indexStep.readsOlderPins();
      }
      // Kept on the step: PROFILE is rendered after close() released the fetcher
      matchedEntries = fetcher != null ? fetcher.getMatched() : 0;
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /** Serves the rows from a scan of the type, filtered by the conditions of the index search. */
  private void startScan(final CommandContext context) {
    scanStep = new FetchFromTypeWithFilterStep(scanFallback.typeName(), scanFallback.bucketNames(), scanFallback.keyFilter(), context,
        null);
    strategy = Strategy.SCAN;
  }

  /**
   * Whether every value the index key is compared with is a single value. The index search expands a collection -
   * {@code tag = :p} with {@code :p = ['a', 'b']} seeks each element - where evaluating the same condition on a
   * record compares the value with the collection as a whole, so a search over collections keeps the index.
   */
  private boolean keysAreScalars(final CommandContext context) {
    final BooleanExpression keys = scanFallback.keyFilter().getBaseExpression();
    if (!(keys instanceof AndBlock and))
      return false;
    for (final BooleanExpression block : and.getSubBlocks()) {
      if (block instanceof BinaryCondition condition) {
        if (MultiValue.isMultiValue(condition.getRight().execute((Result) null, context)))
          return false;
      } else if (block instanceof BetweenCondition between) {
        if (MultiValue.isMultiValue(between.getSecond().execute((Result) null, context))
            || MultiValue.isMultiValue(between.getThird().execute((Result) null, context)))
          return false;
      } else
        return false;
    }
    return true;
  }

  /** One pass over the entries an index step returns, restricted to the target buckets. */
  private final class IndexStepSource implements PhysicalOrderRidFetcher.Source {
    private final FetchFromIndexStep step;
    private final CommandContext     context;

    private IndexStepSource(final FetchFromIndexStep step, final CommandContext context) {
      this.step = step;
      this.context = context;
    }

    @Override
    public Object next() {
      Identifiable value;
      while ((value = step.nextIdentifiable(context)) != null)
        if (passesFilters(value))
          return value;
      return null;
    }

    @Override
    public void close() {
      step.releaseCursors();
    }
  }

  /**
   * Whether the record of an entry is to be loaded: it lies in the target buckets, and the other indexes of the intersection name
   * it (issue #13289). Every path that turns an entry into a loaded record asks it.
   */
  private boolean passesFilters(final Object value) {
    return passesBucketFilter(value) && (intersection == null || !intersection.excludes(value, context.getDatabase()));
  }

  private boolean passesBucketFilter(final Object value) {
    if (filterBucketIds == null)
      return true;
    if (!(value instanceof Identifiable identifiable))
      return false;
    final int bucketId = identifiable.getIdentity().getBucketId();
    if (bucketId < 0)
      return true;
    for (final int filterClusterId : filterBucketIds)
      if (filterClusterId == bucketId)
        return true;
    return false;
  }

  private static final int MAX_RECONCILE_ATTEMPTS   = 8;
  private static final int MAX_POINT_LOOKUP_ENTRIES = 256;

  /**
   * The rows to serve of what a read against one committed state loaded. The read events run code of the application, which may commit:
   * they fire here, once, and not while the read compares commits or holds them off.
   */
  private ArrayDeque<Result> fireReadEvents(final ArrayDeque<Result> loaded, final WorkGuard guard) {
    final DeferredReadEvents events = deferredReadEvents;
    deferredReadEvents = null;
    if (loaded == null || events == null || events.isEmpty())
      return loaded;
    final ArrayDeque<Result> rows = new ArrayDeque<>(loaded.size());
    for (final Result row : loaded) {
      // a statement cancelled or past its deadline starts no other listener (#9893)
      guard.check();
      final Document read = row.getElement().orElse(null);
      final Document served = (Document) events.fire(read);
      if (served == read)
        rows.add(row);
      else if (served != null)
        rows.add(new ResultInternal(served));
    }
    return rows;
  }

  /** Keeps back the read events of the records loaded until {@link DeferredReadEvents#end()}, see {@link #fireReadEvents}. */
  private DeferredReadEvents deferReadEvents(final CommandContext context) {
    if (deferredReadEvents == null)
      deferredReadEvents = new DeferredReadEvents((DatabaseInternal) context.getDatabase());
    deferredReadEvents.begin();
    return deferredReadEvents;
  }

  /**
   * Loads the rows of a point lookup - an equality or an {@code IN} - against ONE committed state (#9369). A commit puts its
   * pages in the read cache one at a time and gives a freed record slot to the next record it creates, so entries read
   * before a commit and records loaded after it do not belong together: a row is lost when its record is gone, or served as
   * another key's when the slot was reused, and a row found in a later state can then collide with one served earlier from
   * an older one. The entries are read and every record loaded between two samples of the page manager's publication
   * sequence that are equal and even, which no commit can have interleaved with; otherwise the lookup starts again, and
   * after {@link #MAX_RECONCILE_ATTEMPTS} attempts runs once more with the publications held off
   * ({@link ConsistentKeyLookup#readAgainstOneCommit}), which keeps every commit and replicated apply out. Costs two volatile
   * reads when no commit overlaps.
   * <p>
   * The rows are held until all are loaded, so a lookup of more than {@link #MAX_POINT_LOOKUP_ENTRIES} entries is not
   * held: it returns null, leaving the entries read in {@link #pendingEntries} for the streaming path, which settles them
   * one by one (#9902, see {@link IndexEntryStream#pointLookupRow}): an answer that large is not one state, but every row of it is a record
   * that holds its key when it is loaded, none is served twice, and a record that holds its key the whole time is served.
   * <p>
   * A publication is waited out with {@link PageManager#awaitPublicationEnd}, not through the page-manager lock, which the
   * replicated apply of a replica does not take (#11755). The last resort cannot deadlock, also for a reader inside a transaction
   * that holds file locks (explicit {@code LOCK}, or writes): a committer held off took every file lock it needs and the
   * page-manager lock before it waits for the hold and acquires none after, so it never waits for the locks this reader holds;
   * and the read under the hold loads pages and records, which waits on no committer. The database read lock is the exception it
   * takes, and {@link ConsistentKeyLookup#readAgainstOneCommit} owns it before the hold, so the load re-enters it (#13112).
   */
  private ArrayDeque<Result> loadPointLookup(final CommandContext context, final FetchFromIndexStep indexStep, final int nRecords,
      final WorkGuard guard) {
    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    final PageManager pageManager = database.getPageManager();
    final TransactionContext tx = database.getTransactionIfExists();
    final IndexEntryStream<Result> stream = stream(indexStep);
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      boolean unpinnedForDangling = false;
      boolean unpinnedForReplaced = false;
      for (int attempt = 0; attempt < MAX_RECONCILE_ATTEMPTS; attempt++) {
        // a statement cancelled or past its deadline stops between attempts (#9893)
        guard.check();
        // a commit or a replicated apply is publishing: wait for it to end instead of spending an attempt inside its window
        pageManager.awaitPublicationEnd(ConsistentKeyLookup.PUBLICATION_WAIT_NANOS);
        pointLookupDangling = false;
        pointLookupReplaced = false;
        stream.clearStale();
        // under REPEATABLE_READ the first entry without a record is read again before it is judged dangling
        warnDangling = unpinnedForDangling || !isRepeatableRead(database);
        // What a commit that overlaps the attempt can tear is the pages the attempt pinned: the pages the transaction pinned before
        // it are the snapshot of its earlier statements, and a second read of one record must keep answering what the first did (#14558)
        final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
        try {
          final ArrayDeque<Result> rows = readAndLoad(context, indexStep, nRecords, guard);
          if (rows == null)
            return null;
          final long baseline = indexStep.entriesSequence();
          final boolean stale;
          final boolean staleIndex;
          if ((baseline & 1) == 0 && pageManager.getPublicationSequence() == baseline) {
            // an entry without a record, in a REPEATABLE_READ transaction, may be a bucket page this transaction pinned before the
            // record was created: that page is released and the lookup read once more on the committed state, as the streaming path
            // (IndexEntryStream.pointLookupRow) and ConsistentKeyLookup do (#13159)
            stale = pointLookupDangling && !unpinnedForDangling && isRepeatableRead(database);
            // and one whose record holds another key names a slot that was reused since the transaction pinned the page of the index:
            // the index alone is read again (#15998)
            staleIndex = pointLookupReplaced && !unpinnedForReplaced;
            if (!stale && !staleIndex)
              return rows;
            unpinnedForDangling |= stale;
            unpinnedForReplaced |= staleIndex;
          } else {
            stale = false;
            staleIndex = false;
          }
          // the attempt is discarded either way: the pages it pinned are not the state the next one reads against, or a record read
          // before the stale page was refreshed would be served with one that was read after it
          if (tx != null)
            tx.releasePinsSince(mark);
          if (stale)
            stream.unpinStale();
          if (staleIndex)
            stream.unpinIndex();
          restartLookup(indexStep);
        } finally {
          if (tx != null)
            tx.endPinRecording(mark);
        }
      }
      LogManager.instance().log(this, Level.FINE,
          "Point lookup on index '%s' overlapped a commit %d times, reading it with the publications held off", null,
          indexStep.indexName, MAX_RECONCILE_ATTEMPTS);
      // and not once they are held off: every commit would wait for a statement that is going to fail anyway
      guard.check();
      return readHeldOffAgainstOneCommit(context, database, tx, indexStep, nRecords, guard, unpinnedForDangling,
          unpinnedForReplaced);
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /** The last attempt of {@link #loadPointLookup}: with the publications held off, so the state read is one commit's. */
  private ArrayDeque<Result> readHeldOffAgainstOneCommit(final CommandContext context, final DatabaseInternal database,
      final TransactionContext tx, final FetchFromIndexStep indexStep, final int nRecords, final WorkGuard guard,
      final boolean unpinnedForDangling, final boolean unpinnedForReplaced) {
    final boolean[] unpinned = { unpinnedForDangling, unpinnedForReplaced };
    final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    try {
      return ConsistentKeyLookup.readAgainstOneCommit(database, () -> {
        // the read may run twice (under the hold, then under the lock): the pages of a run that was refused must not serve the next
        if (tx != null)
          tx.releasePinsSince(mark);
        restartLookup(indexStep);
        pointLookupDangling = false;
        pointLookupReplaced = false;
        stream.clearStale();
        warnDangling = unpinned[0] || !isRepeatableRead(database);
        ArrayDeque<Result> rows = readAndLoad(context, indexStep, nRecords, guard);
        while (rows != null && isRepeatableRead(database)) {
          // a record created after this transaction pinned the page that should hold it (#13159)
          final boolean stale = pointLookupDangling && !unpinned[0];
          // a record that took the slot of the one the entry was written for (#15998)
          final boolean staleIndex = pointLookupReplaced && !unpinned[1];
          if (!stale && !staleIndex)
            break;
          unpinned[0] |= stale;
          unpinned[1] |= staleIndex;
          tx.releasePinsSince(mark);
          if (stale)
            stream.unpinStale();
          if (staleIndex)
            stream.unpinIndex();
          restartLookup(indexStep);
          pointLookupDangling = false;
          pointLookupReplaced = false;
          stream.clearStale();
          warnDangling = unpinned[0];
          rows = readAndLoad(context, indexStep, nRecords, guard);
        }
        return rows;
      }, "Point lookup on index '" + indexStep.indexName + "'");
    } catch (final RuntimeException e) {
      // a read refused as torn (a replicated apply kept publishing) leaves no page it pinned behind for the transaction to go on with
      if (tx != null)
        tx.releasePinsSince(mark);
      throw e;
    } finally {
      if (tx != null)
        tx.endPinRecording(mark);
    }
  }

  /** The rows of every entry the index step returns, or null once there are more entries than are held. */
  private ArrayDeque<Result> readAndLoad(final CommandContext context, final FetchFromIndexStep indexStep, final int nRecords,
      final WorkGuard guard) {
    final List<Result> entries = new ArrayList<>();
    prevResult = indexStep.syncPull(context, nRecords);
    while (true) {
      while (prevResult.hasNext()) {
        entries.add(prevResult.next());
        if (entries.size() > MAX_POINT_LOOKUP_ENTRIES) {
          pendingEntries.addAll(entries);
          return null;
        }
      }
      prevResult = indexStep.syncPull(context, nRecords);
      if (!prevResult.hasNext())
        break;
    }
    final ArrayDeque<Result> rows = new ArrayDeque<>(entries.size());
    final DeferredReadEvents events = deferReadEvents(context);
    try {
      for (final Result entry : entries) {
        final Object value = entry.getProperty("rid");
        if (!passesFilters(value))
          continue;
        // a record load each, I/O: checked on every one, or a termination waits for the whole chunk (#9893)
        guard.check();
        final Result row = toResult(value, context, false);
        if (row != null) {
          if (indexStep.readsOlderPins() && !stream.mayHoldKey(row, entry.getProperty("key")))
            pointLookupReplaced = true;
          else
            rows.add(row);
        } else if (value instanceof RID rid) {
          pointLookupDangling = true;
          stream.markStale(rid);
          if (warnDangling)
            LogManager.instance()
                .log(GetValueFromIndexEntryStep.class, Level.WARNING, "Record %s not found. Skip it from the result set", null, rid);
        }
      }
    } finally {
      events.end();
    }
    return rows;
  }

  /** Starts the lookup over, the pages it must read again having been released by the caller. */
  private void restartLookup(final FetchFromIndexStep indexStep) {
    indexStep.reset();
    prevResult = null;
    prevExhausted = false;
    pendingEntries.clear();
  }

  /**
   * Looks an index key up again and loads its records against one committed state, for an entry of a range scan whose record
   * could not be loaded (#9369): a range scan reads its entries as it goes, so only the entries whose record is gone are judged,
   * see {@link IndexEntryStream#pointLookupRow} for a point lookup. A unique key holds one entry and is looked up again, which finds the record
   * that replaced a deleted one; a non-unique key would have to be read whole, so only the entry itself is retried. The lookup
   * and the load are repeated until no commit published in between, and as a last resort run with the publications held off
   * ({@link ConsistentKeyLookup#readAgainstOneCommit}), which keeps any commit and replicated apply out for the time of that one
   * entry. Costs nothing unless an entry is dropped.
   *
   * @return the rows now found for the entry, empty when the key is gone or the entry was genuinely dangling
   */
  private List<Result> reconcile(final FetchFromIndexStep indexStep, final Object key, final RID missing, final CommandContext context,
      final WorkGuard guard) {
    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    final PageManager pageManager = database.getPageManager();
    final TransactionContext tx = database.getTransactionIfExists();
    for (int attempt = 0; attempt < MAX_RECONCILE_ATTEMPTS; attempt++) {
      guard.check();
      // a commit or a replicated apply is publishing: wait for it to end (#11755)
      final long before = pageManager.awaitPublicationEnd(ConsistentKeyLookup.PUBLICATION_WAIT_NANOS);
      if ((before & 1) != 0)
        continue;
      // the pages the attempt pinned are the ones a commit that overlaps it can tear; earlier statements' pages are not its to release
      final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
      try {
        final List<Result> found = loadEntryAgain(database, indexStep, key, missing, context, guard);
        if (pageManager.getPublicationSequence() == before)
          return found;
        if (tx != null)
          tx.releasePinsSince(mark);
      } finally {
        if (tx != null)
          tx.endPinRecording(mark);
      }
    }
    guard.check();
    final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    try {
      return ConsistentKeyLookup.readAgainstOneCommit(database, () -> {
        // the read may run twice (under the hold, then under the lock): the pages of a run that was refused must not serve the next
        if (tx != null)
          tx.releasePinsSince(mark);
        return loadEntryAgain(database, indexStep, key, missing, context, guard);
      }, "Index entry " + missing + " of index '" + indexStep.indexName + "'");
    } catch (final RuntimeException e) {
      // a read refused as torn (a replicated apply kept publishing) leaves no page it pinned behind for the transaction to go on with
      if (tx != null)
        tx.releasePinsSince(mark);
      throw e;
    } finally {
      if (tx != null)
        tx.endPinRecording(mark);
    }
  }

  private List<Result> loadEntryAgain(final DatabaseInternal database, final FetchFromIndexStep indexStep, final Object key,
      final RID missing, final CommandContext context, final WorkGuard guard) {
    // The record of the entry is not there: the page it was looked for in is released with the index (see unpinStale)
    stream.markStale(missing);
    stream.unpinStale();
    final List<Result> found = new ArrayList<>(1);
    final DeferredReadEvents events = deferReadEvents(context);
    try {
      final List<RID> fresh = indexStep.isIndexUnique() ? indexStep.lookupKeyAgain(key, guard) : null;
      for (final RID rid : fresh != null ? fresh : List.of(missing)) {
        if (!passesFilters(rid))
          continue;
        Result row = toResult(rid, context, false);
        if (row == null && fresh != null && !rid.equals(missing) && isRepeatableRead(database)) {
          // The key now names another record than the one that was missing, created after this transaction pinned the page it is on
          // (#13159): that page is read again as the page of the missing one was, and no other
          database.getTransaction().unpinPageOf(rid.getBucketId(), rid.getPosition());
          row = toResult(rid, context, false);
        }
        if (row != null)
          found.add(row);
      }
    } finally {
      events.end();
    }
    return found;
  }

  /**
   * The row of an index entry, loaded through the context's database, or null when there is none. Static: the workers
   * of a parallel load call it too.
   */
  private static Result toResult(final Object value, final CommandContext context) {
    return toResult(value, context, true);
  }

  private static Result toResult(final Object value, final CommandContext context, final boolean warnIfMissing) {
    if (value instanceof RID rid) {
      try {
        // A DatabaseRID carries its origin database, so asDocument() resolves directly. For bare RIDs, route through the query's command-context
        // database instead of rid.asDocument() — the latter falls back to the thread-local active database, which is ambiguous and can pick the wrong
        // schema when multiple databases are open on the same thread.
        return new ResultInternal(
            rid instanceof DatabaseRID ? rid.asDocument() : (Document) context.getDatabase().lookupByRID(rid, true));
      } catch (final RecordNotFoundException e) {
        if (warnIfMissing)
          LogManager.instance()
              .log(GetValueFromIndexEntryStep.class, Level.WARNING, "Record %s not found. Skip it from the result set", null, value);
        return null;
      }
    } else if (value instanceof Document document)
      return new ResultInternal(document);
    else if (value instanceof Result result)
      return result;
    return null;
  }

  @Override
  public void reset() {
    prevResult = null;
    consistentRows = null;
    deferredReadEvents = null;
    consistentTried = false;
    pendingEntries.clear();
    prevExhausted = false;
    recovered.clear();
    stream = null;
    verifiedRows = 0;
    strategy = null;
    matchedEntries = 0;
    parallelDecided = false;
    skipRanOut = false;
    parallelRounds = 0;
    loadSeekCheck = null;
    loadOlderPins = false;
    streamStarted = false;
    streamRestarted = false;
    orderedRead = null;
    if (intersection != null)
      intersection.reset();
    releaseRuntimeSteps();
  }

  @Override
  public void close() {
    releaseRuntimeSteps();
    if (intersection != null)
      intersection.close();
    super.close();
  }

  private void releaseRuntimeSteps() {
    if (parallelRound != null) {
      parallelRound.close();
      parallelRound = null;
    }
    if (fetcher != null) {
      fetcher.close();
      fetcher = null;
    }
    if (scanStep != null) {
      scanStep.close();
      scanStep = null;
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder(spaces).append("+ EXTRACT VALUE FROM INDEX ENTRY");

    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");

    if (filterBucketIds != null) {
      result.append("\n").append(spaces).append("  filtering buckets [");
      result.append(filterBucketIds.stream().map(x -> "" + x).collect(Collectors.joining(",")));
      result.append("]");
    }

    final long verifiedRows = getVerifiedRows();
    final long lostEntries = getLostEntries();
    final long keyRereads = getKeyRereads();
    final long rereadEntries = getRereadEntries();
    final long unsettledEntries = getUnsettledEntries();
    final int resumes = getResumes();
    if (context.isProfiling() && (verifiedRows > 0 || keyRereads > 0 || resumes > 0 || unsettledEntries > 0)) {
      result.append("\n").append(spaces).append("  ").append(verifiedRows).append(" rows checked against their key after a commit, ")
          .append(lostEntries).append(" entries lost");
      if (keyRereads > 0)
        result.append(", key read again ").append(keyRereads).append(" times (").append(rereadEntries).append(" entries)");
      if (resumes > 0)
        result.append(", index reopened ").append(resumes).append(" times after the last key served");
      if (unsettledEntries > 0)
        result.append(", ").append(unsettledEntries).append(" lost entries not looked for again");
    }

    if (intersection != null)
      intersection.prettyPrint(result, spaces, context.isProfiling());

    if (scanFallback != null && scanFallback.looseLookup()) {
      result.append("\n").append(spaces).append("  or by a full scan of ").append(scanFallback.typeName())
          .append(" when a DOUBLE or FLOAT is looked up: a hash index cannot find every key it equals");
      if (strategy != null)
        result.append("\n").append(spaces).append("  served by ").append(strategy == Strategy.SCAN ? "full scan" : "the index");
      if (scanStep != null)
        result.append("\n").append(scanStep.prettyPrint(depth + 1, indent));
    } else if (scanFallback != null) {
      result.append("\n").append(spaces).append("  in physical order, or by a full scan of ").append(scanFallback.typeName())
          .append(" when the range holds a large share of it");
      if (strategy != null) {
        result.append("\n").append(spaces).append("  served by ");
        switch (strategy) {
        case INDEX_ORDER -> result.append("index order (the share could not be estimated)");
        case PHYSICAL_ORDER, PHYSICAL_ORDER_CHUNKED -> {
          result.append("physical order (").append(matchedEntries).append(" entries matched)");
          if (parallelRounds > 0)
            result.append(", loaded in parallel");
        }
        case SCAN -> result.append("full scan (more than ").append(scanThreshold).append(" entries matched)");
        }
        if (strategy == Strategy.SCAN && scanStep != null)
          result.append("\n").append(scanStep.prettyPrint(depth + 1, indent));
      }
    }

    return result.toString();
  }

  @Override
  public boolean canBeCached() {
    return true;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    return new GetValueFromIndexEntryStep(context, this.filterBucketIds, scanFallback == null ? null : scanFallback.copy(),
        intersection == null ? null : intersection.copy(context), indexSuppliesOrder);
  }
}
