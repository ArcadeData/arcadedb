package com.arcadedb.query.select;/*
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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IntegralKeyBound;
import com.arcadedb.index.MultiIndexCursor;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.SelectExecutionPlanner;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RidHashSet;
import com.arcadedb.utility.ScanPressureReporter;

import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.logging.Level;

/**
 * Native Query engine is a simple query engine that covers most of the classic use cases, such as the retrieval of records
 * with a where condition. It could be much faster than the same SQL query because it does not use any parser and it is very
 * JIT friendly. Future versions could translate the query into bytecode to have an even faster execution.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SelectExecutor {
  final Select select;
  long            evaluatedRecords = 0;
  List<IndexInfo> usedIndexes      = null;
  // #6565: THE CANDIDATE CAP lookForIndexes() COMPUTED FOR THE WHOLE where-TREE, REUSED BY filterWithIndexesFinalNode()
  // FOR THE NESTED PER-VALUE CURSOR IT BUILDS FOR AN in_op LEAF, SO NEITHER PLACE HANDS A RAW select.limit (MISSING
  // skip) TO A MultiIndexCursor
  int             indexCandidateLimit = -1;
  // THE INDEX lookForIndexes() IS BUILDING A CURSOR ON, TO TELL A DROPPED ONE FROM AN ARGUMENT THE CALLER GOT WRONG (#9331).
  // ONE EXECUTOR RUNS ONE QUERY ON ONE THREAD. ONLY THE PHASES THAT READ INDEX PAGES (get/range) SET IT: THE PHASES BEFORE THEM
  // READ THE SCHEMA, WHICH A DROPPED INDEX ANSWERS WITH AN IndexException
  private TypeIndex indexBeingRead;
  // EVERY INDEX lookForIndexes() BUILT A CURSOR ON, WITH THE SUB-INDEXES IT HAD BEFORE THE READ: A DROP TAKES THEM AWAY ONE AT A
  // TIME WHILE THE INDEX STILL ANSWERS AS VALID, SO A LOOKUP RUNNING IN THAT WINDOW CAN COME BACK SHORT WITHOUT ANY ERROR (#9812)
  private List<TypeIndex>       indexesRead;
  private List<IndexInternal[]> indexesReadSnapshots;

  // #12701: THE BUCKETS OF THE SELECT'S TYPE SCOPE (fromType, AND ITS SUBTYPES WHEN polymorphic), BUILT ON FIRST USE. null UNTIL THEN
  private IntHashSet scopeBucketIds;
  // #12701: SET BY lookForIndexes() WHEN AN INDEX THE CURSORS READ SPANS BUCKETS OUTSIDE THE SCOPE: buildIterator() THEN DELIVERS ONLY
  // THE RECORDS OF THE SCOPE. null WHEN EVERY ENTRY OF THE INDEXES BELONGS TO IT, THE COMMON CASE, WHICH PAYS NOTHING
  private IntHashSet bucketScopeFilter;

  // #6815: THE ABSOLUTE DEADLINE FOR THIS EXECUTION, OWNED BY THE CONSUMER INSTEAD OF BY THE SOURCE ITERATOR.
  // buildIterator() CAN RETURN FOUR DIFFERENT SOURCES AND ONLY ONE OF THEM (MultiIterator) CARRIES A TIMEOUT OF ITS
  // OWN, SO INSTALLING select.timeoutInMs THERE - THE ONLY THING THAT USED TO HAPPEN - SILENTLY DROPPED IT FOR EVERY
  // INDEX-ANSWERED PLAN (A MultiIndexCursor) AND FOR A SINGLE-BUCKET fromBuckets() (A BARE BUCKET ITERATOR), I.E. FOR
  // THE COMMONEST QUERY SHAPE OF ALL. Long.MAX_VALUE MEANS "NO TIMEOUT REQUESTED" AND KEEPS THE PER-RECORD CHECK A
  // SINGLE PERFECTLY PREDICTED COMPARE ON THE HOT PATH
  private long timeoutDeadline = Long.MAX_VALUE;

  // #6873: THE TIME SOURCE THE DEADLINE IS ARMED FROM AND CHECKED AGAINST. PRODUCTION ALWAYS USES
  // System.currentTimeMillis(); THE SEAM EXISTS SO THE REGRESSION TEST CAN DRIVE THE ELAPSED TIME INSTEAD OF RACING
  // THE WALL CLOCK. executeVector() IS EAGER - IT RETURNS A FULLY MATERIALIZED List - SO NO CONSUMER CAN PACE IT THE
  // WAY drainSlowly() PACES THE LAZY SelectIterator IN THE #6815 TESTS, AND AN "A 1 ms BUDGET EXPIRED" ASSERTION
  // WRITTEN AGAINST THE WALL CLOCK WOULD BE A RACE THAT A FASTER MACHINE TURNS RED. DRIVING THE CLOCK KEEPS THE TEST
  // DETERMINISTIC WHILE STILL EXERCISING THE REAL startTimeout() SATURATION AND THE REAL throw/truncate DECISION.
  // COSTS NOTHING ON THE HOT PATH: checkForTimeout() RETURNS ON THE Long.MAX_VALUE SENTINEL BEFORE READING IT, SO A
  // SELECT WITHOUT A TIMEOUT NEVER TOUCHES THE SUPPLIER AT ALL.
  // NOT volatile, AND IT DOES NOT NEED TO BE: EVERY CALL SITE BUILDS A FRESH SelectExecutor PER EXECUTION, THE FIELD
  // IS ONLY EVER ASSIGNED BEFORE THAT EXECUTION STARTS, AND THE ONE PLACE THAT HANDS THE EXECUTOR TO OTHER THREADS
  // (SelectParallelIterator'S PRODUCERS) READS select/evaluateWhere() AND NEVER THE DEADLINE. IF THAT EVER CHANGES,
  // THE PUBLICATION OF THIS FIELD HAS TO BE REVISITED ALONG WITH timeoutDeadline, WHICH IS IN THE SAME POSITION
  LongSupplier clock = System::currentTimeMillis;

  // #6577: THE SINGLE SOURCE OF TRUTH FOR "WHICH OPERATORS CAN filterWithIndexesFinalNode() ACTUALLY TURN INTO AN
  // IndexCursor" - isTheNodeFullyIndexed() MUST TREAT EXACTLY THIS SET, AND NO MORE, AS "THIS LEAF IS INDEXED".
  // TREATING A WIDER SET AS INDEXED IS WHAT LET #6577 THROUGH: A neq/like/ilike LEAF PASSED THE "UNDER AN or, BOTH
  // SIDES MUST BE INDEXED" GATE (BECAUSE ITS PROPERTY HAD AN INDEX) BUT THEN filterWithIndexesFinalNode()'S SWITCH
  // FELL THROUGH TO A BARE return WITH NO CURSOR - SO THE WHOLE BRANCH SILENTLY CONTRIBUTED ZERO ROWS INSTEAD OF
  // JUST RUNNING LESS EFFICIENTLY. KEEP BOTH CALL SITES READING THIS ONE FIELD SO THEY CANNOT DRIFT APART AGAIN.
  private static final Set<SelectOperator> CURSOR_BUILDABLE_OPERATORS = EnumSet.of(SelectOperator.eq, SelectOperator.in_op,
      SelectOperator.between, SelectOperator.gt, SelectOperator.ge, SelectOperator.lt, SelectOperator.le);

  /** The operators answered by a key range, which a folded (COLLATE ci) index cannot serve. */
  private static final Set<SelectOperator> RANGE_OPERATORS = EnumSet.of(SelectOperator.between, SelectOperator.gt,
      SelectOperator.ge, SelectOperator.lt, SelectOperator.le);

  /** What {@link #integralLowerBound} and {@link #integralUpperBound} answer when no key of the index can satisfy the bound. */
  private static final Object NO_KEY  = new Object();
  /** What {@link #decimalLowerBound} and {@link #decimalUpperBound} answer when every key of the index satisfies the bound. */
  private static final Object ANY_KEY = new Object();

  static class IndexInfo {
    public final Index   index;
    public final String  property;
    public final boolean order;
    /**
     * True when the index iterates in an order other than that of the values: it holds folded keys (COLLATE ci, #8937), the
     * text of a property that is not declared STRING (#14484), or DURATION keys, ordered by component and not by length
     * (#14253). It never satisfies an ORDER BY.
     */
    public final boolean keysOrderOtherThanValues;

    IndexInfo(final Index index, final String property, final boolean order) {
      this.index = index;
      this.property = property;
      this.order = order;
      this.keysOrderOtherThanValues = SelectExecutionPlanner.keysOrderOtherThanValues(index);
    }
  }

  public SelectExecutor(final Select select) {
    this.select = select;
  }

  /**
   * Arms the deadline for one execution. Called from the four entry points ({@link #execute()},
   * {@link #executeCount()}, {@link #executeExists()}, {@link #executeVector()}) rather than from the constructor, so
   * the window it covers is exactly the work the caller asked to bound - index lookup included, since that is part of
   * answering the query.
   */
  private void startTimeout() {
    if (select.timeoutInMs > 0) {
      // SATURATE INSTEAD OF WRAPPING: TimeUnit.toMillis() CLAMPS AN OUT-OF-RANGE CONVERSION TO Long.MAX_VALUE RATHER
      // THAN REJECTING IT, SO timeout(Long.MAX_VALUE, DAYS, ...) REACHES US AS Long.MAX_VALUE AND A PLAIN
      // now + timeoutInMs WOULD OVERFLOW INTO A NEGATIVE DEADLINE - TURNING AN EFFECTIVELY INFINITE BUDGET INTO ONE
      // THAT HAS ALREADY EXPIRED, SO THE FIRST RECORD WOULD THROW. CLAMPING TO Long.MAX_VALUE LANDS ON THE
      // "NO TIMEOUT" SENTINEL, WHICH IS EXACTLY WHAT A BUDGET THAT LARGE MEANS
      final long now = clock.getAsLong();
      timeoutDeadline = select.timeoutInMs > Long.MAX_VALUE - now ? Long.MAX_VALUE : now + select.timeoutInMs;
    }
  }

  /**
   * #6815: enforces the select deadline on the consumer side, where every source shape passes, instead of on the one
   * source that happens to know how to enforce it itself. Mirrors {@link com.arcadedb.utility.MultiIterator#checkForTimeout()}:
   * with {@code exceptionOnTimeout} the expiry is thrown, otherwise the caller is told to stop and keep what it has.
   *
   * @return {@code true} when the deadline expired and the caller asked NOT to be thrown at
   */
  boolean checkForTimeout() {
    if (timeoutDeadline == Long.MAX_VALUE || clock.getAsLong() <= timeoutDeadline)
      return false;
    if (select.exceptionOnTimeout)
      throw new TimeoutException("Timeout on iteration");
    return true;
  }

  <T extends Document> SelectIterator<T> execute() {
    startTimeout();
    final MultiIndexCursor iteratorFromIndexes = lookForIndexes();
    final Iterator<? extends Identifiable> iterator = buildIterator(iteratorFromIndexes);

    if (select.parallel)
      return new SelectParallelIterator<>(this, iterator, iteratorFromIndexes != null && iteratorFromIndexes.getCursors() > 1);

    return new SelectIterator<>(this, iterator, iteratorFromIndexes != null && iteratorFromIndexes.getCursors() > 1);
  }

  /**
   * #5662: the index cursor is released even though the scan stops at the LIMIT rather than on exhaustion. Only a
   * drained cursor releases its per-series file registrations on its own, so the early exit is exactly the case that
   * would keep a retired compacted file undroppable until the next restart.
   */
  long executeCount() {
    return countMatches(Long.MAX_VALUE);
  }

  /**
   * #5662: same as {@link #executeCount()}, and more acutely so - this method stops on the FIRST match, so the
   * cursor is abandoned partway on every positive answer. It is the count loop capped at one: whether a row is left
   * after the SKIP and the duplicates of a multi-cursor plan are skipped is the same question for both (#12685).
   */
  boolean executeExists() {
    return countMatches(1L) > 0;
  }

  /**
   * The records the select returns, counted with the SKIP and LIMIT of {@link SelectIterator} and at most {@code cap}.
   */
  private long countMatches(final long cap) {
    startTimeout();
    final MultiIndexCursor iteratorFromIndexes = lookForIndexes();
    Iterator<? extends Identifiable> iterator = null;
    try {
      iterator = buildIterator(iteratorFromIndexes);
      final Set<RID> filterOutRecords = iteratorFromIndexes != null && iteratorFromIndexes.getCursors() > 1
          ? ConcurrentHashMap.newKeySet() : null;
      final long limit = select.limit > -1 ? Math.min(select.limit, cap) : cap;

      long count = 0;
      int skipped = 0;
      while (iterator.hasNext()) {
        // #6815: count() NEVER BUILDS A SelectIterator, IT DRAINS THE SOURCE IN THIS LOOP, SO THE DEADLINE HAS TO BE
        // CHECKED HERE TOO. A NON-THROWING TIMEOUT RETURNS THE PARTIAL TALLY, MATCHING THE TRUNCATED RESULT SET THE
        // STREAMING PATH RETURNS (exists() ANSWERS false: NO MATCH WAS FOUND WITHIN THE BUDGET)
        if (checkForTimeout())
          break;

        final Document record = iterator.next().asDocument();
        if (filterOutRecords != null && filterOutRecords.contains(record.getIdentity()))
          continue;
        if (select.rootTreeElement == null || evaluateWhere(record)) {
          // #12685: BEFORE THE SKIP TEST, AS SelectIterator.fetchNext() DOES. A SKIPPED RECORD THAT ANOTHER CURSOR DELIVERS
          // AGAIN WAS COUNTED, AS IF IT WERE A NEW ROW
          if (filterOutRecords != null)
            filterOutRecords.add(record.getIdentity());
          if (skipped < select.skip) {
            skipped++;
            continue;
          }
          // #6579: A PRE-INCREMENT GUARD IS NEEDED FOR limit == 0 - OTHERWISE THE FIRST MATCH BUMPS count TO 1
          // BEFORE count >= limit (1 >= 0) EVER GETS THE CHANCE TO STOP THE LOOP. THIS GUARD ALONE CAN ONLY EVER
          // FIRE FOR limit == 0 THOUGH: FOR ANY limit > 0, count NEVER REACHES limit WITHOUT THE POST-INCREMENT
          // CHECK BELOW ALREADY BREAKING THE LOOP FIRST - SO KEEPING THAT SECOND CHECK IS NOT REDUNDANT, IT IS
          // WHAT PRESERVES THE SAME-ITERATION EARLY EXIT FOR limit > 0 (A REVIEW CAUGHT DROPPING IT: WITHOUT IT,
          // ONCE THE LIMIT IS REACHED THE LOOP CAN ONLY BREAK ON THE *NEXT* MATCHING RECORD - VIA THE break BEING
          // NESTED INSIDE THIS evaluateWhere() BRANCH - SO A SELECTIVE WHERE WITH NO (limit+1)TH MATCH DEGRADES A
          // BOUNDED count() INTO A FULL SCAN OF THE REST OF THE TYPE)
          if (count >= limit)
            break;
          count++;
          if (count >= limit)
            break;
        }
      }
      return count;
    } finally {
      // #5662: only the index cursor is closed: the alternatives buildIterator() can return (a type or bucket scan, a
      // MultiIterator over several buckets) hold no per-series file registration and are not closeable at all. What they read
      // ahead goes back to the pool when a limit or a failure stops them
      ScanPressureReporter.release(iterator);
      if (iteratorFromIndexes != null)
        iteratorFromIndexes.close();
    }
  }

  /**
   * #6873: the fifth plan shape. The four sources {@code buildIterator()} can return are all bounded by
   * {@link #checkForTimeout()} since #6815, but the vector k-NN search never goes through {@code buildIterator()} at
   * all and used to consult no deadline whatsoever - so {@code select().fromType(..).timeout(..).nearestTo(..)}
   * compiled and silently dropped the budget.
   * <p>
   * Granularity caveat: a single {@code LSMVectorIndex.findNeighborsFromVector()} call is not interruptible from here,
   * so the deadline is honoured <i>between</i> indexes, <i>before the merge sort of what they returned</i> and
   * <i>per assembled result</i> (each of which loads a record and may run the post-filter WHERE). That will not cut
   * short one long search inside a single index, but it is the difference between a no-op and a bound.
   * <p>
   * What a non-throwing expiry returns: the results <b>already assembled</b>, which is an empty list whenever the
   * deadline goes before the assembly loop starts - the neighbours the index searches accumulated are RIDs and
   * distances, not results, and promoting them would mean loading records past a deadline that has already expired.
   * That is the same rule {@link #executeCount()} and {@link SelectIterator} follow: hand back what was produced, do
   * not produce more.
   */
  <T extends Document> List<SelectVectorResult<T>> executeVector() {
    startTimeout();

    if (select.fromType == null)
      throw new IllegalArgumentException("FromType must be set for vector search");
    if (select.vectorProperty == null)
      throw new IllegalArgumentException("Vector property must be set (call nearestTo())");

    final TypeIndex typeIndex = select.fromType.getPolymorphicIndexByProperties(select.vectorProperty);
    if (typeIndex == null)
      throw new IllegalArgumentException("No index found on property '" + select.vectorProperty + "' for type '" + select.fromType.getName() + "'");

    final IndexInternal[] bucketIndexes = typeIndex.getIndexesOnBuckets();
    if (bucketIndexes == null || bucketIndexes.length == 0)
      throw new IllegalArgumentException("Index '" + typeIndex.getName() + "' has no bucket indexes");

    // ONLY THE BUCKETS OF THE TYPE THE QUERY IS ON: AN INDEX A SUB-TYPE INHERITS FROM ITS PARENT SPANS THE BUCKETS OF EVERY
    // SIBLING TOO, AND SEARCHING THEM ALL ANSWERED A QUERY ON ONE SUB-TYPE WITH RECORDS OF THE OTHERS. THE SAME SCOPE
    // vectorNeighbors('T[p]') AND db.index.vector.queryNodes('T[p]') SEARCH (#8958). EACH SUB-INDEX SEARCHED ONCE, EVEN WHEN
    // THE TYPE INDEX LISTS IT TWICE (#7057)
    final IntHashSet allowedBucketIds = new IntHashSet();
    for (final Bucket bucket : select.fromType.getBuckets(select.polymorphic))
      allowedBucketIds.add(bucket.getFileId());
    VectorUtils.requireBucketIndexes(typeIndex, select.database, allowedBucketIds::contains);
    final List<LSMVectorIndex> vectorIndexes = VectorUtils.collectSubIndexesOnce(bucketIndexes, LSMVectorIndex.class,
        allowedBucketIds::contains);

    if (vectorIndexes.isEmpty()) {
      if (VectorUtils.collectSubIndexesOnce(bucketIndexes, LSMVectorIndex.class, null).isEmpty())
        throw new IllegalArgumentException("Index '" + typeIndex.getName() + "' is not a vector index");
      // A VECTOR INDEX, BUT NONE OF ITS BUCKETS BELONGS TO THE TYPE (A polymorphic(false) QUERY ON A TYPE WITH NO BUCKET OF
      // ITS OWN): NO RECORD CAN MATCH
      return new ArrayList<>();
    }

    // #9858: A RECORD DELETED BY A COMMIT THAT OVERLAPS THE SEARCH CAN STILL BE IN AN INDEX'S ANSWER. IT IS SKIPPED, AND THE
    // SEARCH WIDENED UNTIL IT HAS THE k NEAREST *LIVE* RECORDS. THE POST-FILTER WHERE APPLIES TO THOSE k AFTERWARDS, SO A STALE
    // CANDIDATE NEVER CHANGES WHICH RECORDS THE FILTER IS ASKED ABOUT: EXACTLY THE ONES IT WOULD SEE IF NOTHING WERE STALE
    // #9896: THE SAME DEADLINE HANDED INTO EACH INDEX SEARCH, SO ONE LONG SEARCH - OR ITS WAIT FOR A GRAPH BUILD, WHICH CAN
    // QUEUE FOR TEN MINUTES - STOPS AT THE DEADLINE INSTEAD OF RUNNING TO ITS END BEFORE THE NEXT CHECKPOINT SEES IT. ARMED
    // ON THE WALL CLOCK RATHER THAN THROUGH THE clock SEAM: THE INDEX MEASURES REAL TIME, AND HOW MANY TIMES THE SEAM IS READ
    // IS WHAT THE #6873 TESTS PIN
    final long now = System.currentTimeMillis();
    final WorkGuard guard = WorkGuard.forDeadline("the vector search",
        select.timeoutInMs <= 0 || select.timeoutInMs > Long.MAX_VALUE - now ? Long.MAX_VALUE : now + select.timeoutInMs);
    final List<SelectVectorResult<T>> nearest = VectorUtils.searchWithStaleTopUp(select.vectorK,
        (fetchK, staleSkipped, saturated) -> loadNearestLive(vectorIndexes, fetchK, guard, staleSkipped, saturated));

    if (select.rootTreeElement == null)
      return nearest;

    final List<SelectVectorResult<T>> results = new ArrayList<>(nearest.size());
    for (final SelectVectorResult<T> candidate : nearest)
      if (evaluateWhere(candidate.getDocument()))
        results.add(candidate);
    return results;
  }

  /**
   * #9858: ONE PASS OF THE VECTOR SEARCH - ASKS EVERY INDEX FOR {@code fetchK} CANDIDATES AND LOADS THE NEAREST
   * {@code vectorK} DISTINCT LIVE RECORDS, COUNTING THE CANDIDATES WHOSE RECORD IS GONE. AN EXPIRED DEADLINE ENDS THE PASS
   * WITH WHAT IT HAS LOADED AND CLEARS {@code saturated}, WHICH ALSO ENDS THE TOP-UP: A WIDER PASS WOULD ONLY BE MORE WORK
   * PAST A DEADLINE THAT HAS ALREADY GONE.
   */
  @SuppressWarnings("unchecked")
  private <T extends Document> List<SelectVectorResult<T>> loadNearestLive(final List<LSMVectorIndex> vectorIndexes,
      final int fetchK, final WorkGuard guard, final int[] staleSkipped, final boolean[] saturated) {
    final List<Pair<RID, Float>> allNeighbors = new ArrayList<>();
    for (final LSMVectorIndex lsmIndex : vectorIndexes) {
      // #6873: THE COARSEST OF THE THREE CHECKPOINTS - ONE PER BUCKET INDEX, SINCE THE SEARCH INSIDE ONE INDEX IS NOT
      // INTERRUPTIBLE FROM HERE. WHAT THE INDEXES SEARCHED SO FAR PUT IN allNeighbors IS *NOT* A PARTIAL ANSWER: IT IS
      // RIDs AND DISTANCES, AND TURNING ANY OF IT INTO A RESULT MEANS LOADING RECORDS AND RUNNING THE POST-FILTER
      // WHERE - MORE WORK, PAST A DEADLINE THAT HAS ALREADY GONE. SO A NON-THROWING EXPIRY ANYWHERE BEFORE THE
      // ASSEMBLY LOOP ANSWERS WITH AN EMPTY LIST, WHICH IS THE SAME RULE THE OTHER PATHS FOLLOW: KEEP WHAT WAS
      // ALREADY *PRODUCED* (RECORDS YIELDED BY SelectIterator, THE TALLY IN executeCount()), NEVER PRODUCE MORE
      if (checkForTimeout()) {
        saturated[0] = false;
        return new ArrayList<>();
      }

      final List<Pair<RID, Float>> neighbors;
      try {
        if (select.vectorApproximate)
          // approximate(true) is the PQ scores alone unless rerank() says otherwise
          neighbors = lsmIndex.findNeighborsFromVectorApproximate(select.vectorQuery, fetchK, -1,
              Math.max(0, select.vectorRerankOversample), null, guard);
        else
          neighbors = lsmIndex.findNeighbors(select.vectorQuery, fetchK, -1, select.vectorRerankOversample, null, guard);
      } catch (final TimeoutException e) {
        // #9896: THE DEADLINE WENT INSIDE THE SEARCH. THE SAME ANSWER THE CHECKPOINT ABOVE GIVES: THROWN WHEN ASKED FOR, AN
        // EMPTY LIST OTHERWISE
        if (select.exceptionOnTimeout)
          throw e;
        saturated[0] = false;
        return new ArrayList<>();
      }
      allNeighbors.addAll(neighbors);
      if (neighbors.size() >= fetchK)
        saturated[0] = true;
    }

    // #6873: THE DEADLINE CAN ONLY EXPIRE INSIDE AN INDEX'S OWN (UNINTERRUPTIBLE) SEARCH, AND WHEN THAT IS THE *LAST*
    // INDEX THE LOOP ENDS ON ITS BOUND RATHER THAN ON THE CHECKPOINT ABOVE - SO WITHOUT A CHECKPOINT HERE THE SORT OF
    // UP TO indexes * k PAIRS AND THE RESULT-LIST ALLOCATION WOULD STILL RUN AFTER THE BUDGET IS GONE. IT ALSO MAKES
    // exceptionOnTimeout RAISE THE EXPIRY EVEN WHEN THE SEARCH FOUND NO NEIGHBOUR AT ALL, WHICH LEAVES THE ASSEMBLY
    // LOOP BELOW WITH NO ITERATION TO CHECK ON. THE EMPTY LIST IS DELIBERATE AND NOT A LOST PARTIAL RESULT - SEE THE
    // PER-INDEX CHECKPOINT ABOVE FOR WHY allNeighbors IS NOT AN ANSWER YET
    if (checkForTimeout()) {
      saturated[0] = false;
      return new ArrayList<>();
    }

    allNeighbors.sort(Comparator.comparing(Pair::getSecond));

    final int resultCount = Math.min(select.vectorK, allNeighbors.size());
    final List<SelectVectorResult<T>> results = new ArrayList<>(resultCount);
    // ONE RECORD, ONE ROW: THE LIST CONCATENATES ONE SEARCH PER INDEX, AND THE SORT KEEPS EACH RECORD AT ITS NEAREST (#7057)
    final RidHashSet emitted = new RidHashSet(resultCount);

    for (final Pair<RID, Float> neighbor : allNeighbors) {
      if (results.size() >= resultCount)
        break;

      // #6873: ASSEMBLY IS NOT FREE - EVERY ITERATION LOADS A RECORD FROM DISK, SO THE BUDGET HAS TO BE HONOURED HERE TOO
      // AND NOT ONLY AROUND THE NEIGHBOUR SEARCH
      if (checkForTimeout()) {
        saturated[0] = false;
        break;
      }

      if (!emitted.add(neighbor.getFirst()))
        continue;

      final T record;
      try {
        record = (T) neighbor.getFirst().asDocument();
      } catch (final RecordNotFoundException e) {
        staleSkipped[0]++;
        continue;
      }
      // The record just read took the RID since the search scored the vector of the one it ranked: the distance is that of
      // another record, so it is a candidate lost, as a deleted one (issue #15392). Asked after the read
      if (LSMVectorIndex.followRankedRecord(neighbor) == null) {
        staleSkipped[0]++;
        // the record that is there has a vector of its own: a new pass ranks it by that one
        if (LSMVectorIndex.canBeRankedAgain(neighbor))
          saturated[0] = true;
        continue;
      }

      results.add(new SelectVectorResult<>(record, neighbor.getSecond()));
    }

    return results;
  }

  private Iterator<? extends Identifiable> buildIterator(final MultiIndexCursor iteratorFromIndexes) {
    final Iterator<? extends Identifiable> iterator;

    if (iteratorFromIndexes != null)
      iterator = bucketScopeFilter != null ? new BucketScopedCursor(iteratorFromIndexes, bucketScopeFilter, this) : iteratorFromIndexes;
    else if (select.fromType != null)
      iterator = select.database.iterateType(select.fromType.getName(), select.polymorphic);
    else if (select.fromBuckets.size() == 1)
      iterator = select.database.iterateBucket(select.fromBuckets.getFirst().getName());
    else {
      final MultiIterator<? extends Identifiable> multiIterator = new MultiIterator<>();
      for (Bucket b : select.fromBuckets)
        multiIterator.addIterator(b.iterator());
      iterator = multiIterator;
    }

    // #6815: KEPT AS THE FAST PATH ONLY - THE AUTHORITATIVE DEADLINE IS checkForTimeout(), WHICH EVERY SOURCE SHAPE
    // GOES THROUGH. THIS ALSO STAYS BECAUSE SelectParallelIterator READS THE MultiIterator'S OWN checkForTimeout() TO
    // DRIVE ITS PRODUCER SHUTDOWN
    if (select.timeoutInMs > 0 && iterator instanceof MultiIterator<? extends Identifiable> multiIterator)
      multiIterator.setTimeout(select.timeoutInMs, select.exceptionOnTimeout);

    return iterator;
  }

  // PACKAGE-PRIVATE (NOT private) SO SelectIndexCandidatesTest.CandidateLimit CAN VERIFY THE COMPUTED CAP DIRECTLY:
  // A RESULT-COUNT ASSERTION CANNOT TELL A CORRECTLY APPLIED CAP APART FROM THE UNCAPPED FALLBACK, SINCE THE
  // LAZY-PULL CONSUMERS (SelectIterator, executeCount()) ALREADY STOP AT skip + limit ON THEIR OWN EITHER WAY
  MultiIndexCursor lookForIndexes() {
    if (select.fromType != null && select.rootTreeElement != null) {
      final List<IndexCursor> cursors = new ArrayList<>();
      indexBeingRead = null;
      indexesRead = null;
      indexesReadSnapshots = null;
      bucketScopeFilter = null;
      try {
        // #6592: A COMPOSITE (MULTI-PROPERTY) INDEX IS REGISTERED UNDER ITS FULL PROPERTY LIST (SEE
        // LocalDocumentType.indexesByProperties), NOT UNDER ANY SUBSET OF IT - SO A PLAIN AND-CONJUNCTION OF EQUALITY
        // LEAVES THAT ONLY COVERS THE LEADING PROPERTIES OF SUCH AN INDEX CAN NEVER BE FOUND BY THE PER-LEAF,
        // SINGLE-PROPERTY LOOKUP BELOW (isTheNodeFullyIndexed()). TRY A PREFIX MATCH AGAINST EVERY COMPOSITE INDEX ON
        // THE TYPE FIRST; ONLY FALL BACK TO THE SINGLE-PROPERTY PATH WHEN NO SUCH INDEX COVERS ANY LEADING PROPERTY.
        final boolean compositeIndexUsed = matchCompositeIndex(cursors);

        if (!compositeIndexUsed) {
          // FIND AVAILABLE INDEXES AND ASSIGN node.index ON EVERY INDEXED LEAF: filterWithIndexesFinalNode() RELIES ON THAT
          // SIDE EFFECT TO KNOW WHICH LEAVES CAN BECOME A CURSOR
          isTheNodeFullyIndexed(select.rootTreeElement);

          // #6565: A CANDIDATE CAP IS SAFE ONLY WHEN THE INDEX SCAN EXACTLY REPRODUCES THE WHERE-TREE'S RESULT SET AND
          // THE ORDER BY (IF ANY) IS ALREADY SATISFIED BY IT - evaluateWhere(), skip AND fetchResultInCaseOfOrderBy()'s
          // FULL-DRAIN SORT ALL REDUCE THE STREAM FURTHER OTHERWISE, SO THE SCAN MUST RUN UNCAPPED TO SURVIVE THAT.
          // MUST RUN BEFORE filterWithIndexes() BELOW, SINCE soleExactLeaf() READS node.index BEFORE
          // filterWithIndexesFinalNode() PRUNES AN 'and' SIBLING'S - HARMLESS TODAY ONLY BECAUSE 'and' IS ALREADY
          // UNCONDITIONALLY DISQUALIFIED
          final SelectTreeNode exactLeaf = soleExactLeaf(select.rootTreeElement);
          // #12701: NOT WHEN THE INDEX SPANS BUCKETS OUTSIDE THE SCOPE: THE CAP WOULD COUNT THE CANDIDATES BUILT FROM THEIR RECORDS, WHICH
          // THE SCOPE FILTER DISCARDS AFTER THE CURSOR, SO THE SELECT WOULD COME BACK SHORT
          indexCandidateLimit = exactLeaf != null && answersExactly(exactLeaf.index) && isOrderBySafeForCap(exactLeaf)
              && !spansBucketsOutsideTheScope(exactLeaf.index) && !hasLossyBound(exactLeaf) ?
              computeExactCandidateLimit() :
              -1;

          filterWithIndexes(select.rootTreeElement, cursors);
        }

        // #8153: A PLAIN UNION, NOT A KEY-ORDERED MERGE. THE LEAVES OF AN or CAN BE ANSWERED BY DIFFERENT INDEXES, WHOSE KEYS
        // ARE NOT COMPARABLE (AN INTEGER id AGAINST A STRING name), AND THE MERGED ORDER IS NEVER RELIED UPON WHEN MORE THAN
        // ONE LEAF CONTRIBUTED: SelectIterator ONLY SKIPS ITS IN-MEMORY SORT WHEN usedIndexes.size() == 1. A NESTED in_op
        // CURSOR SCANS ONE INDEX AND STAYS KEY-ORDERED
        if (!cursors.isEmpty()) {
          // THE CURSORS ARE BUILT AND NOTHING HAS BEEN RETURNED YET: A DROP THAT STARTED MEANWHILE MAY HAVE TAKEN SUB-INDEXES AWAY
          // UNDER AN EQUALITY LOOKUP, WHICH IS READ WHOLE, WITHOUT AN ERROR. THE SCAN ANSWERS INSTEAD OF A LOOKUP THAT MAY BE SHORT
          if (!indexesReadUnchanged()) {
            fallBackToScan(cursors, null);
            return null;
          }
          if (usedIndexesSpanBucketsOutsideTheScope())
            // #12701: AN INDEX DECLARED ON A SUPERTYPE READS THE SUB-INDEXES OF THE WHOLE HIERARCHY, SO ITS CURSORS CARRY THE RECORDS OF
            // THE SIBLING TYPES (fromType(subtype)) AND OF THE SUBTYPES (polymorphic(false)) THAT THE SELECT DID NOT ASK FOR. THE INDEX
            // STAYS, AND buildIterator() DROPS THOSE RECORDS BY THE BUCKET OF THEIR RID, BEFORE THEY ARE LOADED
            bucketScopeFilter = bucketScope();
          return new MultiIndexCursor(cursors, indexCandidateLimit, true, false);
        }

        // NO CURSOR WAS ACTUALLY BUILT (E.G. A BARE is_null/is_not_null/neq/like/ilike LEAF, WHICH isTheNodeFullyIndexed()
        // CORRECTLY REFUSES TO TREAT AS INDEXED - SEE #6577 - SO node.index STAYS null AND filterWithIndexesFinalNode()
        // NEVER RUNS), SO NO CAP WAS EVER APPLIED EITHER: RESET THE TEST-VISIBLE FIELD RATHER THAN LEAVE IT HOLDING A
        // MISLEADING FINITE VALUE
        indexCandidateLimit = -1;
      } catch (final IllegalArgumentException e) {
        // An IllegalArgumentException is the index's only when the index it was reading is gone ("File with id n was not found"
        // once its file is deleted under the lookup): any other one (a key that does not convert, a bad parameter) is the
        // caller's and must not turn into a silent scan. "Gone" includes a drop still under way, which deletes the sub-index
        // files first and clears isValid() last (#9812): TypeIndex.isStaleRead() is the one place that knows both, shared
        // with the SQL, Cypher and Gremlin readers
        if (indexBeingRead == null || !TypeIndex.isStaleRead(indexBeingRead, e))
          throw e;
        fallBackToScan(cursors, e);
      } catch (final IndexException e) {
        // Not narrowed by isValid(): TypeIndex#drop() drops the sub-indexes first and only then clears the flag, so an index
        // that is going away still reads valid while it raises this. The scan answers the same rows
        fallBackToScan(cursors, e);
      }
    }
    return null;
  }

  /**
   * Marks {@code index} as the one the next lookup reads, and keeps the sub-indexes it has before the read for
   * {@link #indexesReadUnchanged()}.
   */
  private void readingIndex(final TypeIndex index) {
    indexBeingRead = index;
    if (indexesRead == null) {
      indexesRead = new ArrayList<>(2);
      indexesReadSnapshots = new ArrayList<>(2);
    }
    indexesRead.add(index);
    indexesReadSnapshots.add(index.getIndexesOnBuckets());
  }

  /**
   * #12701: the buckets of the select's type scope: those of {@code fromType}, and of its subtypes only when the select is
   * polymorphic. Built once per execution.
   */
  private IntHashSet bucketScope() {
    if (scopeBucketIds == null) {
      final IntHashSet ids = new IntHashSet();
      for (final Bucket bucket : select.fromType.getBuckets(select.polymorphic))
        ids.add(bucket.getFileId());
      scopeBucketIds = ids;
    }
    return scopeBucketIds;
  }

  /**
   * #12701: whether {@code index} holds a sub-index on a bucket the select's type scope excludes. An index declared on a supertype
   * spans the whole hierarchy, so its cursors would deliver the records of the sibling types and, for a non-polymorphic select,
   * of the subtypes. The index of the select's own type read by a polymorphic select never does: no scope set is built for it.
   */
  private boolean spansBucketsOutsideTheScope(final Index index) {
    if (select.fromType == null || !(index instanceof final TypeIndex typeIndex))
      return false;
    if (select.polymorphic && typeIndex.getTypeName().equals(select.fromType.getName()))
      return false;

    final IntHashSet scope = bucketScope();
    for (final IndexInternal subIndex : typeIndex.getIndexesOnBuckets())
      if (!scope.contains(subIndex.getAssociatedBucketId()))
        return true;
    return false;
  }

  private boolean usedIndexesSpanBucketsOutsideTheScope() {
    if (usedIndexes != null)
      for (final IndexInfo info : usedIndexes)
        if (spansBucketsOutsideTheScope(info.index))
          return true;
    return false;
  }

  /**
   * Whether every index the cursors were built on still has the sub-indexes it had before its read and no drop of it started
   * (see {@link TypeIndex#isUnchangedSince}, #9651, #9812).
   */
  private boolean indexesReadUnchanged() {
    if (indexesRead != null)
      for (int i = 0; i < indexesRead.size(); i++)
        if (!indexesRead.get(i).isUnchangedSince(indexesReadSnapshots.get(i)))
          return false;
    return true;
  }

  /**
   * #9331: AN INDEX DROPPED OR REBUILT BY A CONCURRENT DDL WHILE THE CURSORS WERE BEING BUILT. THE SCAN ANSWERS THE SAME ROWS
   * WITHOUT IT, SINCE evaluateWhere() RUNS THE WHOLE WHERE-TREE ON EVERY RECORD EITHER WAY
   */
  private void fallBackToScan(final List<IndexCursor> cursors, final RuntimeException cause) {
    LogManager.instance().log(this, Level.FINE, "Index dropped or rebuilt while the query was starting, scanning instead: %s",
        null, cause != null ? cause.getMessage() : "its sub-indexes changed under the lookup");
    closeQuietly(cursors);
    usedIndexes = null;
    indexCandidateLimit = -1;
  }

  private static void closeQuietly(final List<IndexCursor> cursors) {
    for (final IndexCursor cursor : cursors)
      try {
        cursor.close();
      } catch (final RuntimeException ignore) {
        // KEEP CLOSING THE OTHERS
      }
  }

  /**
   * Prefix-matches the where-tree against every composite index on {@link Select#fromType}: a plain AND-conjunction
   * of equality leaves (no {@code or}/{@code not} anywhere - see {@link #isPureAndConjunction}) covering the leading
   * N properties of an index registered on M &gt;= N properties can be answered with a single partial-key cursor,
   * exactly like the SQL executor's {@code IndexSearchDescriptor} already does for plain {@code SELECT} statements
   * (see {@code SelectExecutionPlanner.buildIndexSearchDescriptor}). Single-property indexes are left to the existing
   * {@link #isTheNodeFullyIndexed}/{@link #filterWithIndexes} path, which already handles them (including the
   * {@code or} and mixed-operator cases this method deliberately does not attempt).
   * <p>
   * When the trailing (N+1-th) index property is also the query's sole {@code ORDER BY} column, the cursor is built
   * as a range scan in the requested direction instead of a plain equality lookup, so the index itself already
   * returns the rows in the requested order - mirroring the SQL executor's {@code fullySorted} elision and letting
   * {@link SelectIterator#fetchResultInCaseOfOrderBy} skip its full materialize-and-sort fallback.
   *
   * @return {@code true} when a composite-index cursor was built and appended to {@code cursors}
   */
  private boolean matchCompositeIndex(final List<IndexCursor> cursors) {
    // CHEAP UPFRONT GUARD: A TYPE WITH ONLY SINGLE-PROPERTY INDEXES (THE COMMON CASE) CAN NEVER PRODUCE A COMPOSITE
    // MATCH, SO SKIP THE WHERE-TREE WALK (isPureAndConjunction()/collectAndEqLeaves()) AND THE PER-QUERY ALLOCATION
    // AND SORT BELOW ENTIRELY, LEAVING ONLY THIS ONE getAllIndexes(true) ITERATION (ALREADY NEEDED TO TELL WHETHER
    // ANY COMPOSITE INDEX EXISTS AT ALL) BEFORE FALLING THROUGH TO isTheNodeFullyIndexed()/filterWithIndexes()
    // ONLY AN INDEX THAT supportsOrderedIterations() CAN SERVE A PARTIAL-PREFIX MATCH: THAT BRANCH BUILDS A cursor
    // VIA range(), WHICH THROWS UnsupportedOperationException OTHERWISE (SEE TypeIndex.range()) - TRUE ONLY FOR
    // LSM_TREE, NOT FOR HASH/UNIQUE_HASH (A COMMON SHAPE FOR EDGE-UNIQUENESS INDEXES ON (@out, @in), E.G.
    // Issue5677HashIndexLinkKeyTest), FULL_TEXT, GEOSPATIAL, LSM_VECTOR OR LSM_SPARSE_VECTOR. EXCLUDING THOSE HERE,
    // RATHER THAN ONLY GUARDING THE range() CALL BELOW, ALSO AVOIDS get() DOING A RAW EQUALITY LOOKUP ON A
    // FULL-KEY-MATCHED FULL_TEXT INDEX INSTEAD OF A TOKENIZED SEARCH - A TYPE WITH ONLY SUCH INDEXES SIMPLY FALLS
    // BACK TO THE PRE-EXISTING isTheNodeFullyIndexed()/filterWithIndexes() PATH, EXACTLY AS BEFORE THIS METHOD EXISTED
    // ONLY THE INDEXES READY FOR QUERIES: ONE A CONCURRENT DDL IS CREATING HAS NO SUB-INDEX YET, AND ONE IT IS DROPPING
    // THROWS ON ITS METADATA (#9331). A DROP CAN STILL LAND AFTER THE FILTER: lookForIndexes() FALLS BACK TO THE SCAN
    final List<TypeIndex> candidates = new ArrayList<>();
    for (final TypeIndex candidate : TypeIndex.filterReadyForQueries(select.fromType.getAllIndexes(true)))
      if (candidate.getPropertyNames().size() >= 2 && candidate.supportsOrderedIterations())
        candidates.add(candidate);

    if (candidates.isEmpty())
      return false;

    if (!isPureAndConjunction(select.rootTreeElement))
      return false;

    final Map<String, SelectTreeNode> andEqLeaves = new LinkedHashMap<>();
    collectAndEqLeaves(select.rootTreeElement, andEqLeaves);
    if (andEqLeaves.isEmpty())
      return false;

    // getAllIndexes(true) IS BACKED BY A HashSet FOR A POLYMORPHIC TYPE (LocalDocumentType.getAllIndexes()), SO ITS
    // ITERATION ORDER IS UNSPECIFIED - SORT BY NAME FIRST SO TWO INDEXES TIED ON PREFIX LENGTH AND UNIQUENESS (E.G.
    // TWO COMPOSITE INDEXES SHARING THE SAME LEADING PROPERTIES BUT DIFFERENT TRAILING ONES) ARE PICKED BETWEEN
    // DETERMINISTICALLY ACROSS RUNS, RATHER THAN LEAVING WHICH ONE'S ORDER BY GETS ELIDED TO HASH-BUCKET LUCK
    if (candidates.size() > 1)
      candidates.sort(Comparator.comparing(TypeIndex::getName));

    TypeIndex bestIndex = null;
    int bestPrefixLength = 0;

    for (final TypeIndex candidate : candidates) {
      final List<String> properties = candidate.getPropertyNames();

      int prefixLength = 0;
      while (prefixLength < properties.size() && andEqLeaves.containsKey(properties.get(prefixLength)))
        prefixLength++;

      if (prefixLength == 0)
        continue;

      // bestIndex IS GUARANTEED NON-null HERE WHEN prefixLength == bestPrefixLength: THE FIRST CANDIDATE TO EVER
      // QUALIFY (prefixLength > 0) ALWAYS TAKES THE prefixLength > bestPrefixLength BRANCH INSTEAD, SINCE
      // bestPrefixLength STARTS AT 0 AND ONLY A QUALIFYING CANDIDATE (prefixLength > 0) REACHES THIS LINE
      if (prefixLength > bestPrefixLength || (prefixLength == bestPrefixLength && !bestIndex.isUnique() && candidate.isUnique())) {
        bestIndex = candidate;
        bestPrefixLength = prefixLength;
      }
    }

    if (bestIndex == null)
      return false;

    final List<String> indexProperties = bestIndex.getPropertyNames();
    final Object[] keys = new Object[bestPrefixLength];
    for (int i = 0; i < bestPrefixLength; i++) {
      final SelectTreeNode leaf = andEqLeaves.get(indexProperties.get(i));
      keys[i] = rightValueOf(leaf);
    }

    final String trailingProperty = bestPrefixLength < indexProperties.size() ? indexProperties.get(bestPrefixLength) : null;
    // trailingProperty == null IFF bestPrefixLength == indexProperties.size() - I.E. EVERY PROPERTY OF THE INDEX IS
    // BOUND BY EQUALITY, NOT JUST A LEADING SUBSET OF THEM
    final boolean fullKeyMatch = trailingProperty == null;

    if (!fullKeyMatch) {
      // A PARTIAL-PREFIX MATCH SCANS EVERY ROW SHARING THE MATCHED PREFIX AND LEAVES ANY EQ-BOUND PROPERTY OUTSIDE
      // THAT PREFIX TO evaluateWhere() - IF ONE OF THOSE PROPERTIES ALREADY HAS ITS OWN STANDALONE *UNIQUE* INDEX (A
      // REAL SHAPE: A NON-UNIQUE COMPOSITE INDEX SERVING ONE QUERY PATTERN COEXISTING WITH A UNIQUE SINGLE-PROPERTY
      // INDEX ENFORCING A CONSTRAINT ON ANOTHER COLUMN - LocalDocumentType.indexesByProperties HAPPILY LETS BOTH
      // COEXIST), THAT STANDALONE INDEX IS GUARANTEED TO ANSWER THE QUERY MORE PRECISELY (AT MOST ONE ROW) THAN
      // SCANNING THE WHOLE PREFIX RANGE, SO DEFER TO THE PRE-EXISTING isTheNodeFullyIndexed()/filterWithIndexes()
      // PATH IN THAT CASE. A NON-UNIQUE STANDALONE INDEX GIVES NO SUCH GUARANTEE - IT COULD BE LESS SELECTIVE THAN
      // THE COMPOSITE PREFIX'S OWN COMBINED LEADING PROPERTIES (E.G. A LOW-CARDINALITY FLAG), AND THIS METHOD HAS NO
      // COST-BASED WAY TO COMPARE THE TWO - SO IT IS DELIBERATELY NOT ENOUGH TO TRIGGER DEFERRAL ON ITS OWN. A
      // PROPERTY ALREADY COVERED BY THE MATCHED PREFIX ITSELF IS EXEMPT EITHER WAY: THE PREFIX SCAN IS AT LEAST AS
      // SELECTIVE FOR THAT PROPERTY AS A STANDALONE INDEX ON IT ALONE WOULD BE.
      final Set<String> matchedPrefixProperties = new HashSet<>(indexProperties.subList(0, bestPrefixLength));
      for (final String property : andEqLeaves.keySet()) {
        if (matchedPrefixProperties.contains(property))
          continue;
        final TypeIndex standaloneIndex = select.fromType.getPolymorphicIndexByProperties(property);
        if (standaloneIndex != null && standaloneIndex.isUnique())
          return false;
      }
    }

    // #15881: A DOUBLE OR FLOAT LOOKED UP IN A DECIMAL COLUMN IS EQUAL TO SEVERAL KEYS OF IT, SO THE LOOKUP READS THE KEYS AROUND IT AND
    // evaluateWhere() DROPS THE ONES THAT ARE NOT EQUAL. THE PREFIX THEN SPANS MORE THAN ONE KEY: WHAT FOLLOWS IT IS NOT IN ORDER
    final Type[] keyTypes = bestIndex.getKeyTypes();
    final boolean widened = FloatingKeyBound.hasLossyDecimal(keyTypes, keys);

    final boolean orderByElided = !widened && select.orderBy != null && select.orderBy.size() == 1 && trailingProperty != null
        && select.orderBy.getFirst().getFirst().equals(trailingProperty) && !SelectExecutionPlanner.keysOrderOtherThanValues(bestIndex);

    // A KEY SHORTER THAN THE INDEX'S FULL ARITY IS A PREFIX, NOT AN EXACT KEY: get() PERFORMS A SINGLE POSITIONAL
    // LOOKUP AND ONLY RETURNS EVERY MATCH WHEN THE KEY'S ARITY MATCHES THE INDEX'S OWN EXACTLY, SO A PREFIX MUST GO
    // THROUGH range() WITH EQUAL (INCLUSIVE) BEGIN/END BOUNDS INSTEAD - SEE LSMTreeIndexCompacted's "PARTIAL KEY
    // COMPARISON...MATCHES BY PREFIX" (PURPOSE=2).
    final boolean ascendingOrder = orderByElided ? select.orderBy.getFirst().getSecond() : true;
    readingIndex(bestIndex);
    final IndexCursor cursor;
    if (widened)
      cursor = rangeAroundDecimals(bestIndex, keyTypes, keys);
    else
      cursor = fullKeyMatch ? bestIndex.get(keys) : bestIndex.range(ascendingOrder, keys, true, keys, true);

    if (cursor == null)
      return false;

    if (usedIndexes == null)
      usedIndexes = new ArrayList<>();
    // fetchResultInCaseOfOrderBy()'S TRIVIAL-MATCH CHECK KEYS OFF usedIndexes.getFirst().property/order: RECORD THE
    // TRAILING PROPERTY (NOT THE LAST *MATCHED* ONE) WHEN THE ORDER BY WAS ELIDED, SO IT RECOGNIZES THE RANGE SCAN AS
    // ALREADY SATISFYING THE ORDER BY AND SKIPS THE FULL MATERIALIZE-AND-SORT FALLBACK.
    // A WIDENED SEEK IS ORDERED BY ITS FIRST PROPERTY ONLY (#15881).
    final String orderedProperty = orderByElided ? trailingProperty : indexProperties.get(widened ? 0 : bestPrefixLength - 1);
    usedIndexes.add(new IndexInfo(bestIndex, orderedProperty, ascendingOrder));
    cursors.add(cursor);

    // THE CANDIDATE CAP (SEE #6565's computeExactCandidateLimit()) IS SAFE ONLY WHEN THIS CURSOR EXACTLY REPRODUCES
    // THE WHOLE WHERE-TREE'S RESULT SET (EVERY LEAF WAS CONSUMED BY THE MATCHED PREFIX, NOTHING LEFT FOR
    // evaluateWhere() TO DISCARD) AND THE ORDER BY, IF ANY, IS ALREADY SATISFIED BY THE CURSOR ITSELF - OTHERWISE
    // fetchResultInCaseOfOrderBy()'S FULL-DRAIN SORT NEEDS EVERY MATCH, NOT JUST skip + limit OF THEM.
    final boolean exactMatch = !widened && bestPrefixLength == countAndLeaves(select.rootTreeElement) && answersExactly(bestIndex)
        && !spansBucketsOutsideTheScope(bestIndex);
    indexCandidateLimit = exactMatch && (select.orderBy == null || orderByElided) ? computeExactCandidateLimit() : -1;

    return true;
  }

  /**
   * True when {@code node} and everything under it is connected purely by {@code and} (through the synthetic
   * {@code run} wrapper {@link Select#compile()} adds around a single bare leaf - see {@link #soleExactLeaf}) with
   * no {@code or}/{@code not} anywhere. Only such a tree can be safely resolved through one composite-index prefix
   * match: an {@code or}/{@code not} would need the same per-branch reasoning {@link #isTheNodeFullyIndexed} already
   * does for the single-property case, which this method deliberately leaves untouched.
   */
  private boolean isPureAndConjunction(final SelectTreeNode node) {
    if (!(node.left instanceof SelectTreeNode))
      return true;
    if (node.operator == SelectOperator.run)
      return isPureAndConjunction((SelectTreeNode) node.left);
    if (node.operator != SelectOperator.and)
      return false;
    return isPureAndConjunction((SelectTreeNode) node.left) && (node.right == null || isPureAndConjunction((SelectTreeNode) node.right));
  }

  /**
   * Collects every {@code eq} leaf of a {@link #isPureAndConjunction} tree, keyed by property name. A leaf using any
   * other operator (a range, an {@code in_op}, ...) is simply left out of the map: a composite-index prefix match
   * only needs the leading properties bound by equality, and every leaf stays in the tree regardless for the final
   * {@link #evaluateWhere} pass.
   */
  private void collectAndEqLeaves(final SelectTreeNode node, final Map<String, SelectTreeNode> target) {
    if (!(node.left instanceof SelectTreeNode)) {
      if (node.operator == SelectOperator.eq && node.left instanceof SelectPropertyValue leftProperty
          && !(node.right instanceof SelectPropertyValue))
        target.putIfAbsent(leftProperty.propertyName, node);
      return;
    }
    collectAndEqLeaves((SelectTreeNode) node.left, target);
    if (node.right != null)
      collectAndEqLeaves((SelectTreeNode) node.right, target);
  }

  /**
   * Counts every leaf (regardless of operator) of a {@link #isPureAndConjunction} tree - used by
   * {@link #matchCompositeIndex} to tell whether the matched prefix consumed the whole where-tree.
   */
  private int countAndLeaves(final SelectTreeNode node) {
    if (!(node.left instanceof SelectTreeNode))
      return 1;
    int count = countAndLeaves((SelectTreeNode) node.left);
    if (node.right != null)
      count += countAndLeaves((SelectTreeNode) node.right);
    return count;
  }

  /**
   * The candidate cap for an exactly-indexed where-tree: {@code skip + limit} records are needed downstream (skip
   * consumed first, then limit), not just {@code limit}. On overflow this deliberately falls back to {@code -1}
   * (uncapped) rather than clamping to {@code Integer.MAX_VALUE}: a {@code skip}/{@code limit} pair that overflows
   * an {@code int} is already pathological, and {@code -1} is the same "run uncapped" value used everywhere else
   * in this class when the cap can't be trusted, instead of introducing a second sentinel with the same meaning.
   */
  private int computeExactCandidateLimit() {
    if (select.limit < 0)
      return -1;
    final long sum = (long) Math.max(0, select.skip) + select.limit;
    return sum > Integer.MAX_VALUE ? -1 : (int) sum;
  }

  /**
   * Whether keys of an index, already converted to its own key form and deduplicated by {@code equals()} once
   * canonicalized, are different keys of the index too, so their probes cannot return the same record. True when they are
   * all of one class whose {@code equals()} is the comparator's equality once canonicalized; a {@code byte[]}, whose
   * {@code equals()} is identity, or a mix of classes, is answered with a dedup of the records instead.
   */
  private static boolean areDistinctByEquals(final List<Object> keys) {
    final Class<?> keyClass = keys.getFirst() != null ? keys.getFirst().getClass() : null;
    if (keyClass != String.class && keyClass != Integer.class && keyClass != Long.class && keyClass != Short.class
        && keyClass != Byte.class && keyClass != Boolean.class && keyClass != Double.class && keyClass != Float.class
        && keyClass != BigDecimal.class && keyClass != RID.class)
      return false;
    for (final Object key : keys)
      if (key == null || key.getClass() != keyClass)
        return false;
    return true;
  }

  /**
   * Whether a probe of {@code index} returns only records the where-tree keeps. A folded (COLLATE ci) index answers
   * {@code 'Smith'} with every record whose value differs from it only in case, and {@code evaluateWhere()} discards the
   * extras: a cap on the candidates pulled would then stop on records about to be discarded, before reaching the ones
   * that match (issue #9613). Whether the query sorts is irrelevant: the defect is in which candidates are pulled. A DURATION
   * index answers an equality probe exactly (its keys are equal exactly when the durations are), only its ORDER differs from
   * the values', so it is not {@link SelectExecutionPlanner#keysOrderOtherThanValues(Index)} that applies here (issue #14253).
   */
  private static boolean answersExactly(final Index index) {
    return !SelectExecutionPlanner.holdsFoldedKeys(index);
  }

  /**
   * The tree's one and only indexed leaf whose index cursor, if built, would return exactly the records matching
   * the whole tree, with nothing left for {@code evaluateWhere()} to discard afterward - {@code null} if no such
   * leaf exists. Only a bare leaf qualifies (through the synthetic {@code run} wrapper, see below): an
   * {@code is_null}/{@code is_not_null} leaf never gets a cursor, and under an {@code and} at most one child's
   * cursor is kept when either side's index is unique (see {@link #filterWithIndexesFinalNode}) - when neither
   * side is unique, both children's cursors survive and {@link MultiIndexCursor} unions rather than intersects
   * them, a superset {@code evaluateWhere()} must still narrow down. Either way the discarded or extra conjunct is
   * still checked later against a stream a cap would have already truncated or under-counted. {@code not} is
   * conservatively treated the same way.
   * <p>
   * {@code or} is conservatively excluded too, even though {@link MultiIndexCursor} merges its children's cursors
   * into the same shape as the boolean union: that merge is a plain k-way merge with no RID dedup, so two branches
   * whose match sets overlap (same-property ranges that overlap, or two different properties a single record can
   * both satisfy - not provable disjoint from the where-tree's shape alone) make the same record surface as two
   * separate candidates, each burning one unit of the cap before {@link SelectIterator}/{@code executeCount()}'s
   * downstream {@code filterOutRecords} dedup ever sees it. That can exhaust the cap on duplicates before enough
   * distinct matches are found - the same "cap spent before the filtering it needs to survive" defect this class
   * exists to fix, just reachable again through the "or is exact" path. An {@code in_op} leaf's own internal
   * per-value cursors don't have this problem <i>for the indexes this method can actually resolve</i>: the values are
   * deduplicated, and the nested merge returns each record once whenever two of them may still be one key to the index
   * (#9614), so on a single-valued property no record is yielded twice - but that
   * assumption only holds because a {@code BY ITEM}/{@code BY KEY}/{@code BY VALUE} index (one document can
   * contribute multiple entries for the same list/map property, breaking disjointness the same way {@code or} does)
   * is registered under a property-name key carrying that literal suffix, which the fluent {@code Select} API this
   * class serves has no way to produce - see #6578 if that ever changes. That dedup-free merge happens once, inside
   * {@link #filterWithIndexesFinalNode}'s own {@code in_op} handling, not through a top-level {@code or}, so
   * {@code in_op} is unaffected by excluding {@code or} here. An {@code or} also always adds one {@link IndexInfo}
   * per leaf to {@link #usedIndexes}, so {@code usedIndexes.size() == 1} - the trivial-match precondition
   * {@link SelectIterator#fetchResultInCaseOfOrderBy} itself requires - can never hold for it either way.
   * <p>
   * {@code Select.compile()} always finalizes the tree with a trailing {@code setLogic(SelectOperator.run)}
   * ({@link Select#compile}); when the where-clause is a single bare condition with no {@code and()}/{@code or()},
   * that call runs its "1ST TIME ONLY" branch and wraps the leaf in a synthetic {@code run} node whose {@code right}
   * is always {@code null} ({@link Select#setLogic}) - {@code run} is otherwise never used as a tree operator, so it
   * is treated here as a transparent pass-through to its {@code left} child.
   * <p>
   * Callers must invoke this before {@link #filterWithIndexes}, which prunes a losing {@code and} sibling's
   * {@code node.index} as a side effect of building the winning side's cursor - harmless today only because
   * {@code and} is unconditionally disqualified above regardless of {@code node.index}. The moment that
   * disqualification is ever loosened, this ordering becomes load-bearing: calling this method after that pruning
   * has run could read a {@code node.index} the pruning already cleared.
   */
  private SelectTreeNode soleExactLeaf(final SelectTreeNode node) {
    if (node == null)
      return null;

    // node.index != null MEANS "isTheNodeFullyIndexed() FOUND AN INDEX ON THIS LEAF'S PROPERTY AND ITS OPERATOR IS
    // CURSOR-BUILDABLE" (SEE CURSOR_BUILDABLE_OPERATORS, FIXED BY #6577) - SO A BARE neq/like/ilike LEAF NO LONGER
    // REACHES HERE WITH node.index SET, AND THIS METHOD DOESN'T NEED TO KNOW ABOUT THAT DISTINCTION ITSELF.
    if (!(node.left instanceof SelectTreeNode))
      return node.index != null ? node : null;

    if (node.operator == SelectOperator.run)
      return soleExactLeaf((SelectTreeNode) node.left);

    return null;
  }

  /**
   * True when there is no {@code orderBy} at all, or when the single {@code leaf}'s ascending index scan trivially
   * satisfies it - mirroring {@link SelectIterator#fetchResultInCaseOfOrderBy}'s own trivial-match check
   * ({@code usedIndexes.size() == 1} and matching property/direction). When it does NOT trivially match, that
   * method drains the iterator fully and sorts in memory, so the candidate cap must stay off: capping at
   * {@code skip + limit} would let the sort see only the first few candidates in ascending scan order instead of
   * every match.
   */
  private boolean isOrderBySafeForCap(final SelectTreeNode leaf) {
    if (select.orderBy == null)
      return true;
    if (leaf == null || select.orderBy.size() != 1 || SelectExecutionPlanner.keysOrderOtherThanValues(leaf.index))
      return false;
    final Pair<String, Boolean> orderBy = select.orderBy.getFirst();
    // UNCHECKED CAST IS SAFE: leaf CAME FROM soleExactLeaf(), WHICH ONLY EVER RETURNS A NODE WHOSE node.index IS
    // NON-null - AND isTheNodeFullyIndexed() ONLY EVER SETS node.index AFTER THIS EXACT SAME CAST ON node.left
    // ALREADY SUCCEEDED
    return orderBy.getSecond() && orderBy.getFirst().equals(((SelectPropertyValue) leaf.left).propertyName);
  }

  private void filterWithIndexes(final SelectTreeNode node, final List<IndexCursor> cursors) {
    if (!(node.left instanceof SelectTreeNode))
      filterWithIndexesFinalNode(node, cursors);
    else {
      filterWithIndexes((SelectTreeNode) node.left, cursors);
      if (node.right != null)
        filterWithIndexes((SelectTreeNode) node.right, cursors);
    }
  }

  private void filterWithIndexesFinalNode(final SelectTreeNode node, final List<IndexCursor> cursors) {
    if (node.index == null)
      return;

    // #6577: node.index != null ONLY MEANS THE PROPERTY HAS AN INDEX, NOT THAT THIS OPERATOR CAN BE TURNED INTO A
    // CURSOR - isTheNodeFullyIndexed() NOW GUARDS AGAINST THIS TOO (SEE CURSOR_BUILDABLE_OPERATORS), BUT THIS CHECK
    // STAYS AS A CHEAP DEFENSIVE MIRROR OF THE SWITCH BELOW IN CASE THAT INVARIANT IS EVER LOOSENED ELSEWHERE.
    if (!CURSOR_BUILDABLE_OPERATORS.contains(node.operator))
      return;

    if (!isCursorSoundOnPath(node))
      return;

    final Object rightValue = rightValueOf(node);
    final String propertyName = ((SelectPropertyValue) node.left).propertyName;

    // ALWAYS SCAN THE INDEX IN ASCENDING ORDER TO SELECT THE MATCHING ROWS. THE SCAN DIRECTION IS DELIBERATELY DECOUPLED FROM
    // THE ORDER BY DIRECTION: A DESCENDING ORDER BY IS SERVED BY THE IN-MEMORY SORT IN SelectIterator (SEE ISSUE #5079). A
    // DESCENDING INDEX SCAN WITH AN OPEN (null) BOUND IS NOT A SUPPORTED CURSOR SHAPE HERE AND USED TO RETURN AN EMPTY RESULT.
    final boolean ascendingOrder = true;

    readingIndex(node.index);
    final IndexCursor cursor;
    if (node.operator == SelectOperator.eq)
      cursor = lookup(node.index, rightValue);
    else if (node.operator == SelectOperator.in_op) {
      // IN: multi-point index lookup
      if (rightValue instanceof Collection<?> collection) {
        // IN IS SET MEMBERSHIP, AND TWO DIFFERENT VALUES CAN BE ONE KEY TO THE INDEX (1, 1L AND '1' ON AN INTEGER KEY, 'a'
        // AND 'A' ON A FOLDED ONE): EACH VALUE IS TAKEN IN THE INDEX'S OWN KEY FORM AND EACH KEY IS PROBED ONCE, OR ITS
        // RECORDS CAME BACK ONCE PER REPEAT (#9614). THE KEY FORM IS ALSO WHAT THE MERGE BELOW COMPARES: THE RAW VALUES
        // OF A MIXED LIST ARE NOT COMPARABLE BY THE INDEX'S COMPARATOR ('1' AGAINST AN INTEGER KEY RAISED A
        // ClassCastException). A VALUE THE KEY TYPE CANNOT READ IS NO KEY OF THE INDEX AND MATCHES NO ROW, AS ITS
        // LOOKUP ALREADY ANSWERED (#8888)
        final Set<Object> probed = new HashSet<>();
        final List<Object> keys = new ArrayList<>(collection.size());
        final boolean decimalKey = leadingKeyType(node.index) == BinaryTypes.TYPE_DECIMAL;
        boolean widened = false;
        for (final Object item : collection) {
          // #15881: A DOUBLE OR FLOAT IS EQUAL TO SEVERAL DECIMAL KEYS, SO IT IS PROBED AS IT IS, FOR THE KEYS AROUND IT, AND NOT AS THE ONE
          // DECIMAL IT CONVERTS TO. ITS PROBE CAN OVERLAP ANOTHER ONE: THE MERGE BELOW RETURNS EACH RECORD ONCE
          if (decimalKey && FloatingKeyBound.isLossy(BinaryTypes.TYPE_DECIMAL, item)) {
            widened = true;
            if (probed.add(item))
              keys.add(item);
            continue;
          }
          final Object key;
          try {
            key = node.index.convertLookupKeys(new Object[] { item })[0];
          } catch (final IllegalArgumentException e) {
            continue;
          }
          // A KEY TYPE THAT READS AN UNREADABLE VALUE AS null (A DATE KEY) WOULD PROBE THE NULL KEY, WHOSE ROWS NEVER MATCH
          // THE VALUE: NOT A KEY OF THE INDEX EITHER
          if (key == null && item != null)
            continue;
          if (probed.add(BinaryComparator.canonicalizeForByteEquality(key)))
            keys.add(key);
        }
        final List<IndexCursor> inCursors = new ArrayList<>(keys.size());
        try {
          for (final Object key : keys)
            inCursors.add(lookup(node.index, key));
        } catch (final RuntimeException e) {
          // NO MERGE OWNS THEM YET, AND A RANGE READS LAZILY: LEFT OPEN, IT WOULD KEEP THE FILES IT READS FROM BEING DROPPED
          closeQuietly(inCursors);
          throw e;
        }
        // DELIBERATE, NOT JUST CONVENIENT REUSE: THE OUTER MultiIndexCursor NEVER PULLS MORE THAN indexCandidateLimit
        // CANDIDATES ACROSS ALL ITS CHILDREN COMBINED, SO NO SINGLE VALUE'S NESTED CURSOR CAN LEGITIMATELY NEED MORE.
        // THE MERGE ALSO RETURNS EACH RECORD ONCE WHEN equals() CANNOT VOUCH THAT THE KEYS ARE DIFFERENT (A byte[], SAY)
        cursor = inCursors.isEmpty() ?
            new TempIndexCursor(Collections.emptyList()) :
            new MultiIndexCursor(inCursors, indexCandidateLimit, ascendingOrder, true,
                inCursors.size() > 1 && (widened || !areDistinctByEquals(keys)));
      } else
        cursor = lookup(node.index, rightValue);
    } else if (node.operator == SelectOperator.between) {
      // BETWEEN: range scan
      if (rightValue instanceof Object[] range && range.length == 2) {
        final Object from = decimalLowerBound(node.index, integralLowerBound(node.index, range[0]));
        final Object to = decimalUpperBound(node.index, integralUpperBound(node.index, range[1]));
        // 12.2 BETWEEN 12.7 maps to [13, 12]: an empty range, which the index is not asked to read backwards, as in SQL and Cypher
        if (from == NO_KEY || to == NO_KEY || ((from != range[0] || to != range[1]) && from instanceof Number lower
            && to instanceof Number upper && lower.longValue() > upper.longValue()))
          cursor = new TempIndexCursor(Collections.emptyList());
        else {
          final Object[] endKeys = to == ANY_KEY ? null : new Object[] { keyAbove(node.index, to) };
          cursor = from == ANY_KEY ?
              node.index.range(ascendingOrder, keysPastTheNullKeys(node.index), false, endKeys, true) :
              node.index.range(ascendingOrder, new Object[] { keyBelow(node.index, from) }, true, endKeys, true);
        }
      } else
        return;
    } else if (node.operator == SelectOperator.gt || node.operator == SelectOperator.ge) {
      // A bound no integral key equals (12.5, 1e19) is moved onto the smallest key above it, inclusive (issue #9021)
      final Object from = decimalLowerBound(node.index, integralLowerBound(node.index, rightValue));
      if (from == NO_KEY)
        cursor = new TempIndexCursor(Collections.emptyList());
      else if (from == ANY_KEY)
        cursor = node.index.range(ascendingOrder, keysPastTheNullKeys(node.index), false, null, false);
      else
        // a mapped bound is a key, read inclusive, and so is the key next to a bound the key type cannot hold (issue #15881)
        cursor = node.index.range(ascendingOrder, new Object[] { keyBelow(node.index, from) },
            node.operator == SelectOperator.ge || isInexactIntegralBound(node.index, rightValue) || isLossyBound(node.index, from), null,
            false);
    } else if (node.operator == SelectOperator.lt || node.operator == SelectOperator.le) {
      // ... and the greatest key below it. The range starts past the null keys, which sort first: a candidate cap (a limit) was
      // spent on them, and the condition then dropped every one
      final Object to = decimalUpperBound(node.index, integralUpperBound(node.index, rightValue));
      cursor = to == NO_KEY ?
          new TempIndexCursor(Collections.emptyList()) :
          node.index.range(ascendingOrder, keysPastTheNullKeys(node.index), false,
              to == ANY_KEY ? null : new Object[] { keyAbove(node.index, to) },
              node.operator == SelectOperator.le || isInexactIntegralBound(node.index, rightValue) || isLossyBound(node.index, to));
    } else
      return;

    if (cursor == null)
      return;

    // BELT AND BRACES: every tree Select builds gives a bare leaf the synthetic `run` root, so a root leaf has a
    // parent - but a caller assembling SelectTreeNodes directly need not, and a NullPointerException is no way to
    // find that out (found by CodeRabbit).
    final SelectTreeNode parentNode = node.getParent();
    if (parentNode != null && parentNode.operator == SelectOperator.and && parentNode.left == node) {
      if (!node.index.isUnique()) {
        // CHECK IF THERE IS ANOTHER INDEXED NODE ON THE SIBLING THAT IS UNIQUE (TO PREFER TO THIS)
        final TypeIndex rightIndex = ((SelectTreeNode) parentNode.right).index;
        if (rightIndex != null && rightIndex.isUnique()) {
          // DO NOT USE THIS INDEX (NOT UNIQUE), NOT WORTH IT. NOBODY ELSE CLOSES ITS CURSOR
          cursor.close();
          node.index = null;
          return;
        }
      } else {
        // REMOVE THE INDEX ON THE SIBLING NODE
        // TODO CALCULATE WHICH ONE IS FASTER AND REMOVE THE SLOWER ONE
        ((SelectTreeNode) parentNode.right).index = null;
      }
    }

    if (usedIndexes == null)
      usedIndexes = new ArrayList<>();

    usedIndexes.add(new IndexInfo(node.index, propertyName, ascendingOrder));
    cursors.add(cursor);
  }

  /**
   * Decides whether an index cursor built for {@code leaf} is SOUND, by looking at the whole path from the leaf up
   * to the root rather than only at the leaf's immediate sibling.
   * <p>
   * The union of the cursors {@link #filterWithIndexesFinalNode} builds is the ONLY candidate set the query ever
   * evaluates ({@link #lookForIndexes} feeds it straight into {@link #buildIterator}), so a cursor is admissible
   * only when every record that could satisfy the whole WHERE is guaranteed to be inside that union. Two ancestors
   * can break that guarantee, and #8048 showed both were only checked one level up:
   * <ul>
   *   <li><b>{@code or}</b> - a branch of an {@code or} may only contribute a cursor when the OTHER branch also
   *   contributes one covering all of its own matches, otherwise the other branch's records are never offered to
   *   {@link #evaluateWhere}. Checking only {@code leaf.getParent()} missed every leaf nested deeper: in
   *   {@code b = 1 and a = 0 or b = 2} the indexed leaf {@code a = 0} has the {@code and} as its parent, so the
   *   gate never fired, the candidate set collapsed to "records with a = 0" and the whole {@code b = 2} branch was
   *   silently dropped - 2 rows instead of 7, and only once an index on {@code a} existed.</li>
   *   <li><b>{@code not}</b> - a cursor under a negation yields exactly the records the negation REJECTS (#6575),
   *   so the query would answer with zero rows. The old check looked at the direct parent alone, which leaves
   *   {@code not (a = 1 and b = 2)} exposed: the leaf's parent is the {@code and}, the {@code not} is one level
   *   further up, and the positive cursor was built anyway.</li>
   * </ul>
   * A {@code run} ancestor (the synthetic root {@link Select#compile} adds) and an {@code and} ancestor impose no
   * condition: an {@code and} narrows, so a cursor covering one conjunct is always a superset of the conjunction.
   *
   * @return {@code true} when no ancestor forbids the cursor
   */
  private boolean isCursorSoundOnPath(final SelectTreeNode leaf) {
    SelectTreeNode child = leaf;
    for (SelectTreeNode ancestor = leaf.getParent(); ancestor != null; ancestor = ancestor.getParent()) {
      if (ancestor.operator == SelectOperator.not)
        return false;

      if (ancestor.operator == SelectOperator.or) {
        // THE SIBLING IS THE CHILD THAT IS NOT THE ONE WE CAME UP THROUGH. A NON-node SIBLING (OR A MISSING ONE)
        // CAN NEVER BE ANSWERED BY AN INDEX, SO IT DISQUALIFIES THIS BRANCH JUST AS AN UN-INDEXED ONE WOULD
        final Object sibling = ancestor.right == child ? ancestor.left : ancestor.right;
        if (!(sibling instanceof SelectTreeNode siblingNode) || !isTheNodeFullyIndexed(siblingNode))
          return false;
      }

      child = ancestor;
    }
    return true;
  }

  /**
   * Considers a fully indexed node when both properties are indexed or only one with an AND operator.
   */
  private boolean isTheNodeFullyIndexed(final SelectTreeNode node) {
    if (node == null)
      return true;

    if (!(node.left instanceof SelectTreeNode)) {
      // #6577: A LEAF IS "INDEXED" ONLY WHEN filterWithIndexesFinalNode()'S SWITCH CAN ACTUALLY BUILD A CURSOR FOR
      // ITS OPERATOR - is_null/is_not_null WERE THE ONLY EXCLUSION HERE BEFORE, BUT neq/like/ilike NEVER PRODUCE A
      // CURSOR EITHER (SEE CURSOR_BUILDABLE_OPERATORS). A neq/like/ilike LEAF MUST FALL BACK TO A FULL SCAN, SAME AS
      // is_null/is_not_null, RATHER THAN LET AN or SIBLING TREAT IT AS INDEXED AND SILENTLY DROP ITS MATCHES.
      if (!CURSOR_BUILDABLE_OPERATORS.contains(node.operator))
        return false;

      if (!(node.right instanceof SelectPropertyValue)) {
        final TypeIndex found = select.fromType.getPolymorphicIndexByProperties(
            ((SelectPropertyValue) node.left).propertyName);
        // A FULL_TEXT index answers by token and misses a value with none: the cursor must hold every match (#8439)
        // getPropertyNamesIfExactKeyLookup() AND NOT getType(): THE TYPE OF AN INDEX A CONCURRENT DDL IS CREATING OR
        // DROPPING IS NULL (#9331)
        TypeIndex propertyIndex = found != null && found.getPropertyNamesIfExactKeyLookup() != null ? found : null;
        // A COLLATE ci index holds lower-cased keys: a range over it is not the case sensitive range the leaf asks for and
        // loses rows no residual filter can bring back, so the scan answers it (#9302). A HASH index answers by key only and
        // refuses a range, which is a scan as well (#12677). So does an index that keys the text of an undeclared property: its
        // range is the range of the text of the bound, which reads 12 below 7 (#14484), and a DURATION index, which orders its keys
        // by component, not by length (#14253)
        if (propertyIndex != null && RANGE_OPERATORS.contains(node.operator)
            && (!propertyIndex.supportsOrderedIterations() || SelectExecutionPlanner.keysOrderOtherThanValues(propertyIndex)))
          propertyIndex = null;
        // A HASH index finds one DECIMAL key for a DOUBLE or FLOAT, which is equal to several, and cannot read the ones around it: the
        // scan answers it (#15881). Decided here, on the value, for an OR sibling not to take the leaf for an indexed one
        if (propertyIndex != null && !propertyIndex.supportsOrderedIterations() && hasLossyBound(node, propertyIndex))
          propertyIndex = null;

        // Cleared as well as set: a compiled select runs again with other parameter values, and the index of the previous run must
        // not be read for a value it cannot answer
        node.index = propertyIndex;

        return propertyIndex != null;
      }
    } else {
      final boolean leftIsIndexed = isTheNodeFullyIndexed((SelectTreeNode) node.left);
      final boolean rightIsIndexed = isTheNodeFullyIndexed((SelectTreeNode) node.right);

      if (node.operator.equals(SelectOperator.and))
        // AND: ONE OR BOTH MEANS INDEXED - THE CURSOR FOR EITHER CONJUNCT ALREADY CONTAINS EVERY RECORD SATISFYING
        // THE CONJUNCTION, AND evaluateWhere() NARROWS IT DOWN
        return leftIsIndexed || rightIsIndexed;
      else if (node.operator.equals(SelectOperator.or))
        // #8048: OR NEEDS *BOTH*. THIS ARM USED TO CARRY THE SAME EXPRESSION AS THE and ARM ABOVE, WHOSE "ONE OR
        // BOTH MEANS INDEXED" COMMENT IS THE RULE FOR AND ONLY. WITH ||, A COMPOSITE SIBLING LIKE (b = 1 or a = 2)
        // REPORTED ITSELF FULLY INDEXED ON THE STRENGTH OF a = 2 ALONE, THE LEAF ON THE OTHER SIDE OF THE OUTER OR
        // GOT ITS CURSOR, AND EVERY RECORD MATCHING b = 1 ONLY WAS NEVER EVEN LOOKED AT
        return leftIsIndexed && rightIsIndexed;
      else if (node.operator.equals(SelectOperator.not))
        // #8048/#8059: NEVER. A CURSOR UNDER A NEGATION IS THE SET OF RECORDS THE NEGATION REJECTS (#6575), SO
        // filterWithIndexesFinalNode() REFUSES TO BUILD ONE FOR ANY LEAF BELOW A not - AND A BRANCH THAT CONTRIBUTES
        // NO CURSOR IS EXACTLY WHAT AN or SIBLING MUST NOT BE TOLD IS "INDEXED". REPORTING leftIsIndexed HERE WAS
        // THE #6577 DEFECT IN A DIFFERENT SHAPE: or(a = 1, not (b = 2)) DROPPED THE WHOLE NEGATED BRANCH. THE
        // RECURSION ABOVE STILL RAN, SO THE LEAF UNDERNEATH KEEPS THE node.index SIDE EFFECT IT ALWAYS HAD
        return false;
    }
    return false;
  }

  /** The right operand of an indexed leaf: the value of the parameter when it is one. */
  private static Object rightValueOf(final SelectTreeNode leaf) {
    return leaf.right instanceof SelectParameterValue value ? value.eval(null) : leaf.right;
  }

  private static boolean hasLossyBound(final SelectTreeNode leaf) {
    return hasLossyBound(leaf, leaf.index);
  }

  /**
   * Whether the right operand of {@code leaf}, or one of its values for an IN or a BETWEEN, is a number the key type of
   * {@code index} cannot hold (issue #15881): the index is then read around it, for more candidates than the records the leaf
   * selects, so they cannot be capped, and an index with no key order may miss some of these records.
   */
  private static boolean hasLossyBound(final SelectTreeNode leaf, final TypeIndex index) {
    final byte keyType = leadingKeyType(index);
    if (!FloatingKeyBound.isWidenable(keyType))
      return false;
    final Object rightValue = rightValueOf(leaf);
    if (leaf.operator == SelectOperator.in_op && rightValue instanceof Collection<?> collection) {
      for (final Object item : collection)
        if (FloatingKeyBound.isLossy(keyType, item))
          return true;
      return false;
    }
    if (leaf.operator == SelectOperator.between && rightValue instanceof Object[] range) {
      for (final Object bound : range)
        if (FloatingKeyBound.isLossy(keyType, bound))
          return true;
      return false;
    }
    return FloatingKeyBound.isLossy(keyType, rightValue);
  }

  private static boolean isLossyBound(final TypeIndex index, final Object bound) {
    return FloatingKeyBound.isLossy(leadingKeyType(index), bound);
  }

  /** The lower bound to seek with, inclusive: the key below a bound the key type cannot hold (issue #15881), else {@code bound}. */
  private static Object keyBelow(final TypeIndex index, final Object bound) {
    final byte keyType = leadingKeyType(index);
    return FloatingKeyBound.isLossy(keyType, bound) ? FloatingKeyBound.below(keyType, bound) : bound;
  }

  /** The upper-bound twin of {@link #keyBelow}. */
  private static Object keyAbove(final TypeIndex index, final Object bound) {
    final byte keyType = leadingKeyType(index);
    return FloatingKeyBound.isLossy(keyType, bound) ? FloatingKeyBound.above(keyType, bound) : bound;
  }

  private static byte leadingKeyType(final TypeIndex index) {
    final byte[] keyTypes = index.getBinaryKeyTypes();
    return keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : -1;
  }

  /**
   * The entries of the keys {@code value} can be equal to: those of its key, or those around it for a DOUBLE or FLOAT looked up in a
   * DECIMAL key (issue #15881). {@link #isTheNodeFullyIndexed} keeps the latter away from an index that cannot be read by range.
   */
  private static IndexCursor lookup(final TypeIndex index, final Object value) {
    final Object[] key = { value };
    final Type[] keyTypes = index.getKeyTypes();
    return FloatingKeyBound.hasLossyDecimal(keyTypes, key) ? rangeAroundDecimals(index, keyTypes, key) : index.get(key);
  }

  private static IndexCursor rangeAroundDecimals(final TypeIndex index, final Type[] keyTypes, final Object[] key) {
    return index.range(true, FloatingKeyBound.widenedDecimals(keyTypes, key, false), true,
        FloatingKeyBound.widenedDecimals(keyTypes, key, true), true);
  }

  public static Object evaluateValue(final Document record, final Object value) {
    if (value == null)
      return null;
    else if (value instanceof SelectTreeNode node)
      return node.eval(record);
    else if (value instanceof SelectRuntimeValue runtimeValue)
      return runtimeValue.eval(record);
    return value;
  }

  public Map<String, Object> metrics() {
    return Map.of("evaluatedRecords", evaluatedRecords, "usedIndexes", usedIndexes != null ? usedIndexes.size() : 0);
  }

  boolean evaluateWhere(final Document record) {
    ++evaluatedRecords;
    final Object result = select.rootTreeElement.eval(record);
    if (result instanceof Boolean boolean1)
      return boolean1;
    throw new IllegalArgumentException("A boolean result was expected but '" + result + "' was returned");
  }

  /**
   * The lower bound to seek an index with: {@code bound} itself, or, when the leading key is integral and no key equals it
   * (12.5, 1e19), the smallest key above it, to be read inclusive, or {@link #NO_KEY} when there is none (issue #9021). The
   * callers tell a mapped bound by identity ({@code from != bound}), which is safe: a mapped key is an integral number in range,
   * so it is never the inexact bound it replaces.
   */
  private static Object integralLowerBound(final TypeIndex index, final Object bound) {
    final byte keyType = leadingIntegralKeyType(index);
    if (!IntegralKeyBound.isInexact(keyType, bound))
      return bound;
    final Number mapped = IntegralKeyBound.ceiling(keyType, (Number) bound);
    return mapped == null ? NO_KEY : mapped;
  }

  /** The upper-bound twin of {@link #integralLowerBound}: the greatest key below an inexact bound. */
  private static Object integralUpperBound(final TypeIndex index, final Object bound) {
    final byte keyType = leadingIntegralKeyType(index);
    if (!IntegralKeyBound.isInexact(keyType, bound))
      return bound;
    final Number mapped = IntegralKeyBound.floor(keyType, (Number) bound);
    return mapped == null ? NO_KEY : mapped;
  }

  /**
   * The lower bound to seek an index with once a DECIMAL key meets an infinite or NaN {@code double}/{@code float} bound, which
   * has no decimal form, so the index would refuse it and answer no row (issue #12694). A scan orders it against a decimal in
   * {@code double}: negative infinity holds for every key ({@link #ANY_KEY}), positive infinity and NaN for none
   * ({@link #NO_KEY}). Any other bound is returned as it is.
   */
  private static Object decimalLowerBound(final TypeIndex index, final Object bound) {
    if (!isNonFiniteDecimalBound(index, bound))
      return bound;
    return ((Number) bound).doubleValue() == Double.NEGATIVE_INFINITY ? ANY_KEY : NO_KEY;
  }

  /** The upper-bound twin of {@link #decimalLowerBound}: positive infinity and NaN hold for every key, negative infinity for none. */
  private static Object decimalUpperBound(final TypeIndex index, final Object bound) {
    if (!isNonFiniteDecimalBound(index, bound))
      return bound;
    return ((Number) bound).doubleValue() == Double.NEGATIVE_INFINITY ? NO_KEY : ANY_KEY;
  }

  private static boolean isNonFiniteDecimalBound(final TypeIndex index, final Object bound) {
    if (!(bound instanceof Number number) || Type.isFinite(number))
      return false;
    final Type[] keyTypes = index.getKeyTypes();
    return keyTypes != null && keyTypes.length > 0 && keyTypes[0] == Type.DECIMAL;
  }

  /**
   * The exclusive lower bound of a range with no lower bound of its own: past the null keys where the index holds them, as they
   * sort lowest and a comparison with null is never true, so they would only spend the candidate cap; else no bound.
   */
  private static Object[] keysPastTheNullKeys(final TypeIndex index) {
    return index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX ? new Object[] { null } : null;
  }

  /** Whether {@link #integralLowerBound}/{@link #integralUpperBound} replace {@code bound} with a key of the index. */
  private static boolean isInexactIntegralBound(final TypeIndex index, final Object bound) {
    return IntegralKeyBound.isInexact(leadingIntegralKeyType(index), bound);
  }

  private static byte leadingIntegralKeyType(final TypeIndex index) {
    final Type[] keyTypes = index.getKeyTypes();
    return IntegralKeyBound.binaryTypeOf(keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : null);
  }
}
