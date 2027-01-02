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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IntegralKeyBound;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.optimizer.RangePredicate;
import com.arcadedb.query.opencypher.optimizer.statistics.GraphStatisticsCache;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IndexEntrySkip;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.OrderedIndexRange;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.PhysicalOrderRidFetcher;
import com.arcadedb.query.sql.executor.QueryHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SelectExecutionPlanner;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.ScanPressureReporter;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAmount;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Consumer;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

/**
 * Physical operator that performs an index range scan for vertices.
 * Uses a range index to efficiently find vertices matching range predicates (>, <, >=, <=).
 *
 * Examples:
 * - WHERE age > 18 AND age < 65
 * - WHERE date >= $start
 * - WHERE price <= 100
 *
 * Cost: O(log N + M) where N is index size, M is matching rows
 * Cardinality: Estimated based on range selectivity (typically 10-30%)
 */
public class NodeIndexRangeScan extends AbstractPhysicalOperator {
  private static final BigDecimal GREATEST_DOUBLE = BigDecimal.valueOf(Double.MAX_VALUE);

  private final String variable;
  private final String label;
  private final String propertyName;
  private final List<RangePredicate> predicates;  // Store predicates for parameter resolution
  private final String indexName;
  /** Every property of the chosen index, in key order: a composite index is not registered under a single one. */
  private final List<String> indexProperties;
  private boolean adaptive;
  /**
   * Whether the plan relies on the rows coming in index key order, in the direction {@link #ascending} says, to answer
   * the statement's ORDER BY without sorting (issue #8422).
   */
  private boolean indexOrdered;
  private boolean ascending = true;
  /** Whether the scan reads the addresses of the whole range before it serves the first row, see {@link #setReadsEntriesFirst}. */
  private boolean readsEntriesFirst;
  /** The most addresses a range read first can hold: the largest array the JVM allocates. */
  private static final int MAX_ENTRIES   = Integer.MAX_VALUE - 8;
  /** What one address held by a range read first costs: an int and a long. */
  private static final int ENTRY_BYTES   = Integer.BYTES + Long.BYTES;
  private static final int FIRST_ENTRIES = 64;
  /** Where the vertices with no value for the key come in a scan that stands for a whole label, see {@link NullKeys}. */
  private NullKeys nullKeys = NullKeys.NONE;
  /**
   * How the calling thread's last execution was served, for the PROFILE that follows it on the same thread. Per thread
   * because the operator belongs to a cached plan that concurrent executions share; null before it decided. Not cleared
   * on close(): the PROFILE text is rendered after the execution closes. What stays behind is one Boolean per worker
   * thread per cached plan, weakly keyed on this operator, so it goes with the plan.
   */
  private final ThreadLocal<Boolean> servedByScan = new ThreadLocal<>();
  /** Whether the calling thread's last execution served the range by a parallel label scan. Same lifetime as {@link #servedByScan}. */
  private final ThreadLocal<Boolean> servedInParallel = new ThreadLocal<>();
  /**
   * The WHERE predicates that read only this scan's variable, evaluated on every vertex the scan serves (issue #11873). Only an
   * adaptive scan takes them: a label scan serving a large range evaluates them in the workers of a parallel scan, as a
   * filtered {@link NodeByLabelScan} does, rather than handing every vertex of the label to a Filter on the calling thread.
   */
  private BooleanExpression whereFilter;
  /**
   * Ranges of other indexes the same WHERE bounds, any of which can serve the scan in place of its own (issue #16307): each execution
   * reads the one with the fewest entries, see {@link #narrowestOf}. Only their range is used, never the rest of their state.
   */
  private List<NodeIndexRangeScan> alternatives = List.of();
  /** An equality or an IN of the same WHERE on another index, which serves the scan when it finds fewer entries (issue #16308). */
  private NodeIndexSeek equality;
  /** The index the calling thread's last execution read, when there was a choice. Same lifetime as {@link #servedByScan}. */
  private final ThreadLocal<String> servedByIndex = new ThreadLocal<>();

  /**
   * Create a range scan operator from range predicates.
   * Predicates may contain parameters which are resolved at execution time.
   *
   * @param variable variable name to bind results to
   * @param label vertex type/label
   * @param propertyName indexed property
   * @param predicates range predicates (may contain parameters)
   * @param indexName name of the index being used
   * @param estimatedCost estimated cost from optimizer
   * @param estimatedCardinality estimated result count
   */
  public NodeIndexRangeScan(final String variable, final String label, final String propertyName,
                           final List<RangePredicate> predicates, final String indexName,
                           final double estimatedCost, final long estimatedCardinality) {
    this(variable, label, propertyName, predicates, indexName, List.of(propertyName), estimatedCost, estimatedCardinality);
  }

  public NodeIndexRangeScan(final String variable, final String label, final String propertyName,
                           final List<RangePredicate> predicates, final String indexName,
                           final List<String> indexProperties,
                           final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.label = label;
    this.propertyName = propertyName;
    this.predicates = predicates;
    this.indexName = indexName;
    this.indexProperties = indexProperties == null || indexProperties.isEmpty() ? List.of(propertyName) : indexProperties;
  }

  /**
   * Lets the scan read the matching index entries first and then either load the records in physical order or give
   * way to a scan of the label, see {@link PhysicalOrderRidFetcher} (issue #8333). The plan enables it only where the
   * order the rows arrive in cannot show in the output, which is also where no LIMIT can stop the range early: the
   * decision reads the whole range before the first row, while a plain range scan streams the first rows at once.
   */
  public void setAdaptive(final boolean adaptive) {
    this.adaptive = adaptive;
  }

  public boolean isAdaptive() {
    return adaptive;
  }

  /**
   * Adds the range of another index that holds every row this scan has to serve, for the scan to read instead when it has fewer
   * entries (issue #16307). The whole WHERE is evaluated on the rows whichever range they come from.
   */
  public void addAlternative(final NodeIndexRangeScan alternative) {
    if (alternatives.isEmpty())
      alternatives = new ArrayList<>(2);
    alternatives.add(alternative);
  }

  /**
   * Gives the scan the seek of an equality or an {@code IN} of the same WHERE, to read its entries instead when they are fewer than those
   * of every range (issue #16308). Only its keys are used, as only the ranges of the {@link #addAlternative alternatives} are.
   */
  public void setEqualityAlternative(final NodeIndexSeek equality) {
    this.equality = equality;
  }

  private boolean hasAlternatives() {
    return equality != null || !alternatives.isEmpty();
  }

  /**
   * Adds a WHERE predicate that reads only this scan's variable, evaluated on every vertex the scan serves. Several pushed
   * predicates are ANDed together.
   */
  public void pushDownFilter(final BooleanExpression filter) {
    this.whereFilter = whereFilter == null ?
        filter : new LogicalExpression(LogicalExpression.Operator.AND, whereFilter, filter);
  }

  /**
   * Drops the predicates pushed into this scan, once the walk of the scan itself guarantees what they test: the whole-index walk
   * of {@code n.p IS NOT NULL} (issue #12285) holds only the vertices whose {@code p} is set, and evaluating the predicate would
   * load every vertex the walk passes over, a SKIP's included.
   */
  public void clearPushedFilter() {
    this.whereFilter = null;
  }

  /**
   * Whether an execution of this scan can be served by a parallel scan of the label (issue #11873): an adaptive scan, whose
   * rows come in no order the statement can see, that holds the predicates a vertex must pass.
   */
  public boolean mayServeInParallel() {
    return adaptive && !readsEntriesFirst && !indexOrdered && whereFilter != null;
  }

  /**
   * Plans this execution of the scan for a consumer that takes its rows in the workers of a parallel scan, as
   * {@link NodeByLabelScan#planParallelRows} does for a label (issue #11873): the scan reads the range as it does to decide
   * how to serve it, and when it would give way to a label scan, that scan runs in parallel with this scan's predicates and
   * {@code extraFilters} evaluated in the workers.
   *
   * <p>
   * When this execution is served sequentially after the range was read to decide, the rows that serve it, the entries that
   * read holds included, go to {@code sequentialRows}: the caller owns them from then on, serves the statement from them and
   * closes them, so the range is read once (issue #13761). Without them the sequential execution read it a second time.
   * They are opened before the first pull, so they take no {@code nRecords} from it: that number only sizes the batches the
   * rows are fetched in, never which rows or how many, and the default batch serves the same rows.
   *
   * @param skip           the rows the sequential execution passes over, as {@link #execute(CommandContext, int, int)} does. A
   *                       plan passes a SKIP to the scan only when it reads the index in key order, which serves nothing in
   *                       parallel, so it is 0 today; it is taken so the rows handed over stay the ones the step would open
   * @param sequentialRows takes the rows of the sequential execution when the deciding read already started it
   *
   * @return the scan, or {@code null} when this execution is served sequentially: the range is better served by the index, a
   * predicate is not one the workers can evaluate, or the parallel scan declines (disabled, in a transaction, too small)
   */
  public ParallelRecordScan planParallelRows(final CommandContext context, final List<BooleanExpression> extraFilters,
      final int skip, final Consumer<ResultSet> sequentialRows) {
    if (!mayServeInParallel() || !ParallelSafeExpressions.isParallelSafe(whereFilter, variable))
      return null;
    BooleanExpression filter = whereFilter;
    for (final BooleanExpression extra : extraFilters) {
      if (!ParallelSafeExpressions.isParallelSafe(extra, variable))
        return null;
      filter = new LogicalExpression(LogicalExpression.Operator.AND, filter, extra);
    }
    final RangeRows rows = open(context, 0, skip);
    boolean handedOver = false;
    try {
      final ParallelRecordScan scan = rows.planParallelLabelScan(filter);
      if (scan == null && rows.isDecided()) {
        sequentialRows.accept(rows);
        handedOver = true;
      }
      return scan;
    } finally {
      // THE ROWS THE CALLER DID NOT TAKE ONLY DECIDED: THE PARALLEL SCAN, OR AN EXECUTION THAT READS THE RANGE ITSELF, SERVES IT
      if (!handedOver)
        rows.close();
    }
  }

  /**
   * Makes the scan read the record addresses of its whole range before it serves the first row, and serve them in the
   * order it read them (issue #10251, the Halloween problem). The plan asks for it when the statement writes a key of the
   * index: a write moves the record's entry inside the index the scan is walking, and the moved entry lands ahead of the
   * cursor, so the statement meets the records it updated again, and again, until they leave the range - or never, on a
   * range open on that side. Read first, the range is the one the statement started from, as SQL's UPDATE reads it
   * (issue #8814). Only the addresses are held, an int and a long per record, never the records, and the records are loaded
   * as they are when served: a record deleted in the meantime is skipped.
   * <p>
   * It turns off the adaptive serving, whose label scan and chunked second pass would read the range again after the
   * first writes.
   */
  public void setReadsEntriesFirst(final boolean readsEntriesFirst) {
    this.readsEntriesFirst = readsEntriesFirst;
  }

  /**
   * Where the vertices with no value for the key come in a scan that stands for a whole label (issue #8724).
   */
  public enum NullKeys {
    /** None: no vertex can lack a key, or the statement excludes them, and the index holds no null key. */
    NONE,
    /**
     * The index does not hold them and they sort last: after the index entries, found by a scan of the label. Only for an
     * ascending scan, where the first rows of the index are the answer.
     */
    LAST_FROM_LABEL,
    /**
     * The index does not hold them and they sort first: before the index entries, found by a scan of the label that keeps
     * only them (issue #11701). Only for a descending scan, where the first rows of the index come right after them. The
     * scan stops as soon as the LIMIT is reached, but when fewer vertices than that lack a key it reads the whole label,
     * as SQL's ascending order does for the same reason: it is still a filter that builds no row for a vertex with a key,
     * against the sort of every row of the label it replaces. A MANDATORY NOTNULL property or an index with NULL_STRATEGY
     * INDEX leaves nothing to scan for.
     * <p>
     * A scan that read the whole label and found no vertex without a key is remembered for as long as the database does not
     * change, so that the statements that follow read the index alone (issue #13524): see {@code fetchNullKeys}. The scan
     * that follows the index ascending is remembered the same way.
     */
    FIRST_FROM_LABEL,
    /** The index holds them (NULL_STRATEGY INDEX) and the statement excludes them: the entries with a null key are skipped. */
    SKIPPED_IN_INDEX,
    /**
     * The index holds them (NULL_STRATEGY INDEX) and they are part of the answer: read from the start of the index, where a
     * null key sorts lowest, they come after the values ascending and before them descending, as openCypher sorts them.
     */
    PLACED_FROM_INDEX
  }

  /**
   * Makes the scan produce its rows in index key order, which the plan then uses in place of a sort (issue #8422): no
   * adaptive serving, which loads the rows in another order. A vertex is then served at the position of the key it holds only,
   * whatever commits land while the rows are pulled, see {@link OrderedIndexRange} (issue #16288).
   *
   * @param ascending the direction to walk the index in
   * @param nullKeys  where the vertices with no value for the key come, for a scan with no bound
   */
  public void setIndexOrder(final boolean ascending, final NullKeys nullKeys) {
    this.indexOrdered = true;
    this.ascending = ascending;
    this.nullKeys = nullKeys;
    this.adaptive = false;
    // The order is the one of this index
    this.alternatives = List.of();
    this.equality = null;
  }

  public boolean isIndexOrdered() {
    return indexOrdered;
  }

  public boolean isAscending() {
    return ascending;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    return open(context, nRecords, 0);
  }

  /**
   * Executes the scan with its first {@code skip} rows passed over, for the SKIP of a plan whose steps between this scan and the
   * SKIP make one row of each row and read nothing of the vertex (issue #11954). The row of an index entry is counted without
   * loading its vertex when {@link IndexEntrySkip} can tell that it is one and no pushed predicate has to read it; the others, and
   * the vertices with a null key a scan of the label reads, are loaded and dropped once they make a row.
   */
  public ResultSet execute(final CommandContext context, final int nRecords, final int skip) {
    return open(context, nRecords, skip);
  }

  /** The rows of one execution, which can also plan the parallel label scan of {@link #planParallelRows}. */
  private interface RangeRows extends ResultSet {
    /** @return the parallel scan of the label filtered by {@code filter}, or {@code null} when the range is not served by one */
    ParallelRecordScan planParallelLabelScan(BooleanExpression filter);

    /**
     * @return whether {@link #planParallelLabelScan} read the range and, finding no parallel scan, decided how these rows
     * serve it: they then serve the execution without reading the range again
     */
    boolean isDecided();
  }

  /** {@link #execute(CommandContext, int)} with {@code filter} evaluated on every vertex in place of the pushed predicates. */
  ResultSet executeFiltered(final CommandContext context, final int nRecords, final BooleanExpression filter) {
    return open(context, nRecords, 0, filter);
  }

  private RangeRows open(final CommandContext context, final int nRecords, final int skip) {
    return open(context, nRecords, skip, whereFilter);
  }

  private RangeRows open(final CommandContext context, final int nRecords, final int skip, final BooleanExpression filter) {
    // A user who may not read the label is refused whatever the bounds are, as the walk of its buckets does (issue #11904)
    requireReadable(context, label);
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final boolean parallelFilter = filter != null && ParallelSafeExpressions.isParallelSafe(filter, variable);
    return new RangeRows() {
      private IndexCursor cursor = null;
      // Index order: the vertices of the entries, read in place of the cursor
      private OrderedIndexRange orderedRange;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      private boolean opened = false;
      // planParallelLabelScan read the range and these rows serve it from that read
      private boolean decided = false;
      // The index and the bounds, with the parameters bound
      private Range range;
      // Adaptive mode: records served in physical order, or every vertex of the label
      private PhysicalOrderRidFetcher fetcher;
      private Iterator<Record> labelScan;
      // A label scan serving the range in the workers of a parallel scan, which evaluate the pushed predicates (issue #11873)
      private ResultSet parallelRows;
      // Binds each vertex served and passes it through the pushed predicates
      private final NodeByLabelScan.VertexRowFilter rows = new NodeByLabelScan.VertexRowFilter(variable, filter);
      // Index order with the null keys last (first, descending): the label scan that follows (precedes) the index, for the
      // vertices it does not hold
      private Iterator<Record> nullKeyScan;
      // The modification count of the database when that scan started, -1 when what it finds cannot be remembered (issue #13524)
      private long nullKeyScanStartedAt = -1L;
      // The buckets that scan reads
      private List<Integer> nullKeyScanBuckets;
      // That scan met a vertex with no key, served or not
      private boolean nullKeyMet;
      // Index order of an index that holds the null keys: the pass that reads them, from the start of the index
      private IndexCursor nullKeyCursor;
      // The null keys a pass that precedes the values reads (from the index, or from the label) are all read
      private boolean nullKeysDone = false;
      // The entries of the index with a value are all read
      private boolean valuesDone = false;
      // Entries first (issue #10251): the addresses the whole range holds, in the order they are served. Collecting is
      // true while the range is read into them, when the vertices are not loaded
      private boolean collecting = false;
      private int[] entryBuckets;
      private long[] entryPositions;
      private int entries = 0;
      private int nextEntry = 0;
      // The arrays are charged to the heap budget all queries share (issue #9792), as SQL's MaterializeRecordsStep charges
      // its addresses: not capped in number, since reading them first is what makes the write correct
      private OperationHeapLimit heapLimit;
      // The rows still to pass over, and what tells whether an entry is a row without loading its vertex
      private int toSkip = skip;
      private IndexEntrySkip skipJudge;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (finished) {
          return false;
        }

        fetchMore(nRecords > 0 ? nRecords : 100);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (!opened) {
          opened = true;
          servedInParallel.set(false);
          range = chooseRange(context);
          if (range == null) {
            finished = true;
            return;
          }
          if (readsEntriesFirst) {
            readEntries(n);
            serveEntries(n);
            return;
          }
          if (adaptive && chooseAdaptively()) {
            fetchAdaptively(n);
            return;
          }
          if (indexOrdered) {
            orderedRange = openOrdered(range, context, guard);
            readOrdered(n);
            return;
          }
          cursor = openCursor(range);
        } else if (orderedRange != null) {
          readOrdered(n);
          return;
        } else if (entryBuckets != null) {
          serveEntries(n);
          return;
        } else if (fetcher != null || labelScan != null || parallelRows != null) {
          fetchAdaptively(n);
          return;
        }

        readRange(n);
      }

      /**
       * Reads the addresses of the whole range, null keys included where the scan serves them, through the same passes the
       * streaming scan takes, without loading a record.
       */
      private void readEntries(final int n) {
        heapLimit = OperationHeapLimit.of(context, "record addresses", "NodeIndexRangeScan");
        collecting = true;
        try {
          heapLimit.charge((long) FIRST_ENTRIES * ENTRY_BYTES);
          entryBuckets = new int[FIRST_ENTRIES];
          entryPositions = new long[FIRST_ENTRIES];
          cursor = openCursor(range);
          while (!finished)
            readRange(n);
        } catch (final RuntimeException | Error e) {
          // THE STATEMENT FAILS, POSSIBLY BEFORE ITS CALLER HOLDS A RESULT SET TO CLOSE: GIVE THE HEAP BACK NOW
          releaseEntries();
          throw e;
        } finally {
          collecting = false;
          if (cursor != null) {
            cursor.close();
            cursor = null;
          }
          if (nullKeyCursor != null) {
            nullKeyCursor.close();
            nullKeyCursor = null;
          }
          // A pass that failed half way still holds what the scan read ahead
          ScanPressureReporter.release(nullKeyScan);
          nullKeyScan = null;
        }
        finished = false;
      }

      private void serveEntries(final int n) {
        while (buffer.size() < n && nextEntry < entries) {
          guard.check();
          final int i = nextEntry++;
          final Vertex vertex;
          try {
            vertex = context.getDatabase().newRID(entryBuckets[i], entryPositions[i]).asVertex();
          } catch (final RecordNotFoundException e) {
            // DELETED SINCE THE RANGE WAS READ: NOTHING TO MATCH
            continue;
          }
          // OUTSIDE THE CATCH: A RECORD THE PUSHED PREDICATE READS AND FINDS GONE FAILS THE QUERY, AS IN A FILTER (ISSUE #11873)
          addVertex(vertex);
        }
        if (nextEntry >= entries) {
          finished = true;
          releaseEntries();
        }
      }

      private void releaseEntries() {
        entryBuckets = null;
        entryPositions = null;
        if (heapLimit != null) {
          heapLimit.release();
          heapLimit = null;
        }
      }

      private void collect(final Identifiable identifiable) {
        // The read of a large range is bounded by the command deadline too, not only the serving of it
        guard.checkPeriodically(entries);
        final RID rid = identifiable.getIdentity();
        if (entries == entryBuckets.length) {
          if (entries == MAX_ENTRIES)
            throw new CommandExecutionException("The range of index '" + indexName + "' holds more than " + MAX_ENTRIES
                + " entries, more than a statement that writes its key can read first: narrow the range or write in batches with CALL { ... } IN TRANSACTIONS");
          final int capacity = (int) Math.min(MAX_ENTRIES, (long) entries << 1);
          heapLimit.charge((long) (capacity - entries) * ENTRY_BYTES);
          entryBuckets = Arrays.copyOf(entryBuckets, capacity);
          entryPositions = Arrays.copyOf(entryPositions, capacity);
        }
        entryBuckets[entries] = rid.getBucketId();
        entryPositions[entries] = rid.getPosition();
        ++entries;
      }

      /**
       * Reads on from where the ordered read stands, until the buffer holds n rows or the range is done. The vertices a scan of the label
       * finds without a key come before the entries of the index descending, after them ascending.
       */
      private void readOrdered(final int n) {
        if (nullKeys == NullKeys.FIRST_FROM_LABEL && !nullKeysDone) {
          if (!fetchNullKeys(n))
            return;
          nullKeysDone = true;
        }

        while (!valuesDone && buffer.size() < n) {
          // A skipped row is counted from its entry, unloaded, when nothing but the label decides whether the vertex is a row
          if (toSkip > 0 && filter == null)
            toSkip -= orderedRange.skipUnloaded(toSkip);
          if (!orderedRange.hasNext())
            valuesDone = true;
          else if (orderedRange.next() instanceof Vertex vertex)
            addVertex(vertex);
        }

        if (valuesDone)
          finished = nullKeys != NullKeys.LAST_FROM_LABEL || fetchNullKeys(n);
      }

      /** Reads on from where the passes over the range stand, until the buffer holds n rows or the range is done. */
      private void readRange(final int n) {
        final boolean nullKeysInIndex = nullKeys == NullKeys.SKIPPED_IN_INDEX || nullKeys == NullKeys.PLACED_FROM_INDEX;

        // A null key sorts lowest in the index: descending, the vertices that have one come before the values
        if (nullKeys == NullKeys.PLACED_FROM_INDEX && !ascending && !readNullKeyEntries(n))
          return;
        // Descending, the vertices the index does not hold because they have no key come first too, from the label
        if (nullKeys == NullKeys.FIRST_FROM_LABEL && !nullKeysDone) {
          if (!fetchNullKeys(n))
            return;
          nullKeysDone = true;
        }

        // Fetch up to n matching vertices, in key order
        while (!valuesDone && buffer.size() < n && cursor.hasNext()) {
          guard.check();
          final Identifiable identifiable = cursor.next();
          if (nullKeysInIndex && isNullKey(cursor.getKeys())) {
            if (ascending)
              continue; // the null keys lead the index: skip them, they are read at the end when they are part of the answer
            valuesDone = true; // descending they trail it: nothing but null keys is left
            break;
          }
          addIndexed(identifiable);
        }

        if (valuesDone || !cursor.hasNext()) {
          valuesDone = true;
          // Ascending, the vertices that have no key come after the values
          if (nullKeys == NullKeys.PLACED_FROM_INDEX && ascending) {
            if (readNullKeyEntries(n))
              finished = true;
          } else if (nullKeys == NullKeys.LAST_FROM_LABEL) {
            if (fetchNullKeys(n))
              finished = true;
          } else
            finished = true;
        }
      }

      /**
       * Reads the entries of the index whose key is null, which lead it, into the buffer.
       *
       * @return true when they are all read, false when the buffer filled before
       */
      private boolean readNullKeyEntries(final int n) {
        if (nullKeysDone)
          return true;
        if (nullKeyCursor == null)
          nullKeyCursor = range.index().iteratorForQuery(true);
        boolean reachedValues = false;
        while (buffer.size() < n && nullKeyCursor.hasNext()) {
          guard.check();
          final Identifiable identifiable = nullKeyCursor.next();
          if (!isNullKey(nullKeyCursor.getKeys())) {
            reachedValues = true;
            break;
          }
          addIndexed(identifiable);
        }
        if (!reachedValues && nullKeyCursor.hasNext())
          return false; // the buffer filled first: the next call goes on from here
        nullKeyCursor.close();
        nullKeyCursor = null;
        nullKeysDone = true;
        return true;
      }

      private boolean isNullKey(final Object[] keys) {
        return keys == null || keys.length == 0 || keys[0] == null;
      }

      /**
       * The vertices of the label with no value for the key, which the index does not hold: after the index entries
       * ascending, where a null sorts last, and before them descending. Only a scan with no bound asks for them.
       *
       * @return true when they are all read, false when the buffer filled before
       */
      private boolean fetchNullKeys(final int n) {
        if (nullKeyScan == null) {
          final DatabaseInternal database = context.getDatabase();
          final List<Integer> buckets = List.copyOf(database.getSchema().getType(label).getBucketIds(true));
          final long modificationCount = seesOnlyWhatEveryReadSees(database, buckets) ? database.getModificationCount() : -1L;
          if (modificationCount >= 0 && isNoVertexWithoutKeyRemembered(database, modificationCount, buckets))
            return true;
          nullKeyScanStartedAt = modificationCount;
          nullKeyScanBuckets = buckets;
          nullKeyMet = false;
          nullKeyScan = database.iterateType(label, true);
        }
        while (buffer.size() < n && nullKeyScan.hasNext()) {
          guard.check();
          final Vertex vertex = nullKeyScan.next().asVertex();
          if (vertex.get(propertyName) != null)
            continue;
          nullKeyMet = true;
          if (orderedRange != null) {
            // Served once, also when a commit takes the key from a vertex served by it, or gives one to a vertex served without
            if (nullKeys == NullKeys.LAST_FROM_LABEL) {
              if (orderedRange.wasServed(vertex.getIdentity()))
                continue;
            } else
              orderedRange.remember(vertex.getIdentity());
          }
          addVertex(vertex);
        }
        if (nullKeyScan.hasNext())
          return false;
        nullKeyScan = null;
        if (!nullKeyMet)
          rememberNoVertexWithoutKey();
        return true;
      }

      /**
       * Whether a scan of the label by this execution reads the committed records, all of them and nothing else, so that what
       * it finds holds for every other read of the same state of the database (issue #13524). Not in a transaction that has
       * changed something, which reads its own changes, nor in a REPEATABLE_READ one, which may read pages as they were; not
       * with a listener on the reads of the label, which can hide a record or answer another content for it, possibly by who
       * reads; and not on a database that does not count its modifications.
       */
      private boolean seesOnlyWhatEveryReadSees(final DatabaseInternal database, final List<Integer> buckets) {
        if (database.getModificationCount() < 0 || database.getGraphStatisticsCache() == null)
          return false;
        final TransactionContext transaction = database.getTransactionIfExists();
        if (transaction != null && transaction.isActive() && (transaction.isRepeatableRead() || !transaction.hasChangedNothing()))
          return false;
        if (!(database.getEvents() instanceof RecordEventsRegistry registry) || registry.hasBeforeReadListeners()
            || registry.hasAfterReadListeners())
          return false;
        for (int i = 0; i < buckets.size(); i++)
          if (!(database.getSchema().getTypeByBucketId(buckets.get(i)) instanceof LocalDocumentType type)
              || type.hasBeforeReadListeners() || type.hasAfterReadListeners())
            return false;
        return true;
      }

      /**
       * Whether a scan of the label found no vertex without a key in the state the database is in, which leaves nothing to
       * scan for. The scan also asked for the right to read every bucket of the label, which is asked here in its place: a
       * user who may not read one of them is refused as the scan refuses, whoever ran the scan that is remembered.
       */
      private boolean isNoVertexWithoutKeyRemembered(final DatabaseInternal database, final long modificationCount,
          final List<Integer> buckets) {
        final GraphStatisticsCache remembered = database.getGraphStatisticsCache();
        if (!remembered.isNoRecordWithoutKey(label, propertyName, modificationCount, buckets))
          return false;
        for (int i = 0; i < buckets.size(); i++)
          database.checkPermissionsOnFile(buckets.get(i), SecurityDatabaseUser.ACCESS.READ_RECORD);
        return true;
      }

      /**
       * Remembers that the scan of the label, which is over, met no vertex without a key, unless the database changed while
       * it ran: the scan may then have read a bucket before a commit put such a vertex in it. The count moves once the pages
       * of a commit can be read (TransactionContext.publishCommittedPages), so a scan that missed them and still reads the
       * count it started at ended before that commit did, and whoever trusts it until the count moves reads as the scan did.
       */
      private void rememberNoVertexWithoutKey() {
        if (nullKeyScanStartedAt < 0)
          return;
        final DatabaseInternal database = context.getDatabase();
        if (database.getModificationCount() == nullKeyScanStartedAt && seesOnlyWhatEveryReadSees(database, nullKeyScanBuckets))
          database.getGraphStatisticsCache().putNoRecordWithoutKey(label, propertyName, nullKeyScanStartedAt, nullKeyScanBuckets);
      }

      /**
       * Reads the matching entries alone and decides how to serve them.
       *
       * @return false when the decision cannot be taken (the label's buckets keep no record count), leaving the plain
       * range scan to run
       */
      private boolean chooseAdaptively() {
        final PhysicalOrderRidFetcher.Outcome outcome = readRangeToDecide();
        if (outcome == null)
          return false;
        serve(outcome, parallelFilter);
        return true;
      }

      /**
       * Serves the range as the read that decided found best: the entries {@link #fetcher} holds, in physical order, or every
       * vertex of the label.
       *
       * @param mayScanInParallel whether a label scan may run in the workers of a parallel scan
       */
      private void serve(final PhysicalOrderRidFetcher.Outcome outcome, final boolean mayScanInParallel) {
        if (outcome == PhysicalOrderRidFetcher.Outcome.SCAN) {
          fetcher.close();
          fetcher = null;
          // Every vertex of the label, passed through the pushed predicates and the pattern's WHERE downstream, exactly as
          // what the index returns is, so the rows that survive are the same. With predicates the workers can evaluate,
          // the label is scanned in parallel and the rows come back filtered, in the order the sequential scan reads them
          final ParallelRecordScan parallelScan = mayScanInParallel ?
              ParallelRecordScan.plan(context, label, () -> new NodeByLabelScan.VertexRowFilter(variable, filter)) : null;
          if (parallelScan != null) {
            parallelRows = parallelScan.pull(context);
            servedInParallel.set(true);
          } else
            labelScan = context.getDatabase().iterateType(label, true);
          servedByScan.set(true);
        } else
          servedByScan.set(false);
      }

      /**
       * Reads the first pass over the range into {@link #fetcher}, up to the share of the label above which a label scan
       * serves the range better: a scan in parallel gives way sooner, as SQL's does (issue #8333), and the scan runs in
       * parallel only when the workers can evaluate the pushed predicates (issue #11873).
       *
       * @return how the range is best served, or {@code null} when the label's buckets keep no record count to decide by
       */
      private PhysicalOrderRidFetcher.Outcome readRangeToDecide() {
        // Read per execution, not at planning: the plan is cached, and buckets can be added to the type in between
        final List<Integer> bucketIds = context.getDatabase().getSchema().getType(label).getBucketIds(true);
        final int scanWorkers = parallelFilter ? ParallelRecordScan.plannedWorkers(context, bucketIds) : 1;
        final long scanThreshold = PhysicalOrderRidFetcher.scanThreshold(context.getDatabase(), bucketIds, scanWorkers);
        if (scanThreshold < 0)
          return null;

        fetcher = new PhysicalOrderRidFetcher(() -> {
          final IndexCursor pass = openCursor(range);
          return new PhysicalOrderRidFetcher.Source() {
            @Override
            public Object next() {
              return pass.hasNext() ? pass.next().getIdentity() : null;
            }

            @Override
            public void close() {
              pass.close();
            }
          };
        }, scanThreshold);
        return fetcher.start(guard);
      }

      @Override
      public ParallelRecordScan planParallelLabelScan(final BooleanExpression rowFilter) {
        // ONLY A DECIDED RESULT SET SERVES ROWS: AN UNDECIDED ONE IS CLOSED RIGHT AFTER, THE ROWS SERVED BY THE SCAN IT RETURNS
        // OR BY ANOTHER EXECUTION
        opened = true;
        servedInParallel.set(false);
        if (!parallelFilter)
          return null;
        range = chooseRange(context);
        if (range == null)
          return null;
        final PhysicalOrderRidFetcher.Outcome outcome = readRangeToDecide();
        if (outcome == null)
          return null;
        if (outcome == PhysicalOrderRidFetcher.Outcome.SCAN) {
          final ParallelRecordScan parallelScan = ParallelRecordScan.plan(context, label,
              () -> new NodeByLabelScan.VertexRowFilter(variable, rowFilter));
          if (parallelScan != null) {
            servedByScan.set(true);
            servedInParallel.set(true);
            return parallelScan;
          }
        }
        // SERVED SEQUENTIALLY, FROM WHAT THIS READ HOLDS (ISSUE #13761). A LABEL SCAN STAYS ON THIS THREAD: THE PARALLEL SCAN
        // JUST DECLINED THIS EXECUTION
        serve(outcome, false);
        decided = true;
        return null;
      }

      @Override
      public boolean isDecided() {
        return decided;
      }

      private void fetchAdaptively(final int n) {
        if (parallelRows != null) {
          while (buffer.size() < n && parallelRows.hasNext()) {
            guard.check();
            buffer.add(parallelRows.next());
          }
          if (!parallelRows.hasNext())
            finished = true;
          return;
        }

        if (labelScan != null) {
          while (buffer.size() < n && labelScan.hasNext()) {
            guard.check();
            addVertex(labelScan.next().asVertex());
          }
          if (!labelScan.hasNext())
            finished = true;
          return;
        }

        while (buffer.size() < n) {
          // Loaded through the buckets, every page read once; a record deleted since the index answered is skipped
          final Object entry = fetcher.nextRecord(context.getDatabase());
          if (entry == null) {
            finished = true;
            fetcher.close();
            fetcher = null;
            return;
          }
          guard.check();
          final Vertex vertex;
          try {
            vertex = resolveIndexed((Identifiable) entry);
          } catch (final RecordNotFoundException e) {
            // An entry that is not a stored record's address is resolved here, and can be gone since the index answered:
            // nothing to match. A record the fetcher loaded itself arrives resolved, a deleted one already skipped
            continue;
          }
          // OUTSIDE THE CATCH: A RECORD THE PUSHED PREDICATE READS AND FINDS GONE FAILS THE QUERY, AS IN A FILTER (ISSUE #11873)
          if (vertex != null)
            addVertex(vertex);
        }
      }

      /**
       * Adds what an index entry names, unless the index is inherited and the record belongs to another type of the
       * hierarchy, which is rejected from its bucket without being loaded (issue #8834), or a concurrent commit deleted the
       * record since the index answered: there is nothing to match, as in the other two loops that resolve entries.
       */
      private void addIndexed(final Identifiable identifiable) {
        final Vertex vertex;
        try {
          vertex = resolveIndexed(identifiable);
        } catch (final RecordNotFoundException e) {
          return;
        }
        // OUTSIDE THE CATCH: A RECORD THE PUSHED PREDICATE READS AND FINDS GONE FAILS THE QUERY, AS IN A FILTER (ISSUE #11873)
        if (vertex != null)
          addVertex(vertex);
      }

      /**
       * The vertex an index entry names, to match; {@code null} when it is rejected from its bucket or collected for the first
       * pass instead. Throws {@link RecordNotFoundException} for a vertex deleted since the index answered: only resolving the
       * entry may, the predicate evaluated on the vertex afterwards must not be mistaken for it.
       */
      private Vertex resolveIndexed(final Identifiable identifiable) {
        if (range.inherited() && !Labels.carriesLabel(context.getDatabase().getSchema(), identifiable, label))
          return null;
        if (collecting) {
          collect(identifiable);
          return null;
        }
        // A skipped row is counted from its entry, unloaded, when nothing but the label decides whether the vertex is a row
        if (toSkip > 0 && filter == null && identifiable instanceof RID rid) {
          if (skipJudge == null)
            skipJudge = new IndexEntrySkip(context.getDatabase(), null);
          if (skipJudge.verdict(rid) == IndexEntrySkip.Verdict.ROW) {
            --toSkip;
            return null;
          }
        }
        return identifiable.asVertex();
      }

      private void addVertex(final Vertex vertex) {
        if (collecting) {
          collect(vertex);
          return;
        }
        final Result row = rows.map(vertex, context);
        if (row == null)
          return;
        if (toSkip > 0) {
          --toSkip;
          return;
        }
        buffer.add(row);
      }

      @Override
      public void close() {
        // #5635: an index cursor DOES need explicit closing - a compacted-series cursor registers with its file, so a
        // scan abandoned on a LIMIT would keep a retired file alive until the next database restart.
        if (cursor != null) {
          cursor.close();
          cursor = null;
        }
        if (orderedRange != null)
          orderedRange.close();
        if (nullKeyCursor != null) {
          nullKeyCursor.close();
          nullKeyCursor = null;
        }
        if (fetcher != null) {
          fetcher.close();
          fetcher = null;
        }
        // The workers of a parallel scan stop when its result set is closed
        if (parallelRows != null) {
          parallelRows.close();
          parallelRows = null;
        }
        // A label scan stopped before its end gives its read-ahead back to the pool now, not when it is collected
        ScanPressureReporter.release(labelScan);
        ScanPressureReporter.release(nullKeyScan);
        rows.forgetRejected();
        releaseEntries();
      }
    };
  }

  /**
   * The index a pass over the range reads and the bounds it reads between, with the parameters bound.
   *
   * @param keys opens the entries of an equality that serves in place of the range, null for a range
   */
  public record Range(TypeIndex index, boolean inherited, Object lower, boolean lowerInclusive, Object upper,
                       boolean upperInclusive, Supplier<IndexCursor> keys) {
    public Range(final TypeIndex index, final boolean inherited, final Object lower, final boolean lowerInclusive, final Object upper,
        final boolean upperInclusive) {
      this(index, inherited, lower, lowerInclusive, upper, upperInclusive, null);
    }

    static Range ofKeys(final TypeIndex index, final boolean inherited, final Supplier<IndexCursor> keys) {
      return new Range(index, inherited, null, false, null, false, keys);
    }
  }

  /**
   * The range this execution reads: its own, or the {@link #addAlternative alternative} with fewer entries between the bounds of
   * this execution (issue #16307).
   *
   * @return null when no node can match: the predicates of every range are conjuncts of the WHERE, so one that no key satisfies
   * leaves no row
   */
  private Range chooseRange(final CommandContext context) {
    if (!hasAlternatives())
      return resolveRange(context);

    // Before anything returns: an execution that reads no range must not report the index of the one before
    servedByIndex.remove();
    final Range own = resolveRange(context);
    if (own == null)
      return null;

    final List<Range> ranges = new ArrayList<>(alternatives.size() + 1);
    final List<String> names = new ArrayList<>(alternatives.size() + 1);
    ranges.add(own);
    names.add(indexName);
    for (final NodeIndexRangeScan alternative : alternatives) {
      final Range range;
      try {
        range = alternative.resolveRange(context);
      } catch (final IndexException e) {
        // A concurrent DDL took this index away: the scan answers without it, only its own index can fail it
        continue;
      }
      if (range == null)
        return null;
      ranges.add(range);
      names.add(alternative.indexName);
    }

    final int narrowest = ranges.size() == 1 ? 0 : Math.max(0, narrowestOf(context, ranges));
    final Range chosen = ranges.get(narrowest);
    if (equality != null) {
      final long entries = estimate(context, chosen);
      final Range equal = entries < 0 ? null : equality.narrowerThan(context, entries);
      if (equal != null) {
        servedByIndex.set(equality.getIndexName());
        return equal;
      }
    }
    servedByIndex.set(names.get(narrowest));
    return chosen;
  }

  /**
   * The range an execution of a seek reads in place of its keys, when it holds fewer entries than the seek finds (issue #16308).
   *
   * @param scans   the ranges that can serve the seek
   * @param entries the entries the seek finds, given the number past which it need not count
   *
   * @return the scan of the narrowest range, or null when none is narrower or the indexes cannot tell. A range no key satisfies is the
   * narrowest: the statement has no row
   */
  static NodeIndexRangeScan narrowerThan(final CommandContext context, final List<NodeIndexRangeScan> scans, final LongUnaryOperator entries) {
    NodeIndexRangeScan narrowest = null;
    long fewest = Long.MAX_VALUE;
    for (final NodeIndexRangeScan scan : scans) {
      final long estimated;
      try {
        final Range range = scan.resolveRange(context);
        if (range == null)
          return scan;
        // A bound the keys are not compared with leaves the whole index, which is no range
        estimated = range.lower() == null && range.upper() == null ? IndexEntryEstimate.UNKNOWN : estimate(context, range);
      } catch (final IndexException e) {
        // A concurrent DDL took this index away: the seek answers without it
        continue;
      }
      if (estimated >= 0 && estimated < fewest) {
        fewest = estimated;
        narrowest = scan;
      }
    }
    return narrowest != null && entries.applyAsLong(fewest) > fewest ? narrowest : null;
  }

  /**
   * Which of several ranges that all hold the answer has the fewest entries (issue #16307). How many a range holds depends on its
   * bounds, and a plan is made once for a statement and run with other bounds, the literals of its text included: so this is asked
   * when the statement runs, for about what opening a cursor on each range costs.
   *
   * @return the position of the narrowest range, the first one on a tie, or -1 when an index cannot tell or is being changed by a
   * concurrent DDL: the caller then reads the range it prefers, and answers for its index
   */
  public static int narrowestOf(final CommandContext context, final List<Range> ranges) {
    int narrowest = -1;
    long fewest = Long.MAX_VALUE;
    for (int i = 0; i < ranges.size(); i++) {
      final long entries = estimate(context, ranges.get(i));
      if (entries < 0)
        return -1;
      if (entries < fewest) {
        fewest = entries;
        narrowest = i;
      }
    }
    return narrowest;
  }

  private static long estimate(final CommandContext context, final Range range) {
    return IndexEntryEstimate.ofRange(context, range.index(),
        new KeyBounds(range.lower(), range.lowerInclusive(), range.upper(), range.upperInclusive()));
  }

  /**
   * Resolves the index and the bounds, with the parameters bound.
   *
   * @return null when no node can match (the label is not a vertex type, the index is not a range index, no key satisfies
   * the bounds)
   */
  private Range resolveRange(final CommandContext context) {
    final DocumentType type = context.getDatabase().getSchema().getType(label);
    // A non-vertex type with the same name (edge/document type) matches no node pattern (issue #5194)
    if (!(type instanceof VertexType))
      return null;

    // Resolve the index by its whole key: a composite index is not registered under the single
    // anchor property, and looking it up by that property alone yielded no index and, silently,
    // no rows at all (issue #5444). Its leading column still bounds a contiguous key range, so a
    // one-element bound is a valid prefix bound.
    TypeIndex typeIndex = (TypeIndex) type.getPolymorphicIndexByProperties(indexProperties);
    if (typeIndex == null && indexProperties.size() > 1)
      typeIndex = (TypeIndex) type.getPolymorphicIndexByProperties(propertyName);
    if (typeIndex == null)
      // The planner picked an index the schema no longer offers. An empty result set here would
      // silently drop rows the query must return, so fail instead.
      throw new StaleIndexException(
          "Index '" + indexName + "' on type '" + label + "' is no longer available: re-plan the query");

    // A hash index is a RangeIndex by type only: the planner never offers one to a range (issue #8835), so a plan that
    // reaches it was built before the schema changed
    if (!typeIndex.supportsOrderedIterations())
      throw new StaleIndexException(
          "Index '" + indexName + "' on type '" + label + "' cannot be read in key order now: re-plan the query");

    // Resolve bounds from predicates (may involve parameter resolution)
    final boolean foldedKeys = SelectExecutionPlanner.holdsFoldedKeys(typeIndex);
    // No bound is a range of a case-insensitive index, whose keys are case-folded (issues #8666, #8699), and the scan
    // does not re-check what it consumes: the planner never anchors on one, so this plan predates the index
    if (foldedKeys && !predicates.isEmpty())
      throw new StaleIndexException(
          "Index '" + indexName + "' on type '" + label + "' is case-insensitive now: re-plan the query");
    Object lowerBound = null;
    boolean lowerInclusive = false;
    Object upperBound = null;
    boolean upperInclusive = false;
    for (final RangePredicate predicate : predicates) {
      // Resolve the value (may be a parameter)
      Object value = predicate.getValue();
      boolean inclusive = predicate.isInclusive();
      if (predicate.isParameter() && context.getInputParameters() != null) {
        // Resolve parameter at execution time
        final String paramName = (String) value;
        value = context.getInputParameters().get(paramName);
      } else if (value instanceof Expression expression) {
        if (RowIndependentValues.isParameterDerived(expression))
          // A row-independent bound such as $d.from (issue #11480)
          value = RowIndependentValues.resolve(expression, context);
        else {
          // A function of one, datetime($from). What cannot be a bound of the keys is left to the comparison, which is evaluated on
          // every node read: it raises the error of a value that cannot be computed, and only when there is a node to compare
          // The plan can be older than a function an application registered over a built-in one. Asked before the evaluation: the scan
          // must not call such a function at all, as it need not answer the same twice, neither a key nor a null
          if (!RowIndependentValues.isRangeBound(expression))
            continue;
          final Object key;
          try {
            value = RowIndependentValues.resolve(expression, context);
            // Asked again: another thread can register one between the first question and the evaluation
            if (!RowIndependentValues.isRangeBound(expression))
              continue;
            if (value == null)
              return null; // a comparison with null is true for no node
            key = computedBound(typeIndex, value, predicate.isLowerBound());
          } catch (final RuntimeException e) {
            continue;
          }
          // A bound the caller passed on the same side is kept: which of the two is tighter is not known here
          if (key == null || (predicate.isLowerBound() ? lowerBound : upperBound) != null)
            continue;
          // A temporal bound was moved outwards to a whole millisecond, and the filter drops what it adds
          inclusive |= TemporalUtil.isNativeTemporal(key);
          value = key;
        }
      }

      if (predicate.isPrefixSuccessor()) {
        // STARTS WITH (issue #8666): the bound is the string after every one with the prefix. With none (an empty or
        // non-string prefix, a prefix of characters that cannot be bumped) the range is open above, and the
        // predicate the scan stands for is evaluated on each row anyway
        if (!(value instanceof String prefix) || (value = QueryHelper.prefixSuccessor(prefix)) == null)
          continue;
      }

      if (predicate.isLowerBound()) {
        lowerBound = value;
        lowerInclusive = inclusive;
      } else if (predicate.isUpperBound()) {
        upperBound = value;
        upperInclusive = inclusive;
      }
    }

    final KeyBounds bounds = keyBounds(typeIndex, lowerBound, lowerInclusive, upperBound, upperInclusive);
    if (bounds == null)
      return null;
    return new Range(typeIndex, Labels.isInheritedIndex(typeIndex, label), bounds.lower(), bounds.lowerInclusive(),
        bounds.upper(), bounds.upperInclusive());
  }

  /**
   * Whether a value the statement computes can bound the keys of a property of {@code keyType}. Not the keys of a ZONED_DATETIME, a
   * time or a duration, whose order {@link #boundMatchesIndexKey} does not know, and not a property without a declared type.
   */
  public static boolean takesComputedBound(final Type keyType) {
    return keyType != null && (categoryOf(keyType) != 0 || isDateTime(keyType));
  }

  private static boolean isDateTime(final Type type) {
    return type == Type.DATETIME || type == Type.DATETIME_SECOND || type == Type.DATETIME_MICROS || type == Type.DATETIME_NANOS;
  }

  /**
   * The key a computed value bounds the range with, or null when it is not of the kind of the keys. A Cypher temporal becomes the
   * {@code java.time} value a parameter of the same type is. A day does not compare with a date-time, so neither bounds the other.
   * <p>
   * A date-time is moved outwards to a whole millisecond, down for a lower bound and up for an upper one: with
   * {@code arcadedb.dateTimeImplementation} set to {@code java.util.Date} or {@code Calendar} a key holds no finer value, and a finer
   * bound would be cut to a key that the comparison still accepts.
   */
  private static Object computedBound(final TypeIndex typeIndex, final Object value, final boolean lower) {
    final Object temporal = TemporalUtil.fromCoreJavaType(value);
    if (!(temporal instanceof CypherTemporalValue))
      return isBoundOfKeyKind(typeIndex, value) ? value : null;
    final Type keyType = keyTypeOf(typeIndex);
    if (temporal instanceof CypherDate day)
      return keyType == Type.DATE ? day.getValue() : null;
    if (keyType == null || !isDateTime(keyType))
      return null;
    final LocalDateTime utc;
    if (temporal instanceof CypherDateTime zoned)
      utc = LocalDateTime.ofInstant(zoned.getValue().toInstant(), ZoneOffset.UTC);
    else if (temporal instanceof CypherLocalDateTime local)
      utc = local.getValue();
    else
      return null;
    final LocalDateTime millis = utc.truncatedTo(ChronoUnit.MILLIS);
    return lower || millis.equals(utc) ? millis : millis.plus(1, ChronoUnit.MILLIS);
  }

  /** The bounds a range of an index is read between, as its keys hold them; a null bound is an open side. */
  public record KeyBounds(Object lower, boolean lowerInclusive, Object upper, boolean upperInclusive) {
  }

  /**
   * The bounds of the keys of {@code typeIndex} that the bounds of a statement select, shared by this scan and by the MATCH NODE of
   * the step plan (issue #12664) so that both read the same range for the same predicate. Both bounds are dropped when one is not
   * of the kind of the key: the range is then the whole index, and the predicate, which whoever reads the range evaluates on
   * every row, decides.
   *
   * @return null when no key satisfies the bounds
   */
  public static KeyBounds keyBounds(final TypeIndex typeIndex, Object lowerBound, boolean lowerInclusive, Object upperBound,
      boolean upperInclusive) {
    // A bound whose type does not match the index key type cannot be pushed into the index: the
    // engine would try to coerce/compare it against the (differently typed) stored keys and throw a
    // NumberFormatException or ClassCastException (e.g. `WHERE n.val < "zzz"` on a numeric index -
    // issue #5225). In Cypher a comparison across type categories evaluates to null, so no row
    // qualifies through ordering. Fall back to a plain ascending scan and let the enclosing
    // FilterOperator apply the precise, null-aware predicate on the real record values.
    final Type indexKeyType = keyTypeOf(typeIndex);
    if (!boundMatchesIndexKey(indexKeyType, lowerBound) || !boundMatchesIndexKey(indexKeyType, upperBound)) {
      lowerBound = null;
      upperBound = null;
    }

    // A bound no integral key equals (12.5, 1e19) would be truncated or clamped by the index, which then answers for another
    // bound: it moves onto the key that bounds the same keys, inclusive, or matches none (issue #9021). The leading column of
    // a composite index takes it too, as a prefix bound
    final Type[] keyTypes = typeIndex.getKeyTypes();
    // An infinite or NaN DOUBLE (FLOAT) bound has no DECIMAL key: the index would refuse to convert it and match nothing, where the
    // comparison of the query orders it against every decimal (issue #13368). Negative infinity below and positive infinity above
    // hold for every decimal and bound nothing, and NaN holds for none. The opposite infinities are equal to the decimals past the
    // greatest double, which narrow to them. A dropped bound reads the null keys no more than an absent one does
    if (keyTypes != null && keyTypes.length > 0 && keyTypes[0] == Type.DECIMAL) {
      if (lowerBound instanceof Number lower && !Type.isFinite(lower)) {
        if (Double.isNaN(lower.doubleValue()))
          return null;
        lowerBound = lower.doubleValue() > 0 ? GREATEST_DOUBLE : null;
      }
      if (upperBound instanceof Number upper && !Type.isFinite(upper)) {
        if (Double.isNaN(upper.doubleValue()))
          return null;
        upperBound = upper.doubleValue() < 0 ? GREATEST_DOUBLE.negate() : null;
      }
    }
    final byte leadingKeyType = IntegralKeyBound.binaryTypeOf(keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : null);
    if (lowerBound != null && IntegralKeyBound.isInexact(leadingKeyType, lowerBound)) {
      final Number mapped = IntegralKeyBound.ceiling(leadingKeyType, (Number) lowerBound);
      if (mapped == null)
        return null;
      lowerBound = mapped;
      lowerInclusive = true;
    }
    if (upperBound != null && IntegralKeyBound.isInexact(leadingKeyType, upperBound)) {
      final Number mapped = IntegralKeyBound.floor(leadingKeyType, (Number) upperBound);
      if (mapped == null)
        return null;
      upperBound = mapped;
      upperInclusive = true;
    }
    lowerBound = IntegralKeyBound.asCompared(leadingKeyType, lowerBound);
    upperBound = IntegralKeyBound.asCompared(leadingKeyType, upperBound);
    // A DOUBLE or FLOAT bound on a DECIMAL key is equal to every decimal that narrows to it (issue #14700), and a FLOAT bound on a
    // DOUBLE key to every double (issue #12664), which the index holds under keys of their own on both sides of the one the bound
    // converts to: the range reads the keys next to the bound too, inclusive, and the comparison of the query evaluated on each vertex
    // keeps the ones it selects. Read as the one key, n.d >= $float lost the doubles just below the float, which the comparison accepts
    if (keyTypes != null && keyTypes.length > 0 && FloatingKeyBound.canBeLoose(keyTypes[0])) {
      final byte keyType = keyTypes[0].getBinaryType();
      if (FloatingKeyBound.isLoose(keyType, lowerBound)) {
        lowerBound = FloatingKeyBound.below(keyType, lowerBound);
        lowerInclusive = true;
      }
      if (FloatingKeyBound.isLoose(keyType, upperBound)) {
        upperBound = FloatingKeyBound.above(keyType, upperBound);
        upperInclusive = true;
      }
    }
    // A finite bound past the greatest FLOAT rounds to an infinite key, which the comparison orders after the bound: n.f > 1e39 holds for
    // an infinite n.f. Any other DOUBLE bound needs no such step, the comparison reads it as the float it rounds to as well (issue #8882)
    if (keyTypes != null && keyTypes.length > 0 && keyTypes[0] == Type.FLOAT) {
      if (lowerBound instanceof Number lower && Type.isFinite(lower) && lower.floatValue() == Float.POSITIVE_INFINITY) {
        lowerBound = Float.MAX_VALUE;
        lowerInclusive = true;
      }
      if (upperBound instanceof Number upper && Type.isFinite(upper) && upper.floatValue() == Float.NEGATIVE_INFINITY) {
        upperBound = -Float.MAX_VALUE;
        upperInclusive = true;
      }
    }
    // 11.5 < n.i < 11.9 maps to 12 <= n.i <= 11, which no key satisfies
    if (leadingKeyType >= 0 && lowerBound instanceof Number lower && upperBound instanceof Number upper
        && !IntegralKeyBound.isInexact(leadingKeyType, lower) && !IntegralKeyBound.isInexact(leadingKeyType, upper)
        && lower.longValue() > upper.longValue())
      return null;
    return new KeyBounds(lowerBound, lowerInclusive, upperBound, upperInclusive);
  }

  /**
   * Whether {@code bound} is a value of the kind the leading key of {@code typeIndex} holds: a number for a numeric key, a string
   * for a STRING one, a boolean, a native temporal. Stricter than what {@link #keyBounds} lets through, which reads a bound of a
   * kind it does not know as one of the key: a reader that can leave the predicate to a walk of the label asks this first, and
   * walks for a bound that is not one (issue #12664). A number the key type rounds is of the kind: {@link #keyBounds} moves it
   * onto the keys that bound the same vertices, for this reader as for the scan.
   */
  public static boolean isBoundOfKeyKind(final TypeIndex typeIndex, final Object bound) {
    final Type[] keyTypes = typeIndex.getKeyTypes();
    if (bound == null || keyTypes == null || keyTypes.length == 0 || keyTypes[0] == null)
      return false;
    if (bound instanceof Double d && d.isNaN() || bound instanceof Float f && f.isNaN())
      return false; // compares with nothing, and no key range says so
    final int keyCategory = categoryOf(keyTypes[0]);
    return keyCategory != 0 && keyCategory == categoryOfBound(bound) && boundMatchesIndexKey(keyTypes[0], bound);
  }

  /** Whether the leading key of {@code typeIndex} is of a kind {@link #isBoundOfKeyKind} knows the bounds of. */
  public static boolean isRangeKey(final TypeIndex typeIndex) {
    final Type[] keyTypes = typeIndex.getKeyTypes();
    return keyTypes != null && keyTypes.length > 0 && keyTypes[0] != null && categoryOf(keyTypes[0]) != 0;
  }

  /**
   * Opens an ascending pass over the keys between {@code bounds}, of which one at least is set. Through the guarded readers, as
   * every pass of this scan: an index a concurrent CREATE, REBUILD or DROP INDEX is changing raises its stale-read refusal
   * instead of answering short (issue #14062).
   */
  public static IndexCursor openAscending(final TypeIndex index, final KeyBounds bounds) {
    if (bounds.upper() == null)
      return index.iteratorForQuery(true, new Object[] { bounds.lower() }, bounds.lowerInclusive());
    return index.rangeForQuery(true, bounds.lower() != null ? new Object[] { bounds.lower() } : null, bounds.lowerInclusive(),
        new Object[] { bounds.upper() }, bounds.upperInclusive());
  }

  /**
   * Opens a pass over the range. Every bound is pushed into the cursor, an upper one alone included: the range
   * starts at the first key and stops at the bound by itself, rather than loading every vertex from the first key
   * on to compare it with the bound. A descending pass starts from the upper bound.
   */
  private IndexCursor openCursor(final Range range) {
    if (range.keys() != null)
      return range.keys().get();
    // Through the guarded readers: an index a concurrent CREATE, REBUILD or DROP INDEX is changing answers short with no error,
    // and a LIMIT or a max() stops at the first row it likes without ever reaching the end of the stream (issue #14062)
    final TypeIndex index = range.index();
    final Object lowerBound = range.lower();
    final Object upperBound = range.upper();
    if (!ascending)
      return lowerBound == null && upperBound == null ?
          index.iteratorForQuery(false) :
          index.rangeForQuery(false,
              upperBound != null ? new Object[] { upperBound } : null, range.upperInclusive(),
              lowerBound != null ? new Object[] { lowerBound } : null, range.lowerInclusive());
    if (lowerBound == null && upperBound == null)
      // Past the null keys that lead an index holding them (a null key sorts lowest), when they are not read here: the
      // first row is the first value. The skip in fetchMore is only a safety net for a comparator that disagrees
      return nullKeys == NullKeys.SKIPPED_IN_INDEX || nullKeys == NullKeys.PLACED_FROM_INDEX ?
          index.iteratorForQuery(true, new Object[] { null }, false) : index.iteratorForQuery(true);
    if (upperBound == null)
      return index.iteratorForQuery(true, new Object[] { lowerBound }, range.lowerInclusive());
    return index.rangeForQuery(true,
        lowerBound != null ? new Object[] { lowerBound } : null, range.lowerInclusive(),
        new Object[] { upperBound }, range.upperInclusive());
  }

  /** Opens the range for a read whose order answers the ORDER BY of the statement (issue #16288). */
  private OrderedIndexRange openOrdered(final Range range, final CommandContext context, final WorkGuard guard) {
    final OrderedIndexRange ordered = new OrderedIndexRange(context.getDatabase(), range.index(),
        new OrderedIndexRange.Bounds(range.lower(), range.lowerInclusive(), range.upper(), range.upperInclusive()),
        ascending, switch (nullKeys) {
          case NONE, LAST_FROM_LABEL, FIRST_FROM_LABEL -> OrderedIndexRange.NullKeys.AS_INDEXED;
          case SKIPPED_IN_INDEX -> OrderedIndexRange.NullKeys.SKIPPED;
          case PLACED_FROM_INDEX -> OrderedIndexRange.NullKeys.ABOVE_VALUES;
        }, range.inherited() ? label : null, guard);
    ordered.open();
    return ordered;
  }

  /**
   * Counts the index entries of the range, up to a cap, without loading a record (issue #11889). The planner's estimate of
   * a range is a fixed share of its label whatever the bounds, so it cannot tell a range of a few keys from one of most of
   * the label; this tells them apart for what reading at most {@code cap} index entries costs. An entry of an index declared
   * on a supertype is counted only when its record carries the label, read from its bucket as the scan reads it, but the cap
   * bounds the entries READ: the scan reads every entry of the range, a sibling's included, to drop it, so a range the cap
   * stops is no cheaper than the label it would replace whoever its entries belong to.
   * <p>
   * The refusals of {@link #resolveRange} ("re-plan the query", an index the schema no longer offers), the stale-index refusal of
   * the guarded cursor (an index a DDL is changing, issue #14062) and a timeout are not caught: the plan was built from the schema
   * this call reads, so a failure here is a statement racing a DDL, which the scan refuses with the same exception. The index of an
   * alternative is the exception: the scan does without it, and so does this count.
   *
   * @return the entries of the range, of the one with the fewest when the scan has {@link #addAlternative alternatives}, or
   * {@code cap} when it reads that many or more
   */
  public long countEntries(final CommandContext context, final long cap) {
    long fewest = countOwnEntries(context, cap);
    for (final NodeIndexRangeScan alternative : alternatives)
      try {
        fewest = alternative.countOwnEntries(context, fewest);
      } catch (final IndexException e) {
        // Taken away by a concurrent DDL: the scan does without it too
      }
    if (equality != null)
      try {
        fewest = equality.countOwnEntries(context, fewest);
      } catch (final IndexException e) {
        // the same
      }
    return fewest;
  }

  private long countOwnEntries(final CommandContext context, final long cap) {
    if (cap < 1L)
      return cap;
    final Range range = resolveRange(context);
    if (range == null)
      return 0L;
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final IndexCursor cursor = openCursor(range);
    try {
      long read = 0L;
      long counted = 0L;
      while (read < cap && cursor.hasNext()) {
        guard.checkPeriodically((int) ++read);
        final Identifiable entry = cursor.next();
        if (entry != null && (!range.inherited() || Labels.carriesLabel(context.getDatabase().getSchema(), entry, label)))
          ++counted;
      }
      return read < cap ? counted : cap;
    } finally {
      cursor.close();
    }
  }

  @Override
  public String getOperatorType() {
    return "NodeIndexRangeScan";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);

    sb.append(indent).append("+ NodeIndexRangeScan");
    sb.append("(").append(variable).append(":").append(label).append(")");
    sb.append(" [index=").append(indexName);
    sb.append(", ").append(propertyName);

    // Build range description from predicates
    for (final RangePredicate predicate : predicates) {
      sb.append(" ");
      if (predicate.isLowerBound()) {
        sb.append(predicate.isInclusive() ? ">=" : ">");
      } else {
        sb.append(predicate.isInclusive() ? "<=" : "<");
      }
      sb.append(" ");
      if (predicate.isPrefixSuccessor())
        sb.append("next(");
      if (predicate.isParameter()) {
        sb.append("$").append(predicate.getValue());
      } else {
        sb.append(predicate.getValue() instanceof Expression expression ? expression.getText() : predicate.getValue());
      }
      if (predicate.isPrefixSuccessor())
        sb.append(")");
    }

    sb.append(", cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]");
    if (indexOrdered)
      sb.append(ascending ? " [index order" : " [index order, descending").append(switch (nullKeys) {
        case LAST_FROM_LABEL -> ", then null keys]";
        case FIRST_FROM_LABEL -> ", after null keys]";
        case PLACED_FROM_INDEX -> ", null keys from the index]";
        default -> "]";
      });
    if (hasAlternatives()) {
      final String served = servedByIndex.get();
      if (served != null)
        sb.append(" [narrowest range: ").append(served).append("]");
      else {
        sb.append(" [or the narrowest range of:");
        for (final NodeIndexRangeScan alternative : alternatives)
          sb.append(" ").append(alternative.indexName);
        if (equality != null)
          sb.append(" ").append(equality.getIndexName());
        sb.append("]");
      }
    }
    if (readsEntriesFirst)
      sb.append(" [range read first: the statement writes its key]");
    else if (adaptive) {
      final Boolean scan = servedByScan.get();
      sb.append(scan == null ? " [physical order, or label scan on a large range]" :
          scan ? " [served by label scan: large range]" : " [served in physical order]");
    }
    if (whereFilter != null)
      sb.append(" [filter: ").append(whereFilter.getText()).append("]");
    if (Boolean.TRUE.equals(servedInParallel.get()))
      sb.append(" [parallel]");
    sb.append("\n");

    return sb.toString();
  }

  public String getVariable() {
    return variable;
  }

  public String getLabel() {
    return label;
  }

  public String getPropertyName() {
    return propertyName;
  }

  public List<RangePredicate> getPredicates() {
    return predicates;
  }

  public String getIndexName() {
    return indexName;
  }

  public List<String> getIndexProperties() {
    return indexProperties;
  }

  /** Every property of every index an execution of the scan can read, its {@link #addAlternative alternatives} included. */
  public List<String> getPropertiesOfEveryIndex() {
    if (!hasAlternatives())
      return indexProperties;
    final List<String> properties = new ArrayList<>(indexProperties);
    for (final NodeIndexRangeScan alternative : alternatives)
      properties.addAll(alternative.indexProperties);
    if (equality != null)
      properties.addAll(equality.getIndexProperties());
    return properties;
  }

  /**
   * Returns the key {@link Type} a range bound is compared with, or {@code null} when it cannot be determined: the key of a
   * single-property index, the leading key of a composite one, whose leading column is what a one-element bound ranges over
   * (issue #13849). Used to detect when a query bound has a type incompatible with the index (issue #5225).
   */
  private static Type keyTypeOf(final TypeIndex index) {
    final Type[] keyTypes = index.getKeyTypes();
    return keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : null;
  }

  /**
   * Tells whether a resolved range bound can be pushed into an index with the given key type. A bound is
   * compatible when it belongs to the same Cypher ordering category (numeric, string, boolean, temporal)
   * as the index key. Cross-category comparisons are undefined (null) in Cypher and, pushed into the
   * index, would throw during key coercion/comparison (issue #5225). A {@code null} bound or unknown
   * category is treated as compatible so existing typed-index paths are never over-restricted.
   */
  private static boolean boundMatchesIndexKey(final Type indexKeyType, final Object bound) {
    if (bound == null)
      return true;
    // A duration is stored as its ISO-8601 text and the index holds that text, so its keys order lexically (P10D before
    // P2D) where durations compare component by component: no range of keys is the range of durations (issue #9348). A list
    // or a map of an undeclared property is held as its text too, and [] < [2] is no text order (issue #14521); a declared
    // LIST or MAP key is never a range in SQL either (SelectExecutionPlanner.isWholeCollectionKey). The enclosing filter
    // compares the real values. Checked before the key type, so an index that reports none cannot let one through
    if (bound instanceof CypherDuration || bound instanceof TemporalAmount || bound instanceof Collection<?>
        || bound instanceof Map<?, ?> || bound.getClass().isArray())
      return false;
    if (indexKeyType == null)
      return true;
    final int keyCategory = categoryOf(indexKeyType);
    final int boundCategory = categoryOfBound(bound);
    if (keyCategory == 0 || boundCategory == 0)
      return true;
    if (keyCategory != boundCategory)
      return false;
    // An integer a DOUBLE (2^53) or a FLOAT (2^24) key cannot hold is rounded by the index and compared exactly by the filter:
    // the enclosing filter answers it (issue #8919)
    if (bound instanceof Long || bound instanceof Integer || bound instanceof Short || bound instanceof Byte) {
      if (indexKeyType != Type.DOUBLE && indexKeyType != Type.FLOAT)
        return true;
      final long limit = indexKeyType == Type.DOUBLE ? 1L << 53 : 1L << 24;
      final long value = ((Number) bound).longValue();
      return value <= limit && value >= -limit;
    }
    // and so is a BigInteger past the same limits; longValue() keeps the low 64 bits only, so it is read once the value fits
    if (bound instanceof BigInteger integer && (indexKeyType == Type.DOUBLE || indexKeyType == Type.FLOAT)) {
      final long limit = indexKeyType == Type.DOUBLE ? 1L << 53 : 1L << 24;
      return integer.bitLength() <= 63 && integer.longValue() <= limit && integer.longValue() >= -limit;
    }
    return true;
  }

  private static int categoryOf(final Type type) {
    return switch (type) {
      case BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL -> 1;
      case STRING -> 2;
      case BOOLEAN -> 3;
      case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> 4;
      default -> 0;
    };
  }

  private static int categoryOfBound(final Object bound) {
    if (bound instanceof Number)
      return 1;
    if (bound instanceof CharSequence)
      return 2;
    if (bound instanceof Boolean)
      return 3;
    if (TemporalUtil.isNativeTemporal(bound))
      return 4;
    return 0;
  }
}
