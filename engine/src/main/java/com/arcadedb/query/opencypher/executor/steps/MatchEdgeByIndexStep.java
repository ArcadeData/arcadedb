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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.EdgeIndexSeedPlanner;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.ReadFirstIndexCursor;
import com.arcadedb.query.opencypher.executor.RidTextKeys;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.SchemaIndexes;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.operators.IndexEntryEstimate;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalTime;
import com.arcadedb.query.opencypher.temporal.CypherTime;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.OrderedIndexRange;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.PhysicalOrderRidFetcher;
import com.arcadedb.query.sql.executor.QueryHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Leading (seed) execution step that drives a single-hop relationship pattern from the edge type's own
 * index, instead of scanning every vertex and expanding every edge.
 * <p>
 * It serves the shape {@code MATCH (a)-[t:TYPE]->(b) WHERE t.k1 = v1 AND t.k2 IN [v2, v3] ...} where the
 * endpoints carry no selective constraint and the edge type has an index whose key - or a leading prefix
 * of it - is covered by equality or {@code IN}-list predicates on the edge. Mirrors the SQL
 * {@code FETCH FROM INDEX} path (issue #740): OpenCypher's planner otherwise only ever uses an index to
 * anchor a <em>vertex</em> scan, never an edge.
 * <p>
 * Each key column carries either one value expression (an equality) or an {@link InListValues} (an
 * {@code IN}-list, or an {@code OR} of equalities on the same property). The seek keys are the cartesian
 * product of the resolved column values: a key covering every index column is an exact lookup, a shorter
 * one walks the contiguous range of the ordered index sharing that prefix - the same two shapes
 * {@code NodeIndexSeek} answers for a vertex anchor. Several seek keys are chained one after the other,
 * with result RIDs de-duplicated so set membership is honoured whatever the list repeats.
 * <p>
 * The MATCH clause's {@code WHERE} filter is still applied above this step, so any predicate not part of
 * the index key (or any looser interpretation) is re-validated - this step is only ever a selective
 * prefilter, never the final word on membership.
 * <p>
 * The one constraint the {@code WHERE} filter above cannot re-validate is the one the <em>pattern</em>
 * carries rather than the predicate: writing the same variable at both endpoints, as in
 * {@code (a)-[t:TYPE]->(a)}, asks for self-loops only. Binding both endpoints under one name would let the
 * second {@code setProperty} silently overwrite the first and pass a non-self-loop edge off as a match
 * (issue #7008), so this step enforces {@code out == in} itself for that shape and keeps the index seek.
 * <p>
 * Since issue #11481 the step serves every spelling of the same lookup, not only the one above: a union of types is one seek per
 * type, one after the other ({@link EdgeIndexSeedPlanner#planSeeks}); the relationship's inline property map, which no filter above
 * the step re-applies, is checked on each edge here; and so are the labels and inline properties of the endpoints, which let the
 * seek answer {@code (n:Entity)-[e:T]->(m:Entity)} instead of a scan of every Entity and an expansion of every edge.
 * <p>
 * Since issue #13268 the hop may be undirected, {@code (n:Entity)-[e:T]-(m:Entity)}: each edge found is bound once in each order of
 * its endpoints and a self-loop once, as the expansion of an undirected pattern answers ({@link #bindEdgeRows}).
 * <p>
 * Since issue #15858, in a statement that writes a column of an index it seeks, the entries of every key of every type are read
 * before the first row is passed on, or the statement would meet again the entries it moved ahead of the walk and never meet the ones
 * it moved behind it.
 * <p>
 * Since issue #15654 a seek may be the range a comparison or a {@code STARTS WITH} puts on the leading column of the index, read in
 * the order of its keys: when that is the order the statement asks for, the plan has no sort above and a LIMIT stops the walk. An edge is
 * then served at the position of the key it holds only, whatever commits land during the walk ({@link OrderedIndexRange}, issue #16288).
 * Where the order cannot show, the entries of the range are read first and either the edges are loaded in physical order or, when they are
 * most of the type, a scan of it answers ({@link #giveWayToAScan}).
 */
public class MatchEdgeByIndexStep extends AbstractExecutionStep {
  /** The most keys built for an index the plan did not choose, to ask whether it finds fewer edges than the planned one. */
  private static final long MAX_WEIGHED_KEYS = 10_000L;

  /** One seek per relationship type of the pattern, walked in order. */
  private final List<EdgeIndexSeedPlanner.TypeSeek> plannedSeeks;
  /** The seeks this execution reads: the planned ones, or the narrower {@link EdgeIndexSeedPlanner.TypeSeek#alternatives} of them. */
  private       List<EdgeIndexSeedPlanner.TypeSeek> seeks;
  private       boolean                             seeksChosen;
  private final Direction direction;
  private final String    sourceVariable;
  private final String    relationshipVariable; // may be null when the edge is anonymous
  private final String    targetVariable;
  // True when the pattern repeats one variable at both endpoints - (a)-[t:TYPE]->(a) - which constrains the
  // hop to self-loops. Anonymous endpoints get distinct generated names, so only an explicit repeat sets it.
  private final boolean   selfLoopOnly;
  /** What the pattern asks of the vertices bound to the source and the target, checked on each edge found */
  private final EdgeIndexSeedPlanner.EndpointFilter sourceFilter;
  private final EdgeIndexSeedPlanner.EndpointFilter targetFilter;
  /** The relationship's inline property map, which no filter above re-applies; null when it has none */
  private final Map<String, Object>                 relationshipProperties;

  private final ExpressionEvaluator evaluator;

  // Held at the step level (not local to the syncPull() ResultSet) so close() can release it, matching the
  // AutoCloseable contract on IndexCursor and this codebase's convention for any step holding one (see
  // FetchFromIndexStep). A prefix seek opens a live range cursor over the ordered index, so unlike the
  // full-key lookup (which returns an already-drained collection) it can hold LSM resources across pulls.
  private IndexCursor cursor;
  /** What a range read in the order the statement asks for is read by, in place of {@link #cursor}. */
  private OrderedIndexRange orderedRange;

  /** What each type's seek found, read before the first row, see {@link #readsEntriesFirst}: emptied as the walk reaches each type. */
  private final Deque<ReadFirstSeek>    readFirst = new ArrayDeque<>();
  private final StatementPropertyWrites propertyWrites;

  /**
   * The entries of one type's seek, all read; a null {@code entries} for a type read by a scan in place of its seek.
   *
   * @param distinct whether two keys could yield the same edge
   */
  private record ReadFirstSeek(EdgeIndexSeedPlanner.TypeSeek seek, IndexCursor entries, boolean distinct) {
  }

  /**
   * Whether the last execution read a relationship type in place of its seek, see {@link #resolveSeekKeys}: shown by the plan, so
   * that a PROFILE does not report a seek where the type was scanned (issue #13966).
   */
  private volatile boolean answeredByTypeScan;
  /** Told the seeks an execution reads when they are not the planned ones, by the plan operator that reports them; null for none. */
  private Consumer<List<EdgeIndexSeedPlanner.TypeSeek>> narrowerSeekListener;
  /** Told when an execution reads a type in place of its seek, by the plan operator that reports it; null for none. */
  private Runnable typeScanListener;

  /** The WHERE conjuncts that read only the relationship, decided on each edge before its endpoints are bound; null for none. */
  private BooleanExpression               relationshipFilter;
  /** The scan the ranges give way to when they hold most of the types; null when the edges are served in the order of the seeks. */
  private MatchEdgeByTypeScanStep.Pattern wideRangeScan;
  /** Whether it was decided how to serve the ranges, by {@link #typeScan}, by {@link #fetcher} or, with none, by their cursors. */
  private boolean                         rangesDecided;
  private MatchEdgeByTypeScanStep         typeScan;
  private PhysicalOrderRidFetcher         fetcher;

  // Read-only empty row used to evaluate the (row-independent) key value expressions - literals,
  // parameters and functions such as date('...'). Mirrors MatchNodeStep.EMPTY_RESULT.
  private static final Result EMPTY_RESULT = new ResultInternal(Collections.emptyMap());

  /** What the plan says of a seek that read its relationship type instead (issue #13966). */
  public static final String TYPE_SCAN_NOTE       = " [read by a scan of the type: the computed IN list is longer than the type]";
  /** The same for a range (issue #15654). */
  public static final String TYPE_SCAN_RANGE_NOTE =
      " [read by a scan of the type: the range holds most of it, or no key of the index bounds it]";

  /**
   * @param seeks                  one per relationship type, see {@link EdgeIndexSeedPlanner#planSeeks}
   * @param sourceFilter           what the source endpoint asks of its vertex, {@link EdgeIndexSeedPlanner.EndpointFilter#NONE} for nothing
   * @param targetFilter           the same for the target endpoint
   * @param relationshipProperties the relationship's inline property map, null when it has none
   */
  public MatchEdgeByIndexStep(final List<EdgeIndexSeedPlanner.TypeSeek> seeks, final Direction direction,
      final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final EdgeIndexSeedPlanner.EndpointFilter sourceFilter, final EdgeIndexSeedPlanner.EndpointFilter targetFilter,
      final Map<String, Object> relationshipProperties, final CommandContext context) {
    super(context);
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
      if (!seek.isRange() && seek.propertyNames().length != seek.keyValues().length)
        throw new IllegalArgumentException("One key value per covered index column is required");
    this.plannedSeeks = seeks;
    this.seeks = seeks;
    this.direction = direction;
    this.sourceVariable = sourceVariable;
    this.relationshipVariable = relationshipVariable;
    this.targetVariable = targetVariable;
    this.selfLoopOnly = sourceVariable != null && sourceVariable.equals(targetVariable);
    this.sourceFilter = sourceFilter != null ? sourceFilter : EdgeIndexSeedPlanner.EndpointFilter.NONE;
    this.targetFilter = targetFilter != null ? targetFilter : EdgeIndexSeedPlanner.EndpointFilter.NONE;
    this.relationshipProperties = relationshipProperties == null || relationshipProperties.isEmpty() ? null : relationshipProperties;
    this.evaluator = new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance()));
    this.propertyWrites = new StatementPropertyWrites(context);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private boolean            initialized = false;
      private final List<Result> buffer      = new ArrayList<>();
      private int                bufferIndex = 0;
      private boolean            finished    = false;

      /** The seek of {@link #seeks} being walked, -1 before the first. */
      private int                           typeIndex = -1;
      private EdgeIndexSeedPlanner.TypeSeek seek;
      private Index          index;
      private Type[]         keyTypes;
      private boolean        wholeKey;
      /** A DOUBLE or FLOAT value is sought in a DECIMAL column: the keys around it are read, see {@link #openKeyCursor}. */
      private boolean        widened;
      private List<Object[]> seekKeys  = Collections.emptyList();
      private int            seekIndex = 0;
      /** The bounds of the current range seek until its cursor is opened, null otherwise. */
      private NodeIndexRangeScan.KeyBounds range;
      /** Whether the edges of the type are read in place of the seek, whose keys would outnumber them (issue #13966). */
      private boolean                          scanType;
      /** What the current seek reads from: the cursor of its current key, or the scan of its type. */
      private Iterator<? extends Identifiable> source;
      /** RIDs already emitted, kept only when more than one key read could yield the same edge. */
      private Set<RID>       seen;
      /** Whether the walk serves {@link #readFirst} rather than opening its cursors as it goes. */
      private boolean        entriesReadFirst;
      /** The rows of the scan of the types the ranges gave way to, null when they did not. */
      private ResultSet      scanRows;
      /** The row the last edge {@link #relationshipFilter} rejected was bound to, for the next one. */
      private ResultInternal rejected;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (finished)
          return false;
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      /** Moves to the next relationship type's seek, or returns false when every one has been walked. */
      private boolean nextTypeSeek() {
        while (++typeIndex < seeks.size()) {
          seek = seeks.get(typeIndex);
          index = indexOf(seek);
          keyTypes = index instanceof IndexInternal internal ? internal.getKeyTypes() : null;
          range = null;
          if (seek.isRange()) {
            seekKeys = Collections.emptyList();
            seen = null;
            range = resolveRange(seek, orderedIndexOf(seek, index));
            if (range == null)
              continue;
            scanType = isUnbounded(range) && seek.rangeOrder() == EdgeIndexSeedPlanner.RangeOrder.ANY && propertyWrites.isReadOnly();
            if (scanType) {
              range = null;
              reportTypeScan();
            }
            return true;
          }
          seekKeys = resolveSeekKeys(seek.keyValues(), ridTextKeyTypes(seek, keyTypes), seek.edgeType());
          seekIndex = 0;
          if (seekKeys == null) {
            // More keys than the type holds edges: read the type, which the checks below and the WHERE above decide on as they decide
            // on what the seek finds. An edge has one type, so a scan returns each edge once
            seekKeys = Collections.emptyList();
            seen = null;
            scanType = true;
            reportTypeScan();
            return true;
          }
          scanType = false;
          wholeKey = !seekKeys.isEmpty() && seekKeys.getFirst().length == index.getPropertyNames().size();
          widened = false;
          for (final Object[] key : seekKeys)
            if (FloatingKeyBound.hasLooseSlot(keyTypes, key)) {
              widened = true;
              break;
            }
          // An edge has one type, so the seeks of two types never return the same one: the set spans one type's keys
          seen = seekKeys.size() > 1 || widened ? new HashSet<>() : null;
          if (!seekKeys.isEmpty())
            return true;
        }
        return false;
      }

      /** Opens the cursor for the next seek key, or returns false when every key of every type has been walked. */
      private boolean openNextCursor() {
        releaseCursor();
        if (entriesReadFirst)
          return nextReadFirstSeek();
        // A scan or a range is read to its end, then the next type's seek
        if (seekIndex >= seekKeys.size() && !nextTypeSeek())
          return false;
        if (scanType) {
          source = scanOf(seek);
          scanType = false;
          return true;
        }
        if (range != null && seek.rangeOrder() != EdgeIndexSeedPlanner.RangeOrder.ANY) {
          final TypeIndex ordered = orderedIndexOf(seek, index);
          orderedRange = new OrderedIndexRange(context.getDatabase(), ordered,
              new OrderedIndexRange.Bounds(range.lower(), range.lowerInclusive(), range.upper(), range.upperInclusive()),
              seek.rangeOrder() == EdgeIndexSeedPlanner.RangeOrder.ASCENDING, OrderedIndexRange.NullKeys.SKIPPED,
              Labels.isInheritedIndex(ordered, seek.edgeType()) ? seek.edgeType() : null, guard);
          range = null;
          source = orderedRange;
          return true;
        }
        if (range != null) {
          cursor = openRange(seek, range);
          range = null;
          source = cursor;
          return true;
        }

        final TypeIndex guardable = guardable();
        cursor = seekIndex == 0 ? openKeysTogether(guardable) : null;
        if (cursor != null)
          seekIndex = seekKeys.size();
        else
          cursor = openKeyCursor(guardable, seekKeys.get(seekIndex++));
        source = cursor;
        return true;
      }

      /** Moves to the next type of {@link #readFirst}, or returns false when every one has been walked. */
      private boolean nextReadFirstSeek() {
        final ReadFirstSeek next = readFirst.poll();
        if (next == null)
          return false;
        seek = next.seek();
        seen = next.distinct() ? new HashSet<>() : null;
        cursor = next.entries();
        source = cursor != null ? cursor : scanOf(seek);
        return true;
      }

      /** Reads the entries of every key of every type, in the order the walk serves them. */
      private void readEntriesFirst() {
        try {
          while (nextTypeSeek()) {
            guard.check();
            if (scanType) {
              // An update never changes the RID of a record, so the scan of a type meets each edge once whatever the statement writes
              scanType = false;
              readFirst.add(new ReadFirstSeek(seek, null, false));
              continue;
            }
            if (range != null) {
              readFirst.add(new ReadFirstSeek(seek, ReadFirstIndexCursor.ofEach(context, "MatchEdgeByIndex", List.of(range),
                  bounds -> openRange(seek, bounds)), false));
              range = null;
              continue;
            }
            final TypeIndex guardable = guardable();
            // Whole keys read together are in memory already
            final IndexCursor together = openKeysTogether(guardable);
            readFirst.add(new ReadFirstSeek(seek, together != null ? together : ReadFirstIndexCursor.ofEach(context,
                "MatchEdgeByIndex", seekKeys, key -> openKeyCursor(guardable, key)), seen != null));
          }
        } catch (final RuntimeException | Error e) {
          releaseReadFirst();
          throw e;
        }
      }

      /**
       * The index to read through the guarded readers, null when it is of a kind that has none.
       * <p>
       * An index a concurrent CREATE, REBUILD or DROP INDEX is changing answers short with no error otherwise (issue #14062).
       * EdgeIndexSeedPlanner seeks the indexes of the edge type, each a TypeIndex; a name resolved meanwhile to another kind of index
       * has no sub-index change counter to guard a read with, so it is read unguarded rather than refused.
       */
      private TypeIndex guardable() {
        return index instanceof TypeIndex type ? type : null;
      }

      /**
       * The entries of every key of the current seek with their records, read against ONE committed state (#9397); null when the keys
       * are not whole, or have too many entries to be held, and each is read by a cursor of its own.
       */
      private IndexCursor openKeysTogether(final TypeIndex guardable) {
        if (!wholeKey || widened)
          return null;
        return guardable != null ?
            ConsistentKeyLookup.lookupCursorForQuery(context.getDatabase(), guardable, seekKeys) :
            ConsistentKeyLookup.lookupCursor(context.getDatabase(), index, seekKeys);
      }

      /**
       * A key covering every index column identifies at most one entry per RID; a shorter one matches a contiguous range of the
       * ordered index, which only the range cursor can walk. A DOUBLE or FLOAT value of a DECIMAL column, or a FLOAT one of a DOUBLE
       * column, is equal to every key that narrows to it, so the keys from the one below to the one above are read, and the
       * inline map and the WHERE filter keep the equal ones (issue #14700). The index of a relationship seek is always an ordered one.
       */
      private IndexCursor openKeyCursor(final TypeIndex guardable, final Object[] key) {
        final boolean widenKey = widened && FloatingKeyBound.hasLooseSlot(keyTypes, key);
        if (wholeKey && !widenKey)
          return guardable != null ? guardable.getForQuery(key) : index.get(key);
        final Object[] from = widenKey ? FloatingKeyBound.widenedKey(keyTypes, key, false) : key;
        final Object[] to = widenKey ? FloatingKeyBound.widenedKey(keyTypes, key, true) : key;
        return guardable != null ?
            guardable.rangeForQuery(true, from, true, to, true) :
            ((RangeIndex) index).range(true, from, true, to, true);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (!initialized) {
          initialized = true;
          requireReadable();
          chooseSeeks();
          if (wideRangeScan != null) {
            decideHowToServeRanges(guard);
            if (typeScan != null) {
              scanRows = typeScan.syncPull(context, nRecords);
            } else if (fetcher != null) {
              // The edges of every type, checked against it when their entries were read
              typeIndex = seeks.size();
              source = fetchedRecords();
            }
          } else
            answeredByTypeScan = false;
        }

        if (scanRows != null) {
          while (buffer.size() < n && scanRows.hasNext())
            buffer.add(scanRows.next());
          finished = buffer.size() < n;
          return;
        }

        if (source == null) {
          entriesReadFirst = readsEntriesFirst();
          if (entriesReadFirst)
            readEntriesFirst();
          if (!openNextCursor()) {
            finished = true;
            return;
          }
        }

        while (buffer.size() < n) {
          guard.check();

          // an ordered range loads the record here
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          if (!source.hasNext()) {
            if (!openNextCursor()) {
              finished = true;
              return;
            }
            continue;
          }

          try {
            if (context.isProfiling())
              rowCount++;

            final Identifiable identifiable = source.next();
            // a range answers null at its tail when the keys left are all deleted
            if (identifiable == null)
              continue;

            // Set semantics over several seek keys: an edge reached through two of them is one answer.
            if (seen != null && !seen.add(identifiable.getIdentity()))
              continue;

            final Edge edge;
            try {
              final var record = identifiable.getRecord();
              if (!(record instanceof Edge))
                continue;
              edge = (Edge) record;
            } catch (final RecordNotFoundException e) {
              // Dangling index entry pointing at a removed edge: skip it, like every other RID resolver.
              continue;
            }

            // An index inherited from a parent edge type spans the whole hierarchy, so its cursor also
            // carries the parent's own edges and every sibling's. A relationship pattern matches a type and
            // its subtypes, never its ancestors, so those are not answers (issue #7021).
            //
            // Unconditional, unlike the equivalent in NodeIndexSeek/MatchNodeStep, which skip the check
            // entirely for an index the queried type owns: those pay a bucket-id lookup per row to learn the
            // type, while the record here is already loaded (the Edge cast above needs it), so the check is
            // one instanceOf on a type reference already in hand and a flag to skip it would cost more to
            // carry than to ignore.
            if (seek != null && !edge.getType().instanceOf(seek.edgeType()))
              continue;
            if (relationshipFilter != null && !passesRelationshipFilter(edge))
              continue;

            bindEdgeRows(edge, direction, sourceVariable, relationshipVariable, targetVariable, selfLoopOnly,
                relationshipProperties, sourceFilter, targetFilter, context, buffer);
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      private boolean passesRelationshipFilter(final Edge edge) {
        if (rejected == null || !rejected.rebindSingleProperty(relationshipVariable, edge)) {
          rejected = new ResultInternal();
          rejected.setProperty(relationshipVariable, edge);
        }
        return relationshipFilter.evaluate(rejected, context);
      }

      @Override
      public void close() {
        rejected = null;
        // A scan of the type a LIMIT stops early gives its read-ahead back to the pool now, as MatchNodeStep does
        if (source instanceof ScanPressureReporter reporter)
          reporter.releaseReadAhead();
        MatchEdgeByIndexStep.this.close();
      }
    };
  }

  @Override
  public void close() {
    releaseCursor();
    releaseReadFirst();
    if (fetcher != null)
      fetcher.close();
    if (typeScan != null)
      typeScan.close();
    super.close();
  }

  /** Gives back the heap of the types read first that the walk has not reached. */
  private void releaseReadFirst() {
    for (ReadFirstSeek unread = readFirst.poll(); unread != null; unread = readFirst.poll())
      if (unread.entries() != null)
        unread.entries().close();
  }

  /**
   * Whether the statement can write a column of an index the step seeks, which moves entries along the walk (issue #15858). One such
   * index is enough to read the entries of all of them first: a write made while the first type is served must not decide what the
   * seek of the next one finds.
   */
  private boolean readsEntriesFirst() {
    if (propertyWrites.isReadOnly())
      return false;
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
      if (propertyWrites.writesAColumnOf(indexOf(seek)))
        return true;
    return false;
  }

  private Index indexOf(final EdgeIndexSeedPlanner.TypeSeek seek) {
    try {
      return context.getDatabase().getSchema().getIndexByName(seek.indexName());
    } catch (final SchemaException e) {
      // The planner picked an index that the schema no longer offers (getIndexByName refuses a missing one, it does not answer
      // null). Returning an empty result set here would silently drop rows the query must return, so fail with the
      // refusal a re-plan answers (as NodeIndexSeek does).
      throw new StaleIndexException(
          "Index '" + seek.indexName() + "' on type '" + seek.edgeType() + "' is no longer available: re-plan the query", e);
    }
  }

  private Iterator<? extends Identifiable> scanOf(final EdgeIndexSeedPlanner.TypeSeek seek) {
    return context.getDatabase().iterateType(seek.edgeType(), true);
  }

  /**
   * Refuses the user who may not read a type the seek reads, or whose vertices it binds, as the walk of the buckets of those types
   * does (issue #12663), once before the first cursor opens.
   * <p>
   * A walk opens the buckets of the type, and a bucket refuses a user who may not read it whatever the keys are. The seek loads the
   * edge a key finds, which a bucket refuses only for a key the edge type holds, so left to itself the statement would tell a user
   * who may not read the type whether it holds a key. And it binds the endpoints from the RIDs the edge carries, without loading
   * them, so the vertex type of an endpoint is never asked at all and the rows of the relationships that end in a type the user may
   * not read would be returned. The labels of the endpoints are what the pattern would have walked instead of seeking, so they are
   * asked as that walk asks them: the buckets of the type and of every type under it. The plan is not always built for the user who
   * runs it (the cache of Cypher plans belongs to the database), so the check is the step's to make, per execution.
   *
   * @throws SecurityException when the current user may not read one of the types
   */
  private void requireReadable() {
    final DatabaseInternal database = context.getDatabase();
    final Schema schema = database.getSchema();
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(seek.edgeType()));
    for (final String label : sourceFilter.labels())
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(label));
    for (final String label : targetFilter.labels())
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(label));
  }

  /**
   * Releases whatever the current seek opened, honouring the {@code IndexCursor} contract regardless of how the
   * current or a future index implementation backs it.
   */
  private void releaseCursor() {
    if (cursor != null) {
      cursor.close();
      cursor = null;
    }
    if (orderedRange != null) {
      orderedRange.close();
      orderedRange = null;
    }
  }

  /**
   * Adds to {@code into} the rows of one edge a seek found, none when the pattern rejects it: the endpoints bound from the edge
   * after the checks no filter above the seek re-applies (the self-loop a repeated endpoint variable asks for, the relationship's
   * inline map, the endpoints' labels and inline maps). One row for a directed hop, in the written direction, and for an undirected
   * one (issue #13268) one per order of its endpoints, the written order first, a self-loop once, as the expansion of an undirected
   * pattern answers it. The checks of the edge itself are made once, those of the endpoints in each order. Shared by the seek by
   * index and the seek by id ({@link MatchEdgeByIdStep}, issue #15225).
   */
  static void bindEdgeRows(final Edge edge, final Direction direction, final String sourceVariable,
      final String relationshipVariable, final String targetVariable, final boolean selfLoopOnly,
      final Map<String, Object> relationshipProperties, final EdgeIndexSeedPlanner.EndpointFilter sourceFilter,
      final EdgeIndexSeedPlanner.EndpointFilter targetFilter, final CommandContext context, final List<Result> into) {
    try {
      if (!edgeMatches(edge, selfLoopOnly, relationshipProperties, context))
        return;
      final ResultInternal written = bindEndpoints(edge, direction == Direction.IN, sourceVariable, relationshipVariable,
          targetVariable, sourceFilter, targetFilter, context);
      if (written != null)
        into.add(written);
      if (direction != Direction.BOTH || edge.getOut().equals(edge.getIn()))
        return;
      final ResultInternal reversed = bindEndpoints(edge, true, sourceVariable, relationshipVariable, targetVariable, sourceFilter,
          targetFilter, context);
      if (reversed != null)
        into.add(reversed);
    } catch (final RecordNotFoundException e) {
      // A removed edge, or a ghost endpoint (dangling edge left by a rollback/HA resync): the edge binds no further row.
    }
  }

  /**
   * The checks of the edge alone that no filter above the seek re-applies: the self-loop a repeated endpoint variable asks for and
   * the relationship's inline map. Throws {@link RecordNotFoundException} for an edge removed since the index answered.
   */
  private static boolean edgeMatches(final Edge edge, final boolean selfLoopOnly, final Map<String, Object> relationshipProperties,
      final CommandContext context) {
    // A repeated endpoint variable constrains the hop to self-loops. This reads the two RIDs the edge carries rather than
    // resolving the vertex records, so a rejected edge costs no extra load - but getOut()/getIn() still lazy-load the EDGE's
    // own content, so the comparison has to sit under the dangling-entry guard.
    if (selfLoopOnly && !edge.getOut().equals(edge.getIn()))
      return false;

    // The inline map is a filter only the seek applies: the WHERE above does not hold it (issue #11481). It also
    // decides what the index key conversion let through, a '5' found by the key 5
    return relationshipProperties == null || InlineProperties.matches(edge, relationshipProperties, EMPTY_RESULT, context);
  }

  /**
   * The row binding the edge and its endpoints, the source being the edge's OUT vertex, or its IN vertex when {@code reversed}; null
   * when an endpoint's labels or inline map reject it. Throws {@link RecordNotFoundException} for a ghost endpoint.
   */
  private static ResultInternal bindEndpoints(final Edge edge, final boolean reversed, final String sourceVariable,
      final String relationshipVariable, final String targetVariable, final EdgeIndexSeedPlanner.EndpointFilter sourceFilter,
      final EdgeIndexSeedPlanner.EndpointFilter targetFilter, final CommandContext context) {
    // An endpoint the pattern does not label is checked by no type up front (requireReadable asks the labels only), and it is bound
    // without its record being read through its bucket: its bucket is asked here, as loading it would, so a row never hands out a
    // vertex of a type the user may not read (issue #12134)
    final DatabaseInternal database = context.getDatabase();
    if (sourceFilter.isEmpty())
      database.checkPermissionsOnFile((reversed ? edge.getIn() : edge.getOut()).getBucketId(),
          SecurityDatabaseUser.ACCESS.READ_RECORD);
    if (targetFilter.isEmpty())
      database.checkPermissionsOnFile((reversed ? edge.getOut() : edge.getIn()).getBucketId(),
          SecurityDatabaseUser.ACCESS.READ_RECORD);

    // Bind the endpoints from the edge, honouring the written direction. For OUT the source is the edge's OUT vertex; for IN
    // the pattern is written (a)<-[t]-(b), so the source (a) is the edge's IN vertex. An undirected hop binds both.
    final Vertex source = reversed ? edge.getInVertex() : edge.getOutVertex();
    final Vertex target = reversed ? edge.getOutVertex() : edge.getInVertex();
    // The endpoints' labels and inline properties, which the seek answers instead of a scan of the label (#11481)
    if (!sourceFilter.isEmpty() && !sourceFilter.matches(source, EMPTY_RESULT, context))
      return null;
    if (!targetFilter.isEmpty() && !targetFilter.matches(target, EMPTY_RESULT, context))
      return null;

    final ResultInternal result = new ResultInternal();
    if (relationshipVariable != null && !relationshipVariable.isEmpty())
      result.setProperty(relationshipVariable, edge);
    result.setProperty(sourceVariable, source);
    result.setProperty(targetVariable, target);
    return result;
  }

  /**
   * Resolves the key values at execution time (parameters change per execution) and expands them into the seek
   * keys: one per combination of the per-column values. A column whose values all resolve to {@code null} - an
   * unbound parameter, an empty list - truncates the key there, degrading the seek to the shorter prefix the
   * {@code WHERE} filter above re-validates; a leading column with no value yields no seek at all, as no edge
   * can equal {@code null}. A RID spelled as text is sought as the id it stands for in a numeric column (issue #11933).
   * <p>
   * Null when a list the statement computes ({@code t.k IN range(0, $max)}) makes more keys than the type holds edges: the scan of
   * the type, with the IN answered by the filter above in constant time per edge (a range from its bounds, a list of texts or of
   * numbers and booleans from a hash built once, see {@link InExpression#isAnsweredInConstantTime}), costs less than building every
   * key and looking each up, and the keys are then not built (issue #13966, as {@code NodeIndexSeek} does since #11890). The filter
   * answers every column for each edge, so a list of any column it would walk for every edge keeps the seek, and a list the caller
   * passed alone is already in memory, and seeks as it always did.
   */
  private List<Object[]> resolveSeekKeys(final Object[] keyValues, final Type[] keyTypes, final String edgeType) {
    return resolveSeekKeys(keyValues, keyTypes, edgeType, Long.MAX_VALUE);
  }

  /** {@link #resolveSeekKeys(Object[], Type[], String)}, null as well for more keys than {@code maxKeys}, which are then not built. */
  private List<Object[]> resolveSeekKeys(final Object[] keyValues, final Type[] keyTypes, final String edgeType, final long maxKeys) {
    // Every column is evaluated before any key is built: a list of a later column the filter walks keeps the seek
    final Object[][] resolved = new Object[keyValues.length][];
    boolean computedList = false;
    boolean everyListConstant = true;
    for (int i = 0; i < keyValues.length; i++) {
      final Type keyType = keyTypes != null && i < keyTypes.length ? keyTypes[i] : null;
      if (keyValues[i] instanceof InListValues inList) {
        final List<Expression> elements = inList.getValues();
        resolved[i] = new Object[elements.size()];
        for (int e = 0; e < resolved[i].length; e++) {
          final Expression element = elements.get(e);
          final Object value = coerceForIndexKey(evaluator.evaluate(element, EMPTY_RESULT, context));
          resolved[i][e] = value;
          if (value instanceof Collection<?> || value != null && value.getClass().isArray()) {
            computedList |= value instanceof Collection<?> && RowIndependentValues.isComputedList(element);
            everyListConstant &= InExpression.isAnsweredInConstantTime(element, value, keyType);
          }
        }
      } else
        resolved[i] = new Object[] { coerceForIndexKey(evaluator.evaluate((Expression) keyValues[i], EMPTY_RESULT, context)) };
    }
    final TypeCount typeCount = computedList && everyListConstant ? new TypeCount(edgeType) : null;

    final List<List<Object>> columns = new ArrayList<>(keyValues.length);
    for (int i = 0; i < keyValues.length; i++) {
      final List<Object> values = keyValues[i] instanceof InListValues ?
          resolveColumnValues(resolved[i], keyTypes, i, typeCount) :
          singleValue(RidTextKeys.keyFor(resolved[i][0], keyTypes, i));
      if (values == null)
        return null;
      if (values.isEmpty())
        break;
      columns.add(values);
    }
    if (columns.isEmpty())
      return Collections.emptyList();

    // The keys are the product of the columns: with a computed list among them, read the type rather than build more keys than it
    // holds edges
    if (typeCount != null) {
      long product = 1L;
      for (final List<Object> values : columns) {
        product *= values.size();
        if (product > typeCount.get())
          return null;
      }
    }

    if (maxKeys < Long.MAX_VALUE) {
      long product = 1L;
      for (final List<Object> values : columns)
        product = CostModel.saturatingCardinalityProduct(product, values.size());
      if (product > maxKeys)
        return null;
    }

    List<Object[]> keys = new ArrayList<>();
    keys.add(new Object[0]);
    for (final List<Object> values : columns) {
      final List<Object[]> expanded = new ArrayList<>(keys.size() * values.size());
      for (final Object[] prefix : keys)
        for (final Object value : values) {
          final Object[] key = new Object[prefix.length + 1];
          System.arraycopy(prefix, 0, key, 0, prefix.length);
          key[prefix.length] = value;
          expanded.add(key);
        }
      keys = expanded;
    }
    return keys;
  }

  /**
   * The key types {@link RidTextKeys} reads a RID spelled as text against, column by column: the index's, except for a column the
   * inline property map pins to such a text. The map compares through {@link InlineProperties}, which reads that text as no number,
   * so the id the text stands for under {@code =} finds only relationships the map rejects. That column keeps the text as its key, as
   * the scan compares it (issue #11933).
   */
  private Type[] ridTextKeyTypes(final EdgeIndexSeedPlanner.TypeSeek seek, final Type[] keyTypes) {
    if (relationshipProperties == null || keyTypes == null)
      return keyTypes;
    Type[] result = keyTypes;
    final String[] propertyNames = seek.propertyNames();
    for (int i = 0; i < propertyNames.length && i < keyTypes.length; i++) {
      final Object declared = relationshipProperties.get(propertyNames[i]);
      if (declared != null && InlineProperties.resolve(declared, EMPTY_RESULT, context) instanceof String text && RID.is(text)) {
        if (result == keyTypes)
          result = keyTypes.clone();
        result[i] = null;
      }
    }
    return result;
  }

  /**
   * The values of one key column, from what its elements resolved to, or null when a list of it holds more items than the type
   * edges and {@code typeCount} is given, see {@link #resolveSeekKeys}.
   *
   * @param typeCount the edges of the type, null when the column is sought whatever its length
   */
  private List<Object> resolveColumnValues(final Object[] resolved, final Type[] keyTypes, final int column, final TypeCount typeCount) {
    final Set<Object> values = new LinkedHashSet<>();
    for (final Object value : resolved) {
      // A single parameter may stand for the whole list (t.k IN $ids), so a multi-value element expands.
      if (value instanceof Collection<?> collection) {
        if (typeCount != null && values.size() + (long) collection.size() > typeCount.get())
          return null;
        for (final Object v : collection)
          addValue(values, RidTextKeys.keyFor(coerceForIndexKey(v), keyTypes, column));
      } else if (value != null && value.getClass().isArray()) {
        for (final Object v : MultiValue.getMultiValueAsList(value))
          addValue(values, RidTextKeys.keyFor(coerceForIndexKey(v), keyTypes, column));
      } else
        addValue(values, RidTextKeys.keyFor(value, keyTypes, column));
    }
    return new ArrayList<>(values);
  }

  /** The values of a key column an equality pins: the key, or none for a null. */
  private static List<Object> singleValue(final Object key) {
    return key == null ? Collections.emptyList() : List.of(key);
  }

  /** The edges of a relationship type, its subtypes included, counted once a computed list asks. */
  private final class TypeCount {
    private final String  edgeType;
    private       long    count = -1L;

    private TypeCount(final String edgeType) {
      this.edgeType = edgeType;
    }

    private long get() {
      if (count < 0L)
        count = context.getDatabase().countType(edgeType, true);
      return count;
    }
  }

  /** Tells {@code listener} whenever an execution reads a relationship type in place of its seek, as its plan reports. */
  public void onTypeScan(final Runnable listener) {
    this.typeScanListener = listener;
  }

  /** Tells {@code listener} the seeks an execution reads when it finds narrower ones than those planned, as its plan reports. */
  public void onNarrowerSeeks(final Consumer<List<EdgeIndexSeedPlanner.TypeSeek>> listener) {
    this.narrowerSeekListener = listener;
  }

  private void reportTypeScan() {
    answeredByTypeScan = true;
    if (typeScanListener != null)
      typeScanListener.run();
  }

  /** What the plan says when {@code seeks} read their relationship types instead. */
  public static String typeScanNote(final List<EdgeIndexSeedPlanner.TypeSeek> seeks) {
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
      if (!seek.isRange())
        return TYPE_SCAN_NOTE;
    return TYPE_SCAN_RANGE_NOTE;
  }

  /** Has the step decide {@code filter}, which reads only the relationship, on each edge before its endpoints are bound. */
  public MatchEdgeByIndexStep filteredBy(final BooleanExpression filter) {
    this.relationshipFilter = filter;
    return this;
  }

  /**
   * Has the step, whose seeks are all ranges, read their entries first and then load the edges in physical order, or give way to a
   * scan of {@code pattern} when they are most of its types, as {@link NodeIndexRangeScan#setAdaptive} does for a label (issue
   * #8333): the bounds are known only here, and a range of most of a type costs more read by the index, one random access at a time.
   * Only for a statement that writes nothing and cannot show the order its rows come in.
   */
  public MatchEdgeByIndexStep giveWayToAScan(final MatchEdgeByTypeScanStep.Pattern pattern) {
    this.wideRangeScan = pattern;
    return this;
  }

  /**
   * The parallel scan that answers this execution with {@code filters} evaluated in the workers too, for an aggregation that consumes
   * its rows there ({@link ParallelRowSource}), or null when the rows of {@link #syncPull} answer it: they serve what was read here.
   */
  public ParallelRecordScan planParallelRows(final CommandContext context, final List<BooleanExpression> filters) {
    if (wideRangeScan == null)
      return null;
    requireReadable();
    chooseSeeks();
    decideHowToServeRanges(WorkGuard.forCommandDeadline(context));
    return typeScan != null ? typeScan.planParallelRows(context, filters) : null;
  }

  /** Takes for each type the seek with the fewest entries between the values of this execution (issue #16308). */
  private void chooseSeeks() {
    if (seeksChosen)
      return;
    seeksChosen = true;
    List<EdgeIndexSeedPlanner.TypeSeek> chosen = null;
    for (int i = 0; i < plannedSeeks.size(); i++) {
      final EdgeIndexSeedPlanner.TypeSeek planned = plannedSeeks.get(i);
      final EdgeIndexSeedPlanner.TypeSeek narrowest = planned.alternatives().isEmpty() ? planned : narrowestOf(planned);
      if (narrowest == planned)
        continue;
      if (chosen == null)
        chosen = new ArrayList<>(plannedSeeks);
      chosen.set(i, narrowest);
    }
    if (chosen == null)
      return;
    seeks = chosen;
    if (narrowerSeekListener != null)
      narrowerSeekListener.accept(chosen);
  }

  private EdgeIndexSeedPlanner.TypeSeek narrowestOf(final EdgeIndexSeedPlanner.TypeSeek planned) {
    final Index index = indexOf(planned);
    if (!(index instanceof TypeIndex plannedIndex))
      return planned;

    // Keys are built here to be weighed, maybe not to be read: not when they outnumber the edges of the type (issue #16410)
    final long typeCount = context.getDatabase().countType(planned.edgeType(), true);
    List<Object[]> keys = null;
    if (!planned.isRange()) {
      keys = resolveSeekKeys(planned.keyValues(), ridTextKeyTypes(planned, plannedIndex.getKeyTypes()), planned.edgeType(), typeCount);
      if (keys != null
          && IndexEntryEstimate.ofKeys(context, plannedIndex, keys, IndexEntryEstimate.FEW) <= IndexEntryEstimate.FEW)
        return planned;
    }

    EdgeIndexSeedPlanner.TypeSeek narrowest = null;
    long fewest = Long.MAX_VALUE;
    if (planned.isRange()) {
      final NodeIndexRangeScan.KeyBounds bounds = resolveRange(planned, orderedIndexOf(planned, index));
      if (bounds == null)
        return planned;
      narrowest = planned;
      fewest = IndexEntryEstimate.ofRange(context, plannedIndex, bounds);
      if (fewest < 0)
        return planned;
    }
    for (final EdgeIndexSeedPlanner.TypeSeek alternative : planned.alternatives()) {
      final long entries;
      try {
        if (!alternative.isRange()) {
          // Its index can find fewer edges for the values of this execution than the one that does for the average ones (issue #16410)
          final TypeIndex keyIndex = orderedIndexOf(alternative, indexOf(alternative));
          final List<Object[]> otherKeys = resolveSeekKeys(alternative.keyValues(),
              ridTextKeyTypes(alternative, keyIndex.getKeyTypes()), alternative.edgeType(), Math.min(typeCount, MAX_WEIGHED_KEYS));
          if (otherKeys == null)
            // Too many lookups to build the keys of an index the plan did not choose
            continue;
          if (otherKeys.isEmpty())
            // No edge equals a null, and it is a conjunct of the WHERE
            return alternative;
          entries = IndexEntryEstimate.ofKeys(context, keyIndex, otherKeys, fewest);
          if (entries >= 0 && entries < fewest) {
            fewest = entries;
            narrowest = alternative;
          }
          continue;
        }
        final TypeIndex rangeIndex = orderedIndexOf(alternative, indexOf(alternative));
        final NodeIndexRangeScan.KeyBounds bounds = resolveRange(alternative, rangeIndex);
        if (bounds == null)
          // No edge satisfies it, and it is a conjunct of the WHERE
          return alternative;
        entries = isUnbounded(bounds) ? IndexEntryEstimate.UNKNOWN : IndexEntryEstimate.ofRange(context, rangeIndex, bounds);
      } catch (final IndexException e) {
        // A concurrent DDL took this index away: the planned one answers without it
        continue;
      }
      if (entries >= 0 && entries < fewest) {
        fewest = entries;
        narrowest = alternative;
      }
    }
    if (planned.isRange() || narrowest == null)
      return narrowest == null ? planned : narrowest;
    // Null keys: they outnumber the edges of the type
    final long found = keys == null ? typeCount :
        IndexEntryEstimate.ofKeys(context, plannedIndex, keys, fewest);
    return found > fewest ? narrowest : planned;
  }

  private void decideHowToServeRanges(final WorkGuard guard) {
    if (rangesDecided)
      return;
    rangesDecided = true;
    answeredByTypeScan = false;

    final Schema schema = context.getDatabase().getSchema();
    final List<Integer> bucketIds = new ArrayList<>();
    for (final String edgeType : wideRangeScan.edgeTypes())
      bucketIds.addAll(schema.getType(edgeType).getBucketIds(true));
    final int scanWorkers = MatchEdgeByTypeScanStep.parallelVariable(wideRangeScan) != null ?
        ParallelRecordScan.plannedWorkers(context, bucketIds) : 1;
    final long scanThreshold = PhysicalOrderRidFetcher.scanThreshold(context.getDatabase(), bucketIds, scanWorkers);
    if (scanThreshold < 0)
      // No record count to take the share of, or the choice is turned off
      return;

    final List<EdgeIndexSeedPlanner.TypeSeek> ranges = new ArrayList<>(seeks.size());
    final List<NodeIndexRangeScan.KeyBounds> bounds = new ArrayList<>(seeks.size());
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks) {
      final NodeIndexRangeScan.KeyBounds resolved = resolveRange(seek, orderedIndexOf(seek, indexOf(seek)));
      if (resolved == null)
        continue;
      if (isUnbounded(resolved)) {
        serveByTypeScan();
        return;
      }
      ranges.add(seek);
      bounds.add(resolved);
    }

    fetcher = new PhysicalOrderRidFetcher(() -> new RangeEntries(ranges, bounds, guard), scanThreshold);
    if (fetcher.start(guard) == PhysicalOrderRidFetcher.Outcome.SCAN) {
      fetcher.close();
      fetcher = null;
      serveByTypeScan();
    }
  }

  private void serveByTypeScan() {
    typeScan = new MatchEdgeByTypeScanStep(wideRangeScan, relationshipProperties, relationshipFilter, context);
    reportTypeScan();
  }

  /** One pass over the entries of the ranges, those of an inherited index that name an edge of another type left out unloaded. */
  private final class RangeEntries implements PhysicalOrderRidFetcher.Source {
    private final List<EdgeIndexSeedPlanner.TypeSeek> ranges;
    private final List<NodeIndexRangeScan.KeyBounds>  bounds;
    private final WorkGuard                           guard;
    private       int                                 next;
    private       IndexCursor                         entries;
    private       String                              inheritedBy;
    private       int                                 skipped;

    private RangeEntries(final List<EdgeIndexSeedPlanner.TypeSeek> ranges, final List<NodeIndexRangeScan.KeyBounds> bounds,
        final WorkGuard guard) {
      this.ranges = ranges;
      this.bounds = bounds;
      this.guard = guard;
    }

    @Override
    public Object next() {
      final Schema schema = context.getDatabase().getSchema();
      while (true) {
        while (entries != null && entries.hasNext()) {
          final Identifiable entry = entries.next();
          if (entry != null && (inheritedBy == null || Labels.carriesLabel(schema, entry, inheritedBy)))
            return entry.getIdentity();
          // the fetcher checks the deadline on the entries it is given only
          guard.checkPeriodically(skipped++);
        }
        close();
        if (next == ranges.size())
          return null;
        final EdgeIndexSeedPlanner.TypeSeek range = ranges.get(next);
        inheritedBy = Labels.isInheritedIndex(indexOf(range), range.edgeType()) ? range.edgeType() : null;
        entries = openRange(range, bounds.get(next++));
      }
    }

    @Override
    public void close() {
      if (entries != null) {
        entries.close();
        entries = null;
      }
    }
  }

  private Iterator<Identifiable> fetchedRecords() {
    return new Iterator<>() {
      private Object next = fetcher.nextRecord(context.getDatabase());

      @Override
      public boolean hasNext() {
        return next != null;
      }

      @Override
      public Identifiable next() {
        if (next == null)
          throw new NoSuchElementException();
        final Identifiable record = (Identifiable) next;
        next = fetcher.nextRecord(context.getDatabase());
        return record;
      }
    };
  }

  private static TypeIndex orderedIndexOf(final EdgeIndexSeedPlanner.TypeSeek seek, final Index index) {
    if (index instanceof TypeIndex typeIndex && typeIndex.supportsOrderedIterations())
      return typeIndex;
    throw new StaleIndexException(
        "Index '" + seek.indexName() + "' on type '" + seek.edgeType() + "' cannot be read in key order now: re-plan the query");
  }

  /** Whether the range is every key of the index: no bound of it is one an index key is compared with. */
  private static boolean isUnbounded(final NodeIndexRangeScan.KeyBounds bounds) {
    return bounds.lower() == null && bounds.upper() == null;
  }

  /** Opens the walk of the keys between {@code bounds}, all but the null ones when there is none, in the order the seek asks for. */
  private IndexCursor openRange(final EdgeIndexSeedPlanner.TypeSeek seek, final NodeIndexRangeScan.KeyBounds bounds) {
    final TypeIndex index = orderedIndexOf(seek, indexOf(seek));
    if (seek.rangeOrder() != EdgeIndexSeedPlanner.RangeOrder.DESCENDING)
      return isUnbounded(bounds) ? index.iteratorForQuery(true, new Object[] { null }, false) :
          NodeIndexRangeScan.openAscending(index, bounds);
    return isUnbounded(bounds) ? index.iteratorForQuery(false) :
        index.rangeForQuery(false, bounds.upper() != null ? new Object[] { bounds.upper() } : null, bounds.upperInclusive(),
            bounds.lower() != null ? new Object[] { bounds.lower() } : null, bounds.lowerInclusive());
  }

  /**
   * The bounds of a range seek, with the parameters of this execution. Every bound is a conjunct of the {@code WHERE}, which is
   * evaluated above on each edge: one the keys of the index are not compared with (of another kind, an empty prefix) is left to it,
   * and the edges read are a superset whichever of two bounds of a side is taken.
   *
   * @return the bounds, with neither side set when the whole index has to be read, or null when no edge satisfies them: a comparison
   *     with null is true for none
   */
  private NodeIndexRangeScan.KeyBounds resolveRange(final EdgeIndexSeedPlanner.TypeSeek seek, final TypeIndex index) {
    Object lower = null;
    boolean lowerInclusive = false;
    Object upper = null;
    boolean upperInclusive = false;
    for (final EdgeIndexSeedPlanner.RangeBoundExpr bound : seek.rangeBounds()) {
      final Object value = coerceForIndexKey(evaluator.evaluate(bound.value(), EMPTY_RESULT, context));
      if (value == null)
        return null;
      if (!NodeIndexRangeScan.isBoundOfKeyKind(index, value))
        continue;
      Object below = bound.lower() ? value : null;
      Object above = bound.lower() ? null : value;
      if (bound.prefix()) {
        if (!(value instanceof String prefix) || prefix.isEmpty())
          continue;
        // [abc, abd), open above when no string comes after every one with the prefix
        above = QueryHelper.prefixSuccessor(prefix);
      }
      if (below != null && isTighter(below, bound.inclusive(), lower, lowerInclusive, 1)) {
        lower = below;
        lowerInclusive = bound.inclusive();
      }
      final boolean aboveInclusive = bound.inclusive() && !bound.prefix();
      if (above != null && isTighter(above, aboveInclusive, upper, upperInclusive, -1)) {
        upper = above;
        upperInclusive = aboveInclusive;
      }
    }
    return NodeIndexRangeScan.keyBounds(index, lower, lowerInclusive, upper, upperInclusive);
  }

  /** Whether {@code value} bounds less than {@code current} on the side {@code sign} says: 1 for a lower bound, -1 for an upper one. */
  private static boolean isTighter(final Object value, final boolean inclusive, final Object current, final boolean currentInclusive,
      final int sign) {
    if (current == null)
      return true;
    // Two temporals of different classes may not be comparable: the first one is as good
    if (value.getClass() != current.getClass() && !(value instanceof Number && current instanceof Number))
      return false;
    final int compared = BinaryComparator.compareTo(value, current) * sign;
    return compared > 0 || (compared == 0 && !inclusive && currentInclusive);
  }

  private static void addValue(final Set<Object> values, final Object value) {
    if (value != null)
      values.add(value);
  }

  /**
   * Unwraps an OpenCypher temporal wrapper to its underlying {@code java.time} value so the LSM index
   * key coercion (which accepts {@code java.time} types and strings, but not the Cypher wrappers) can
   * match the stored key. Any other value is passed through unchanged.
   */
  private static Object coerceForIndexKey(final Object value) {
    if (value instanceof CypherDate d)
      return d.getValue();
    if (value instanceof CypherDateTime dt)
      return dt.getValue();
    if (value instanceof CypherLocalDateTime ldt)
      return ldt.getValue();
    if (value instanceof CypherLocalTime lt)
      return lt.getValue();
    if (value instanceof CypherTime t)
      return t.getValue();
    return value;
  }

  /**
   * {@code MATCH EDGE BY INDEX (a)-[t:T]->(b) [index: ...] [key: ...]}, with one index and key per relationship type of a union. Shared
   * with the cost-based plan's {@code EdgeIndexSeek}, which runs this step.
   */
  public String describe(final Schema schema) {
    return describe(schema, seeks, direction, sourceVariable, relationshipVariable, targetVariable, sourceFilter, targetFilter);
  }

  /** The description of a seek with these parts, for an operator that has no step at hand to ask. */
  public static String describe(final Schema schema, final List<EdgeIndexSeedPlanner.TypeSeek> seeks, final Direction direction,
      final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final EdgeIndexSeedPlanner.EndpointFilter sourceFilter, final EdgeIndexSeedPlanner.EndpointFilter targetFilter) {
    final StringBuilder builder = new StringBuilder("MATCH EDGE BY INDEX ");
    builder.append("(").append(sourceVariable).append(labelsOf(sourceFilter)).append(")");
    final String arrowRel = relationshipVariable != null && !relationshipVariable.isEmpty()
        && !relationshipVariable.startsWith("  ") ? relationshipVariable : "";
    final StringBuilder types = new StringBuilder();
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
      types.append(types.isEmpty() ? ":" : "|").append(seek.edgeType());
    if (direction == Direction.IN)
      builder.append("<-[").append(arrowRel).append(types).append("]-");
    else if (direction == Direction.BOTH)
      builder.append("-[").append(arrowRel).append(types).append("]-");
    else
      builder.append("-[").append(arrowRel).append(types).append("]->");
    builder.append("(").append(targetVariable).append(labelsOf(targetFilter)).append(")");
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks) {
      // The whole index key, then every column the seek resolves, so a prefix seek or an IN-list on a composite
      // index is recognizable at a glance. A dropped index falls back to the covered columns.
      final List<String> wholeKey = SchemaIndexes.findPropertyNames(schema, seek.indexName());
      final List<String> indexKey = wholeKey != null ? wholeKey : List.of(seek.propertyNames());
      builder.append(" [index: ").append(seek.indexName()).append(" on ").append(String.join(",", indexKey)).append("]");
      if (!seek.alternatives().isEmpty()) {
        builder.append(" [or a narrower one of:");
        for (final EdgeIndexSeedPlanner.TypeSeek alternative : seek.alternatives())
          builder.append(" ").append(alternative.indexName());
        builder.append("]");
      }
      if (seek.isRange()) {
        builder.append(" [range: ");
        final String prop = seek.propertyNames()[0];
        final List<EdgeIndexSeedPlanner.RangeBoundExpr> rangeBounds = seek.rangeBounds();
        for (int i = 0; i < rangeBounds.size(); i++) {
          if (i > 0)
            builder.append(" AND ");
          final EdgeIndexSeedPlanner.RangeBoundExpr b = rangeBounds.get(i);
          builder.append(prop);
          if (b.prefix())
            builder.append(" STARTS WITH ");
          else if (b.lower())
            builder.append(b.inclusive() ? " >= " : " > ");
          else
            builder.append(b.inclusive() ? " <= " : " < ");
          builder.append(b.value().getText());
        }
        builder.append("]");
        if (seek.rangeOrder() != EdgeIndexSeedPlanner.RangeOrder.ANY)
          builder.append(seek.rangeOrder() == EdgeIndexSeedPlanner.RangeOrder.ASCENDING ? " [in key order]" : " [in key order DESC]");
      } else {
        builder.append(" [key: ");
        for (int i = 0; i < seek.propertyNames().length; i++) {
          if (i > 0)
            builder.append(", ");
          builder.append(seek.propertyNames()[i]);
          if (seek.keyValues()[i] instanceof InListValues inList) {
            builder.append(" IN [");
            for (int j = 0; j < inList.getValues().size(); j++) {
              if (j > 0)
                builder.append(", ");
              builder.append(inList.getValues().get(j).getText());
            }
            builder.append("]");
          } else
            builder.append(" = ").append(((Expression) seek.keyValues()[i]).getText());
        }
        builder.append("]");
      }
    }
    return builder.toString();
  }

  static String labelsOf(final EdgeIndexSeedPlanner.EndpointFilter filter) {
    return filter.labels().isEmpty() ? "" : ":" + String.join(filter.disjunction() ? "|" : ":", filter.labels());
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    builder.append("  ".repeat(Math.max(0, depth * indent)));
    builder.append("+ ").append(describe(context.getDatabase().getSchema()));
    if (answeredByTypeScan)
      builder.append(typeScanNote(seeks));
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }
}
