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
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.InlineProperties;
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
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalTime;
import com.arcadedb.query.opencypher.temporal.CypherTime;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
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
 */
public class MatchEdgeByIndexStep extends AbstractExecutionStep {
  /** One seek per relationship type of the pattern, walked in order. */
  private final List<EdgeIndexSeedPlanner.TypeSeek> seeks;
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
  /** Told when an execution reads a type in place of its seek, by the plan operator that reports it; null for none. */
  private Runnable typeScanListener;
  /** Direction override for a single-type range seek when ORDER BY elision requests DESC order. */
  private boolean  rangeOrderDescending = false;

  // Read-only empty row used to evaluate the (row-independent) key value expressions - literals,
  // parameters and functions such as date('...'). Mirrors MatchNodeStep.EMPTY_RESULT.
  private static final Result EMPTY_RESULT = new ResultInternal(Collections.emptyMap());

  /** What the plan says of a seek that read its relationship type instead (issue #13966). */
  public static final String TYPE_SCAN_NOTE = " [read by a scan of the type: the computed IN list is longer than the type]";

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
      /** Resolved range bounds for a range seek, null for equality/IN seeks. */
      private NodeIndexRangeScan.KeyBounds activeRange;
      /** Whether a range seek matches all non-null keys (e.g. STARTS WITH ''). */
      private boolean        activeRangeAllNonNull;
      /** Whether the current range seek cursor still needs to be opened. */
      private boolean        rangePending;
      /** Whether the edges of the type are read in place of the seek, whose keys would outnumber them (issue #13966). */
      private boolean                          scanType;
      /** What the current seek reads from: the cursor of its current key, or the scan of its type. */
      private Iterator<? extends Identifiable> source;
      /** RIDs already emitted, kept only when more than one key read could yield the same edge. */
      private Set<RID>       seen;
      /** Whether the walk serves {@link #readFirst} rather than opening its cursors as it goes. */
      private boolean        entriesReadFirst;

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
          activeRange = null;
          activeRangeAllNonNull = false;
          rangePending = false;
          if (seek.isRange()) {
            final RangeResolution resolved = resolveRange(seek, index);
            seekKeys = Collections.emptyList();
            seekIndex = 0;
            seen = null;
            if (resolved.kind() == RangeResolutionKind.EMPTY) {
              scanType = false;
              continue;
            }
            if (resolved.kind() == RangeResolutionKind.FALLBACK_SCAN) {
              scanType = true;
              answeredByTypeScan = true;
              if (typeScanListener != null)
                typeScanListener.run();
              return true;
            }
            scanType = false;
            activeRange = resolved.bounds();
            activeRangeAllNonNull = resolved.kind() == RangeResolutionKind.ALL_NON_NULL;
            rangePending = true;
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
            answeredByTypeScan = true;
            if (typeScanListener != null)
              typeScanListener.run();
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
        // A scan or range is read to its end, then the next type's seek
        if (!rangePending && seekIndex >= seekKeys.size() && !nextTypeSeek())
          return false;
        if (scanType) {
          source = scanOf(seek);
          scanType = false;
          return true;
        }
        if (rangePending) {
          rangePending = false;
          cursor = openRangeCursor(guardable(), activeRange, activeRangeAllNonNull, isEffectiveAscending(seek));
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
            final TypeIndex guardable = guardable();
            if (rangePending) {
              rangePending = false;
              final IndexCursor rangeCursor = openRangeCursor(guardable, activeRange, activeRangeAllNonNull,
                  isEffectiveAscending(seek));
              readFirst.add(new ReadFirstSeek(seek, ReadFirstIndexCursor.of(context, "MatchEdgeByIndex", rangeCursor), false));
              continue;
            }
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

      private IndexCursor openRangeCursor(final TypeIndex guardable, final NodeIndexRangeScan.KeyBounds bounds,
          final boolean allNonNull, final boolean ascending) {
        if (allNonNull) {
          if (ascending)
            return guardable != null ? guardable.iteratorForQuery(true, new Object[] { null }, false) :
                ((RangeIndex) index).iterator(true, new Object[] { null }, false);
          return guardable != null ? guardable.iteratorForQuery(false) : ((RangeIndex) index).iterator(false);
        }
        final Object lower = bounds.lower();
        final Object upper = bounds.upper();
        if (!ascending) {
          final Object[] from = upper != null ? new Object[] { upper } : null;
          final Object[] to = lower != null ? new Object[] { lower } : null;
          return guardable != null ?
              guardable.rangeForQuery(false, from, bounds.upperInclusive(), to, bounds.lowerInclusive()) :
              ((RangeIndex) index).range(false, from, bounds.upperInclusive(), to, bounds.lowerInclusive());
        }
        if (upper == null)
          return guardable != null ?
              guardable.iteratorForQuery(true, new Object[] { lower }, bounds.lowerInclusive()) :
              ((RangeIndex) index).iterator(true, new Object[] { lower }, bounds.lowerInclusive());
        final Object[] from = lower != null ? new Object[] { lower } : null;
        final Object[] to = new Object[] { upper };
        return guardable != null ?
            guardable.rangeForQuery(true, from, bounds.lowerInclusive(), to, bounds.upperInclusive()) :
            ((RangeIndex) index).range(true, from, bounds.lowerInclusive(), to, bounds.upperInclusive());
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (!initialized) {
          initialized = true;
          requireReadable();
          answeredByTypeScan = false;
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

          if (!source.hasNext()) {
            if (!openNextCursor()) {
              finished = true;
              return;
            }
            continue;
          }

          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            final Identifiable identifiable = source.next();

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
            if (!edge.getType().instanceOf(seek.edgeType()))
              continue;

            bindEdgeRows(edge, direction, sourceVariable, relationshipVariable, targetVariable, selfLoopOnly,
                relationshipProperties, sourceFilter, targetFilter, context, buffer);
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      @Override
      public void close() {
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

  public EdgeIndexSeedPlanner.TypeSeek getSingleRangeSeek() {
    if (seeks == null || seeks.size() != 1)
      return null;
    final EdgeIndexSeedPlanner.TypeSeek seek = seeks.getFirst();
    return seek.isRange() ? seek : null;
  }

  public String getRelationshipVariable() {
    return relationshipVariable;
  }

  public void setRangeOrder(final boolean ascending) {
    this.rangeOrderDescending = !ascending;
  }

  private boolean isEffectiveAscending(final EdgeIndexSeedPlanner.TypeSeek seek) {
    return seek.ascending() && !rangeOrderDescending;
  }

  private enum RangeResolutionKind {
    BOUNDS, ALL_NON_NULL, EMPTY, FALLBACK_SCAN
  }

  private record RangeResolution(RangeResolutionKind kind, NodeIndexRangeScan.KeyBounds bounds) {
    static final RangeResolution EMPTY         = new RangeResolution(RangeResolutionKind.EMPTY, null);
    static final RangeResolution ALL_NON_NULL  = new RangeResolution(RangeResolutionKind.ALL_NON_NULL, null);
    static final RangeResolution FALLBACK_SCAN = new RangeResolution(RangeResolutionKind.FALLBACK_SCAN, null);
  }

  private RangeResolution resolveRange(final EdgeIndexSeedPlanner.TypeSeek seek, final Index index) {
    if (!(index instanceof TypeIndex typeIndex) || !typeIndex.supportsOrderedIterations())
      return RangeResolution.FALLBACK_SCAN;

    Object lower = null;
    boolean lowerInclusive = false;
    Object upper = null;
    boolean upperInclusive = false;
    boolean sawEmptyPrefix = false;
    boolean sawIncompatible = false;

    for (final EdgeIndexSeedPlanner.RangeBoundExpr bound : seek.rangeBounds()) {
      final Object value = coerceForIndexKey(evaluator.evaluate(bound.value(), EMPTY_RESULT, context));
      if (value == null)
        return RangeResolution.EMPTY;
      if (!NodeIndexRangeScan.isBoundOfKeyKind(typeIndex, value)) {
        sawIncompatible = true;
        continue;
      }
      if (bound.prefix()) {
        if (!(value instanceof String prefix)) {
          sawIncompatible = true;
          continue;
        }
        if (prefix.isEmpty()) {
          sawEmptyPrefix = true;
          continue;
        }
        if (isTighterLower(lower, lowerInclusive, prefix, true)) {
          lower = prefix;
          lowerInclusive = true;
        }
        final String successor = QueryHelper.prefixSuccessor(prefix);
        if (successor != null && isTighterUpper(upper, upperInclusive, successor, false)) {
          upper = successor;
          upperInclusive = false;
        }
      } else if (bound.lower()) {
        if (isTighterLower(lower, lowerInclusive, value, bound.inclusive())) {
          lower = value;
          lowerInclusive = bound.inclusive();
        }
      } else {
        if (isTighterUpper(upper, upperInclusive, value, bound.inclusive())) {
          upper = value;
          upperInclusive = bound.inclusive();
        }
      }
    }

    if (lower == null && upper == null) {
      if (sawEmptyPrefix && !sawIncompatible)
        return RangeResolution.ALL_NON_NULL;
      return RangeResolution.FALLBACK_SCAN;
    }

    final NodeIndexRangeScan.KeyBounds bounds = NodeIndexRangeScan.keyBounds(typeIndex, lower, lowerInclusive, upper, upperInclusive);
    if (bounds == null)
      return RangeResolution.EMPTY;
    if (bounds.lower() == null && bounds.upper() == null)
      return RangeResolution.FALLBACK_SCAN;
    return new RangeResolution(RangeResolutionKind.BOUNDS, bounds);
  }

  private static boolean isTighterLower(final Object current, final boolean currentInclusive, final Object candidate,
      final boolean candidateInclusive) {
    if (current == null)
      return true;
    try {
      final int cmp = BinaryComparator.compareTo(candidate, current);
      return cmp > 0 || (cmp == 0 && !candidateInclusive && currentInclusive);
    } catch (final RuntimeException e) {
      return false;
    }
  }

  private static boolean isTighterUpper(final Object current, final boolean currentInclusive, final Object candidate,
      final boolean candidateInclusive) {
    if (current == null)
      return true;
    try {
      final int cmp = BinaryComparator.compareTo(candidate, current);
      return cmp < 0 || (cmp == 0 && !candidateInclusive && currentInclusive);
    } catch (final RuntimeException e) {
      return false;
    }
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
    final List<EdgeIndexSeedPlanner.TypeSeek> effectiveSeeks;
    if (rangeOrderDescending && seeks != null && !seeks.isEmpty()) {
      effectiveSeeks = new ArrayList<>(seeks.size());
      for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
        effectiveSeeks.add(seek.isRange() ? seek.withAscending(false) : seek);
    } else
      effectiveSeeks = seeks;
    return describe(schema, effectiveSeeks, direction, sourceVariable, relationshipVariable, targetVariable, sourceFilter, targetFilter);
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
        if (!seek.ascending())
          builder.append(" DESC");
        builder.append("]");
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
      builder.append(TYPE_SCAN_NOTE);
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }
}
