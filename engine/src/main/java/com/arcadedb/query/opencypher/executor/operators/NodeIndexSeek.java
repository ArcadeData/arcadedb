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

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;

import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.executor.ReadFirstIndexCursor;
import com.arcadedb.query.opencypher.executor.RidTextKeys;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Physical operator that performs an index seek for vertices.
 * Uses a type index to efficiently find vertices matching an equality predicate.
 *
 * This is typically 10-1000x faster than a full table scan for selective queries.
 *
 * Cost: O(log N + M) where N is index size, M is matching rows
 * Cardinality: Estimated based on selectivity
 */
public class NodeIndexSeek extends AbstractPhysicalOperator {
  // why a scan of the label answered in place of the seek, as the plan prints it
  private static final String LIST_LONGER_THAN_LABEL = "the computed IN list is longer than the label";
  private static final String EQUAL_KEYS_WITHOUT_ORDER = "a hash index cannot find every key a DOUBLE or FLOAT equals";

  private final String       variable;
  private final String       label;
  private final String       propertyName;
  private final Object       propertyValue;
  private final String       indexName;
  /** Every property of the chosen index, in key order. */
  private final List<String> indexProperties;
  /**
   * The equality values covering a leading prefix of the index key, in key order. The first element
   * corresponds to {@link #propertyName} and may be an {@link InListValues}; a list shorter than
   * {@link #indexProperties} makes this a prefix scan instead of a single-entry lookup.
   */
  private final List<Object> keyValues;
  /** Predicates reading only {@link #variable}, evaluated once per seeked vertex instead of once per expanded row. */
  private BooleanExpression whereFilter;
  /**
   * Why the last execution read the label in place of the seek, see {@link Seek#scanReason}, or null when it did not: shown by
   * {@link #explain}, so that a PROFILE does not report a seek where the label was scanned (issue #11890).
   */
  private volatile String labelScanReason;
  /**
   * The ranges the same WHERE puts on other indexes, each of which holds every row of the answer: an execution reads the one with fewer
   * entries than the seek finds (issue #16308). How many either holds depends on the values the statement runs with.
   */
  private List<NodeIndexRangeScan> rangeAlternatives = List.of();
  /** See {@link #membershipFilter(InListValues)}: made by the first run that needs it, a plan is shared by the statements that run it. */
  private volatile BooleanExpression membershipFilter;
  /** The range the calling thread's last execution read in place of the seek, null when it read the seek; for the PROFILE after it. */
  private final ThreadLocal<String> servedByRange = new ThreadLocal<>();
  /** Whether the statement can write a key of the index, see {@link #setStatementWritesKey}. */
  private boolean statementWritesKey;

  public NodeIndexSeek(final String variable, final String label, final String propertyName,
                      final Object propertyValue, final String indexName,
                      final double estimatedCost, final long estimatedCardinality) {
    this(variable, label, propertyName, propertyValue, indexName, List.of(propertyName), List.of(propertyValue),
        estimatedCost, estimatedCardinality);
  }

  public NodeIndexSeek(final String variable, final String label, final String propertyName,
                      final Object propertyValue, final String indexName, final List<String> indexProperties,
                      final List<Object> keyValues, final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.label = label;
    this.propertyName = propertyName;
    this.propertyValue = propertyValue;
    this.indexName = indexName;
    this.indexProperties = indexProperties == null || indexProperties.isEmpty() ? List.of(propertyName) : indexProperties;
    this.keyValues = keyValues == null || keyValues.isEmpty() ? List.of(propertyValue) : keyValues;
  }

  /**
   * Adds a predicate the seek can decide on its own (issue #8537). The seek already answers the equality it was built
   * from, but only through the index, whose key conversion is not Cypher's equality: a STRING parameter is converted to
   * a LONG key and finds the vertex Cypher's {@code =} would reject. The predicate is therefore still evaluated, here,
   * once per vertex the index returns, rather than dropped or left to a Filter above the expansion that re-evaluates it
   * on every row the expansion multiplies the vertex into. Several pushed predicates are ANDed together.
   */
  public void pushDownFilter(final BooleanExpression filter) {
    this.whereFilter = whereFilter == null ?
        filter : new LogicalExpression(LogicalExpression.Operator.AND, whereFilter, filter);
  }

  public BooleanExpression getWhereFilter() {
    return whereFilter;
  }

  /** Gives the seek the ranges of other indexes it can be served from. */
  public void setRangeAlternatives(final List<NodeIndexRangeScan> rangeAlternatives) {
    this.rangeAlternatives = rangeAlternatives;
  }

  public List<NodeIndexRangeScan> getRangeAlternatives() {
    return rangeAlternatives;
  }

  /**
   * The range to read in place of {@code seek}, null for the seek itself: few entries are read without asking.
   */
  private NodeIndexRangeScan narrowerRange(final CommandContext context, final Seek seek) {
    if (rangeAlternatives.isEmpty() || !seek.scan() && !seek.readable())
      return null;
    if (seek.scan()) {
      // It reads the whole label: any range is less
      final long vertices = context.getDatabase().countType(label, true);
      return NodeIndexRangeScan.narrowerThan(context, rangeAlternatives, cap -> vertices);
    }
    final long few = IndexEntryEstimate.ofKeys(context, seek.index(), seek.keys(), IndexEntryEstimate.FEW);
    if (few <= IndexEntryEstimate.FEW)
      return null;
    return NodeIndexRangeScan.narrowerThan(context, rangeAlternatives,
        cap -> IndexEntryEstimate.ofKeys(context, seek.index(), seek.keys(), cap));
  }

  /**
   * What a range scan reads in place of its range: the entries of the keys of this seek, when they are fewer than {@code entries}
   * (issue #16308); null when they are not, or the index cannot tell.
   */
  NodeIndexRangeScan.Range narrowerThan(final CommandContext context, final long entries) {
    final Seek seek;
    try {
      seek = resolveSeek(context);
    } catch (final IndexException e) {
      // A concurrent DDL took this index away: the scan answers without it
      return null;
    }
    if (seek == null || seek.scan())
      return null;
    if (seek.readable()) {
      final long found = IndexEntryEstimate.ofKeys(context, seek.index(), seek.keys(), entries);
      if (found < 0 || found >= entries)
        return null;
    } else if (!seek.keys().isEmpty())
      return null;
    return NodeIndexRangeScan.Range.ofKeys(seek.index(), seek.inherited(), () -> new KeyEntries(context, seek));
  }

  /** The entries of every key of a seek, each record once, a cursor open at a time. */
  private static final class KeyEntries implements IndexCursor {
    private final CommandContext context;
    private final Seek           seek;
    private final WorkGuard      guard;
    private       int            nextKey;
    private       IndexCursor    current;
    private       Identifiable   next;
    private       Object[]       nextKeys;
    private       Identifiable   record;
    private       Object[]       recordKeys;
    // Two keys can find one record: the keys around a value, the two texts of a number, a value the list repeats
    private       RidHashSet         seen;
    private       OperationHeapLimit seenHeapLimit;

    private KeyEntries(final CommandContext context, final Seek seek) {
      this.context = context;
      this.seek = seek;
      this.guard = WorkGuard.forCommandDeadline(context);
      if (seek.keys().size() > 1) {
        seenHeapLimit = OperationHeapLimit.of(context, "record addresses", "NodeIndexRangeScan");
        seen = new RidHashSet();
      }
    }

    @Override
    public boolean hasNext() {
      while (next == null) {
        if (current == null) {
          if (nextKey == seek.keys().size())
            return false;
          guard.check();
          // Whole keys are read with their records against one committed state, as the seek reads them (#9397)
          if (nextKey == 0 && seek.wholeKey() && !seek.widened()) {
            current = ConsistentKeyLookup.lookupCursorForQuery(context.getDatabase(), seek.index(), seek.keys());
            if (current != null)
              nextKey = seek.keys().size();
          }
          if (current == null)
            current = openCursor(seek.index(), seek.wholeKey(), seek.widened(), seek.keys().get(nextKey++));
        }
        while (next == null && current.hasNext()) {
          final Identifiable entry = current.next();
          if (entry == null || seen != null && !seen.add(entry.getIdentity()))
            continue;
          if (seen != null)
            seenHeapLimit.charge(RidHashSet.BYTES_PER_ENTRY);
          next = entry;
          nextKeys = current.getKeys();
        }
        if (next == null) {
          current.close();
          current = null;
        }
      }
      return true;
    }

    @Override
    public Identifiable next() {
      if (!hasNext())
        throw new NoSuchElementException();
      record = next;
      recordKeys = nextKeys;
      next = null;
      return record;
    }

    @Override
    public Object[] getKeys() {
      return recordKeys;
    }

    @Override
    public long estimateSize() {
      return -1L;
    }

    @Override
    public Iterator<Identifiable> iterator() {
      return this;
    }

    @Override
    public Identifiable getRecord() {
      return record;
    }

    @Override
    public BinaryComparator getComparator() {
      return current != null ? current.getComparator() : null;
    }

    @Override
    public byte[] getBinaryKeyTypes() {
      return seek.index().getBinaryKeyTypes();
    }

    @Override
    public void close() {
      nextKey = seek.keys().size();
      next = null;
      if (current != null) {
        current.close();
        current = null;
      }
      if (seenHeapLimit != null) {
        seenHeapLimit.release();
        seenHeapLimit = null;
        seen = null;
      }
    }
  }

  /**
   * Tells the seek that the statement can write a key of its index (issue #10251, the Halloween problem). A key shorter
   * than the index walks the range of the entries sharing that prefix, and a write of a trailing key moves the record's
   * entry inside that range, ahead of the cursor when the key grows, or behind it for a vertex the walk has not reached,
   * written through another variable: the seek then reads the entries of the range before it serves the first
   * ({@link ReadFirstIndexCursor}, issue #15815). A whole key is answered at once and needs nothing.
   */
  public void setStatementWritesKey(final boolean statementWritesKey) {
    this.statementWritesKey = statementWritesKey;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    // A user who may not read the label is refused whatever the keys are, as the walk of its buckets does (issue #11904)
    requireReadable(context, label, indexProperties);
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private TypeIndex index = null;
      /** The index is declared on a supertype, so its cursor carries records that are not of {@link #label}. */
      private boolean inheritedIndex = false;
      private List<Object[]> seekKeys = null; // one key per value to seek (IN-list expands to N keys)
      private int seekIndex = 0;
      private boolean wholeKey = false;        // the key covers every index property: single-entry lookup
      /** A value sought is equal to several keys: the keys around it are read, see {@link Seek#widened}. */
      private boolean widened = false;
      private IndexCursor cursor = null;
      /** The scan of the label that answers in place of the seek, see {@link Seek#scan}. */
      private ResultSet scan = null;
      private RidHashSet seen = null;          // de-duplicate RIDs across multiple seek values (IN-list set semantics)
      // The RIDs seen are charged to the heap budget all queries share (issue #9792)
      private OperationHeapLimit seenHeapLimit = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean initialized = false;
      private boolean finished = false;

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

      private void initialize() {
        initialized = true;

        final Seek seek = resolveSeek(context);
        labelScanReason = seek != null ? seek.scanReason() : null;
        servedByRange.remove();
        if (seek == null) {
          finished = true;
          return;
        }
        final NodeIndexRangeScan range = narrowerRange(context, seek);
        if (range != null) {
          labelScanReason = null;
          servedByRange.set(range.getIndexName());
          // The keys narrow what the filters above the seek decide on: the range is held to what they stand for
          scan = range.executeFiltered(context, nRecords,
              scanFilter(seek.scan() ? seek.scanTrailing() : seek.keys().getFirst().length - 1, context));
          return;
        }
        if (seek.scan()) {
          scan = new NodeByLabelScan(variable, label, estimatedCost, estimatedCardinality,
              scanFilter(seek.scanTrailing(), context)).execute(context, nRecords);
          return;
        }
        index = seek.index();
        inheritedIndex = seek.inherited();
        seekKeys = seek.keys();
        wholeKey = seek.wholeKey();
        widened = seek.widened();
        // The values of an IN-list are de-duplicated, and so are the RIDs they find, to honor set-membership semantics
        if (propertyValue instanceof InListValues)
          seen = newSeen();

        // A null parameter cut the key short of the index. A hash index answers an exact key only, and a null never equals a value
        // (issue #9236), so there is nothing to read
        if (!seek.readable())
          finished = true;
      }

      private RidHashSet newSeen() {
        seenHeapLimit = OperationHeapLimit.of(context, "record addresses", "NodeIndexSeek");
        return new RidHashSet();
      }

      private void releaseSeen() {
        seen = null;
        if (seenHeapLimit != null) {
          seenHeapLimit.release();
          seenHeapLimit = null;
        }
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (!initialized) {
          initialize();
          if (finished)
            return;
        }

        if (scan != null) {
          while (buffer.size() < n && scan.hasNext())
            buffer.add(scan.next());
          if (!scan.hasNext())
            finished = true;
          return;
        }

        while (buffer.size() < n) {
          guard.check();
          // Advance to the next seek value when the current cursor is exhausted.
          if (cursor == null || !cursor.hasNext()) {
            if (cursor != null) {
              // release the drained cursor before opening the next one: a compacted-series cursor holds its file's
              // retire guard, and an IN list opens one cursor per value (#5635)
              cursor.close();
              cursor = null;
            }
            if (seekIndex >= seekKeys.size()) {
              finished = true;
              releaseSeen();
              return;
            }
            if (wholeKey && !widened && seekIndex == 0) {
              // every key of the seek is read with its records against ONE committed state, so a commit that deletes and
              // re-creates a key cannot make it vanish or appear twice, nor serve a slot it freed for two keys (#9397). The records of
              // up to ConsistentKeyLookup.MAX_ENTRIES entries are loaded up front, which a LIMIT may not need: the price of one state
              cursor = ConsistentKeyLookup.lookupCursorForQuery(context.getDatabase(), index, seekKeys);
              if (cursor != null) {
                seekIndex = seekKeys.size();
                continue;
              }
            }
            final Object[] key = seekKeys.get(seekIndex++);
            cursor = openCursor(index, wholeKey, widened, key);
            if (statementWritesKey && (!wholeKey || widened))
              cursor = ReadFirstIndexCursor.of(context, "NodeIndexSeek", cursor);
            continue;
          }

          final Identifiable identifiable = cursor.next();

          // Skip already-emitted vertices when seeking multiple IN-list values (set semantics).
          if (seen != null) {
            if (!seen.add(identifiable.getIdentity()))
              continue;
            seenHeapLimit.charge(RidHashSet.BYTES_PER_ENTRY);
          }

          // Reject a record of another type in the hierarchy without loading it: the bucket the RID names
          // already says which type it belongs to (issue #7021).
          if (inheritedIndex && !Labels.carriesLabel(context.getDatabase().getSchema(), identifiable, label))
            continue;

          // Load the actual record from the identifiable (may be RID)
          final Vertex vertex;
          try {
            vertex = identifiable.asVertex();
          } catch (final RecordNotFoundException e) {
            // DELETED BY A CONCURRENT COMMIT SINCE THE INDEX ANSWERED: NOTHING TO MATCH (ISSUE #14058)
            continue;
          }
          // OUTSIDE THE CATCH: A RECORD THE PUSHED PREDICATE READS AND FINDS GONE FAILS THE QUERY, AS IN A FILTER (ISSUE #11873)

          // Create result with vertex bound to variable
          final ResultInternal result = new ResultInternal();
          result.setProperty(variable, vertex);

          // Apply the pushed-down anchor predicates
          if (whereFilter != null && !whereFilter.evaluate(result, context))
            continue;

          buffer.add(result);
        }
      }

      @Override
      public void close() {
        // #5635: an index cursor DOES need explicit closing - a compacted-series cursor registers with its file, so a
        // scan abandoned on a LIMIT would keep a retired file alive until the next database restart.
        if (cursor != null) {
          cursor.close();
          cursor = null;
        }
        if (scan != null) {
          scan.close();
          scan = null;
        }
        releaseSeen();
      }
    };
  }

  /**
   * The index a seek reads and the keys it looks up there, with the parameters bound.
   *
   * @param inherited whether the index is declared on a supertype, so its cursor carries records that are not of the label
   * @param keys      one key per value to seek: an IN-list yields one per element
   * @param wholeKey  whether the keys cover every index property, a single-entry lookup each
   * @param scanReason why a scan of the label answers in place of the seek, null when the seek answers: a constant list expression on
   *                  the right side of the IN ({@code x IN range(0, $max)}) resolved to more values than the label holds vertices, so
   *                  one seek per value costs more than reading them all, and the keys are not built (issue #11890); or a DOUBLE or
   *                  FLOAT value sought in a DECIMAL key of an index with no key order, a hash index, which cannot read the keys
   *                  around the value (issue #15849)
   * @param scanTrailing how many trailing key values of a composite index the scan checks as equalities, the prefix the seek
   *                     resolved
   * @param widened   whether a value of a key is a DOUBLE or FLOAT read against a DECIMAL key (issue #14700): the comparison of the
   *                  query calls equal every decimal that narrows to it, where the index holds each of them under a key of its own, so
   *                  the seek reads the keys around the value, and the equality evaluated on each vertex decides
   */
  private record Seek(TypeIndex index, boolean inherited, List<Object[]> keys, boolean wholeKey, String scanReason,
                      int scanTrailing, boolean widened) {
    private static Seek ofScan(final TypeIndex index, final boolean inherited, final String scanReason, final int scanTrailing) {
      return new Seek(index, inherited, List.of(), false, scanReason, scanTrailing, false);
    }

    boolean scan() {
      return scanReason != null;
    }

    /** Whether there is anything to read: a hash index answers a whole key only. */
    boolean readable() {
      return scan() || !keys.isEmpty() && (wholeKey || index.supportsOrderedIterations());
    }
  }

  /**
   * Resolves the index and the keys to seek, with the parameters bound.
   *
   * @return null when no node can match: the label is not a vertex type
   */
  private Seek resolveSeek(final CommandContext context) {
    final DocumentType type = context.getDatabase().getSchema().getType(label);
    // A non-vertex type with the same name (edge/document type) matches no node pattern (issue #5194)
    if (!(type instanceof VertexType))
      return null;

    // Resolve the index by its whole key: a composite index is not registered under the single
    // anchor property, and looking it up by that property alone used to yield no index and,
    // silently, no rows at all (issue #5444).
    TypeIndex index = (TypeIndex) type.getPolymorphicIndexByProperties(indexProperties);
    if (index == null && indexProperties.size() > 1)
      index = (TypeIndex) type.getPolymorphicIndexByProperties(propertyName);
    if (index == null)
      // The planner picked an index that the schema no longer offers. Returning an empty result
      // set here would silently drop rows the query must return, so fail instead.
      throw new StaleIndexException(
          "Index '" + indexName + "' on type '" + label + "' is no longer available: re-plan the query");

    // The prefix values are shared by every seek; only the leading value varies over an IN-list. A RID spelled as text is sought
    // as the id it stands for in a numeric column (issue #11933)
    final Type[] keyTypes = index.getKeyTypes();
    final List<Object> trailing = new ArrayList<>(keyValues.size() - 1);
    for (int i = 1; i < keyValues.size(); i++) {
      final Object resolved = RowIndependentValues.resolve(keyValues.get(i), context);
      if (resolved == null)
        break; // an unresolved parameter truncates the key, degrading the seek to a shorter prefix
      trailing.add(RidTextKeys.keyFor(resolved, keyTypes, i));
    }

    // Resolve the seek keys at runtime (parameters change per execution). A single equality value
    // yields one key; an IN-list (issue #5306) yields one key per list element.
    final List<Object[]> keys = new ArrayList<>();
    if (propertyValue instanceof InListValues inList) {
      final boolean inherited = Labels.isInheritedIndex(index, label);
      long labelCount = -1L;
      for (final Expression element : inList.getValues()) {
        final Object resolved = RowIndependentValues.resolve(element, context);
        if (inList.isScalar(element) || resolved == null)
          addSeekKey(keys, keyTypes, resolved, trailing);
        else if (inList.isWholeList(element)) {
          // The whole right side, x IN $ids: a list, or the refusal the scan gives a value that is not one (issue #10541). It used
          // to be taken for one key, which answered no rows where the scan refuses
          // A part of a parameter ($m.k, $ids[0]) is typed at run time only, and a scalar there
          // is one key, as the scan compares it as a one-element list (issue #13563)
          final Iterable<?> items = InExpression.listOperand(resolved, InExpression.isTypedAtRunTime(element));
          // A list the statement computes (x IN range(0, $max)) can be far longer than the label, where the filter of a scan
          // answers it in constant time per vertex (a range is never materialized): read the label then, rather than seek each
          // value. A list the caller passed is already in memory, and seeks as it always did (issue #11890)
          // A prefix of a composite index too: one key per item there as well (WHERE p.id IN range(0, $max) AND p.k = 1)
          if (items instanceof Collection<?> collection && !RowIndependentValues.isParameterDerived(element)) {
            if (labelCount < 0L)
              labelCount = context.getDatabase().countType(label, true);
            // Only when the filter answers every list of the IN in constant time, this one and those an OR merged beside it: one it
            // walks would cost the label times the list (issue #13966)
            if (keys.size() + (long) collection.size() > labelCount && everyListAnsweredInConstantTime(inList, element, collection,
                context, keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : null))
              return Seek.ofScan(index, inherited, LIST_LONGER_THAN_LABEL, trailing.size());
          }
          for (final Object v : items)
            addSeekKey(keys, keyTypes, v, trailing);
        } else
          // One item of a list literal, x IN [$a, $b]: one key, whatever it resolves to (issue #10541). A list or a map is a key no
          // property holds, and the index answers it with no row, as the comparison of the scan does
          addSeekKey(keys, keyTypes, resolved, trailing);
      }
    } else
      addSeekKey(keys, keyTypes, RowIndependentValues.resolve(propertyValue, context), trailing);

    final boolean wholeKey = 1 + trailing.size() == index.getPropertyNames().size();
    final boolean looseKey = hasLooseKey(keyTypes, keys);
    // The decimals a DOUBLE or a FLOAT is equal to, or the doubles a FLOAT is, are each under a key of their own, and without a key order
    // nothing tells which: the seek would find the one the value converts to and drop the others (issue #15849). A key cut short finds
    // nothing there anyway
    if (looseKey && wholeKey && !index.supportsOrderedIterations())
      return Seek.ofScan(index, Labels.isInheritedIndex(index, label), EQUAL_KEYS_WITHOUT_ORDER, trailing.size());

    // An index inherited from a supertype spans every bucket in the hierarchy, so its cursor also yields
    // the parent's own records and every sibling child's. Those are not answers to (n:label) and are
    // dropped by the seek - the same thing the SQL plan for this query spells as FILTER ITEMS BY TYPE (#7021).
    return new Seek(index, Labels.isInheritedIndex(index, label), keys, wholeKey, null, 0, looseKey);
  }

  /**
   * Whether the filter of a scan answers each whole list of {@code inList} in constant time per vertex, see
   * {@link InExpression#isAnsweredInConstantTime}: the computed one that asks for the scan, already resolved, and every other one an
   * OR merged beside it ({@code p.id IN range(0, 99999) OR p.id IN $ids}), a parameter included, whatever its position. A value
   * that is no list is left to the seek, which raises the refusal the scan would.
   */
  private static boolean everyListAnsweredInConstantTime(final InListValues inList, final Expression resolvedElement,
      final Object resolvedList, final CommandContext context, final Type keyType) {
    for (final Expression element : inList.getValues()) {
      if (element == resolvedElement) {
        if (!InExpression.isAnsweredInConstantTime(element, resolvedList, keyType))
          return false;
        continue;
      }
      if (inList.isScalar(element) || !inList.isWholeList(element))
        continue;
      final Object value = RowIndependentValues.resolve(element, context);
      if (value == null)
        continue; // x IN null is null, without a walk
      if (!(value instanceof Collection<?>) && !MultiValue.isSequenceArray(value)) {
        // A scalar the right side reads at run time is compared as a one-element list (issue #13563)
        if (InExpression.isTypedAtRunTime(element) && !(value instanceof byte[]))
          continue;
        return false;
      }
      if (!InExpression.isAnsweredInConstantTime(element, value, keyType))
        return false;
    }
    return true;
  }

  /**
   * What a vertex of the label has to satisfy when a {@link Seek#scan scan} answers in place of the seek: the value or the IN-list the
   * seek was built from, in Cypher's own terms (an equality per value of an OR, a membership per IN), and the predicates pushed to it.
   * The seek's keys only narrow the candidates the filters above it decide on; read without them, the label needs the predicate
   * that chose the keys, so that the scan answers no more than the seek would (issue #11890). The trailing values of a composite
   * index the seek resolved ({@code p.k = 1}, {@code (p:P {k: 1})}) are checked as equalities too, so the scan answers no more than
   * the prefix seek whatever filter runs above it.
   */
  private BooleanExpression scanFilter(final int trailing, final CommandContext context) {
    BooleanExpression filter = propertyValue instanceof InListValues inList ?
        membershipFilter(inList) :
        equalityOf(propertyName, propertyValue, context);
    for (int i = 1; i <= trailing; i++)
      filter = new LogicalExpression(LogicalExpression.Operator.AND, filter, equalityOf(indexProperties.get(i), keyValues.get(i), context));
    return whereFilter == null ? filter : new LogicalExpression(LogicalExpression.Operator.AND, filter, whereFilter);
  }

  /**
   * The membership of an IN-list. One for every run of the operator, as it depends on nothing of the run: a context keeps the values of an
   * IN by its expression until the statement ends, so an expression per run would keep a list for each row of a cartesian product.
   */
  private BooleanExpression membershipFilter(final InListValues inList) {
    BooleanExpression filter = membershipFilter;
    if (filter != null)
      return filter;
    final PropertyAccessExpression property = new PropertyAccessExpression(variable, propertyName);
    final List<Expression> values = inList.getValues();
    boolean oneKeyEach = values.size() > 1;
    for (int i = 0; i < values.size() && oneKeyEach; i++)
      oneKeyEach = !inList.isWholeList(values.get(i));
    // One membership, looked up in a hash: a list of thousands of keys as a chain of OR is as many comparisons for each vertex
    if (oneKeyEach)
      filter = new InExpression(property, List.of(new ListExpression(values, inList.toString())));
    else
      for (final Expression element : values) {
        final BooleanExpression match = inList.isWholeList(element) ?
            new InExpression(property, List.of(element)) :
            new ComparisonExpression(property, ComparisonExpression.Operator.EQUALS, element);
        filter = filter == null ? match : new LogicalExpression(LogicalExpression.Operator.OR, filter, match);
      }
    membershipFilter = filter;
    return filter;
  }

  /** The equality of a property with a value of the seek, a parameter reference of an inline map read as the value it is bound to. */
  private BooleanExpression equalityOf(final String property, final Object value, final CommandContext context) {
    final Expression right = value instanceof Expression expression ?
        expression :
        new LiteralExpression(RowIndependentValues.resolve(value, context), String.valueOf(value));
    return new ComparisonExpression(new PropertyAccessExpression(variable, property), ComparisonExpression.Operator.EQUALS, right);
  }

  private static void addSeekKey(final List<Object[]> keys, final Type[] keyTypes, final Object leadingValue, final List<Object> trailing) {
    if (leadingValue == null)
      return;

    final Object[] key = new Object[1 + trailing.size()];
    key[0] = RidTextKeys.keyFor(leadingValue, keyTypes, 0);
    for (int i = 0; i < trailing.size(); i++)
      key[1 + i] = trailing.get(i);
    keys.add(key);
  }

  /**
   * Whether a key of the seek holds a DOUBLE or FLOAT value in a slot of a DECIMAL key, or a FLOAT in one of a DOUBLE key: an index with a
   * key order reads the keys around it, a hash index cannot and leaves the label to be scanned (issue #15849).
   */
  private static boolean hasLooseKey(final Type[] keyTypes, final List<Object[]> keys) {
    for (final Object[] key : keys)
      if (FloatingKeyBound.hasLooseSlot(keyTypes, key))
        return true;
    return false;
  }

  /**
   * A key covering every index property identifies at most one entry per RID; a shorter one matches a contiguous range of the
   * ordered index, which only the range cursor can walk. Both read through the guarded readers: an index a concurrent CREATE,
   * REBUILD or DROP INDEX is changing answers short with no error otherwise (issue #14062).
   */
  private static IndexCursor openCursor(final TypeIndex index, final boolean wholeKey, final boolean widened, final Object[] key) {
    if (widened) {
      final Type[] keyTypes = index.getKeyTypes();
      // The keys equal to the value lie between the ones next to it: the equality of the query evaluated on each vertex keeps
      // the ones it is equal to
      if (FloatingKeyBound.hasLooseSlot(keyTypes, key))
        return index.rangeForQuery(true, FloatingKeyBound.widenedKey(keyTypes, key, false), true,
            FloatingKeyBound.widenedKey(keyTypes, key, true), true);
    }
    return wholeKey ? index.getForQuery(key) : index.rangeForQuery(true, key, true, key, true);
  }

  /**
   * Counts the index entries the seek finds, up to a cap, without loading a record (issue #11889). The planner's estimate of an
   * equality on a NOTUNIQUE key is an average over the keys, which says little of the one sought; this reads what it finds,
   * for what reading at most {@code cap} index entries costs: the lookup of a whole key collects the entries it finds before it
   * answers, so it is asked for the entries the cap leaves and no more. An entry of an index declared on a supertype is counted
   * only when its record carries the label, read from its bucket as the seek reads it, but the cap bounds the entries READ: the
   * seek reads every entry of the key, a sibling's included, to drop it, so a key the cap stops is no cheaper than the label it
   * would replace whoever its entries belong to. The values of an IN-list are counted one by one, a vertex two of them find
   * twice.
   * <p>
   * The refusals of {@link #resolveSeek} ("re-plan the query", an index the schema no longer offers) and a timeout are not
   * caught: the plan was built from the schema this call reads, so a failure here is a statement racing a DDL, which the seek
   * refuses with the same exception. It reads through the raw readers on purpose: what it answers only chooses how the statement is
   * run, never what the statement answers, so a count a concurrent DDL left short costs a plan, not a row (issue #14062).
   *
   * @return the entries the seek finds, those of the narrowest {@link #setRangeAlternatives range} when they are fewer, or {@code cap} when
   * it reads that many or more
   */
  public long countEntries(final CommandContext context, final long cap) {
    long fewest = countOwnEntries(context, cap);
    for (final NodeIndexRangeScan alternative : rangeAlternatives)
      try {
        fewest = alternative.countEntries(context, fewest);
      } catch (final IndexException e) {
        // Taken away by a concurrent DDL: the seek does without it too
      }
    return fewest;
  }

  long countOwnEntries(final CommandContext context, final long cap) {
    // a cap below one leaves nothing to read, and a lookup limit below zero would mean no limit at all
    if (cap < 1L)
      return cap;
    final Seek seek = resolveSeek(context);
    labelScanReason = seek != null ? seek.scanReason() : null;
    if (seek == null || !seek.readable())
      return 0L;
    // A scan reads the whole label, which is at least as many entries as a seek that would read the cap
    if (seek.scan())
      return cap;
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    long read = 0L;
    long counted = 0L;
    for (final Object[] key : seek.keys()) {
      // an IN-list of many values that hold no entry reads none: one check per value keeps the deadline in reach
      guard.check();
      final IndexCursor cursor = seek.wholeKey() ?
          seek.index().get(key, (int) Math.min(cap - read, Integer.MAX_VALUE)) :
          seek.index().range(true, key, true, key, true);
      try {
        while (read < cap && cursor.hasNext()) {
          guard.checkPeriodically((int) ++read);
          final Identifiable entry = cursor.next();
          if (entry != null && (!seek.inherited() || Labels.carriesLabel(context.getDatabase().getSchema(), entry, label)))
            ++counted;
        }
      } finally {
        cursor.close();
      }
      if (read >= cap)
        break;
    }
    return read < cap ? counted : cap;
  }

  @Override
  public String getOperatorType() {
    return "NodeIndexSeek";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);

    sb.append(indent).append("+ NodeIndexSeek");
    sb.append("(").append(variable).append(":").append(label).append(")");
    sb.append(" [index=").append(indexName);
    // Show every key column the seek resolves, so a prefix seek on a composite index is recognizable
    for (int i = 0; i < keyValues.size(); i++)
      sb.append(", ").append(i < indexProperties.size() ? indexProperties.get(i) : propertyName)
          .append("=").append(keyValues.get(i) instanceof Expression expression ? expression.getText() : keyValues.get(i));
    if (whereFilter != null)
      sb.append(", filter: ").append(whereFilter.getText());
    // read once: another execution of the cached plan writes it
    final String scanReason = labelScanReason;
    if (scanReason != null)
      sb.append(", read by NodeByLabelScan: ").append(scanReason);
    sb.append(", cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]");
    if (!rangeAlternatives.isEmpty()) {
      final String served = servedByRange.get();
      if (served != null)
        sb.append(" [served by the narrower range: ").append(served).append("]");
      else {
        sb.append(" [or a narrower range of:");
        for (final NodeIndexRangeScan alternative : rangeAlternatives)
          sb.append(" ").append(alternative.getIndexName());
        sb.append("]");
      }
    }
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

  public List<String> getIndexProperties() {
    return indexProperties;
  }

  public Object getPropertyValue() {
    return propertyValue;
  }

  public String getIndexName() {
    return indexName;
  }
}
