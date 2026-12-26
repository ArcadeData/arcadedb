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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.Identifiable;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Streams the records of a list of single-column index keys, opening the next key's cursor only when the current one is
 * drained and returning each RID once. The RIDs remembered are charged to the heap budget all queries share, as in
 * {@code NodeIndexSeek}. Shared by the IN-list seek of {@code MatchNodeStep} and the seeded start of a pattern comprehension
 * (issue #13622), so both read an index the same way. A DOUBLE or FLOAT key of a DECIMAL index, or a FLOAT one of a DOUBLE index, is read
 * as the range of the keys around it, which holds every key it is equal to: the caller evaluates its predicate on each record (#15794).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class DistinctKeySeek implements Iterator<Identifiable> {
  private final TypeIndex          index;
  private final List<Object[]>     keys;
  private final WorkGuard          guard;
  private final OperationHeapLimit seenHeapLimit;
  private       RidHashSet         seen;
  private       IndexCursor        cursor;
  private       int                nextKey;
  private       Identifiable       next;

  /**
   * @param operation what holds the RIDs remembered, as the heap budget's error message names it
   * @param dedupe    false for one range whose entries are distinct already: nothing is remembered then
   */
  public DistinctKeySeek(final CommandContext context, final String operation, final TypeIndex index, final List<Object[]> keys,
      final IndexCursor first, final int nextKey, final boolean dedupe) {
    this.index = index;
    this.keys = keys;
    this.cursor = first;
    this.nextKey = nextKey;
    this.guard = WorkGuard.forCommandDeadline(context);
    this.seenHeapLimit = OperationHeapLimit.of(context, "record addresses", operation);
    this.seen = dedupe ? new RidHashSet() : null;
  }

  /**
   * Every record the keys select, each once. Up to {@link ConsistentKeyLookup#MAX_ENTRIES} entries are read whole against
   * one committed state; past that the keys are sought one at a time as the caller pulls, so a LIMIT stops the seek early,
   * as in {@code NodeIndexSeek}. Null when a concurrent DDL dropped or rebuilt the index before the first cursor opened,
   * for the scan to answer; once records have been returned, such a failure surfaces as it does on the optimizer path. Null too for
   * a DOUBLE or FLOAT key of a DECIMAL index, or a FLOAT one of a DOUBLE index, with no key order (a hash index), which cannot read the keys around it (#15794).
   * A list holding such a key on an ordered index is not read against one committed state: each key is sought as the caller pulls, as
   * {@code NodeIndexSeek} reads a widened seek.
   *
   * @param keys at least one key
   */
  public static DistinctKeySeek open(final CommandContext context, final String operation, final TypeIndex index,
      final List<Object[]> keys) {
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    final IndexCursor first;
    final int nextKey;
    try {
      // through the guarded readers: an index a concurrent CREATE, REBUILD or DROP INDEX is changing answers short with no error
      // otherwise (issue #14062)
      final boolean aroundKey = holdsLooseBound(index, keys);
      if (aroundKey && !index.supportsOrderedIterations())
        return null;
      final IndexCursor consistent =
          aroundKey ? null : ConsistentKeyLookup.lookupCursorForQuery(context.getDatabase(), index, keys);
      first = consistent != null ? consistent : openKey(index, keys.getFirst());
      nextKey = consistent != null ? keys.size() : 1;
      if (!index.isUnchangedSince(subIndexes)) {
        first.close();
        return null;
      }
    } catch (final IndexException e) {
      return null;
    } catch (final IllegalArgumentException e) {
      if (TypeIndex.isStaleRead(index, e) || !index.isReadyForQueries())
        return null;
      throw e;
    }
    return new DistinctKeySeek(context, operation, index, keys, first, nextKey, true);
  }

  private static boolean holdsLooseBound(final TypeIndex index, final List<Object[]> keys) {
    final Type[] keyTypes = index.getKeyTypes();
    if (keyTypes == null || keyTypes.length == 0 || !FloatingKeyBound.canBeLoose(keyTypes[0]))
      return false;
    for (int i = 0; i < keys.size(); i++)
      if (FloatingKeyBound.hasLossyDecimal(keyTypes, keys.get(i)))
        return true;
    return false;
  }

  /** The entries of one key, or of the keys around it when it is equal to several of them, see {@link FloatingKeyBound#isLoose}. */
  private static IndexCursor openKey(final TypeIndex index, final Object[] key) {
    final Type[] keyTypes = index.getKeyTypes();
    return FloatingKeyBound.hasLossyDecimal(keyTypes, key) ?
        index.rangeForQuery(true, FloatingKeyBound.widenedDecimals(keyTypes, key, false), true,
            FloatingKeyBound.widenedDecimals(keyTypes, key, true), true) :
        index.getForQuery(key);
  }

  /**
   * The distinct single-column index keys of {@code elements}; null elements are dropped because they equal nothing. A RID
   * spelled as text is the id it stands for in a numeric column (issue #11933). Null when an element is not a plain scalar (a
   * list, a map, an array), which no key lookup answers the way {@code =} does: the caller scans instead.
   */
  public static List<Object[]> keysOf(final Iterable<?> elements, final Type[] keyTypes) {
    final Set<Object> distinct = new LinkedHashSet<>();
    for (final Object element : elements) {
      if (element == null)
        continue;
      if (element instanceof Collection<?> || element instanceof Map<?, ?> || element.getClass().isArray())
        return null;
      distinct.add(RidTextKeys.keyFor(TemporalUtil.toIndexKey(element), keyTypes, 0));
    }

    final List<Object[]> keys = new ArrayList<>(distinct.size());
    for (final Object key : distinct)
      keys.add(new Object[] { key });
    return keys;
  }

  /**
   * The distinct keys of the list of {@code in} on one row, as {@link #keysOf} makes them, or null when the list cannot be resolved
   * there, holds an element that is not a plain scalar, or is a list the statement computes that the WHERE filter answers more
   * cheaply than a seek of each of its items (issue #13966). Shared by the IN-list seeks of {@code MatchNodeStep} and the optimizer's
   * {@code MultiTypeIndexNestedLoopJoin} (#15778), so that both read one list alike.
   *
   * @param keyTypes the key types of the index sought, null when it is not known yet
   * @param scanned  the number of records the scan that answers in place of the seek reads, asked only for a computed list
   */
  public static List<Object[]> keysOfList(final InExpression in, final Result currentInputResult, final Type[] keyTypes,
      final LongSupplier scanned, final ExpressionEvaluator evaluator, final CommandContext context) {
    final List<Expression> list = in.getList();
    final List<Object> elements = new ArrayList<>();
    try {
      if (list.size() == 1) {
        final Object listValue = evaluator.evaluate(list.getFirst(), currentInputResult, context);
        if (listValue instanceof Collection<?> collection) {
          if (RowIndependentValues.isComputedList(list.getFirst()) && collection.size() > scanned.getAsLong()
              && InExpression.isAnsweredInConstantTime(list.getFirst(), collection,
              keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : null))
            return null;
          elements.addAll(collection);
        }
        else if (MultiValue.isSequenceArray(listValue))
          elements.addAll(MultiValue.getMultiValueAsList(listValue));
        else
          return null;
      } else
        for (final Expression element : list)
          elements.add(evaluator.evaluate(element, currentInputResult, context));
    } catch (final Exception e) {
      // An element only an input row can answer (a leading MATCH has none): the scan and the WHERE filter answer it
      return null;
    }

    return keysOf(elements, keyTypes);
  }

  @Override
  public boolean hasNext() {
    while (next == null && cursor != null) {
      guard.check();
      if (cursor.hasNext()) {
        final Identifiable identifiable = cursor.next();
        // a range answers null at its tail when the keys left are all deleted
        if (identifiable == null)
          continue;
        if (seen == null)
          next = identifiable;
        else if (seen.add(identifiable.getIdentity())) {
          seenHeapLimit.charge(RidHashSet.BYTES_PER_ENTRY);
          next = identifiable;
        }
      } else {
        cursor.close();
        // a key read after the first answers with no fallback to a scan, so a stale index surfaces as the StaleIndexException of the
        // guarded reader rather than as keys that match nothing (issue #14062)
        cursor = nextKey < keys.size() ? openKey(index, keys.get(nextKey++)) : null;
        if (cursor == null)
          releaseSeen();
      }
    }
    return next != null;
  }

  /** Gives back the cursor and the heap the RIDs seen hold, whether the seek is drained or abandoned. Safe to call twice. */
  public void close() {
    if (cursor != null) {
      cursor.close();
      cursor = null;
    }
    next = null;
    releaseSeen();
  }

  private void releaseSeen() {
    if (seen != null) {
      seen = null;
      seenHeapLimit.release();
    }
  }

  @Override
  public Identifiable next() {
    if (!hasNext())
      throw new NoSuchElementException();
    final Identifiable result = next;
    next = null;
    return result;
  }
}
