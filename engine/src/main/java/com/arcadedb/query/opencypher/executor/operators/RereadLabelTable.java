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

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.operators.ValueHashJoin.IntList;
import com.arcadedb.query.opencypher.executor.steps.MatchNodeStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Supplier;

/**
 * The vertices an index join reads in place of its index, hashed by the join key (#16132). A left row whose value the index cannot be
 * sought by - a FLOAT against the DOUBLE keys of a hash index, which equals several of them - has to read the whole label, and a
 * property no type declares can give such a value on every row: left rows times label reads. The first of those rows still streams the
 * label, so a join of one row, or one a LIMIT stops there, holds nothing. The second reads it into this table, and it and the later ones
 * are given the vertices of their key alone.
 * <p>
 * The table only narrows the candidates ({@link EquiJoinKey#canonicalValue(Object, EquiJoinKey.FloatReading)} keys together all the values
 * the Cypher {@code =} calls equal): the caller loads each vertex and tests it as it tests one of the label. They come in the order of
 * the label.
 * <p>
 * Only for a statement that writes nothing: the label read again sees what the statement wrote for the rows before, the table does not.
 * It holds a record address and a key per vertex, within {@link com.arcadedb.GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP}
 * and the heap budget of the queries. Past either it is dropped, and every row reads the label as before: the query does not fail.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class RereadLabelTable {
  private static final int ADDRESS_BYTES = Integer.BYTES + Long.BYTES;

  private final CommandContext                   context;
  private final String                           variable;
  private final Supplier<Iterator<Identifiable>> label;
  private       EquiJoinKey[]                    keys;
  /** Whether the keys are read as {@link EquiJoinKey.FloatReading#DECLARED}, see {@link #candidates}. */
  private       boolean                          keyedByFloat;
  private       boolean                          labelRead;
  private       boolean                          declined;

  private OperationHeapLimit  limit;
  /** Key -> the entries holding it: an Integer for one, an {@link IntList} for more, ascending. Null while there is no table. */
  private Map<Object, Object> entriesByKey;
  /** The entries whose key cannot be hashed, ascending: candidates of every row. */
  private IntList             unhashable;
  private int[]               buckets;
  private long[]              positions;
  private int                 entries;

  /**
   * @param variable the variable of the vertex, which the right side of the keys reads
   * @param keys     the keys the join seeks the vertex by
   * @param label    reads every vertex the join can match, whatever the left row is
   */
  RereadLabelTable(final CommandContext context, final String variable, final EquiJoinKey[] keys,
      final Supplier<Iterator<Identifiable>> label) {
    this.context = context;
    this.variable = variable;
    this.keys = keys;
    this.label = label;
    this.declined = !Boolean.TRUE.equals(context.getVariable(MatchNodeStep.READ_ONLY_STATEMENT_KEY));
  }

  /**
   * The vertices that can match a left row no index answers, or null when the caller has to read the label for it.
   *
   * @param leftValues the values the left sides of the keys evaluated to on the row, in key order
   */
  Iterator<Identifiable> candidates(final Object[] leftValues) {
    if (declined)
      return null;
    Object key = EquiJoinKey.canonicalKeyOf(keys, leftValues);
    if (key == EquiJoinKey.UNHASHABLE && !keyedByFloat) {
      // From 2^24 up a FLOAT has a key only where every number is keyed by the float it narrows to. That puts neighbouring numbers
      // under one key, so it is asked for by the first such FLOAT, once
      final EquiJoinKey[] byFloat = keys.clone();
      for (int i = 0; i < byFloat.length; i++)
        byFloat[i] = byFloat[i].withFloatReading(EquiJoinKey.FloatReading.DECLARED);
      key = EquiJoinKey.canonicalKeyOf(byFloat, leftValues);
      if (key != EquiJoinKey.UNHASHABLE) {
        close();
        keys = byFloat;
        keyedByFloat = true;
      }
    }
    // The first row reads the label even when nothing equals its value: that reading refuses a user who may not read it
    if (!labelRead) {
      labelRead = true;
      return null;
    }
    if (key == EquiJoinKey.NO_MATCH)
      return Collections.emptyIterator();
    // Equal to what no key can tell: every vertex is a candidate
    if (key == EquiJoinKey.UNHASHABLE)
      return null;

    if (entriesByKey == null && !build()) {
      declined = true;
      return null;
    }
    return new Candidates(entriesByKey.get(key));
  }

  /** Reads the label into the table; false when it does not fit the budget, and nothing is then held. */
  private boolean build() {
    limit = OperationHeapLimit.of(context, "index join");
    entriesByKey = new HashMap<>();
    unhashable = new IntList();
    buckets = new int[64];
    positions = new long[64];
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final Iterator<Identifiable> vertices = label.get();
    boolean complete = false;
    try {
      ResultInternal row = null;
      while (vertices.hasNext()) {
        guard.check();
        final Vertex vertex;
        try {
          vertex = vertices.next().asVertex();
        } catch (final RecordNotFoundException e) {
          // Deleted by a concurrent commit: nothing to match
          continue;
        }
        if (row == null || !row.rebindSingleProperty(variable, vertex)) {
          row = new ResultInternal();
          row.setProperty(variable, vertex);
        }
        final Object key = EquiJoinKey.canonicalKey(keys, false, row, context);
        if (key != EquiJoinKey.NO_MATCH)
          add(key, vertex.getIdentity());
      }
      complete = true;
    } catch (final HeapLimitExceededException | QueryHeapBudgetExceededException e) {
      return false;
    } finally {
      ScanPressureReporter.release(vertices);
      if (!complete)
        close();
    }
    return true;
  }

  private void add(final Object key, final RID rid) {
    limit.check(entries + 1L);
    if (entries == buckets.length) {
      final int capacity = entries + (entries >> 1);
      buckets = Arrays.copyOf(buckets, capacity);
      positions = Arrays.copyOf(positions, capacity);
    }
    buckets[entries] = rid.getBucketId();
    positions[entries] = rid.getPosition();
    final int entry = entries++;

    if (key == EquiJoinKey.UNHASHABLE) {
      unhashable.add(entry);
      limit.charge(ADDRESS_BYTES + Integer.BYTES);
      return;
    }
    final int keysBefore = entriesByKey.size();
    entriesByKey.merge(key, entry, ValueHashJoin::appendRow);
    limit.charge(entriesByKey.size() > keysBefore ?
        ADDRESS_BYTES + HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.OBJECT_BYTES + HeapEstimator.estimate(key) :
        ADDRESS_BYTES + Integer.BYTES);
  }

  /** Drops the table and gives its heap back. Safe to call twice. */
  void close() {
    entriesByKey = null;
    unhashable = null;
    buckets = null;
    positions = null;
    entries = 0;
    if (limit != null)
      limit.release();
    limit = null;
  }

  /** The entries of one key and the unhashable ones, both ascending, merged. */
  private final class Candidates implements Iterator<Identifiable> {
    private final Database database = context.getDatabase();
    private final int[]    keyed;
    private final int      keyedCount;
    private       int      nextKeyed;
    private       int      nextUnhashable;

    private Candidates(final Object matching) {
      if (matching instanceof IntList list) {
        keyed = list.values;
        keyedCount = list.size;
      } else {
        keyed = matching == null ? null : new int[] { (Integer) matching };
        keyedCount = matching == null ? 0 : 1;
      }
    }

    @Override
    public boolean hasNext() {
      // A closed table has nothing left to give
      return unhashable != null && (nextKeyed < keyedCount || nextUnhashable < unhashable.size);
    }

    @Override
    public Identifiable next() {
      if (!hasNext())
        throw new NoSuchElementException();
      final int entry = nextUnhashable == unhashable.size
          || nextKeyed < keyedCount && keyed[nextKeyed] < unhashable.values[nextUnhashable] ?
          keyed[nextKeyed++] : unhashable.values[nextUnhashable++];
      return database.newRID(buckets[entry], positions[entry]);
    }
  }
}
