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

import com.arcadedb.database.Identifiable;
import com.arcadedb.engine.Bucket;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.DistinctKeySeek;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads the candidates of a node pattern from the indexes and the walks that answer it, and keeps what it has open so that the
 * caller closes it. {@link #open} and {@link #openInList} read the parts of a {@link MultiTypeNodeIndexPlan}, for a node that names
 * no single type (issues #12522, #12546); the seeks of one index under them answer a labelled node too. Shared by the two openCypher
 * execution paths (issue #15730), so both read an index the same way.
 * <p>
 * The seek only narrows the candidates: the caller evaluates the predicates of the pattern on each one. One instance serves one
 * execution, whose rows may open it again and again: opening a source closes nothing but the scan before it, which is why a new
 * source is opened only when the one before is drained or given up.
 */
public final class MultiTypeNodeLookup implements AutoCloseable {
  private final    CommandContext       context;
  /** Who holds the record addresses a seek remembers, as the heap budget names it. */
  private final    String               operation;
  // the indexes sought, once each, and their names as the profile prints them
  private final    Set<String>          usedIndexNames              = new LinkedHashSet<>();
  private          String               usedIndexNamesText;
  // The full type scan read, kept only to report in a profile whether the heap budget reduced its read-ahead (#9404)
  // READ BY THE PROFILE WHILE THE THREAD THAT RUNS THE STATEMENT WRITES THEM
  private volatile ScanPressureReporter scanIterator;
  private final    AtomicLong           completedScansShrunkBatches = new AtomicLong();
  // THE FULL TYPE SCAN IN PROGRESS, KEPT TO GIVE ITS READ-AHEAD BACK ON CLOSE OR WHEN ANOTHER SCAN OPENS
  private volatile ScanPressureReporter openScan;
  // The key seek being read: a LIMIT stops reading it before its last key
  private          DistinctKeySeek      openSeek;

  public MultiTypeNodeLookup(final CommandContext context, final String operation) {
    this.context = context;
    this.operation = operation;
  }

  /** The candidates of a node pinned to values, from the sources of {@code plan}, each opened when the caller reaches it. */
  public Iterator<Identifiable> open(final MultiTypeNodeIndexPlan plan, final Map<String, Object> pinned) {
    return new PlannedCandidates(plan.parts(), pinned, null);
  }

  /** The candidates of a node pinned to a list of keys, not empty, from the sources of {@code plan}, as {@link #open} reads them. */
  public Iterator<Identifiable> openInList(final MultiTypeNodeIndexPlan plan, final List<Object[]> keys) {
    return new PlannedCandidates(plan.parts(), null, keys);
  }

  /** The indexes sought so far, as a plan prints them; null when none was. */
  public String getUsedIndexNames() {
    return usedIndexNamesText;
  }

  /** The scan batches the heap budget made smaller, over every scan of a profiled run. */
  long getBudgetShrunkBatches() {
    final ScanPressureReporter current = scanIterator;
    return completedScansShrunkBatches.get() + (current != null ? current.getBudgetShrunkBatches() : 0L);
  }

  @Override
  public void close() {
    if (openScan != null) {
      openScan.releaseReadAhead();
      openScan = null;
    }
    if (openSeek != null) {
      openSeek.close();
      openSeek = null;
    }
  }

  /**
   * The parts of an {@link MultiTypeNodeIndexPlan}, one after the other. A part is opened when the caller asks for the first row
   * it can answer, the way the walk of the whole database opens the walk of a type when the one before it is done: a statement
   * that stops at the first row (a LIMIT) does not seek the indexes after it, which can hold any number of entries.
   */
  private final class PlannedCandidates implements Iterator<Identifiable> {
    private final List<MultiTypeNodeIndexPlan.Part> parts;
    private final Map<String, Object>                pinned;
    private final List<Object[]>                     inListKeys;
    private       int                                nextPart = 0;
    private       Iterator<Identifiable>             current  = Collections.emptyIterator();

    /**
     * @param pinned     the values the pattern is pinned to, which the seeks are asked with; null for a list
     * @param inListKeys the keys of the list the pattern is pinned to, which every seek is asked with, one at a time; null for values
     */
    private PlannedCandidates(final List<MultiTypeNodeIndexPlan.Part> parts, final Map<String, Object> pinned,
        final List<Object[]> inListKeys) {
      this.parts = parts;
      this.pinned = pinned;
      this.inListKeys = inListKeys;
    }

    @Override
    public boolean hasNext() {
      while (!current.hasNext() && nextPart < parts.size())
        current = open(parts.get(nextPart++));
      return current.hasNext();
    }

    @Override
    public Identifiable next() {
      if (!hasNext())
        throw new NoSuchElementException();
      return current.next();
    }

    private Iterator<Identifiable> open(final MultiTypeNodeIndexPlan.Part part) {
      if (!part.isSeek())
        return walk(part);

      final TypeIndex index = part.index();
      final String[] propertyNames = part.propertyNames();
      // The index is the type's own: its declaring type is the label it is asked with, so it is not an inherited seek to filter by label
      final Iterator<Identifiable> seek;
      if (inListKeys != null)
        seek = seekKeys(index, index.getTypeName(), inListKeys);
      else {
        final Object[] propertyValues = new Object[propertyNames.length];
        for (int i = 0; i < propertyNames.length; i++)
          propertyValues[i] = TemporalUtil.toIndexKey(pinned.get(propertyNames[i]));
        seek = lookupByKey(index, index.getTypeName(), propertyNames, propertyValues);
      }
      if (seek == null)
        return walkBucketsOf(part); // a concurrent DDL took the index away: the buckets it answered for are walked instead

      recordIndexUsed(index.getTypeName() + "[" + String.join(", ", propertyNames) + "]");
      // an index covers the buckets of its sub types too, and a bucket another index answers for must not be answered twice
      return part.wholeIndex() ? seek : MultiTypeNodeIndexPlan.onlyBuckets(seek, part.buckets());
    }

    private Iterator<Identifiable> walk(final MultiTypeNodeIndexPlan.Part part) {
      if (part.typeName() != null)
        return trackScan(typeScan(part.typeName()));
      return trackScan(bucketScan(part.bucketNames()[0]));
    }

    /** The walk of the buckets a seek was to answer for, when the index cannot be read. */
    private Iterator<Identifiable> walkBucketsOf(final MultiTypeNodeIndexPlan.Part part) {
      final Schema schema = context.getDatabase().getSchema();
      final List<MultiTypeNodeIndexPlan.Part> walks = new ArrayList<>(part.buckets().cardinality());
      for (int bucketId = part.buckets().nextSetBit(0); bucketId >= 0; bucketId = part.buckets().nextSetBit(bucketId + 1)) {
        final Bucket bucket = schema.getBucketByIdIfExists(bucketId);
        if (bucket != null)
          walks.add(MultiTypeNodeIndexPlan.Part.walkOf(bucket.getName()));
      }
      return new PlannedCandidates(walks, pinned, inListKeys);
    }
  }

  /**
   * Makes {@code iter} the scan the lookup reads from: the one before it gives its read-ahead back, and {@link #close} gives back the
   * one this opens. Returns {@code iter}.
   */
  public Iterator<Identifiable> trackScan(final Iterator<Identifiable> iter) {
    // A CHAINED MATCH OPENS A SCAN PER INPUT ROW: THE ONE BEFORE GIVES ITS READ-AHEAD BACK
    if (openScan != null)
      openScan.releaseReadAhead();
    openScan = iter instanceof ScanPressureReporter reporter ? reporter : null;
    // ONLY A PROFILED RUN KEEPS THE SCAN FOR THE PROFILE, WHICH HOLDS A BATCH OF RECORDS: THE PROFILE IS THE ONLY READER
    if (context.isProfiling()) {
      // A CHAINED MATCH OPENS A SCAN PER INPUT ROW: THE ONES DONE STAY IN THE COUNT
      if (scanIterator != null)
        completedScansShrunkBatches.addAndGet(scanIterator.getBudgetShrunkBatches());
      scanIterator = iter instanceof ScanPressureReporter reporter ? reporter : null;
    }
    return iter;
  }

  @SuppressWarnings("unchecked")
  private Iterator<Identifiable> typeScan(final String typeName) {
    return (Iterator<Identifiable>) (Object) context.getDatabase().iterateType(typeName, false);
  }

  @SuppressWarnings("unchecked")
  private Iterator<Identifiable> bucketScan(final String bucketName) {
    return (Iterator<Identifiable>) (Object) context.getDatabase().iterateBucket(bucketName);
  }

  /** The profile names every index the lookup sought, once. */
  private void recordIndexUsed(final String indexName) {
    // a row-dependent value seeks the same indexes again for every row: the text is rebuilt only for a name not seen before
    if (usedIndexNames.add(indexName))
      usedIndexNamesText = String.join(", ", usedIndexNames);
  }

  /**
   * The records whose leading key columns equal {@code prefix}, read whole before they are returned like
   * {@link #lookupByKey}'s, so a later write of the statement cannot move an entry under the walk. The step's row filter checks
   * the properties the prefix leaves out. Null when a concurrent DDL dropped or rebuilt the index meanwhile, for the scan to
   * answer.
   */
  Iterator<Identifiable> prefixSeek(final TypeIndex index, final String label, final Object[] prefix) {
    return rangeSeek(index, label, prefix, prefix, false);
  }

  /**
   * The records whose key lies between {@code from} and {@code to}, both inclusive, read as {@link #prefixSeek} reads them: the
   * range of a prefix, or the keys around a DOUBLE or FLOAT value that a DECIMAL key is read loosely against (issue #14700).
   *
   * @param readWhole true to read every entry before returning, as {@link #lookupByKey} does for the entries of one key: the keys
   *                  around a value are not a range a statement that writes the key can be left to walk, as an entry it moves could
   *                  be read again past the entries read first. False for a prefix, which streams what is past
   *                  {@link ConsistentKeyLookup#MAX_ENTRIES} so that a LIMIT stops the read early
   */
  Iterator<Identifiable> rangeSeek(final TypeIndex index, final String label, final Object[] from, final Object[] to,
      final boolean readWhole) {
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    final List<Identifiable> found = new ArrayList<>();
    IndexCursor rest = null;
    try {
      // The guarded range: past the entries read whole below, the rest streams to a caller that has no scan to fall back on, and
      // it must raise rather than end early when a concurrent DDL changes the index meanwhile (issue #14062)
      final IndexCursor cursor = index.rangeForQuery(true, from, true, to, true);
      try {
        // Up to MAX_ENTRIES entries are read whole, as seekKeys does; a prefix is less selective than a whole key, so past
        // that the rest streams as the caller pulls and a LIMIT stops the read early
        // read whole, a range of any length is bounded by the command deadline too
        final WorkGuard guard = WorkGuard.forCommandDeadline(context);
        while ((readWhole || found.size() < ConsistentKeyLookup.MAX_ENTRIES) && cursor.hasNext()) {
          guard.check();
          found.add(cursor.next());
        }
        if (cursor.hasNext())
          rest = cursor;
      } finally {
        if (rest == null)
          cursor.close();
      }
    } catch (final IndexException e) {
      return null;
    } catch (final IllegalArgumentException e) {
      if (TypeIndex.isStaleRead(index, e) || !index.isReadyForQueries())
        return null;
      throw e;
    }
    if (!index.isUnchangedSince(subIndexes)) {
      if (rest != null)
        rest.close();
      return null;
    }
    Iterator<Identifiable> result = found.iterator();
    if (rest != null) {
      final DistinctKeySeek tail = new DistinctKeySeek(context, operation, index, List.of(), rest, 0, false);
      openSeek = tail;
      result = new HeadThenTail(result, tail);
    }
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(result, context.getDatabase(), label) : result;
  }

  /** The entries read whole, then the rest of the same range streamed. */
  private static final class HeadThenTail implements Iterator<Identifiable> {
    private final Iterator<Identifiable> head;
    private final Iterator<Identifiable> tail;

    private HeadThenTail(final Iterator<Identifiable> head, final Iterator<Identifiable> tail) {
      this.head = head;
      this.tail = tail;
    }

    @Override
    public boolean hasNext() {
      return head.hasNext() || tail.hasNext();
    }

    @Override
    public Identifiable next() {
      return head.hasNext() ? head.next() : tail.next();
    }
  }

  /**
   * Whether {@code key} holds a DOUBLE or FLOAT value in a slot of a DECIMAL key of {@code index}, which reads the keys around it: a
   * hash index cannot, and keeps the one key the value converts to (issue #14700).
   */
  static boolean hasLossyDecimalKey(final TypeIndex index, final Object[] key) {
    return FloatingKeyBound.hasLossyDecimal(index.getKeyTypes(), key) && index.supportsOrderedIterations();
  }

  /**
   * Seeks {@code index} for the given key and, when the index is inherited from a supertype, filters its
   * cursor down to the records that really carry {@code label} - the step's own label check short-circuits a
   * single-label pattern on the grounds that the iterator already selected the type, which a polymorphic
   * index does not do (issue #7021).
   */
  Iterator<Identifiable> lookupByKey(final TypeIndex index, final String label, final String[] propertyNames,
      final Object[] propertyValues) {
    // A DOUBLE or FLOAT value is equal to every decimal that narrows to it, where the index holds each under a key of its own: the keys
    // around it are read, and the properties of the pattern and the WHERE filter, evaluated on each candidate, keep the equal ones
    final boolean lossyDecimalKey;
    try {
      lossyDecimalKey = hasLossyDecimalKey(index, propertyValues);
    } catch (final IndexException e) {
      // dropped or rebuilt since the plan named it (a plan kept for every row of an execution, #15778): the caller scans the type
      return null;
    }
    if (lossyDecimalKey)
      return rangeSeek(index, label, FloatingKeyBound.widenedDecimals(index.getKeyTypes(), propertyValues, false),
          FloatingKeyBound.widenedDecimals(index.getKeyTypes(), propertyValues, true), true);
    final Iterator<Identifiable> cursor;
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    try {
      cursor = context.getDatabase().lookupByKey(label, propertyNames, propertyValues);
      // The lookup is read whole before it returns: a drop that started meanwhile may have taken sub-indexes away under it
      // without an error, and the scan answers instead of a lookup that may be short (#9651)
      if (!index.isUnchangedSince(subIndexes))
        return null;
    } catch (final IndexException e) {
      // A concurrent DDL dropped or rebuilt the index after it was checked: the lookup is eager, so nothing has been returned
      // yet, and the caller scans the type instead (#9651)
      return null;
    } catch (final IllegalArgumentException e) {
      // lookupByKey answers "no index" this way, and a lookup under the drop fails with "File with id n was not found"
      if (TypeIndex.isStaleRead(index, e) || !index.isReadyForQueries())
        return null;
      throw e;
    }
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(cursor, context.getDatabase(), label) : cursor;
  }

  /**
   * Every record the keys select, each once ({@link DistinctKeySeek#open}). Null when a concurrent DDL dropped or rebuilt the
   * index before the first cursor opened, for the scan to answer.
   */
  Iterator<Identifiable> seekKeys(final TypeIndex index, final String label, final List<Object[]> keys) {
    final DistinctKeySeek distinct = DistinctKeySeek.open(context, operation, index, keys);
    if (distinct == null)
      return null;
    // A new seek is only opened once the one before it is drained, so there is never more than one to close
    openSeek = distinct;
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(distinct, context.getDatabase(), label) : distinct;
  }
}
