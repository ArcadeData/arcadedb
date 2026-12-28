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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.HeapLimitExceededException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

/**
 * The limits on the heap one operation of a query holds in its buffer: the rows a sort or a join buffers, the keys a
 * DISTINCT remembers, the groups an aggregation keeps, the values a collect() gathers.
 * <ul>
 *   <li>{@link GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP} caps the elements the operation holds: past
 *   it the query fails with a {@link CommandExecutionException} naming the setting, instead of the server running out
 *   of memory (issue #8585). The setting is read once, when the operation starts, so the per-element check is a
 *   comparison.</li>
 *   <li>the estimated bytes of those elements are charged to the query's {@link QueryHeapTracker}, which reserves them
 *   from the {@link QueryHeapBudget} every query in the JVM shares (issue #8591). The operation gives them back with
 *   {@link #release()} when its buffer goes - on close, when it is exhausted, or when it fails.</li>
 * </ul>
 * The size of an element is estimated by {@link HeapEstimator} for the first {@link #EXACT_SAMPLES} elements and for one
 * in {@link #SAMPLE_EVERY} after them, the others being charged the average of those: the elements of one operation
 * share a shape, and a sort of millions of rows then pays for a fraction of the estimates. Charges reach the tracker
 * in batches of {@link #FORWARD_BYTES}, so the tracker's monitor is taken once per several kilobytes, not per row.
 * <p>
 * A large collection, map or array that several elements of the operation hold - the same object, not an equal one - is
 * charged once, to the first element that holds it, and as a reference to every other (issue #11812): a list collected once and
 * carried by every row of an UNWIND is in memory once. The operation remembers those containers, which keeps them reachable, until
 * the buffer lets go of them: every owner must call {@link #release()} when its buffer goes. What an element gives back is worked
 * out from the container as it is then, so a container is not to be changed while an operation holds an element that holds it.
 * <p>
 * An operation nested in another one - the list a collect() gathers inside a GROUP BY - is a {@link #child(String)}:
 * it counts its own elements, and charges its bytes to its parent, which releases them with its own.
 * <p>
 * Not thread-safe: one operation is run by one thread. The workers of a parallel scan each use their own.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class OperationHeapLimit {
  /** Elements whose size is always estimated, before the sampling starts. */
  static final int EXACT_SAMPLES = 64;
  /** Past {@link #EXACT_SAMPLES}, one element in this many is estimated and the others charged the average. */
  static final int SAMPLE_EVERY  = 16;
  /** Charges accumulate on the operation up to this many bytes before they reach the tracker. */
  static final int FORWARD_BYTES = 16 * 1024;

  private final long                 maxElements;
  private final String               elementsName;
  private final String               operation;
  private final QueryHeapTracker     tracker;
  private final OperationHeapLimit   parent;
  private       long                 charged;
  private       long                 pending;
  private       long                 estimatedElements;
  private       long                 estimatedBytes;
  private       int                  sampleCountdown;
  private       boolean              eachElement;
  // The large containers this operation's elements share, charged once rather than once per element that holds them. Created when
  // the first element is estimated, and dropped by every release: an operation that charges nothing allocates nothing for it
  private       HeapEstimator.Shared shared;

  private OperationHeapLimit(final long maxElements, final String elementsName, final String operation,
      final QueryHeapTracker tracker, final OperationHeapLimit parent) {
    this.maxElements = maxElements;
    this.elementsName = elementsName;
    this.operation = operation;
    this.tracker = tracker;
    this.parent = parent;
  }

  /**
   * @param context   the command context, whose database may override the element cap (null reads the global one) and
   *                  whose query's tracker is charged (none without a context, or while the budget is disabled)
   * @param operation what holds the elements, as the error messages name it (e.g. "ORDER BY", "Cartesian product")
   */
  public static OperationHeapLimit of(final CommandContext context, final String operation) {
    return of(context, "elements", operation);
  }

  /**
   * @param elementsName what the operation holds, as the error message of the element cap names it (e.g. "groups")
   */
  public static OperationHeapLimit of(final CommandContext context, final String elementsName, final String operation) {
    final Database database = context == null ? null : context.getDatabase();
    final long maxElements = database == null ?
        GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getValueAsLong() :
        database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP);
    final QueryHeapTracker tracker = context != null && QueryHeapBudget.isEnabled() ? context.getQueryHeapTracker() : null;
    return new OperationHeapLimit(maxElements, elementsName, operation, tracker, null);
  }

  /**
   * Like {@link #of(CommandContext, String, String)}, for code that holds no command context: only the element cap applies, as read
   * from {@code database}'s configuration, and no bytes are charged, as there is no query to charge them to.
   */
  public static OperationHeapLimit of(final Database database, final String operation) {
    final long maxElements = database == null ?
        GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getValueAsLong() :
        database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP);
    return new OperationHeapLimit(maxElements, "elements", operation, null, null);
  }

  /**
   * For a buffer whose element count is capped elsewhere: only bytes are charged, through {@link #charge(long)}, to
   * {@code tracker}. A null tracker charges nothing.
   */
  public static OperationHeapLimit ofBytes(final QueryHeapTracker tracker, final String operation) {
    return new OperationHeapLimit(0L, "elements", operation, tracker, null);
  }

  /**
   * An operation nested in this one, under the same element cap, whose bytes are charged to this one and released with
   * it: the list a collect() gathers for one group of a GROUP BY.
   */
  public OperationHeapLimit child(final String operation) {
    return new OperationHeapLimit(maxElements, "elements", operation, tracker, this);
  }

  /**
   * Estimates every element added rather than a sample of them, for an operation that lets elements go one at a time with
   * {@link #replace}: it gives back the large containers the last element holding them takes away, which only an element
   * that was estimated is known to hold. A top-K heap holds few rows, and estimates each row it replaces anyway. What it adds is
   * the estimate of every row the heap is filled with, where the others estimate one in {@link #SAMPLE_EVERY}: measured at about
   * half a microsecond a row for rows that hold a list of 200 strings, and bounded by the K rows the heap keeps.
   *
   * @return this operation
   */
  public OperationHeapLimit estimateEachElement() {
    eachElement = true;
    return this;
  }

  /**
   * Fails the query when the operation holds more elements than allowed.
   *
   * @param elements the number of elements the operation holds, the one being added included
   */
  public void check(final long elements) {
    if (isExceededBy(elements))
      throw new HeapLimitExceededException(
          "Limit of allowed " + elementsName + " for in-heap " + operation + " in a single query exceeded (" + maxElements
              + "). You can set " + GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey() + " to increase this limit");
  }

  /**
   * Fails the query when the operation holds more elements than allowed, after {@code release} lets go of what it holds:
   * the query fails, but the heap it took is given back at once rather than when the plan is collected.
   */
  public void check(final long elements, final Runnable release) {
    if (isExceededBy(elements)) {
      release.run();
      check(elements);
    }
  }

  /** Whether holding {@code elements} is past the element cap. */
  public boolean isExceededBy(final long elements) {
    return maxElements > 0 && elements > maxElements;
  }

  /**
   * Accounts one more element held by the operation against both limits.
   *
   * @param elements the number of elements the operation holds, {@code element} included
   * @param element  the element, whose estimated size is charged
   */
  public void add(final long elements, final Object element) {
    check(elements);
    if (tracker != null)
      charge(estimate(element));
  }

  /**
   * Like {@link #add(long, Object)}, for an element held with {@code overheadBytes} of structure around it that the
   * element itself does not show: the entry of the hash map that holds a group, for instance.
   */
  public void add(final long elements, final Object element, final int overheadBytes) {
    check(elements);
    chargeElement(element, overheadBytes);
  }

  /**
   * Charges the estimated size of one more element held, with {@code overheadBytes} of structure around it, WITHOUT the
   * element cap. Only for an operation that enforces the cap on its own, on a count this operation cannot see: the groups
   * of a parallel GROUP BY, which every worker charges for itself and whose cap is checked on the count of all of them.
   * Anything that knows how many elements it holds calls {@link #add(long, Object, int)} instead (issue #9793).
   */
  public void chargeElement(final Object element, final int overheadBytes) {
    if (tracker != null)
      charge(estimate(element) + overheadBytes);
  }

  /**
   * Pulls {@code source} to exhaustion into a list, each row accounted with {@link #add(long, Object)}, and closes it: the
   * one way a step materialises a sub-plan, so none can hold one on the heap without the limits seeing it (issue #9792).
   * When a limit fails the query, what was charged is given back and the source is closed before the exception leaves.
   * The caller owns the charge of the list returned, and gives it back with {@link #release()} when it lets go of it. The list is a
   * new mutable {@link ArrayList} that nothing else references, which a caller may rewrite in place.
   */
  public List<Result> materialize(final ResultSet source) {
    return materialize(source, Function.identity());
  }

  /**
   * {@link #materialize(ResultSet)} keeping what {@code mapper} makes of each row instead of the row: the value a Cypher
   * {@code COLLECT { ... }} projects out of it, for instance. What is accounted is the element kept.
   */
  public <T> List<T> materialize(final ResultSet source, final Function<? super Result, ? extends T> mapper) {
    final List<T> elements = new ArrayList<>();
    try {
      while (source.hasNext()) {
        final T element = mapper.apply(source.next());
        elements.add(element);
        add(elements.size(), element);
      }
    } catch (final RuntimeException e) {
      release();
      throw e;
    } finally {
      source.close();
    }
    return elements;
  }

  /**
   * {@link #materialize} for a sub-plan an EXPRESSION evaluates - a {@code (SELECT ...)} written in a projection, a function
   * argument, a SET value or a {@code CREATE EDGE} endpoint - rather than a step (issue #10080). The element cap and the heap
   * budget apply as they do to the LET of the same subquery, and the source is closed whatever happens.
   * <p>
   * What differs is who owns the list afterwards. A step holds the rows it materialised for as long as it serves them, and releases
   * them when it moves on or closes. An expression has no such lifetime: the list is its value, handed to whatever evaluated it,
   * which drops it at once ({@code .size()}, {@code [0]}) or puts it in a row, whose buffering steps charge what they hold from then
   * on. So the bytes are held while the list is BUILT, which is where a subquery over a large table fails the budget, and given back
   * when it is returned - a correlated subquery evaluated for every outer row would otherwise charge them all and refuse a query that
   * never held more than one list at a time. The element cap does not need that: it counts the rows of one materialisation.
   *
   * @param operation what is materialised, as the error messages name it (e.g. "subquery expression")
   */
  public static List<Result> materializeForExpression(final CommandContext context, final String operation, final ResultSet source) {
    return materializeForExpression(context, operation, source, Function.identity());
  }

  /**
   * {@link #materializeForExpression(CommandContext, String, ResultSet)} keeping what {@code mapper} makes of each row: the
   * openCypher {@code COLLECT { ... }} subquery, which used to drain its sub-plan into a
   * list of its own, past both limits the identical SQL subquery is refused by (issue #10160).
   */
  public static <T> List<T> materializeForExpression(final CommandContext context, final String operation, final ResultSet source,
      final Function<? super Result, ? extends T> mapper) {
    final OperationHeapLimit limit = of(context, operation);
    try {
      return limit.materialize(source, mapper);
    } finally {
      limit.release();
    }
  }

  /**
   * Charges {@code bytes} more held by the operation, for which the query may be refused (see {@link QueryHeapTracker}).
   * A refused charge is not counted, as the tracker does not count it either: what the operation holds charged stays
   * what it held before, so an owner that gives back its own share (a join buffer sharing its operation with a hash
   * table) never gives back more or less than it was charged.
   */
  public void charge(final long bytes) {
    if (tracker == null || bytes <= 0)
      return;
    if (parent != null) {
      parent.charge(bytes);
      charged += bytes;
      return;
    }
    pending += bytes;
    if (pending >= FORWARD_BYTES) {
      try {
        tracker.charge(pending, operation);
      } catch (final RuntimeException e) {
        pending -= bytes;
        throw e;
      }
      pending = 0L;
    }
    charged += bytes;
  }

  /**
   * Forwards to the tracker what the operation has charged but not yet reported, so the budget answers now for every byte
   * held, and may refuse it. Charges accumulate up to {@link #FORWARD_BYTES} before they reach the tracker, and a buffer
   * taken over from another operation ({@link #transferFrom}) brings its unreported bytes along.
   */
  public void settle() {
    if (tracker == null || parent != null || pending <= 0L)
      return;
    tracker.charge(pending, operation);
    pending = 0L;
  }

  /**
   * Adjusts the charge, in one step, to what {@code elements} - everything the operation holds now - are estimated to
   * take: a buffer that dropped some of its elements (a top-N sort keeping its best rows) gives back what the dropped
   * ones took, whatever their size. Every element is estimated, not sampled: the ones kept are the exception, not the
   * average of what went through.
   */
  public void rechargeAll(final Collection<?> elements) {
    if (tracker == null)
      return;
    long bytes = 0L;
    // Counted afresh: what the operation holds now shares each large container once, whichever elements held it before
    final HeapEstimator.Shared counted = new HeapEstimator.Shared();
    shared = counted;
    for (final Object element : elements)
      bytes += counted.add(element) + HeapEstimator.REFERENCE_BYTES;
    if (bytes < charged)
      giveBack(charged - bytes);
    else
      charge(bytes - charged);
  }

  /**
   * Adjusts the charge for {@code added} taking the place of {@code removed}: a full top-K heap keeping a better row. A large
   * container {@code removed} was the last element to hold is given back with it, and one that another element still holds
   * stays charged once. The operation estimates each element it holds ({@link #estimateEachElement()}).
   */
  public void replace(final Object removed, final Object added) {
    replace(removed, added, 0L);
  }

  /**
   * Like {@link #replace(Object, Object)}, with {@code besideDelta} bytes the operation holds beside the two elements and that change
   * with them (the sort keys a top-K heap keeps with each row), adjusted in the same step.
   */
  public void replace(final Object removed, final Object added, final long besideDelta) {
    if (tracker == null)
      return;
    final HeapEstimator.Shared counted = shared();
    // Added first: a container both hold keeps a holder, so it is neither given back nor charged again
    final long delta = counted.add(added) - counted.remove(removed) + besideDelta;
    if (delta > 0)
      charge(delta);
    else
      giveBack(-delta);
  }

  /**
   * Gives back {@code bytes} of what the operation charged: its buffer shrank. The large containers its elements share are
   * forgotten, as which elements went is not known, and so is what was learnt of the size of an element: the average of the
   * elements estimated so far leaves out the containers they shared, which the next elements are charged for from a registry that
   * remembers none. The elements held afterwards are a new buffer, whose first ones are estimated again.
   */
  public void release(final long bytes) {
    shared = null;
    estimatedElements = 0L;
    estimatedBytes = 0L;
    sampleCountdown = 0;
    giveBack(bytes);
  }

  private void giveBack(final long bytes) {
    final long released = Math.min(bytes, charged);
    if (released <= 0)
      return;
    charged -= released;
    if (parent != null) {
      parent.giveBack(released);
      return;
    }
    final long fromPending = Math.min(released, pending);
    pending -= fromPending;
    if (released > fromPending)
      tracker.release(released - fromPending);
  }

  /**
   * Takes over what {@code other} charged - its buffer is now held by this operation - without the tracker seeing it:
   * the query holds the same bytes before and after, so no other query can take them in between. Only between the top
   * operations of one query, as the workers of a parallel scan and the step merging their partials are.
   *
   * @return false, taking nothing over, when the two do not charge the same query: the budget was switched on or off
   * between their creations
   */
  public boolean transferFrom(final OperationHeapLimit other) {
    if (tracker == null || other.tracker != tracker || parent != null || other.parent != null)
      return false;
    charged += other.charged;
    pending += other.pending;
    other.charged = 0L;
    other.pending = 0L;
    other.shared = null;
    return true;
  }

  /** Gives back everything the operation charged: its buffer is gone. Idempotent. */
  public void release() {
    release(charged);
  }

  /** The estimated bytes the operation holds charged. */
  public long getChargedBytes() {
    return charged;
  }

  /** Whether the bytes are charged at all: not without a context, nor while the budget is disabled. */
  public boolean isCharging() {
    return tracker != null;
  }

  /** The maximum number of elements, or a non-positive number when there is no limit. */
  public long getMaxElements() {
    return maxElements;
  }

  /** The number of large containers the operation remembers, which it keeps reachable until their last holder goes or it is released. */
  int sharedContainers() {
    return shared == null ? 0 : shared.containers();
  }

  private HeapEstimator.Shared shared() {
    if (shared == null)
      shared = new HeapEstimator.Shared();
    return shared;
  }

  private long estimate(final Object element) {
    if (eachElement || estimatedElements < EXACT_SAMPLES || ++sampleCountdown == SAMPLE_EVERY) {
      sampleCountdown = 0;
      final HeapEstimator.Shared counted = shared();
      final long sharedBefore = counted.sharedSampleBytes();
      final long bytes = counted.addSample(element) + HeapEstimator.REFERENCE_BYTES;
      // The average charged to the elements that are not estimated is what one element holds on its own: a container a
      // later element shares is charged once, to the element that met it first, and is no part of every other element's share.
      // A container no other element holds stays in it, as the elements not estimated hold containers of their own as well
      estimatedBytes += bytes - (counted.sharedSampleBytes() - sharedBefore);
      ++estimatedElements;
      return bytes;
    }
    return estimatedBytes / estimatedElements;
  }
}
