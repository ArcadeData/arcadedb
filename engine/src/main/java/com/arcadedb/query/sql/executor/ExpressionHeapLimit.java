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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.serializer.JsonEncodingBudget;
import com.arcadedb.utility.LongRangeList;

import java.lang.reflect.Array;
import java.time.temporal.Temporal;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * The limits on the values an expression builds inside one row: a concatenated string or list, the list of a comprehension, the
 * accumulator of a {@code reduce()}, the value of a LET, the text a function writes. They are the same two limits of
 * {@link OperationHeapLimit} - the element cap, and the query heap budget - plus {@link #MAX_TEXT_LENGTH} for a single text, which
 * applies when the budget is disabled too.
 * <p>
 * A value below {@link #SMALL_BYTES} and {@link #SMALL_ELEMENTS} is not accounted at all, so an ordinary expression pays a
 * comparison. The static methods are for one result, checked before it is built: its bytes are asked to the budget and given back.
 * An instance is for a value held while it grows: its bytes stay charged until {@link #release()}.
 * <p>
 * Not thread-safe: one instance belongs to one evaluation.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class ExpressionHeapLimit {
  /** The longest text an expression builds. Ten times what the padding functions answer at most. */
  public static final long MAX_TEXT_LENGTH = 100_000_000L;
  /** Texts and values below this many bytes are not accounted. */
  public static final long SMALL_BYTES     = 64 * 1024;
  /** Lists below this many elements are not accounted. */
  public static final int  SMALL_ELEMENTS  = 8192;

  // Past this a weight is not added up anymore: far above any heap, and far below the overflow of a long
  private static final long MAX_WEIGHT   = 1L << 50;
  private static final int  STRING_BYTES = 40;
  private static final int  VALUE_BYTES  = 16;
  private static final int  LIST_BYTES   = 40;
  private static final int  ENTRY_BYTES  = HeapEstimator.HASH_ENTRY_BYTES;
  // Strings and containers from this size on are remembered, so that the elements that share one are charged for it once
  private static final int  SHARED_SIZE  = 1024;
  // From this depth every container is remembered, so that a walk of nested values that share their parts stays linear
  private static final int  SHARED_DEPTH = 3;
  // A literal of this many values at most, each a scalar or a list or map of a few scalars, is not accounted: it takes about as much as
  // SMALL_BYTES at most
  private static final int  MAX_LIGHT_VALUES   = 64;
  private static final int  MAX_LIGHT_ELEMENTS = 16;
  private static final int  MAX_LIGHT_LENGTH   = 1024;
  private static final int  MAX_LIGHT_NESTED   = 64;
  // Deeper than this a value is estimated rather than walked
  private static final int  MAX_DEPTH    = 512;

  private final CommandContext     context;
  private final String             operation;
  private       OperationHeapLimit limit;
  private       long               weight;
  // The large or deeply nested parts met already, so that what holds one several times is charged for it once
  private       IdentityHashMap<Object, Boolean> seen;
  // The value hold() was given last, and its weight
  private       Object held;
  private       long   heldWeight;
  // The large parts the values of a literal hold, and the sizes the query measured already: set for a literal only
  private       HeapEstimator.Shared literalParts;
  private       MeasuredSizes        measuredSizes;
  // How many values of the literal are in its weight, and what the slot or the entry of each takes
  private       int                  literalValues;
  private       int                  slotBytes;
  // The weight of the literal when its values were counted from the first one last
  private       long                 countedWeight;
  // The list, map or document being built, by which thread, and the tracker of the query
  private       Object               literal;
  private       Thread               owner;
  private       QueryHeapTracker     tracker;
  // What the literals around this one hold too, as the last recount found
  private       long                 sharedWithOuter;
  private       boolean              charging;
  // The depth from which every container is remembered in the walk running now
  private       int    sharedDepth = SHARED_DEPTH;

  private ExpressionHeapLimit(final CommandContext context, final String operation) {
    this.context = context;
    this.operation = operation;
  }

  public static ExpressionHeapLimit of(final CommandContext context, final String operation) {
    return new ExpressionHeapLimit(context, operation);
  }

  // ---------------------------------------------------------------------------------------------------------------------------------
  // ONE RESULT, CHECKED BEFORE IT IS BUILT

  /** Refuses a text of {@code length} characters that is too long, or that the query heap budget has no room for. */
  public static void checkText(final CommandContext context, final String operation, final long length) {
    if (length < SMALL_BYTES)
      return;
    if (length > MAX_TEXT_LENGTH)
      throw new HeapLimitExceededException(
          "The text built by " + operation + " would be longer than " + MAX_TEXT_LENGTH + " characters");
    reserve(context, operation, 0L, length);
  }

  /** Refuses a list of {@code elements} elements past the element cap, or that the query heap budget has no room for. */
  public static void checkElements(final CommandContext context, final String operation, final long elements) {
    if (elements < SMALL_ELEMENTS)
      return;
    reserve(context, operation, elements, elements * HeapEstimator.REFERENCE_BYTES);
  }

  private static void reserve(final CommandContext context, final String operation, final long elements, final long bytes) {
    final OperationHeapLimit limit = OperationHeapLimit.of(context, operation);
    limit.check(elements);
    try {
      limit.charge(bytes);
    } finally {
      limit.release();
    }
  }

  /**
   * The characters printing or serializing {@code value} takes, about: a part it holds more than once counts every time, as it is
   * written every time. The walk stops past {@link #MAX_TEXT_LENGTH}, and answers to the deadline of the command.
   */
  public static long textLength(final CommandContext context, final Object value) {
    if (value instanceof String string)
      return string.length();
    if (value instanceof Collection<?> || value instanceof Map<?, ?> || value instanceof Object[]
        || value instanceof Result)
      return textLength(value, 0, 0L, WorkGuard.forCommandDeadline(context), new int[1]);
    return scalarTextLength(value);
  }

  private static long textLength(final Object value, final int depth, long total, final WorkGuard guard, final int[] walked) {
    if (total > MAX_TEXT_LENGTH || depth > MAX_DEPTH)
      return total;
    guard.checkPeriodically(walked[0]++);
    if (value instanceof String string)
      return total + string.length() + 2;
    if (value instanceof LongRangeList range)
      return total + 8L * range.size();
    if (value instanceof Collection<?> collection) {
      total += 2;
      for (final Object element : collection) {
        total = textLength(element, depth + 1, total + 1, guard, walked);
        if (total > MAX_TEXT_LENGTH)
          break;
      }
      return total;
    }
    if (value instanceof Object[] array) {
      total += 2;
      for (final Object element : array) {
        total = textLength(element, depth + 1, total + 1, guard, walked);
        if (total > MAX_TEXT_LENGTH)
          break;
      }
      return total;
    }
    if (value instanceof Map<?, ?> map) {
      total += 2;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        total = textLength(entry.getKey(), depth + 1, total + 2, guard, walked);
        total = textLength(entry.getValue(), depth + 1, total, guard, walked);
        if (total > MAX_TEXT_LENGTH)
          break;
      }
      return total;
    }
    if (value instanceof Result result && !result.isElement()) {
      total += 2;
      for (final String property : result.getPropertyNames()) {
        total = textLength(result.<Object>getProperty(property), depth + 1, total + property.length() + 4, guard, walked);
        if (total > MAX_TEXT_LENGTH)
          break;
      }
      return total;
    }
    return total + scalarTextLength(value);
  }

  private static long scalarTextLength(final Object value) {
    if (value instanceof byte[] bytes)
      return 5L * bytes.length;
    if (value != null && value.getClass().isArray())
      return 12L * Array.getLength(value);
    // A number, a boolean, a link, a date
    return 8L;
  }

  // ---------------------------------------------------------------------------------------------------------------------------------
  // A VALUE HELD WHILE IT GROWS

  /**
   * Accounts one more element of the list being built, which now holds {@code size} elements. A large string or container the
   * elements share is counted once.
   */
  public void add(final int size, final Object element) {
    if (size >= SMALL_ELEMENTS)
      checkSize(size);
    weight = saturated(weight + HeapEstimator.REFERENCE_BYTES + weigh(element, 0));
    charge(weight);
  }

  /**
   * Accounts one more value of the list or map literal being built, with everything the value holds, until {@link #release()}: the
   * texts and lists of the values evaluated before are in memory while the next ones are built. A literal is evaluated for every row,
   * so one of a few numbers and short texts is not accounted at all, and a large list that several values or rows hold is walked once.
   *
   * @param limit   what this method answered for the previous value of the literal, null for the first one
   * @param values  how many values the literal has
   * @param literal the list, map or document being built, which holds {@code value} already
   *
   * @return what the literal holds charged, to be released when it is complete, or null as long as nothing had to be accounted
   */
  public static ExpressionHeapLimit addToLiteral(final ExpressionHeapLimit limit, final CommandContext context, final String operation,
      final int values, final Object literal, final Object value) {
    if (limit != null) {
      limit.addValue(value);
      limit.chargeLiteral();
      return limit;
    }
    if (values <= MAX_LIGHT_VALUES && isLight(value) || context == null || !QueryHeapBudget.isEnabled())
      return null;
    final QueryHeapTracker tracker = context.getQueryHeapTracker();
    if (tracker == null)
      return null;
    final ExpressionHeapLimit first = new ExpressionHeapLimit(context, operation);
    first.literal = literal;
    first.owner = Thread.currentThread();
    first.tracker = tracker;
    first.measuredSizes = tracker.measuredSizes();
    // The small values before this one count from now on
    first.addValues(first.measuredSizes);
    tracker.literalStarted(first);
    try {
      first.chargeLiteral();
    } catch (final RuntimeException e) {
      first.release();
      throw e;
    }
    return first;
  }

  private void addValue(final Object value) {
    weight = saturated(weight + slotBytes + literalParts.add(value));
    ++literalValues;
  }

  /** Counts the values the literal holds now, and nothing else. */
  private void addValues(final MeasuredSizes sizes) {
    literalParts = new HeapEstimator.Shared(sizes, true);
    literalValues = 0;
    sharedWithOuter = 0L;
    final boolean list = literal instanceof List<?>;
    slotBytes = list ? HeapEstimator.REFERENCE_BYTES : HeapEstimator.HASH_ENTRY_BYTES;
    weight = list ? LIST_BYTES : HeapEstimator.MAP_BYTES;
    for (final Object value : valuesOfLiteral())
      addValue(value);
    countedWeight = weight;
  }

  private Collection<?> valuesOfLiteral() {
    if (literal instanceof List<?> list)
      return list;
    return (literal instanceof Document document ? document.propertiesAsMap() : (Map<?, ?>) literal).values();
  }

  private static int sizeOfLiteral(final Object literal) {
    if (literal instanceof List<?> list)
      return list.size();
    return literal instanceof Document document ? document.getPropertyNames().size() : ((Map<?, ?>) literal).size();
  }

  private void chargeLiteral() {
    if (weight - countedWeight >= Math.max(SMALL_BYTES, countedWeight / 16) && literalValues > sizeOfLiteral(literal))
      // Values took the place of others under the same key: the ones that went are not held anymore. Counted again only when enough was
      // added since the last time, so that a literal of many such keys is not walked for each of them
      addValues(measuredSizes);
    charging = true;
    try {
      charge(weight - sharedWithOuter);
    } catch (final HeapLimitExceededException | QueryHeapBudgetExceededException e) {
      charging = false;
      tracker.recountLiterals();
      charge(weight - sharedWithOuter);
    } finally {
      charging = false;
    }
  }

  /**
   * Counts again what the literals a thread is building hold, now that the budget has no room for more, and gives back what was charged
   * for more than that: a value that took the place of another under the same key, a part of a list whose size was known that another
   * value holds too, or a value a literal and the one around it both hold.
   *
   * @param literals the literals in the order they were started, each inside the one before it when they belong to the same thread
   *
   * @return whether something was given back
   */
  @SuppressWarnings("PMD.CompareObjectsWithEquals") // identity on purpose: a literal belongs to the thread that builds it
  static boolean recount(final List<ExpressionHeapLimit> literals) {
    final Thread thread = Thread.currentThread();
    for (final ExpressionHeapLimit literal : literals)
      if (literal.owner == thread && literal.charging)
        // It is being charged right now, and asks for this itself when it is refused
        return false;

    boolean released = false;
    HeapEstimator.Shared outer = null;
    for (final ExpressionHeapLimit literal : literals) {
      if (literal.owner != thread)
        continue;
      literal.addValues(null);
      if (outer == null)
        outer = new HeapEstimator.Shared(null, true);
      final long beside = literal.weighBeside(outer);
      literal.sharedWithOuter = Math.max(0L, literal.weight - beside);
      final long charged = literal.limit == null ? 0L : literal.limit.getChargedBytes();
      if (charged > beside) {
        literal.limit.release(charged - beside);
        released = true;
      }
    }
    return released;
  }

  /** What the literal takes beside what {@code outer} counted already, which counts it from now on. */
  private long weighBeside(final HeapEstimator.Shared outer) {
    long bytes = literal instanceof List<?> ? LIST_BYTES : HeapEstimator.MAP_BYTES;
    for (final Object value : valuesOfLiteral())
      bytes = saturated(bytes + slotBytes + outer.add(value));
    return bytes;
  }

  /** The list the elements were added to is complete: its size is known, for a literal or a sort that holds it. */
  public void completeList(final List<?> list) {
    if (list.size() < MeasuredSizes.MIN_ELEMENTS || context == null || !QueryHeapBudget.isEnabled())
      return;
    final QueryHeapTracker tracker = context.getQueryHeapTracker();
    if (tracker != null)
      tracker.measuredSizes().put(list, list.size(), weight + LIST_BYTES);
  }

  /**
   * The literal is complete: its size is remembered when finding it out took a long walk, for the literal of the next row, or the next
   * step of a {@code reduce()}, that holds it.
   */
  public void completeLiteral(final Object literal) {
    final int size = sizeOfLiteral(literal);
    if (size == literalValues && literalParts.walkedElements() >= MeasuredSizes.MIN_ELEMENTS)
      measuredSizes.put(literal, size, weight);
  }

  /** Whether a value is too small to be accounted: a scalar, a short text, or a few of them in a list or map. */
  static boolean isLight(final Object value) {
    if (isLightScalar(value, MAX_LIGHT_LENGTH))
      return true;
    if (value instanceof List<?> list) {
      if (list.size() > MAX_LIGHT_ELEMENTS)
        return false;
      for (final Object element : list)
        if (!isLightScalar(element, MAX_LIGHT_NESTED))
          return false;
      return true;
    }
    if (value instanceof Map<?, ?> map) {
      if (map.size() > MAX_LIGHT_ELEMENTS)
        return false;
      for (final Map.Entry<?, ?> entry : map.entrySet())
        if (!isLightScalar(entry.getKey(), MAX_LIGHT_NESTED) || !isLightScalar(entry.getValue(), MAX_LIGHT_NESTED))
          return false;
      return true;
    }
    return false;
  }

  private static boolean isLightScalar(final Object value, final int maxLength) {
    if (value instanceof String string)
      return string.length() < maxLength;
    return value == null || value instanceof Number || value instanceof Boolean || value instanceof Identifiable
        || value instanceof Temporal;
  }

  /**
   * Accounts the value that takes the place of the one held before: the accumulator of a {@code reduce()}. A list that grew from
   * the previous one is charged for what changed only.
   */
  // Identity on purpose: the very same object is what was weighed already
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  public void hold(final Object value) {
    if (value == held)
      return;
    // Each value is walked on its own, and whatever it holds more than once is in memory once
    seen = null;
    sharedDepth = 0;
    final long next;
    if (value instanceof String string)
      next = STRING_BYTES + string.length();
    else if (value instanceof List<?> list && !(value instanceof LongRangeList)) {
      if (list.size() >= SMALL_ELEMENTS)
        checkSize(list.size());
      next = held instanceof List<?> previous && !(held instanceof LongRangeList) ?
          weighChange(previous, list) :
          weigh(value, 0);
    } else if (value instanceof Collection<?> || value instanceof Map<?, ?> || value instanceof Object[])
      next = weigh(value, 0);
    else
      next = 0L;
    held = value;
    heldWeight = next;
    charge(next);
  }

  // Identity on purpose: the very same object is what was weighed already
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private long weighChange(final List<?> previous, final List<?> next) {
    final int previousSize = previous.size();
    final int size = next.size();
    final int common = Math.min(previousSize, size);
    int head = 0;
    while (head < common && previous.get(head) == next.get(head))
      ++head;
    int tail = 0;
    while (tail < common - head && previous.get(previousSize - 1 - tail) == next.get(size - 1 - tail))
      ++tail;

    if ((head + tail) * 2L <= size)
      // Another list rather than the previous one with a few elements more: it often holds the previous one, whose weight is known
      return weigh(next, 0);

    long result = heldWeight + (long) HeapEstimator.REFERENCE_BYTES * (size - previousSize);
    for (int i = head; i < previousSize - tail; i++)
      result -= weigh(previous.get(i), 1);
    seen = null;
    for (int i = head; i < size - tail; i++)
      result = saturated(result + weigh(next.get(i), 1));
    return Math.max(0L, result);
  }

  /** Gives back everything charged: the value was handed to whatever evaluated the expression. */
  public void release() {
    if (tracker != null)
      tracker.literalEnded(this);
    if (limit != null)
      limit.release();
  }

  private void checkSize(final long size) {
    final OperationHeapLimit current = limit();
    current.check(size, this::release);
  }

  private void charge(final long target) {
    if (limit == null) {
      if (target < SMALL_BYTES)
        return;
      limit();
    }
    final long charged = limit.getChargedBytes();
    if (target > charged)
      limit.charge(target - charged);
    else if (charged - target >= SMALL_BYTES)
      limit.release(charged - target);
  }

  private OperationHeapLimit limit() {
    if (limit == null)
      limit = OperationHeapLimit.of(context, operation);
    return limit;
  }

  /** The bytes of {@code value} and of everything it holds, about: a large part it holds more than once counts once. */
  public static long weigh(final Object value) {
    return new ExpressionHeapLimit(null, "expression").weigh(value, 0);
  }

  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private long weigh(final Object value, final int depth) {
    if (value == null)
      return 0L;
    if (value instanceof String string) {
      if (string.length() >= SHARED_SIZE && !firstSight(string))
        return 0L;
      return STRING_BYTES + string.length();
    }
    if (value instanceof Number || value instanceof Boolean)
      return VALUE_BYTES;
    // The value held before is what it weighed then: it is not walked again
    if (value == held)
      return firstSight(value) ? heldWeight : 0L;
    if (value instanceof LongRangeList)
      return LIST_BYTES;

    final int size;
    if (value instanceof Collection<?> collection)
      size = collection.size();
    else if (value instanceof Map<?, ?> map)
      size = map.size();
    else if (value instanceof Object[] array)
      size = array.length;
    else
      return HeapEstimator.estimate(value);

    if (depth >= MAX_DEPTH)
      return HeapEstimator.estimate(value);
    if ((size >= SHARED_SIZE || depth >= sharedDepth) && !firstSight(value))
      return 0L;

    long bytes = LIST_BYTES + (long) HeapEstimator.REFERENCE_BYTES * size;
    if (value instanceof Map<?, ?> map) {
      for (final Map.Entry<?, ?> entry : map.entrySet())
        bytes = saturated(bytes + ENTRY_BYTES + weigh(entry.getKey(), depth + 1) + weigh(entry.getValue(), depth + 1));
    } else if (value instanceof Object[] array) {
      for (final Object element : array)
        bytes = saturated(bytes + weigh(element, depth + 1));
    } else {
      for (final Object element : (Collection<?>) value)
        bytes = saturated(bytes + weigh(element, depth + 1));
    }
    return bytes;
  }

  private boolean firstSight(final Object value) {
    if (seen == null)
      seen = new IdentityHashMap<>();
    return seen.put(value, Boolean.TRUE) == null;
  }

  private static long saturated(final long bytes) {
    return Math.min(bytes, MAX_WEIGHT);
  }

  /**
   * The check of a text that is written piece by piece, asked every time it doubles.
   */
  public static final class TextGrowth {
    private final CommandContext context;
    private final String         operation;
    private       long           next = SMALL_BYTES;

    public TextGrowth(final CommandContext context, final String operation) {
      this.context = context;
      this.operation = operation;
    }

    /** @param length the length the text has, or is about to reach */
    public void check(final long length) {
      if (length < next)
        return;
      checkText(context, operation, length);
      next = Math.min(length * 2, MAX_TEXT_LENGTH + 1);
    }

    /** The text has {@code length} characters, and {@code appended} is about to be added to it as a JSON string, its line separators as they are. */
    public void checkJsonText(final long length, final String appended) {
      // A character takes six at most: a text too short to matter whatever it holds is not looked at
      if (length + 6L * appended.length() + 2 >= next)
        check(length + JsonEncodingBudget.writtenLength(appended, false) + 2);
    }
  }
}
