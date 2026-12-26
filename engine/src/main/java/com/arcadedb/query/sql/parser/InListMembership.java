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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Type;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A membership test over an {@code IN} right-hand side that is constant for the whole command execution -
 * a literal list or a bound parameter - built once and then probed per row instead of being rebuilt and
 * linearly rescanned for every row.
 * <p>
 * The row-at-a-time evaluator is the only path a negated {@code IN} can take: a {@code NOT IN} has no
 * complement cursor in {@link com.arcadedb.query.sql.executor.FetchFromIndexStep}, so
 * {@link InCondition#isIndexAware} declines the index for it (#6796) and the whole type is scanned with the
 * condition as a residual filter. Without this class that filter costs {@code rows * listSize} - and it is
 * worse than it looks, because {@code rightMathExpression.execute()} rebuilds the entire N-item list from the
 * parse tree once per row before the linear scan even starts. Measured on 20,000 rows: 2,000 literal values
 * took ~1s, scaling linearly in both factors, which puts the reported shape (a 15,000-value {@code NOT IN}
 * over a 36M-row type) in the hours.
 * <p>
 * The fast path is deliberately narrow, because {@link com.arcadedb.query.sql.executor.QueryOperatorEquals}
 * equality is not hash-compatible in general: it coerces across types (a {@code String} equals a
 * {@code Number} whose text matches, a {@code String} equals a {@code RID} it spells) and unwraps
 * single-property {@code Result}s. So a hash set is built only for a list whose every element is a
 * {@code String}, or whose every element is a {@code Number} ({@code null} elements are allowed in either
 * case and recorded separately, since they make a miss UNKNOWN rather than FALSE). It is then consulted only
 * for a left value of that same kind. Anything else - a mixed list, a {@code RID}, a date, a left value of
 * the other kind - falls back to {@link InCondition#evaluateExpressionThreeValued}, which is the exact
 * pre-existing semantics; the fallback is the definition, the hash set is an accelerator for the two shapes
 * that cover essentially every real {@code IN} list.
 * <p>
 * Two deliberate, strictly-more-correct divergences from the linear path remain inside the fast path, both
 * beyond any value a query realistically carries:
 * <ul>
 * <li>numbers are keyed as exact {@link BigDecimal}, where the linear path widens both sides to a common type
 * first ({@code Type.castComparableNumber}) and so reports the {@code long} {@code 9007199254740993} as equal
 * to the {@code double} {@code 9007199254740992.0}; past 2^53 the exact answer is the right one.</li>
 * <li>strings are keyed by {@link String#equals}, where the linear path compares their UTF-8 encodings, which
 * differ only for two distinct unpaired surrogates - both encode to the same replacement byte.</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class InListMembership {
  private static final int KIND_NONE   = 0;
  private static final int KIND_STRING = 1;
  private static final int KIND_NUMBER = 2;

  /** The item memos of a right-hand value with no string to convert. */
  private static final ConstantOperandConversion[] NO_CONVERSIONS = new ConstantOperandConversion[0];

  /** The right-hand value exactly as evaluated, and the authority whenever the fast path declines. */
  private final Object      rightValue;
  /** Normalized keys of every non-null element, or {@code null} when no fast path applies. */
  private final Set<Object> keys;
  private final int         kind;
  private final boolean     containsNull;
  /** False when the left side is a record property, which is never converted to the item type; fixed for the whole execution. */
  private final boolean     convertOperand;
  /** The database the execution runs in, which reads a string item compared with a date (issue #14885); null without one. */
  private final Database    database;
  /**
   * The finite Doubles of the list narrowed to float, and its finite Floats: a FLOAT also equals the double that
   * narrows to it ({@code Type.numbersEqual}, issue #8882), a relation the decimal keys cannot hold, so a Float probe
   * checks the first set and a Double probe the second. {@code null} when the list has no Double / no Float.
   */
  private final float[]    narrowedDoubles;
  private final float[]    floats;
  /**
   * The memo of each item that is a string, at the item's position in the list (or of the right-hand value itself when it is a
   * string), which converts it once for the execution rather than once per row when a left value of another class is compared
   * with it: a datetime against a list of date strings (issue #12713). Built for the first such left value.
   */
  private volatile ConstantOperandConversion[] itemConversions;

  private InListMembership(final Object rightValue, final Set<Object> keys, final int kind, final boolean containsNull,
      final boolean convertOperand, final Database database) {
    this(rightValue, keys, kind, containsNull, null, null, convertOperand, database);
  }

  private InListMembership(final Object rightValue, final Set<Object> keys, final int kind, final boolean containsNull,
      final float[] narrowedDoubles, final float[] floats, final boolean convertOperand, final Database database) {
    this.convertOperand = convertOperand;
    this.database = database;
    this.narrowedDoubles = narrowedDoubles;
    this.floats = floats;
    this.rightValue = rightValue;
    this.keys = keys;
    this.kind = kind;
    this.containsNull = containsNull;
  }

  /**
   * Builds the probe for an already-evaluated right-hand value. Never returns {@code null}: a value no fast
   * path can index still produces a probe that delegates every test to the linear evaluator, so callers have
   * one shape to handle and the memo entry is written once either way.
   */
  public static InListMembership build(final Object rightValue) {
    return build(rightValue, true, null);
  }

  /**
   * @param convertOperand false when the left side is a record property, which is never converted to the item type
   * @param database       the database the execution runs in, or null
   */
  public static InListMembership build(final Object rightValue, final boolean convertOperand, final Database database) {
    if (!(rightValue instanceof Collection) && (rightValue == null || !rightValue.getClass().isArray()))
      // Only the two re-readable shapes a constant list ever takes. A scalar right-hand side degrades to an
      // equality test anyway; a ResultSet or a bare Iterable is a one-shot cursor that indexing here would
      // consume out from under the linear evaluator; a Map's membership semantics are the evaluator's to define.
      return new InListMembership(rightValue, null, KIND_NONE, false, convertOperand, database);

    final KeyCollector collector = new KeyCollector(new HashSet<>());
    for (final Object item : MultiValue.getMultiValueIterable(rightValue, false))
      if (!collector.add(item))
        return new InListMembership(rightValue, null, KIND_NONE, false, convertOperand, database);

    if (collector.kind == KIND_NONE)
      // Empty, or nulls only: cheap either way, and the linear evaluator already answers both exactly.
      return new InListMembership(rightValue, null, KIND_NONE, collector.containsNull, convertOperand, database);

    return collector.toMembership(rightValue, convertOperand, database);
  }

  /**
   * The probe for the rows of a sub-query hoisted into a LET: every row a single-column result and the column a string or a number
   * (a null column is a null element). A row's value is read through {@link InCondition#singleRowValue}, the definition the scan
   * applies to a sub-query row, so the two cannot disagree on which rows stand for one value. The probe answers like
   * {@link InCondition#evaluateExpressionThreeValued} over the rows wherever it takes the fast path, and hands every other left
   * value to that evaluator with the rows themselves.
   *
   * @return the probe, or {@code null} when the rows hold anything else (records, several columns, lists, mixed kinds), which only the
   * scan reads exactly
   */
  public static InListMembership buildFromRows(final List<?> rows, final boolean convertOperand, final Database database) {
    final KeyCollector collector = new KeyCollector(HashSet.newHashSet(rows.size()));
    for (final Object item : rows) {
      if (!(item instanceof Result row))
        return null;
      final Object value = InCondition.singleRowValue(row);
      if (value == InCondition.NOT_A_SINGLE_VALUE_ROW || !collector.add(value))
        return null;
    }

    if (collector.kind == KIND_NONE)
      return null;
    return collector.toMembership(rows, convertOperand, database);
  }

  /** The keys of a list's items, gathered one item at a time; {@link #add} declines the first item no key can stand for. */
  private static final class KeyCollector {
    private final Set<Object> keys;
    private int               kind = KIND_NONE;
    private boolean           containsNull;
    private Set<Float>        narrowedDoubles;
    private Set<Float>        floats;

    private KeyCollector(final Set<Object> keys) {
      this.keys = keys;
    }

    /** @return false when the item has no key: no fast path applies to the list */
    private boolean add(final Object item) {
      if (item == null) {
        containsNull = true;
        return true;
      }

      final int itemKind = kindOf(item);
      if (itemKind == KIND_NONE || (kind != KIND_NONE && kind != itemKind))
        // Unsupported element type, or a list mixing strings and numbers: the coercions between the two
        // kinds are the ones a hash set cannot reproduce, so decline rather than get them subtly wrong.
        return false;

      final Object key = keyOf(item, itemKind);
      if (key == null)
        return false;

      kind = itemKind;
      keys.add(key);
      if (item instanceof Float f && Float.isFinite(f)) {
        if (floats == null)
          floats = new HashSet<>();
        floats.add(f + 0.0f); // + 0.0f: -0.0f is 0.0f (issue #8920), and Arrays.binarySearch orders them apart
      } else if (item instanceof Double d && Double.isFinite(d)) {
        if (narrowedDoubles == null)
          narrowedDoubles = new HashSet<>();
        narrowedDoubles.add((float) (double) d + 0.0f);
      }
      return true;
    }

    private InListMembership toMembership(final Object rightValue, final boolean convertOperand, final Database database) {
      return new InListMembership(rightValue, keys, kind, containsNull, sortedFloats(narrowedDoubles), sortedFloats(floats),
          convertOperand, database);
    }
  }

  /**
   * SQL three-valued membership test of {@code left} against this right-hand side, with the same contract as
   * {@link InCondition#evaluateExpressionThreeValued}.
   */
  public Boolean evaluate(final Object left) {
    final Boolean held = holds(left);
    if (held != null)
      return held || !containsNull ? held : null;
    return InCondition.evaluateExpressionThreeValued(left, rightValue, convertOperand,
        left == null || left instanceof String ? null : itemConversions(), database);
  }

  /**
   * Whether a non-null element of the list equals {@code value} under {@code =}, answered from the keys, or {@code null} when the
   * keys cannot tell (no fast path for this list, a null value, a value of the other kind) and only a scan of the list can. The
   * null elements are not consulted: what a miss means is the caller's to decide ({@code IN} is three-valued, {@code CONTAINS} is
   * not).
   */
  Boolean holds(final Object value) {
    if (keys != null && value != null) {
      final int valueKind = kindOf(value);
      if (valueKind == kind) {
        final Object key = keyOf(value, valueKind);
        if (key != null)
          return keys.contains(key) || narrowsToAnItem(value);
      }
    }
    return null;
  }

  private ConstantOperandConversion[] itemConversions() {
    ConstantOperandConversion[] conversions = itemConversions;
    if (conversions == null) {
      // A benign race: two threads may build two arrays, and either one serves the rows that follow
      conversions = conversionsOf(rightValue);
      itemConversions = conversions;
    }
    return conversions;
  }

  /**
   * A memo for each item of {@code rightValue} that is a string, by position, or for {@code rightValue} itself when it is one. A set
   * has none: it is probed by hash, and only a searched value is ever converted to one of its items.
   */
  private static ConstantOperandConversion[] conversionsOf(final Object rightValue) {
    if (rightValue instanceof String)
      return new ConstantOperandConversion[] { new ConstantOperandConversion() };
    if (rightValue instanceof Set || !(rightValue instanceof Collection || MultiValue.isSequenceArray(rightValue)))
      return NO_CONVERSIONS;

    final ConstantOperandConversion[] conversions = new ConstantOperandConversion[MultiValue.getSize(rightValue)];
    boolean anyString = false;
    int index = 0;
    for (final Object item : MultiValue.getMultiValueIterable(rightValue, false)) {
      if (index == conversions.length)
        break;
      if (item instanceof String) {
        conversions[index] = new ConstantOperandConversion();
        anyString = true;
      }
      ++index;
    }
    return anyString ? conversions : NO_CONVERSIONS;
  }

  /** How many conversions the memos of the items made. Surfaced for tests. */
  int conversions() {
    final ConstantOperandConversion[] conversions = itemConversions;
    int total = 0;
    if (conversions != null)
      for (final ConstantOperandConversion conversion : conversions)
        if (conversion != null)
          total += conversion.conversions();
    return total;
  }

  private static float[] sortedFloats(final Set<Float> set) {
    if (set == null)
      return null;
    final float[] sorted = new float[set.size()];
    int i = 0;
    for (final Float f : set)
      sorted[i++] = f;
    Arrays.sort(sorted);
    return sorted;
  }

  private boolean narrowsToAnItem(final Object left) {
    if (left instanceof Float f)
      return narrowedDoubles != null && Float.isFinite(f) && Arrays.binarySearch(narrowedDoubles, f + 0.0f) >= 0;
    if (left instanceof Double d)
      return floats != null && Double.isFinite(d) && Arrays.binarySearch(floats, (float) (double) d + 0.0f) >= 0;
    return false;
  }

  /** The right-hand value this probe was built from, so the caller can apply the "right is null is UNKNOWN" rule. */
  public Object getRightValue() {
    return rightValue;
  }

  /**
   * The kinds a hash key exists for. {@link BigDecimal} and {@link BigInteger} are deliberately excluded, and
   * so is any other {@link Number} implementation: the linear path compares two numbers by widening both to a
   * common type first, and {@code BigDecimal.equals} is scale-sensitive, so it reports {@code 5.5d} as NOT
   * equal to {@code new BigDecimal("5.50")} while any canonical key must call them the same number. That
   * relation is not even transitive, so no key can reproduce it - the only honest answer is to decline the
   * list entirely and let the linear evaluator keep its own semantics.
   */
  private static int kindOf(final Object value) {
    if (value instanceof String)
      return KIND_STRING;
    if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long
        || value instanceof Float || value instanceof Double)
      return KIND_NUMBER;
    return KIND_NONE;
  }

  private static Object keyOf(final Object value, final int kind) {
    if (kind == KIND_STRING)
      return value;

    final Number number = (Number) value;
    if (number instanceof Double || number instanceof Float) {
      // A Float is widened through its decimal form, the same way Type.castComparableNumber does it for the linear
      // path this fast path has to agree with. .doubleValue() would reproduce the single precision rounding error, so
      // a FLOAT property holding 0.05 keyed as 0.05000000074505806 and `IN [0.05]` missed it (issue #7609).
      final double d = number instanceof Float float1 ? Type.widenFloat(float1) : number.doubleValue();
      if (Double.isNaN(d) || Double.isInfinite(d))
        // Not representable as a BigDecimal at all; the linear path answers these from Double.equals.
        return null;
      return BigDecimal.valueOf(d).stripTrailingZeros();
    }
    // stripTrailingZeros() on this branch too, or the integral 100 and the double 100.0 - which the linear
    // path reports equal, having widened both to double - would land on BigDecimals differing only in scale.
    return BigDecimal.valueOf(number.longValue()).stripTrailingZeros();
  }
}
