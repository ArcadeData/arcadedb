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
package com.arcadedb.function.coll;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.utility.LongRangeList;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Abstract base class for collection functions.
 * All collection functions share the "coll." namespace prefix.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public abstract class AbstractCollFunction implements StatelessFunction {
  protected static final String NAMESPACE = "coll";

  /**
   * Returns the simple name without namespace prefix.
   */
  protected abstract String getSimpleName();

  @Override
  public String getName() {
    return NAMESPACE + "." + getSimpleName();
  }

  /**
   * Resolves a {@code coll.*} argument declared as a LIST to a List, exactly as the Cypher list builtins
   * ({@code head()}, {@code tail()}, {@code reverse()}, {@code size()}) resolve theirs.
   * <p>
   * This delegates rather than deciding, because the two families answer the same question and had drifted apart on
   * every part of the answer (issue #6403). {@link CypherFunctionHelper#requireListArgument} accepts a Java array -
   * a numeric-array parameter is a Cypher LIST, which is what issue #4284 established and what this family never
   * got - and an {@code Iterable}/{@code Iterator}, and it raises a {@link CommandSemanticException} on a type
   * mismatch, which the HTTP layer reports as 400 Bad Request. The {@code CommandExecutionException} this used to
   * raise was reported as 500, so the same client mistake read as a server fault through {@code coll.sort(42)} and
   * as the caller's through {@code tail(42)} (issues #5476/#5477/#5222).
   *
   * @return the argument as a List, or {@code null} when the argument itself is {@code null}
   *
   * @throws CommandSemanticException when the argument is neither {@code null} nor a list
   */
  protected List<Object> asList(final Object arg) {
    return CypherFunctionHelper.requireListArgument(arg, getName());
  }

  /**
   * The argument as a lazily evaluated range, or {@code null} when it is anything else.
   * <p>
   * A range is an arithmetic progression that occupies constant heap however long it is, so the operations that can
   * answer from its shape alone must not walk it: materialising one reinstates the heap exhaustion the lazy range
   * removed (issue #6353, advisory GHSA-xmjm-8q85-g778). Asked here rather than at each call site so that the answer
   * to "is this a range?" is given once - {@link #asList} hands back the very same instance for a range, since a
   * {@code LongRangeList} is already a {@code List}.
   */
  protected static LongRangeList asRange(final Object arg) {
    return arg instanceof LongRangeList range ? range : null;
  }

  /**
   * Appends to {@code result} every element of {@code source} whose canonical form (see {@link DistinctNumericKey}) is
   * not in {@code seen} yet, so values equal under Cypher's {@code =} ({@code 1} and {@code 1.0}) collapse to the first
   * one met, exactly as {@code DISTINCT} does (issue #8561).
   */
  protected static void addDistinct(final Set<Object> seen, final List<Object> result, final List<Object> source) {
    for (final Object element : source)
      if (seen.add(DistinctNumericKey.canonicalize(element)))
        result.add(element);
  }

  /** The distinct elements of {@code source} under Cypher equality, in order of first occurrence. */
  protected static List<Object> distinctOf(final List<Object> source) {
    final List<Object> result = new ArrayList<>();
    addDistinct(new HashSet<>(), result, source);
    return result;
  }

  /** The canonical keys of the values of a list, null included, so 1 and 1.0 are one key as under Cypher's {@code =}. */
  protected static Set<Object> keysOf(final List<Object> source) {
    final Set<Object> keys = new HashSet<>();
    for (final Object element : source)
      keys.add(DistinctNumericKey.canonicalize(element));
    return keys;
  }

  /** How many times each canonical value appears in a list. */
  protected static Map<Object, Long> countsOf(final List<Object> source) {
    final Map<Object, Long> counts = new HashMap<>();
    for (final Object element : source)
      counts.merge(DistinctNumericKey.canonicalize(element), 1L, Long::sum);
    return counts;
  }

  /** For each distinct canonical value in order of first appearance: {first value seen, count}. */
  protected static Map<Object, Object[]> frequencyOf(final List<Object> source) {
    final Map<Object, Object[]> frequencies = new LinkedHashMap<>();
    for (final Object element : source) {
      final Object[] entry = frequencies.computeIfAbsent(DistinctNumericKey.canonicalize(element), key -> new Object[] { element, 0L });
      entry[1] = (Long) entry[1] + 1;
    }
    return frequencies;
  }

  /** The values of {@code first} each paired with the value of {@code second} at the same position, null past its end; empty when either is empty. */
  protected static List<Object> zip(final List<Object> first, final List<Object> second) {
    if (first.isEmpty() || second.isEmpty())
      return new ArrayList<>();
    final List<Object> result = new ArrayList<>(first.size());
    for (int i = 0; i < first.size(); i++) {
      final List<Object> pair = new ArrayList<>(2);
      pair.add(first.get(i));
      pair.add(i < second.size() ? second.get(i) : null);
      result.add(pair);
    }
    return result;
  }

  /** Whether a list that is already in ascending order holds the value, by binary search under the order {@code coll.sort} uses. */
  protected static boolean sortedContains(final List<Object> sorted, final Object value) {
    final int index = Collections.binarySearch(sorted, value, CypherFunctionHelper::cypherCompare);
    if (index < 0)
      return false;

    // the order ties values that are not equal (two nodes, two maps): the value is held only if it is one of the run of ties
    final Object wanted = DistinctNumericKey.canonicalize(value);
    for (int i = index; i >= 0 && CypherFunctionHelper.cypherCompare(sorted.get(i), value) == 0; i--)
      if (Objects.equals(DistinctNumericKey.canonicalize(sorted.get(i)), wanted))
        return true;
    for (int i = index + 1; i < sorted.size() && CypherFunctionHelper.cypherCompare(sorted.get(i), value) == 0; i++)
      if (Objects.equals(DistinctNumericKey.canonicalize(sorted.get(i)), wanted))
        return true;
    return false;
  }

  /** A whole-number argument; a null one is refused, as the INTEGER parameters of APOC's functions are. */
  protected long requireLong(final Object value, final String argumentName) {
    if (value == null)
      throw new CommandSemanticException(getName() + "(): the " + argumentName + " cannot be null");
    return CypherFunctionHelper.requireWholeNumberArgument(value, getName(), argumentName);
  }

  /** The numbers of a list; a null element is refused, as APOC does. */
  protected List<Number> numbers(final List<Object> list) {
    final List<Number> numbers = new ArrayList<>(list.size());
    for (final Object item : list)
      numbers.add(requireNumber(item));
    return numbers;
  }

  /** The number an element of a list is; a null element is refused, as APOC does. */
  protected Number requireNumber(final Object item) {
    if (item == null)
      throw new CommandSemanticException(getName() + "(): the list cannot hold null");
    return CypherFunctionHelper.requireNumberArgument(item, getName());
  }

  /** A whole double that a long holds exactly as the long, any other (NaN, infinite, fractional, or 2^63 and beyond) as the double. */
  protected static Object wholeOrDouble(final double value) {
    // -2^63 <= value < 2^63: the range where the cast to long is exact (2^63 itself saturates to Long.MAX_VALUE, which is another number)
    if (value >= -0x1p63 && value < 0x1p63 && value == (long) value)
      return (long) value;
    return value;
  }
}
