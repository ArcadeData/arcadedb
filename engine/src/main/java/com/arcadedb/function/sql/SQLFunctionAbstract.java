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
package com.arcadedb.function.sql;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.SQLFunction;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.NumberUtils;

import java.util.List;
import java.util.Map;

/**
 * Abstract class to extend to build Custom SQL Functions.
 * <p>
 * Extends the unified function system via {@link SQLFunction} which implements
 * {@link com.arcadedb.function.RecordFunction}.
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public abstract class SQLFunctionAbstract implements SQLFunction {
  protected final String name;

  public SQLFunctionAbstract(final String name) {
    this.name = name;
  }

  @Override
  public String getName() {
    return name;
  }

  /**
   * Returns the minimum number of arguments required.
   * Subclasses should override this to specify their requirements.
   *
   * @return minimum argument count (default: 0)
   */
  @Override
  public int getMinArgs() {
    return 0;
  }

  /**
   * Returns the maximum number of arguments allowed.
   * Subclasses should override this to specify their requirements.
   *
   * @return maximum argument count (default: Integer.MAX_VALUE)
   */
  @Override
  public int getMaxArgs() {
    return Integer.MAX_VALUE;
  }

  /**
   * Returns a description of the function for documentation.
   * Subclasses should override this to provide meaningful documentation.
   *
   * @return function description (default: the syntax)
   */
  @Override
  public String getDescription() {
    return getSyntax();
  }

  @Override
  public String toString() {
    return getSyntax();
  }

  @Override
  public SQLFunction config(final Object[] iConfiguredParameters) {
    return this;
  }

  /**
   * Validates a value a numeric function is about to accumulate: {@code null} passes through (nulls are skipped,
   * matching the documented aggregation behavior), a {@link Number} passes through unchanged, and anything else
   * (STRING, BOOLEAN, a collection, a record, ...) is a client-facing type error naming the function and the type
   * it got.
   * <p>
   * Issue #5799 introduced this for {@code sum()} so a non-numeric element stopped being silently dropped - which
   * left the accumulator unchanged and made an all-invalid input indistinguishable from an all-null one. Issue
   * #6390 pulled it up here because every sibling still did a raw {@code (Number)} cast and answered a
   * ClassCastException (HTTP 500) where {@code sum()} answered a typed error (HTTP 400).
   *
   * @param value the value to validate
   *
   * @return the value as a {@link Number}, or {@code null}
   *
   * @throws TypeMismatchException if the value is neither null nor a number: a client error, reported as Neo4j's TypeError, the code of
   *                                a value of the wrong type found while the query runs (issue #13892)
   */
  protected Number requireNumericOrNull(final Object value) {
    if (value == null || value instanceof Number)
      return (Number) value;
    throw new TypeMismatchException(
        getName() + "() requires numeric input, but received a value of type " + value.getClass().getSimpleName());
  }

  /**
   * Orders two values the way {@code max()} / {@code min()} need them ordered, answering a typed argument error when
   * they are not mutually comparable instead of the ClassCastException the raw {@code ((Comparable) a).compareTo(b)}
   * threw for something as ordinary as {@code max([1, 'a'])} (issue #6389). Numeric widening is the caller's job -
   * both functions run {@code Type.castComparableNumber} first, so this only ever sees values already brought to a
   * common numeric class, or values of genuinely different kinds.
   * <p>
   * The order is {@link BinaryComparator#compareTo}, the one of {@code ORDER BY}, the index keys and the comparison operators,
   * so a BINARY value orders by its unsigned bytes, a map or a list by its entries, and two Java representations of one instant
   * by that instant, where a raw cast refused them all: the aggregate answered over one row and threw over two (issue #10697).
   * The comparator answers every pair, ordering unrelated kinds by class name so an index stays total; an aggregate has no
   * such need, and two values of different kinds stay refused here, as before.
   *
   * @param left  the value to place
   * @param right the value to place it against
   *
   * @return the sign of the comparison, as {@link Comparable#compareTo}
   *
   * @throws IllegalArgumentException if the two values cannot be compared with each other
   */
  protected int compareValues(final Object left, final Object right) {
    if (!isSameKind(left, right))
      throw new IllegalArgumentException(
          getName() + "() cannot compare a value of type " + left.getClass().getSimpleName() + " with a value of type "
              + right.getClass().getSimpleName());
    try {
      if (left instanceof Identifiable leftRecord && right instanceof Identifiable rightRecord && left.getClass() != right.getClass())
        // a record against its RID, or two kinds of record: by identity, which the comparator would answer by class name
        return BinaryComparator.compareTo(leftRecord.getIdentity(), rightRecord.getIdentity());
      return BinaryComparator.compareTo(left, right);
    } catch (final ClassCastException | IllegalArgumentException e) {
      // two values of one class that has no order (an embedded document), or a pair the comparator refuses
      throw new IllegalArgumentException(left.getClass() == right.getClass() ?
          getName() + "() cannot compare values of type " + left.getClass().getSimpleName() + ": the type has no order" :
          getName() + "() cannot compare a value of type " + left.getClass().getSimpleName() + " with a value of type "
              + right.getClass().getSimpleName(), e);
    }
  }

  /**
   * Whether two values are of one kind {@link BinaryComparator#compareTo} orders as such, rather than by the name of their class.
   * Kept in step with the arms of that method: a kind added there that relates two classes belongs here too.
   */
  private static boolean isSameKind(final Object left, final Object right) {
    return left.getClass() == right.getClass() || left instanceof Number && right instanceof Number
        || DateUtils.isDate(left) && DateUtils.isDate(right) || left instanceof Map && right instanceof Map
        || left instanceof List && right instanceof List || left instanceof Identifiable && right instanceof Identifiable;
  }

  /**
   * The boolean analogue of {@link #requireNumericOrNull(Object)}: {@code null} passes through, a {@link Boolean}
   * passes through, anything else is a client-facing type error rather than a ClassCastException - or, worse, a
   * silently unchanged accumulator that returns a confident answer for input it never looked at (issue #6389).
   *
   * @param value the value to validate
   *
   * @return the value as a {@link Boolean}, or {@code null}
   *
   * @throws IllegalArgumentException if the value is neither null nor a boolean
   */
  protected Boolean requireBooleanOrNull(final Object value) {
    if (value == null || value instanceof Boolean)
      return (Boolean) value;
    throw new IllegalArgumentException(
        getName() + "() requires boolean input, but received a value of type " + value.getClass().getSimpleName());
  }

  /**
   * The strict counterpart of {@link #requireNumericOrNull(Object)} for a scalar CONFIGURATION argument - a window
   * size, a percentile, an offset - where {@code null} is not a value to skip but a missing setting.
   *
   * @param value        the argument value
   * @param argumentName the argument's name, for the error message
   *
   * @return the value as a {@link Number}
   *
   * @throws IllegalArgumentException if the value is null or not a number
   */
  protected Number requireNumeric(final Object value, final String argumentName) {
    if (value instanceof Number number)
      return number;
    throw new IllegalArgumentException(
        getName() + "() requires a numeric <" + argumentName + ">, but received " + (value == null ?
            "null" :
            "a value of type " + value.getClass().getSimpleName()));
  }

  /**
   * Reads a scalar CONFIGURATION argument that counts rows or values - an offset, a limit - as an int, saturating rather
   * than wrapping: {@code Number.intValue()} on a value outside the int range silently returns an unrelated number, which
   * drives a degenerate computation that still looks plausible, while a saturated one still means "further than any row".
   * A value that is not a whole number ({@code 2.5}, {@code -0.5}, NaN, an infinity) is refused rather than truncated into a
   * different, plausible int (issue #13596); {@code 7.0} and {@code '7'} are accepted. Use
   * {@link #requireWholeIntArgument(Object, String)} where a value past the int range must be refused too.
   *
   * @param value        the argument value
   * @param argumentName the argument's name, for the error message
   *
   * @return the value as an int, saturated to the int range
   *
   * @throws IllegalArgumentException if the value is null or is not a whole number
   */
  protected int requireIntArgument(final Object value, final String argumentName) {
    final Integer number = NumberUtils.saturateWholeToIntOrNull(value);
    if (number != null)
      return number;

    throw new IllegalArgumentException(
        getName() + "() requires a whole number <" + argumentName + ">, but received " + NumberUtils.describeRejectedNumber(
            value));
  }

  /**
   * The strict counterpart of {@link #requireIntArgument(Object, String)}, for an argument whose value IS the request -
   * a bound, a count, a size - where saturating would answer a question the caller did not ask: a number that is not a
   * whole number in the int range ({@code 2.5}, {@code 3000000000}, NaN) is refused, as is a text that does not parse as
   * one, instead of being read as a different, plausible int (issue #10699). {@code 7.0} and {@code '7'} are accepted.
   *
   * @param value        the argument value
   * @param argumentName the argument's name, for the error message
   *
   * @return the value as an int
   *
   * @throws IllegalArgumentException if the value is null or is not a whole number in the int range
   */
  protected int requireWholeIntArgument(final Object value, final String argumentName) {
    try {
      if (value instanceof Number number)
        return NumberUtils.toIntWhole(number);
      if (value instanceof CharSequence text && text.length() <= NumberUtils.MAX_NUMERIC_LITERAL_LENGTH)
        return Integer.parseInt(text.toString().trim());
    } catch (final ArithmeticException | NumberFormatException e) {
      // FALL THROUGH TO THE TYPED ERROR BELOW
    }
    throw new IllegalArgumentException(
        getName() + "() requires a whole number <" + argumentName + "> in the int range, but received "
            + NumberUtils.describeRejectedNumber(value));
  }

  /**
   * The long counterpart of {@link #requireWholeIntArgument(Object, String)}, for a number argument read as a long - an
   * amount, an epoch instant, an encoded id: {@code Number.longValue()} truncates {@code 2.5} to 2, so a fraction the
   * caller wrote was answered as a different, plausible value (issue #10850). {@code 7.0} is accepted.
   *
   * @param functionName the function's name, for the error message
   * @param value        the argument value
   * @param argumentName the argument's name, for the error message
   *
   * @throws IllegalArgumentException if the value is not a whole number in the long range
   */
  protected static long requireWholeLongArgument(final String functionName, final Number value, final String argumentName) {
    try {
      return NumberUtils.toLongWhole(value);
    } catch (final ArithmeticException e) {
      throw new IllegalArgumentException(
          functionName + "() requires a whole number <" + argumentName + "> in the long range, but received "
              + NumberUtils.describeRejectedNumber(value));
    }
  }

  /**
   * Converts various input types (float[], double[], Object[], List) to a float array.
   * Delegates to {@link com.arcadedb.index.vector.VectorUtils#toFloatArray(Object)}.
   *
   * @param vector The input vector (can be float[], double[], Object[], or List)
   *
   * @return float array representation
   *
   * @throws CommandSQLParsingException if input type is invalid or contains non-numeric elements
   */
  protected float[] toFloatArray(final Object vector) {
    try {
      return VectorUtils.toFloatArray(vector);
    } catch (final IllegalArgumentException e) {
      throw new CommandSQLParsingException(e.getMessage());
    }
  }

  /**
   * Null-tolerant variant of {@link #toFloatArray(Object)} that maps {@code null} collection elements to
   * {@link Float#NaN}. Used by the validity-check functions (vector.hasNaN / vector.hasInf) so a NULL produced
   * by an invalid SQL math op (e.g. sqrt(-1.0), coerced to NULL inside a collection) is detected as NaN rather
   * than crashing the conversion. Delegates to {@link com.arcadedb.index.vector.VectorUtils#toFloatArrayNaNForNull(Object)}.
   *
   * @param vector The input vector (can be float[], double[], Object[], or List)
   *
   * @return float array representation, with null elements replaced by {@link Float#NaN}
   *
   * @throws CommandSQLParsingException if input type is invalid or contains non-numeric, non-null elements
   */
  protected float[] toFloatArrayNaNForNull(final Object vector) {
    try {
      return VectorUtils.toFloatArrayNaNForNull(vector);
    } catch (final IllegalArgumentException e) {
      throw new CommandSQLParsingException(e.getMessage());
    }
  }
}
