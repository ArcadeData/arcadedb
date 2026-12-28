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
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Type;

import java.math.BigDecimal;
import java.util.Arrays;

/**
 * One {@code left = right} conjunct of a WHERE that relates two independently matched parts of a pattern: each side
 * reads the variables of one part only, so each can be evaluated on that part's row alone, and the two parts can be
 * joined on the values instead of crossed and filtered (issue #8584).
 * <p>
 * A join only narrows the pairs the WHERE is then evaluated on - the WHERE still decides every pair it lets through -
 * so it must never lose a pair the comparison would accept, and may keep a few it rejects. {@link #canonicalKey} is
 * built to that rule over the comparison of {@link com.arcadedb.query.opencypher.ast.ComparisonExpression}: values it
 * calls equal get the same key, and a value whose equality the key cannot follow (a temporal, a list, a map, a
 * string spelling a RID, which compares equal to a number) is {@link #UNHASHABLE}: its row is paired with every row
 * of the other side, as a product would.
 *
 * @param left         the side that reads the left (probe, outer) part
 * @param right        the side that reads the right (build, inner) part
 * @param viaEvaluator whether the comparison evaluates its sides with the expression evaluator, which it does when
 *                     either side is a function call: the key has to see the values the comparison sees
 * @param floatReading whether a side is known to hold FLOATs only, which keys every number by the float it narrows to, see
 *                     {@link FloatReading}
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public record EquiJoinKey(Expression left, Expression right, boolean viaEvaluator, FloatReading floatReading) {
  /** The key of a value no value equals: null (null = x is null) and NaN (NaN = x is false). */
  public static final Object NO_MATCH   = new Object();
  /** The key of a value whose equality a hash key cannot follow. */
  public static final Object UNHASHABLE = new Object();

  /** The integers up to this magnitude are floats, each the shortest decimal of itself (see {@link Type#widenFloat}). */
  private static final double EXACT_FLOAT_INTEGER      = 1 << 24;
  /** The midpoint between the largest float and the infinity a narrowing rounds to past it. */
  private static final double FLOAT_OVERFLOW_THRESHOLD = (double) Float.MAX_VALUE + Math.ulp(Float.MAX_VALUE) / 2.0;

  /**
   * What the planner knows of the FLOAT declarations a side of the key reads (#15778). A FLOAT declaration reads a text as the float
   * it rounds to ({@code '0.1000000001'} is the FLOAT 0.1), and only a declaration makes the Cypher {@code =} call a text equal to a
   * number. See {@link #canonicalValue(Object, FloatReading)} for the keys of each.
   */
  public enum FloatReading {
    /**
     * No side is known to hold FLOATs only. A FLOAT can still be met: one written before a declaration, which converts nothing, or
     * in a property no type declares. Past 2^24 such a FLOAT is the value paired with every row, so the doubles of that range keep
     * their exact keys.
     */
    NONE,
    /**
     * One side reads a property every type its node can be declares FLOAT. That side holds FLOATs, and whatever it held before the
     * declaration: every number and number-shaped text of either side is keyed by the float it narrows to.
     */
    DECLARED
  }

  public static EquiJoinKey of(final Expression left, final Expression right) {
    return new EquiJoinKey(left, right, left instanceof FunctionCallExpression || right instanceof FunctionCallExpression,
        FloatReading.NONE);
  }

  /** This key with its texts keyed by the float reading given, see {@link FloatReading}. */
  public EquiJoinKey withFloatReading(final FloatReading reading) {
    return reading == floatReading ? this : new EquiJoinKey(left, right, viaEvaluator, reading);
  }

  public Object evaluateLeft(final Result row, final CommandContext context) {
    return evaluate(left, row, context);
  }

  public Object evaluateRight(final Result row, final CommandContext context) {
    return evaluate(right, row, context);
  }

  public String getText() {
    return left.getText() + " = " + right.getText();
  }

  private Object evaluate(final Expression expression, final Result row, final CommandContext context) {
    return viaEvaluator ?
        OpenCypherQueryEngine.getExpressionEvaluator().evaluate(expression, row, context) :
        expression.evaluate(row, context);
  }

  /**
   * The hash key of the values the keys evaluate to on one side: {@link #NO_MATCH}, {@link #UNHASHABLE}, the
   * canonical value of a single key, or the list of the canonical values of a composite one.
   */
  public static Object canonicalKey(final EquiJoinKey[] keys, final boolean leftSide, final Result row,
      final CommandContext context) {
    if (keys.length == 1)
      return canonicalValue(leftSide ? keys[0].evaluateLeft(row, context) : keys[0].evaluateRight(row, context), keys[0].floatReading);

    final Object[] values = new Object[keys.length];
    boolean unhashable = false;
    for (int i = 0; i < keys.length; i++) {
      final Object value = canonicalValue(leftSide ? keys[i].evaluateLeft(row, context) : keys[i].evaluateRight(row, context),
          keys[i].floatReading);
      // One side of an AND that cannot be true makes the whole WHERE fail, whatever the others are
      if (value == NO_MATCH)
        return NO_MATCH;
      if (value == UNHASHABLE)
        unhashable = true;
      values[i] = value;
    }
    return unhashable ? UNHASHABLE : Arrays.asList(values);
  }

  /**
   * Whether a value of the right side may equal a value of the left one, whose canonical value is {@code leftKey}: false only when it
   * does not. Two integers are told apart by their value, which spares the key of every other one, unless a FLOAT declaration reads
   * them: two of them can then round to the same float.
   */
  boolean mayEqual(final Object left, final Object leftKey, final Object right) {
    if (floatReading == FloatReading.NONE && (right instanceof Integer || right instanceof Long)
        && (left instanceof Integer || left instanceof Long))
      return ((Number) left).longValue() == ((Number) right).longValue();
    final Object rightKey = canonicalValue(right, floatReading);
    return rightKey == UNHASHABLE || rightKey != NO_MATCH && rightKey.equals(leftKey);
  }

  /** {@link #canonicalKey} of values the keys of one side already evaluated to, in key order. */
  public static Object canonicalKeyOf(final EquiJoinKey[] keys, final Object[] values) {
    if (values.length == 1)
      return canonicalValue(values[0], keys[0].floatReading);

    final Object[] canonical = new Object[values.length];
    boolean unhashable = false;
    for (int i = 0; i < values.length; i++) {
      final Object value = canonicalValue(values[i], keys[i].floatReading);
      if (value == NO_MATCH)
        return NO_MATCH;
      if (value == UNHASHABLE)
        unhashable = true;
      canonical[i] = value;
    }
    return unhashable ? UNHASHABLE : Arrays.asList(canonical);
  }

  /**
   * Whether every key holds between a row and the values its left sides evaluated to on the row they were read from, decided by
   * the comparison each key was written as ({@code comparisons[i]}, its operands in the order written), with the declared-type
   * conversion of the Cypher {@code =}: what the WHERE above a join would decide, without evaluating the left sides again (#15778).
   * A null comparison is a key some other test decides.
   */
  public static boolean holds(final EquiJoinKey[] keys, final ComparisonExpression[] comparisons, final Object[] leftValues,
      final Result row, final CommandContext context) {
    for (int i = 0; i < keys.length; i++) {
      final ComparisonExpression comparison = comparisons[i];
      if (comparison == null)
        continue;
      final Object rightValue = keys[i].evaluateRight(row, context);
      final Object answer = keys[i].left() == comparison.getLeft() ?
          comparison.evaluateWithValues(leftValues[i], rightValue, row, context) :
          comparison.evaluateWithValues(rightValue, leftValues[i], row, context);
      if (!Boolean.TRUE.equals(answer))
        return false;
    }
    return true;
  }

  /**
   * The value two values the Cypher {@code =} calls equal share, for a key that meets no FLOAT declaration: see
   * {@link #canonicalValue(Object, FloatReading)}.
   */
  public static Object canonicalValue(final Object value) {
    return canonicalValue(value, FloatReading.NONE);
  }

  /**
   * The value two values the Cypher {@code =} calls equal share, or {@link #NO_MATCH} / {@link #UNHASHABLE}. Graph elements compare
   * by identity, minus zero equals zero. A FLOAT equals the integer of its decimal form and every double that narrows to it
   * ({@code Type.floatEqualsDouble}), whatever the declaration says, since a declaration added after the data converts nothing
   * (#15778). Under {@link FloatReading#NONE}:
   * <ul>
   * <li>below 2^24 a FLOAT is keyed by its value, and a double (or a decimal, or the text of one) by the float it narrows to: the key
   * of every FLOAT it equals. An integer of that range is a float, so the key is its own value too;</li>
   * <li>from 2^24 up a double keeps its exact key, as an integer does, so whole numbers held as doubles (timestamps, ids) are hashed
   * like integers, and a FLOAT of that range, which equals doubles of several values and an integer of another, is
   * {@link #UNHASHABLE};</li>
   * <li>an integer, and the text of one, keeps its exact key: 14155552671 and 14155552672 stay apart.</li>
   * </ul>
   * Under {@link FloatReading#DECLARED} every number and number-shaped text is keyed by the float it narrows to ({@link #floatKey}),
   * integers included. In both, a double on the midpoint of two floats, which a text or a decimal can round to either of them, is
   * {@link #UNHASHABLE}.
   */
  public static Object canonicalValue(final Object value, final FloatReading reading) {
    if (value == null)
      return NO_MATCH;
    if (value instanceof String string) {
      // A string spelling a RID equals the number id() encodes it to
      if (RID.is(string))
        return UNHASHABLE;
      // A property declared STRING holds the text of a number or a boolean written into it, which = finds again with that
      // number or boolean (issue #9695): such a text shares their key. Two texts that differ but spell the same number
      // ('5', '5.0') share it too, which only lets through a pair the comparison above the join then rejects
      return textKey(string, reading);
    }
    if (value instanceof Number number)
      return numberKey(number, reading);
    if (value instanceof Boolean)
      return value;
    if (value instanceof Identifiable identifiable) {
      final RID rid = identifiable.getIdentity();
      return rid != null ? rid : UNHASHABLE;
    }
    return UNHASHABLE;
  }

  private static Object numberKey(final Number number, final FloatReading reading) {
    if (number instanceof Float f) {
      if (f.isNaN())
        return NO_MATCH;
      if (reading == FloatReading.DECLARED || Math.abs(f) < EXACT_FLOAT_INTEGER)
        return floatKey(f);
      return UNHASHABLE;
    }
    if (number instanceof Double d)
      return doubleKey(d, reading == FloatReading.DECLARED);
    if (number instanceof BigDecimal decimal) {
      final double d = decimal.doubleValue();
      // the decimal narrows to a FLOAT on its own (Type.narrowsTo), which can differ from the narrowing of its double on a midpoint
      return isFloatMidpoint(d) ? UNHASHABLE : doubleKey(d, reading == FloatReading.DECLARED);
    }
    return integerKey(number.doubleValue(), number.floatValue(), reading == FloatReading.DECLARED);
  }

  /**
   * The key of an integer of value {@code d} that narrows to {@code f}: exact, or the decimal form of {@code f} under DECLARED, where
   * an integer next to the midpoint of two floats, which its double falls on, and one past the range of a float are
   * {@link #UNHASHABLE}.
   */
  private static Object integerKey(final double d, final float f, final boolean declared) {
    if (d == 0.0)
      return 0.0;
    if (!declared || Math.abs(d) <= EXACT_FLOAT_INTEGER)
      return d;
    // Past 2^53 the integer can narrow to another float than the double it equals does, which rounds twice. Past the range of a float
    // it equals its double, and its text the infinity a FLOAT declaration reads it as (#16132)
    return f == (float) d && !Float.isInfinite(f) ? floatKey(f) : UNHASHABLE;
  }

  /**
   * The key of a FLOAT, and of every value that narrows to it: its own value, which a double holds exactly, so nothing is allocated.
   * Past 2^24 a float is an integer and equals the integer of its decimal form ({@link Type#widenFloat}: 33554448f equals
   * 33554450), which is then its key, so an integer meets it in its exact bucket.
   */
  private static double floatKey(final float f) {
    if (f == 0.0f)
      return 0.0;
    return Math.abs(f) > EXACT_FLOAT_INTEGER && !Float.isInfinite(f) ? Type.widenFloat(f) : f;
  }

  /** The key of a double: the decimal form of the float it narrows to, see {@link #canonicalValue(Object, FloatReading)}. */
  private static Object doubleKey(final double d, final boolean declared) {
    if (Double.isNaN(d))
      return NO_MATCH;
    if (d == 0.0)
      return 0.0;
    final float f = (float) d;
    // the float it narrows to, the key of every FLOAT it equals; an integer of the range is a float, whose key is its value
    if (Math.abs(f) < EXACT_FLOAT_INTEGER)
      return floatKey(f);
    // from 2^24 up a FLOAT outside a declaration is paired with every row: the double keeps the exact key of the integer it equals.
    // Past the range of a float no FLOAT equals it (an infinity keeps its key, the one of a FLOAT infinity)
    if (!declared || Float.isInfinite(f))
      return d;
    return floatKey(f);
  }

  /**
   * Whether a double lies on the midpoint of two adjacent floats, the one double whose narrowing can differ from the narrowing of
   * the text or the decimal it was read from: every other double rounds to the float its source rounds to, because the midpoint
   * between them would be a nearer double.
   */
  static boolean isFloatMidpoint(final double d) {
    final float f = (float) d;
    if (f == d || Double.isNaN(d))
      return false;
    if (Float.isInfinite(f))
      return Math.abs(d) == FLOAT_OVERFLOW_THRESHOLD;
    final float other = d > f ? Math.nextUp(f) : Math.nextDown(f);
    return ((double) f + (double) other) / 2.0 == d;
  }

  /**
   * The key of a text out of the canonical shape of a number or a boolean: the text itself, unless a declaration of a number or a
   * boolean reads it as one of its values ({@code '+1'} as INTEGER, {@code 'TRUE'} as BOOLEAN, {@code ' 1.5'} or {@code '1.5e0'} as
   * DOUBLE, see {@code InlineProperties}), when the Cypher {@code =} with the declared-type conversion can call it equal to a value of
   * another key: then it is hashed as the value it reads as, so it lands in the bucket of the values it can equal, and the comparison
   * above the join rejects the other pairs of that bucket ({@code '+1'} against a STRING {@code '1'}), as it does for {@code '5'}
   * against {@code '5.0'} (#15778). A text that reads as NaN equals no number and keeps its own key. Whether a text is a number is
   * decided by its shape first, so {@code '1st'} or a UUID keeps its own key and nothing is parsed for it, and a parse never throws.
   */
  private static Object otherTextKey(final String text, final FloatReading reading) {
    final String trimmed = text.trim();
    if (trimmed.isEmpty())
      return text;
    if ("true".equalsIgnoreCase(trimmed))
      return Boolean.TRUE;
    if ("false".equalsIgnoreCase(trimmed))
      return Boolean.FALSE;
    if (!readsAsDouble(trimmed))
      return text;
    // a sign and digits: the shape an integer declaration reads
    final int start = trimmed.charAt(0) == '+' || trimmed.charAt(0) == '-' ? 1 : 0;
    if (digits(trimmed, start) == trimmed.length())
      return integerTextKey(trimmed, start, reading);
    final double d = Double.parseDouble(trimmed); // the shape was checked: this cannot throw
    if (Double.isNaN(d))
      return text;
    return doubleTextKey(d, reading);
  }

  /**
   * The key of the text of an integer ({@code [sign] digits} from {@code start} on): exact, as an integer is, and under
   * {@link FloatReading#DECLARED} the float a FLOAT declaration reads it as. Up to 18 digits are read as a long, without a parse.
   */
  private static Object integerTextKey(final String text, final int start, final FloatReading reading) {
    final int length = text.length();
    final double d;
    final float f;
    if (length - start <= 18) {
      long value = 0;
      for (int k = start; k < length; k++)
        value = value * 10 + (text.charAt(k) - '0');
      if (text.charAt(0) == '-')
        value = -value;
      d = value;
      f = value;
    } else {
      d = Double.parseDouble(text); // the shape was checked: this cannot throw
      if (reading == FloatReading.DECLARED && isFloatMidpoint(d))
        return UNHASHABLE;
      f = (float) d;
    }
    return integerKey(d, f, reading == FloatReading.DECLARED);
  }

  /**
   * The key of the text of a double that is no integer's text: its double's key, or {@link #UNHASHABLE} on a float midpoint, and under
   * {@link FloatReading#DECLARED} past the range of a float, where a FLOAT declaration reads an infinity and a DOUBLE one the double.
   */
  private static Object doubleTextKey(final double d, final FloatReading reading) {
    if (reading == FloatReading.DECLARED && Float.isInfinite((float) d) && !Double.isInfinite(d))
      return UNHASHABLE;
    // Float.parseFloat of the text can round the other way than the narrowing of its double
    return isFloatMidpoint(d) ? UNHASHABLE : doubleKey(d, reading == FloatReading.DECLARED);
  }

  /**
   * Whether {@code Double.parseDouble} reads the text, decided by its shape with the grammar of {@code Double.valueOf(String)}: edge
   * whitespace trimmed as {@code String.trim}, an optional sign, then {@code NaN}, {@code Infinity}, a decimal number
   * ({@code digits [. digits] | . digits}, an optional exponent {@code e|E [sign] digits}) or a hexadecimal one
   * ({@code 0x|0X hexdigits [. hexdigits] | 0x|0X . hexdigits}, a mandatory exponent {@code p|P [sign] digits}), the last two
   * with an optional {@code d|D|f|F} suffix. Nothing is parsed and nothing is thrown.
   */
  static boolean readsAsDouble(final String text) {
    int end = text.length();
    int i = 0;
    while (i < end && text.charAt(i) <= ' ')
      i++;
    while (end > i && text.charAt(end - 1) <= ' ')
      end--;
    if (i == end)
      return false;
    if (text.charAt(i) == '+' || text.charAt(i) == '-')
      i++;
    if (text.startsWith("NaN", i))
      return i + 3 == end;
    if (text.startsWith("Infinity", i))
      return i + 8 == end;
    if (end > i && (text.charAt(end - 1) == 'd' || text.charAt(end - 1) == 'D' || text.charAt(end - 1) == 'f' || text.charAt(end - 1) == 'F'))
      end--;
    final boolean hex = end - i > 1 && text.charAt(i) == '0' && (text.charAt(i + 1) == 'x' || text.charAt(i + 1) == 'X');
    if (hex)
      i += 2;
    int digits = 0;
    while (i < end && isDigit(text.charAt(i), hex)) {
      i++;
      digits++;
    }
    if (i < end && text.charAt(i) == '.') {
      i++;
      while (i < end && isDigit(text.charAt(i), hex)) {
        i++;
        digits++;
      }
    }
    if (digits == 0)
      return false;
    if (i == end)
      return !hex;
    final char exponent = text.charAt(i);
    if (hex ? exponent != 'p' && exponent != 'P' : exponent != 'e' && exponent != 'E')
      return false;
    i++;
    if (i < end && (text.charAt(i) == '+' || text.charAt(i) == '-'))
      i++;
    if (i == end)
      return false;
    while (i < end)
      if (!isDigit(text.charAt(i++), false))
        return false;
    return true;
  }

  private static boolean isDigit(final char c, final boolean hex) {
    return c >= '0' && c <= '9' || hex && (c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F');
  }

  /**
   * The key of a text: the key of the number or boolean it spells, or the text itself. A text is only parsed when it has the shape of
   * a number's text, so an ordinary text costs a character scan that stops at the first character out of place and never a thrown
   * exception, and an integer's digits are read as a long without a parse at all.
   */
  private static Object textKey(final String text, final FloatReading reading) {
    final int length = text.length();
    if (length == 0)
      return text;
    final char first = text.charAt(0);
    if (first == 't' && text.equals("true") || first == 'f' && text.equals("false"))
      return Boolean.valueOf(text);
    if (text.equals("Infinity"))
      return Double.POSITIVE_INFINITY;
    if (text.equals("-Infinity"))
      return Double.NEGATIVE_INFINITY;

    final int start = first == '-' ? 1 : 0;
    int i = digits(text, start);
    if (i == start)
      return otherTextKey(text, reading); // no leading digit
    if (i == length)
      return integerTextKey(text, start, reading);
    if (text.charAt(i) == '.') {
      final int fraction = digits(text, i + 1);
      if (fraction == i + 1)
        return otherTextKey(text, reading); // a dot with no digit after it
      i = fraction;
    }
    if (i < length && text.charAt(i) == 'E') {
      final int exponentStart = i + 1 < length && text.charAt(i + 1) == '-' ? i + 2 : i + 1;
      final int exponent = digits(text, exponentStart);
      if (exponent == exponentStart)
        return otherTextKey(text, reading); // an E with no digit after it
      i = exponent;
    }
    if (i != length)
      return otherTextKey(text, reading);
    return doubleTextKey(Double.parseDouble(text), reading); // the shape was checked: this cannot throw
  }

  /** The index just past the run of decimal digits starting at {@code from}. */
  private static int digits(final String text, int from) {
    while (from < text.length() && text.charAt(from) >= '0' && text.charAt(from) <= '9')
      from++;
    return from;
  }
}
