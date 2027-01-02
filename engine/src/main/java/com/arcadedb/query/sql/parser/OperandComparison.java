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
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.QueryOperatorEquals;
import com.arcadedb.schema.SourceText;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.utility.DateUtils;

import java.time.temporal.Temporal;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.List;

/**
 * The one rule by which the SQL comparison operators ({@code =}, {@code <>}, {@code <}, {@code >}, {@code <=}, {@code >=}) bring two
 * operands of different classes to one, so that {@code a op b} and {@code b mirrored(op) a} always agree (issue #14487). It used to be
 * "the right operand is converted to the class of the left one", which made the answer depend on the side a value stood on:
 * {@code true = 12} was true and {@code 12 = true} false, {@code '12' = 12.0} false and {@code 12.0 = '12'} true, {@code '7' < 12} was
 * compared as text and {@code 12 > '7'} as numbers.
 * <p>
 * In either case a BOOLEAN against a number is no pair: a boolean is no number, as the index lookup and the ordering of a BOOLEAN against a
 * DECIMAL already had it (issue #12936), and as openCypher has it. And a value read from text of unspecified type ({@link SourceText}) is
 * that text against a string (issue #12711).
 * <p>
 * A value read from the record against a constant (a literal or a parameter) converts the constant to the class of the value, whichever
 * side the constant is written on ({@code BinaryCondition} evaluates {@code 5 < p} as {@code p > 5}, issue #12921): a property is never
 * converted, as the index lookup of its declared type does not convert it either (#8913). Two constants, or two values of the record, are
 * converted by the values alone, never by their position:
 * <ul>
 *   <li>a list of numbers against a {@code byte[]} is converted to the BINARY it spells (issue #6061);</li>
 *   <li>a collection (or an array that is not a {@code byte[]}) against a value that is none is no pair: a list is not its element. Only a
 *   constant compared with a collection of the record is read as the singleton list a {@code LIST} property holds for it (#9028);</li>
 *   <li>a text against a value that is no text is converted to that value's class: the text is how a client writes a constant of any
 *   type (a number, a date, a boolean), and an empty text is no number;</li>
 *   <li>any other pair converts the right operand to the class of the left one, as before.</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class OperandComparison {
  /** What {@link #compare} answers for two values that have no order between them. */
  public static final int INCOMPARABLE = Integer.MIN_VALUE;

  /** {@link #conversionSide}: the right operand is converted to the class of the left one. */
  public static final byte CONVERT_RIGHT = 0;
  /** {@link #conversionSide}: the left operand is converted to the class of the right one. */
  public static final byte CONVERT_LEFT  = 1;
  /** {@link #conversionSide}: the two values are no pair, so they are neither equal nor ordered. */
  public static final byte NO_PAIR       = 2;

  private OperandComparison() {
  }

  /**
   * Whether an operand is a constant of the comparison: it needs no record ({@link Expression#isEarlyCalculated}), as a literal, a
   * parameter, a sub-query, a context variable and a call over them do. A bare name is always a record property, even when a context
   * variable has the same name, as {@code IN} reads it.
   */
  static boolean isRecordFree(final Expression expression, final CommandContext context) {
    return expression != null && !isPropertyName(expression.isBaseIdentifier(), expression) && expression.isEarlyCalculated(context);
  }

  /**
   * Whether a bare name reads the record's property: any but a context variable ({@code $x}) and the alias the planner gives a
   * sub-query it lifts into a LET ({@link GeneratedAlias}), which hold no value of the record.
   */
  static boolean isPropertyName(final boolean baseIdentifier, final Object expression) {
    if (!baseIdentifier)
      return false;
    final String name = expression.toString();
    return !name.startsWith("$") && !GeneratedAlias.is(name);
  }

  /**
   * Which operand of a pair of two values of different classes is converted to the class of the other one. Asked only after the pairs
   * every operator compares on its own (two numbers, a number against a datetime, records).
   *
   * @param againstConstant true when {@code left} is read from the record and {@code right} is a constant (a literal or a parameter): the
   *                        constant is then converted to the class of the value, as the declared type of a property asks and as an index
   *                        lookup converts its key (#8913, #12921), whichever side the constant was written on. Otherwise (two constants,
   *                        or two values of the record) the rules above decide, the same whichever side each value stands on
   */
  public static byte conversionSide(final Object left, final Object right, final boolean againstConstant) {
    if ((left instanceof Boolean && right instanceof Number) || (left instanceof Number && right instanceof Boolean))
      return NO_PAIR;
    // a value read from text is that text against a string, also against a constant; and before the collection rule, as such a value
    // can also be the list it was read as
    if (left instanceof SourceText && right instanceof String)
      return CONVERT_LEFT;
    if (right instanceof SourceText && left instanceof String)
      return CONVERT_RIGHT;

    if (againstConstant)
      return CONVERT_RIGHT;

    // a java.util.Date holds milliseconds, so a datetime of another class is never narrowed to it: the Date is converted
    if (left instanceof Date && right instanceof Temporal)
      return CONVERT_LEFT;
    if (right instanceof Date && left instanceof Temporal)
      return CONVERT_RIGHT;

    // a BINARY is read from a list of numbers, the form a JSON array of bytes arrives in (issue #6061), so the list is converted to it
    if (left instanceof byte[] && isSequence(right))
      return CONVERT_RIGHT;
    if (right instanceof byte[] && isSequence(left))
      return CONVERT_LEFT;

    // a list is not its element: only a constant is read as the singleton list a LIST property holds for it (#9028), above
    if (isSequence(left) != isSequence(right))
      return NO_PAIR;

    if (left instanceof String && !(right instanceof String))
      return CONVERT_LEFT;
    return CONVERT_RIGHT;
  }

  /**
   * {@link Type#convertOrNull} of one operand into {@code targetClass}, through the memo {@code conversion} of an operand that is the same
   * string on every record (issue #12713), or null when it cannot be read as one. An empty text is no number: the plain conversion reads
   * it as zero, which made {@code 0 = ''} true while {@code '' = 0} was false, and a declared numeric property refuses it on a write.
   *
   * @param conversion the memo of the operand, or null to convert it as it is
   */
  public static Object convertOrNull(final ConstantOperandConversion conversion, final Database database, final Object value,
      final Class<?> targetClass) {
    if (value instanceof String text && text.isEmpty() && Number.class.isAssignableFrom(targetClass))
      return null;
    return ConstantOperandConversion.convertOrNull(conversion, database, value, targetClass);
  }

  /**
   * The order of two values for {@code <}, {@code >}, {@code <=} and {@code >=}: negative, zero or positive, or {@link #INCOMPARABLE}
   * for two values that have no order between them (a comparison across incompatible types, issue #5900), which every one of the four
   * operators answers false for.
   *
   * @param rightConversion the memo of the right operand when it is the same on every record, or null
   * @param againstConstant true when {@code left} is read from the record and {@code right} is a constant, see {@link #conversionSide}
   */
  public static int compare(final Database database, Object left, Object right, final ConstantOperandConversion rightConversion,
      final boolean againstConstant) {
    if (left == null || right == null)
      return INCOMPARABLE;

    // A java.util.Calendar against a value of another class is its instant, as "=" and the index key read it: its runtime class
    // GregorianCalendar is no conversion target, so a text was never converted to it and was ordered against the Calendar as it
    // was, where the index answered by the instant the text names (issue #16391)
    if (left.getClass() != right.getClass()) {
      if (left instanceof Calendar calendar)
        left = calendar.getTime();
      if (right instanceof Calendar calendar)
        right = calendar.getTime();
    }

    if (!left.getClass().equals(right.getClass())) {
      if (left instanceof Number number && right instanceof Number number1) {
        // a FLOAT is equal to the double that narrows to it (issue #8882), so it is neither below nor above it (issue #8919), and so is a
        // DECIMAL of at most 17 digits to the DOUBLE that it narrows to (issue #14700)
        if (Type.equalsLooserThanOrder(number, number1))
          return 0;
        final Number[] couple = Type.castComparableNumber(number, number1);
        left = couple[0];
        right = couple[1];
      } else {
        // A number against a datetime is compared as epoch milliseconds, exactly, on whichever side it stands (issue #10560)
        final int order = DateUtils.compareNumberAndTemporal(left, right);
        if (order != DateUtils.NOT_NUMBER_AND_TEMPORAL)
          return order;
        // A DATE against a datetime is that day at midnight, not the datetime narrowed to its day (issue #10206), on either side
        final Object leftAsMidnight = DateUtils.dateAsMidnightAgainst(left, right);
        right = DateUtils.dateAsMidnightAgainst(right, left);
        left = leftAsMidnight;
        // two sequences of different classes (an int[] and a double[], a list and an array) are ordered element by element by the
        // comparator, each element against the other as two numbers are, rather than narrowing one whole sequence to the other's class
        if (isElementWiseOrdered(left, right)) {
          // equal under the rule of "=" (a FLOAT element and the double it narrows to, issue #8882) is neither below nor above, as two
          // scalars are; the element order alone would place 0.1f below (double) 0.1f
          if (QueryOperatorEquals.equals(database, left, right, null))
            return 0;
        } else if (!left.getClass().equals(right.getClass())) {
          switch (conversionSide(left, right, againstConstant)) {
          case NO_PAIR:
            return INCOMPARABLE;
          case CONVERT_LEFT:
            left = convertOrNull(null, database, left, right.getClass());
            break;
          default:
            right = convertOrNull(rightConversion, database, right, left.getClass());
          }
          // a text that is no BINARY stays a text: the comparator would order the two by the name of their class
          if (left == null || right == null || (left instanceof byte[]) != (right instanceof byte[]))
            return INCOMPARABLE;
        }
      }
    }

    try {
      // only the sign: a Comparable may answer Integer.MIN_VALUE for "less", which is the INCOMPARABLE sentinel
      return Integer.signum(BinaryComparator.compareTo(left, right));
    } catch (final IllegalArgumentException | IndexOutOfBoundsException e) {
      // A String that the conversion above could not coerce (e.g. against a DatabaseRID, which is not the exact RID.class the conversion
      // special-cases) reaches Comparable#compareTo() as a bare String. RID#compareTo(Object) then tries to parse it as "#bucket:position"
      // itself, and a string that isn't RID-shaped throws - IllegalArgumentException/NumberFormatException for a missing "#" or
      // non-numeric parts, IndexOutOfBoundsException for a missing ":" separator (#6188 review follow-up). Same "no defined ordering"
      // contract as the conversion failure (#5900): no order rather than let the parse failure escape mid-scan.
      return INCOMPARABLE;
    }
  }

  /** Two sequences the comparator orders element by element without converting either: two lists, or an array and a list or array. */
  private static boolean isElementWiseOrdered(final Object left, final Object right) {
    final boolean leftArray = MultiValue.isSequenceArray(left);
    final boolean rightArray = MultiValue.isSequenceArray(right);
    if (leftArray || rightArray)
      return (leftArray || left instanceof List) && (rightArray || right instanceof List);
    return left instanceof List && right instanceof List;
  }

  /** A collection, or an array that is a sequence of values: any array but a {@code byte[]}, which is a BINARY scalar. */
  public static boolean isSequence(final Object value) {
    return value instanceof Collection<?> || MultiValue.isSequenceArray(value);
  }
}
