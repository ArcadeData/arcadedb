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

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.sql.parser.ConstantOperandConversion;
import com.arcadedb.query.sql.parser.OperandComparison;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.DateUtils;

import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;

public class QueryOperatorEquals {
  private static final BiPredicate<Object, Object> NO_DATABASE_ELEMENT_RULE = (left, right) -> elementsEqual(null, left, right);

  public static boolean equals(final Object left, final Object right) {
    return equals(left, right, null);
  }

  /**
   * {@link #equals(Object, Object)}, converting a string on the right through {@code rightConversion}, the memo of an execution
   * whose right operand is the same string on every record (issue #12713).
   *
   * @param rightConversion the memo of the right operand, or null to convert it as it is
   */
  public static boolean equals(final Object left, final Object right, final ConstantOperandConversion rightConversion) {
    return equals(null, left, right, rightConversion);
  }

  /**
   * {@link #equals(Object, Object, ConstantOperandConversion)} in {@code database}: a string converted to a DATE or a DATETIME is
   * read in the database's {@code arcadedb.dateFormat} / {@code arcadedb.dateTimeFormat}, as the ordering operators and an index
   * lookup read it (issue #14885).
   *
   * @param database the database the comparison runs in, or null to read a string with the ISO formats only
   */
  public static boolean equals(final Database database, final Object left, final Object right,
      final ConstantOperandConversion rightConversion) {
    return equals(database, left, right, rightConversion, false);
  }

  /**
   * {@link #equals(Database, Object, Object, ConstantOperandConversion)} of a value read from the record ({@code value}) against a
   * constant, a literal or a parameter: the constant is converted to the class of the value, as the declared type of a property asks and
   * as an index lookup converts its key (#8913, #12921), where {@code equals} decides by the two values alone (issue #14487).
   *
   * @param constantConversion the memo of the constant when it is the same string on every record, or null
   */
  public static boolean equalsAgainstConstant(final Database database, final Object value, final Object constant,
      final ConstantOperandConversion constantConversion) {
    return equals(database, value, constant, constantConversion, true);
  }

  private static boolean equals(final Database database, Object left, Object right, final ConstantOperandConversion rightConversion,
      final boolean againstConstant) {
    if (left == null || right == null)
      return false;

    if (left == right)
      return true;

    // Two parallel lightweight edges of one type over the same ordered pair share their RID, the triple (type, out, in), but
    // are two relationships, as they are for openCypher and SQL DISTINCT (#10008, #12132): the RID cannot tell them apart and
    // LightEdgeRID.isSameEdge can (issue #14858). Any other pair keeps the RID equality of the branches below
    final LightEdgeRID leftEdge = lightEdgeOf(left);
    if (leftEdge != null) {
      final LightEdgeRID rightEdge = lightEdgeOf(right);
      if (rightEdge != null)
        return LightEdgeRID.isSameEdge(leftEdge, rightEdge);
    }

    // A java.util.Calendar (a supported arcadedb.dateImplementation / dateTimeImplementation, or a parameter) is its
    // instant on either side, as the index key and BinaryComparator.compareTo read it. Its runtime class GregorianCalendar
    // is no conversion target, so a scan of a DATE column answered nothing where the index answered the row, and
    // Calendar.equals() also compares the zone, so two Calendars at one instant were not equal (issue #9647)
    if (left instanceof Calendar calendar)
      left = calendar.getTime();
    if (right instanceof Calendar calendar)
      right = calendar.getTime();

    // The same for a subclass of java.util.Date (java.sql.Timestamp, java.sql.Date) against a value of another class: it is no
    // conversion target either, so a Timestamp on the left of "=" was never equal to the same instant as a LocalDateTime or a
    // Date that the same value on the right matched, and the answer depended on the side the parameter stood on (issue #10595).
    // A pair of one class is left alone: a Timestamp keeps its nanoseconds against another Timestamp
    if (left instanceof Date date && !date.getClass().equals(Date.class) && !date.getClass().equals(right.getClass()))
      left = new Date(date.getTime());
    if (right instanceof Date date && !date.getClass().equals(Date.class) && !date.getClass().equals(left.getClass()))
      right = new Date(date.getTime());

    // Two lists or two maps - of one implementation or of two (a stored ArrayList against an immutable List.of() parameter) - are
    // compared as they are, not converted into one another first, and element by element under THIS rule: two values "=" reports
    // equal are equal as elements of a list or a map too (issues #10448, #10595). The comparator's own element rule knows numbers,
    // BigDecimal scale and one temporal pair, and nothing else: the instant of a stored LocalDateTime was not equal to the same
    // instant as a java.util.Date, an Instant, a Calendar or a Timestamp inside a list, and "<>" answered the row. This arm stands
    // before the same-class one for that reason: two ArrayLists are a same-class pair. It takes every collection and every array but
    // a byte[] (a BINARY scalar), not only a java.util.List: a Set fell past a List-only arm to the conversion below and was compared
    // with the comparator's element rule (issue #10736)
    if (isSequence(left) && isSequence(right))
      return sequencesEqual(database, left, right);
    if (left instanceof Map<?, ?> map && right instanceof Map<?, ?> map1)
      return BinaryComparator.mapsEqual(map, map1, elementRule(database));

    if (left.getClass().equals(right.getClass()))
      // SAME TYPE, NO CONVERSION
      return BinaryComparator.equals(left, right);

    // EmbeddedDocument has null identity; the Identifiable branch below would misroute it as a sub-query result.
    if (left instanceof EmbeddedDocument && right instanceof EmbeddedDocument)
      return BinaryComparator.equals(left, right);

    if (left instanceof Result result && !(right instanceof Result)) {
      if (result.isElement()) {
        left = result.toElement();
      } else {
        return comparesValues(database, right, result, true);
      }
    }

    if (right instanceof Result result && !(left instanceof Result)) {
      if (result.isElement()) {
        right = result.toElement();
      } else {
        return comparesValues(database, left, result, true, againstConstant);
      }
    }

    // RECORD & ORID
    if (left instanceof Identifiable identifiable)
      return comparesValues(database, right, identifiable, true);
    else if (right instanceof Identifiable identifiable)
      return comparesValues(database, left, identifiable, true);
    else if (right instanceof Result result)
      return comparesValues(database, left, result, true, againstConstant);

    // NUMBERS
    if (left instanceof Number number && right instanceof Number number1) {
      return Type.numbersEqual(number, number1);
    }

    // A NUMBER AGAINST A DATETIME: EPOCH MILLISECONDS, EXACTLY, ON WHICHEVER SIDE THE NUMBER STANDS (ISSUE #10560)
    final int order = DateUtils.compareNumberAndTemporal(left, right);
    if (order != DateUtils.NOT_NUMBER_AND_TEMPORAL)
      return order == 0;

    // ALL OTHER CASES
    try {
      // convertOrNull(): comparing a value against a literal of an incompatible shape is an ordinary "not equal",
      // not a query to refuse, so this stays on the lenient side of the strict/lenient split issue #8090 drew.
      // A DATE against a datetime is that day at midnight, not the datetime narrowed to its day (issue #10206), on either side
      final Object leftAsMidnight = DateUtils.dateAsMidnightAgainst(left, right);
      right = DateUtils.dateAsMidnightAgainst(right, left);
      left = leftAsMidnight;
      if (!left.getClass().equals(right.getClass())) {
        // a constant is converted to the class of the value of the record it is compared with; otherwise which operand is converted
        // depends on the two values, never on the side they stand on, so a = b and b = a agree: a boolean equals no number, a text is
        // read as the value it is compared with, a scalar as the list it is compared with (issue #14487)
        switch (OperandComparison.conversionSide(left, right, againstConstant)) {
        case OperandComparison.NO_PAIR:
          return false;
        case OperandComparison.CONVERT_LEFT:
          left = OperandComparison.convertOrNull(null, database, left, right.getClass());
          break;
        default:
          right = OperandComparison.convertOrNull(rightConversion, database, right, left.getClass());
        }
        if (left == null || right == null)
          return false;
      }
      if (left instanceof byte[] bytes && right instanceof byte[] bytes1) {
        return Arrays.equals(bytes, bytes1);
      }
      // A conversion into a collection (a value into the list it is compared with) is compared by the collection arms above, so
      // the comparator's own element rule is never reached with a pair of collections (issue #10736)
      if ((isSequence(left) && isSequence(right)) || (left instanceof Map && right instanceof Map))
        return equals(database, left, right, null);
      return BinaryComparator.equals(left, right);
    } catch (final Exception ignore) {
      return false;
    }
  }

  /**
   * The identity of {@code value} when it is a lightweight edge, as a record or as the row that holds one, otherwise null. Costs a
   * value that is no record two type checks.
   */
  private static LightEdgeRID lightEdgeOf(final Object value) {
    final RID identity;
    if (value instanceof Identifiable identifiable)
      identity = identifiable.getIdentity();
    else if (value instanceof Result result && result.isElement())
      identity = result.getElement().get().getIdentity();
    else
      return null;
    return identity instanceof LightEdgeRID light ? light : null;
  }

  /** A collection, or an array that is a sequence of values: any array but a {@code byte[]}, which is a BINARY scalar. */
  private static boolean isSequence(final Object value) {
    return OperandComparison.isSequence(value);
  }

  /**
   * Whether the first property of a sub-query row is matched item by item: a collection, an iterable or an array. A map is one
   * value, not a collection of its values (#14729), and a {@code byte[]} is a BINARY scalar, not a sequence of bytes, as the literal
   * list and LET forms read them.
   */
  private static boolean isMatchedItemByItem(final Object fieldValue) {
    return MultiValue.isMultiValue(fieldValue) && !(fieldValue instanceof Map) && !(fieldValue instanceof byte[]);
  }

  /**
   * Two collections or arrays under the element rule of {@code =}: two sets hold no order and are equal when their elements pair off,
   * any other pair is compared in iteration order, a set against a list in the order the set iterates, as when it was converted into
   * a list before (issue #10736).
   */
  private static boolean sequencesEqual(final Database database, final Object left, final Object right) {
    if (left instanceof Set<?> set && right instanceof Set<?> set1)
      return BinaryComparator.setsEqual(set, set1, elementRule(database));
    return BinaryComparator.listsEqual(asCollection(left), asCollection(right), elementRule(database));
  }

  private static Collection<?> asCollection(final Object value) {
    return value instanceof Collection<?> collection ? collection : CollectionUtils.arrayToList(value);
  }

  /**
   * The element rule of two lists or maps compared in {@code database}: an element that is a string against a DATE or a DATETIME
   * is read in the database's format, as it is outside a list (issue #14885). Without a database, the shared rule.
   */
  private static BiPredicate<Object, Object> elementRule(final Database database) {
    return database == null ? NO_DATABASE_ELEMENT_RULE : (left, right) -> elementsEqual(database, left, right);
  }

  /** A pair of elements of two lists or maps: {@code =} itself, except that {@code null} is equal to {@code null} as it is in a list. */
  private static boolean elementsEqual(final Database database, final Object left, final Object right) {
    if (left == null || right == null)
      return left == null && right == null;
    // Two strings, or two numbers of one class, are most of the elements of a list: nothing above converts them, so they are
    // compared as the same-class arm of equals() would, without the checks for a Calendar, a Date subclass and a collection
    if (left.getClass() == right.getClass() && (left instanceof String || left instanceof Number))
      return BinaryComparator.equals(left, right);
    return equals(database, left, right, null);
  }

  // "=" semantics, tried both ways like the list form of IN (the other side is converted to the class of the column, or the column to
  // the class of the other side). Links keep plain equals() so a link never recurses (#9031); an Identifiable or Result on the other side
  // terminates too: a record with an identity goes straight to RID equality and a Result cannot form a cycle.
  private static boolean valueEquals(final Database database, final Object fieldValue, final Object other) {
    return valueEquals(database, fieldValue, other, false);
  }

  /**
   * @param againstConstant true when {@code other} is a value of the record and {@code fieldValue} a value of a sub-query row, which is
   *                        then converted to it as a constant is (issue #14487): a LIST property against an item of the row reads the item as
   *                        the singleton list it holds (#9028)
   */
  private static boolean valueEquals(final Database database, final Object fieldValue, final Object other, final boolean againstConstant) {
    if (fieldValue.equals(other))
      return true;
    if (fieldValue instanceof Identifiable || fieldValue instanceof Result)
      return false;
    // same class or two numbers: the comparison is symmetric, so the reverse call would repeat the one that just failed
    if (other == null)
      return false;
    if (againstConstant)
      return equals(database, other, fieldValue, null, true);
    if (fieldValue.getClass() == other.getClass() || (fieldValue instanceof Number && other instanceof Number))
      return equals(database, fieldValue, other, null);
    return equals(database, other, fieldValue, null) || equals(database, fieldValue, other, null);
  }

  protected static boolean comparesValues(final Database database, Object value, final Identifiable record, final boolean iConsiderIn) {
    // ORID && RECORD
    final RID other = record.getIdentity();

    if (record instanceof Document document && record.getIdentity() == null) {
      // DOCUMENT AS RESULT OF SUB-QUERY: GET THE FIRST FIELD IF ANY
      final Set<String> firstFieldName = document.getPropertyNames();
      if (!firstFieldName.isEmpty()) {
        final Object fieldValue = document.get(firstFieldName.iterator().next());
        if (fieldValue != null) {
          if (iConsiderIn && isMatchedItemByItem(fieldValue)) {
            for (final Object o : MultiValue.getMultiValueIterable(fieldValue, false)) {
              if (o != null && valueEquals(database, o, value))
                return true;
            }
          }

          return valueEquals(database, fieldValue, value);
        }
      }
      return false;
    }

    if (value instanceof String string && RID.is(value))
      value = new RID(string);

    return other.equals(value);
  }

  protected static boolean comparesValues(final Database database, final Object iValue, final Result iRecord, final boolean iConsiderIn) {
    return comparesValues(database, iValue, iRecord, iConsiderIn, false);
  }

  private static boolean comparesValues(final Database database, final Object iValue, final Result iRecord, final boolean iConsiderIn,
      final boolean againstConstant) {
    if (iRecord.isElement()) {
      return comparesValues(database, iValue, iRecord.getElement().get(), iConsiderIn);
    }

    if (iRecord.equals(iValue)) {
      return true;
    }
    // ODOCUMENT AS RESULT OF SUB-QUERY: GET THE FIRST FIELD IF ANY
    final Set<String> firstFieldName = iRecord.getPropertyNames();
    if (!firstFieldName.isEmpty()) {
      final Object fieldValue = iRecord.getProperty(firstFieldName.iterator().next());
      if (fieldValue != null) {
        if (iConsiderIn && isMatchedItemByItem(fieldValue)) {
          for (final Object o : MultiValue.getMultiValueIterable(fieldValue, false)) {
            if (o != null && valueEquals(database, o, iValue, againstConstant))
              return true;
          }
        }

        return valueEquals(database, fieldValue, iValue, againstConstant);
      }
    }
    return false;

  }
}
