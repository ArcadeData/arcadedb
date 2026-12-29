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
package com.arcadedb.serializer;

import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Identifiable;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.FileUtils;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.chrono.ChronoLocalDate;
import java.time.chrono.ChronoLocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;
import java.util.function.BiPredicate;

import static com.arcadedb.utility.CollectionUtils.arrayToList;

public class BinaryComparator {
  /** What {@link #compareInstants} answers when either operand has no exact instant. */
  private static final int      NOT_INSTANTS    = Integer.MIN_VALUE;
  /** {@link #epochSecond} of a value that is no point in time: no instant has it. */
  private static final long     NO_EPOCH_SECOND = Long.MIN_VALUE;
  /**
   * {@code java.sql.Timestamp}, which holds nanoseconds its {@code Date.getTime()} drops, or null on a runtime image without the
   * java.sql module: looked up rather than named, so this class links without it.
   */
  private static final Class<?> SQL_TIMESTAMP   = optionalClass("java.sql.Timestamp");

  public int compare(final Object value1, final byte type1, final Object value2, final byte type2) {
    if (value1 == null) {
      if (value2 == null)
        return 0;
      else
        return -1;
    } else if (value2 == null)
      return 1;

    switch (type1) {
    case BinaryTypes.TYPE_INT:
    case BinaryTypes.TYPE_SHORT:
    case BinaryTypes.TYPE_BYTE:
      // Always widen the other operand to its own natural width instead of narrowing it to type1's width:
      // narrowing a wider or floating operand (e.g. a `long` outside `int` range via intValue(), or a fractional
      // `double` via intValue()) can silently truncate it onto the wrong side of value1, which breaks the
      // antisymmetry every comparator must honour (issue #5900).
      return compareNarrowIntegral((Number) value1, type2, value2);

    case BinaryTypes.TYPE_LONG:
      // Same rationale as the INT/SHORT/BYTE case above: a fractional DECIMAL/FLOAT/DOUBLE narrowed via
      // longValue() drops its fraction and can land on the wrong side of value1, the same antisymmetry bug
      // with LONG as type1 instead (#5900 review follow-up).
      return compareWideningLong((Number) value1, type2, value2);

    case BinaryTypes.TYPE_STRING: {
      if (value1 instanceof byte[] bytes1) {
        if (value2 instanceof byte[] bytes)
          return UnsignedBytesComparator.BEST_COMPARATOR.compare(bytes1, bytes);
        else
          return UnsignedBytesComparator.BEST_COMPARATOR.compare(bytes1,
              ((String) value2).getBytes(DatabaseFactory.getDefaultCharset()));
      }

      switch (type2) {
      case BinaryTypes.TYPE_INT:
      case BinaryTypes.TYPE_SHORT:
      case BinaryTypes.TYPE_BYTE:
      case BinaryTypes.TYPE_LONG:
      case BinaryTypes.TYPE_FLOAT:
      case BinaryTypes.TYPE_DOUBLE:
      case BinaryTypes.TYPE_DECIMAL:
      case BinaryTypes.TYPE_BOOLEAN:
      case BinaryTypes.TYPE_DATE:
      case BinaryTypes.TYPE_DATETIME:
      case BinaryTypes.TYPE_DATETIME_SECOND:
      case BinaryTypes.TYPE_DATETIME_MICROS:
      case BinaryTypes.TYPE_DATETIME_NANOS:
        // A String value1 against a numeric/boolean/date value2 must agree with the reverse call - delegate to
        // the other side's own comparator and negate, rather than falling through to a lexicographic compareTo()
        // that silently ignores type2 and breaks antisymmetry the same way the narrowing branches did before this
        // fix (e.g. compare("2", STRING, 10, INT) and its reverse both answered "greater"). The DATE/DATETIME
        // branch below already parses a String operand via DateUtils.dateTimeToTimestampInferringStringPrecision(),
        // so this reuses that parsing rather than duplicating it (issue #5947).
        return -compare(value2, type2, value1, type1);

      default:
        // TWO STRINGS ARE ORDERED THE WAY THE PAGES ORDER THEM - BY UNSIGNED UTF-8 BYTES, NOT BY UTF-16 CODE UNITS.
        // String.compareTo() disagrees with the page order for any non-BMP character (a surrogate pair, 0xD800-0xDBFF
        // lead unit, but a 0xF0-0xF4 lead byte) against a BMP character above U+E000, so the range cursor's stop
        // condition, which compares the un-encoded bounds through here, ended a scan before emitting anything
        // (issue #6997)
        return compareStrings((String) value1, value2.toString());
      }
    }

    case BinaryTypes.TYPE_DOUBLE:
    case BinaryTypes.TYPE_FLOAT: {
      // FLOAT widens into double (the reverse direction is what loses precision), so both share this branch
      // instead of FLOAT narrowing the other operand down to float's 24-bit mantissa - the same
      // narrow-instead-of-widen bug as INT/SHORT/BYTE/LONG, just for the floating types (#5900 review
      // follow-up). The widening itself goes through toDouble(), not doubleValue(), so it reads the float's
      // decimal rather than reproducing its rounding error (#7609).
      switch (type2) {
      case BinaryTypes.TYPE_INT:
      case BinaryTypes.TYPE_SHORT:
      case BinaryTypes.TYPE_LONG:
      case BinaryTypes.TYPE_DATETIME:
      case BinaryTypes.TYPE_DATE:
      case BinaryTypes.TYPE_DATETIME_SECOND:
      case BinaryTypes.TYPE_DATETIME_MICROS:
      case BinaryTypes.TYPE_DATETIME_NANOS:
      case BinaryTypes.TYPE_BYTE:
        // Exact for an integral operand past 2^53 where a double is not, and delegating rather than duplicating
        // keeps this direction answering the negation of its reverse - the antisymmetry the narrowing branches
        // used to break (#5900) and the 2^53 band would break again (#7628). temporalAsLong, not a Number cast:
        // a temporal operand is materialised through the configured implementation and need not be a Number.
        return -compareIntegralAgainstFloating(temporalAsLong(value2, type2), (Number) value1, type1);

      case BinaryTypes.TYPE_DECIMAL:
        // The DECIMAL branch of this same method compares exactly; going through double here instead would make
        // this call and its reverse disagree on any decimal carrying more precision than a double holds (#7628).
        return -compare(value2, type2, value1, type1);
      }

      final double v1 = toDouble(value1, type1);
      final double v2;

      switch (type2) {
      case BinaryTypes.TYPE_FLOAT:
      case BinaryTypes.TYPE_DOUBLE:
        v2 = toDouble(value2, type2);
        break;

      case BinaryTypes.TYPE_BOOLEAN:
        v2 = (Boolean) value2 ? 1 : 0;
        break;

      case BinaryTypes.TYPE_STRING:
        v2 = Double.parseDouble((String) value2);
        break;

      default:
        return -1;
      }

      return compareDoubles(v1, v2);
    }

    case BinaryTypes.TYPE_BOOLEAN: {
      final int v1 = (Boolean) value1 ? 1 : 0;

      switch (type2) {
      case BinaryTypes.TYPE_INT:
      case BinaryTypes.TYPE_SHORT:
      case BinaryTypes.TYPE_BYTE:
      case BinaryTypes.TYPE_LONG:
      case BinaryTypes.TYPE_DECIMAL:
      case BinaryTypes.TYPE_FLOAT:
      case BinaryTypes.TYPE_DOUBLE:
        // Reuse the same widening comparator INT/SHORT/BYTE use as type1: narrowing a wide/floating operand to a
        // `byte` here would be the identical truncation bug this class just eliminated for those three (#5900).
        return compareNarrowIntegral(v1, type2, value2);

      case BinaryTypes.TYPE_BOOLEAN:
        return Integer.compare(v1, (Boolean) value2 ? 1 : 0);

      case BinaryTypes.TYPE_STRING:
        return Integer.compare(v1, Boolean.parseBoolean((String) value2) ? 1 : 0);

      case BinaryTypes.TYPE_DATE:
      case BinaryTypes.TYPE_DATETIME:
      case BinaryTypes.TYPE_DATETIME_SECOND:
      case BinaryTypes.TYPE_DATETIME_MICROS:
      case BinaryTypes.TYPE_DATETIME_NANOS:
        // A boolean is not a point in time: refused here exactly as the temporal arm below refuses it, so both
        // directions agree (issue #7754).
        throw unsupportedPair(type1, type2);

      default:
        return -1;
      }
    }
    case BinaryTypes.TYPE_DATE:
    case BinaryTypes.TYPE_DATETIME:
    case BinaryTypes.TYPE_DATETIME_SECOND:
    case BinaryTypes.TYPE_DATETIME_MICROS:
    case BinaryTypes.TYPE_DATETIME_NANOS: {
      // A BOOLEAN operand has no timestamp meaning and dateTimeToTimestampInferringStringPrecision has no case for
      // it (it answered null, which NPE'd on unboxing). The BOOLEAN arm above refuses the reverse pair the same way,
      // so both directions agree (issue #7754).
      if (type2 == BinaryTypes.TYPE_BOOLEAN || value2 instanceof Boolean)
        throw unsupportedPair(type1, type2);
      // Two points in time compare by their exact instant. The epoch count below saturates outside the range its unit holds
      // (1677-2262 in nanoseconds), so two instants past it on one side compared equal: a DATE past the millisecond range
      // (issue #11625), and a DATETIME before 1677 against a lookup key with a nanosecond digit (issue #15004). A string keeps
      // the conversion: it never raises the unit, and is read at the precision of the other operand
      final int exact = compareInstants(value1, value2);
      if (exact != NOT_INSTANTS)
        return exact;
      final ChronoUnit higherPrecision = DateUtils.getHigherPrecision(value1, value2);
      final Long v1 = DateUtils.dateTimeToTimestampInferringStringPrecision(value1, higherPrecision);
      final Long v2 = DateUtils.dateTimeToTimestampInferringStringPrecision(value2, higherPrecision);
      // A value the conversion has no case for answers null: refuse the pair instead of NPE-ing on the unboxing (issue #8921)
      if (v1 == null || v2 == null)
        throw unsupportedPair(type1, type2);
      return Long.compare(v1, v2);
    }

    case BinaryTypes.TYPE_OFFSET_TIME:
      if (type2 == BinaryTypes.TYPE_OFFSET_TIME)
        // By the instant of the day, then by the offset (west to east): the openCypher order, which answers 0 exactly when
        // OffsetTime.equals() does. Stopping at the instant made one index key of two values the row filter tells apart, so
        // creating an index changed what a query returned (issue #9648)
        return ((OffsetTime) value1).compareTo((OffsetTime) value2);
      throw unsupportedPair(type1, type2);

    case BinaryTypes.TYPE_LOCAL_TIME:
      if (type2 == BinaryTypes.TYPE_LOCAL_TIME)
        return Long.compare(((LocalTime) value1).toNanoOfDay(), ((LocalTime) value2).toNanoOfDay());
      throw unsupportedPair(type1, type2);

    case BinaryTypes.TYPE_ZONED_DATETIME:
      if (type2 == BinaryTypes.TYPE_ZONED_DATETIME)
        return compareZoned(zonedOf(value1), zonedOf(value2));
      throw unsupportedPair(type1, type2);

    case BinaryTypes.TYPE_LOCAL_DATETIME:
      // only held by a property nothing declares, whose index keys are STRING: an index never orders it against another kind
      if (type2 == BinaryTypes.TYPE_LOCAL_DATETIME)
        return ((LocalDateTime) value1).compareTo((LocalDateTime) value2);
      throw unsupportedPair(type1, type2);

    case BinaryTypes.TYPE_DURATION:
      if (type2 == BinaryTypes.TYPE_DURATION) {
        final CypherDuration d1 = (CypherDuration) value1;
        final CypherDuration d2 = (CypherDuration) value2;
        int result = Long.compare(d1.getMonths(), d2.getMonths());
        if (result == 0)
          result = Long.compare(d1.getDays(), d2.getDays());
        if (result == 0)
          result = Long.compare(d1.getSeconds(), d2.getSeconds());
        if (result == 0)
          result = Integer.compare(d1.getNanosAdjustment(), d2.getNanosAdjustment());
        return result;
      }
      throw unsupportedPair(type1, type2);

    case BinaryTypes.TYPE_BINARY: {
      switch (type2) {
      case BinaryTypes.TYPE_BINARY: {
        // Handle both byte[] and Binary objects
        if (value1 instanceof byte[] bytes1) {
          if (value2 instanceof byte[] bytes2) {
            return UnsignedBytesComparator.BEST_COMPARATOR.compare(bytes1, bytes2);
          } else if (value2 instanceof Binary binary2) {
            return -compareBytes(binary2.getContent(), bytes1);
          }
        } else if (value1 instanceof Binary binary1) {
          if (value2 instanceof byte[] bytes2) {
            return compareBytes(binary1.getContent(), bytes2);
          } else if (value2 instanceof Binary binary2) {
            return binary1.compareTo(binary2);
          }
        }
        throw new IllegalArgumentException(
            "Invalid binary type for comparison: " + value1.getClass() + " and " + value2.getClass());
      }
      }
      throw new UnsupportedOperationException("Comparing binary types");
    }

    case BinaryTypes.TYPE_DECIMAL: {
      switch (type2) {
      case BinaryTypes.TYPE_INT:
        return ((BigDecimal) value1).compareTo(new BigDecimal((Integer) value2));
      case BinaryTypes.TYPE_SHORT:
        return ((BigDecimal) value1).compareTo(new BigDecimal((Short) value2));
      case BinaryTypes.TYPE_LONG:
        return ((BigDecimal) value1).compareTo(new BigDecimal((Long) value2));
      case BinaryTypes.TYPE_DATETIME:
      case BinaryTypes.TYPE_DATE:
      case BinaryTypes.TYPE_DATETIME_SECOND:
      case BinaryTypes.TYPE_DATETIME_MICROS:
      case BinaryTypes.TYPE_DATETIME_NANOS:
        // temporalAsLong, not a (Long) cast: a temporal column is materialised through the configured
        // implementation, so this arm threw ClassCastException for a LocalDate/LocalDateTime/Date value - the same
        // bug the integral and floating arms had. The three sub-millisecond types were missing outright and fell
        // through to the unsupported-pair IllegalArgumentException at the bottom of this method (found in review).
        return ((BigDecimal) value1).compareTo(BigDecimal.valueOf(temporalAsLong(value2, type2)));
      case BinaryTypes.TYPE_BYTE:
        return ((BigDecimal) value1).compareTo(new BigDecimal((Byte) value2));
      case BinaryTypes.TYPE_DECIMAL:
        return ((BigDecimal) value1).compareTo((BigDecimal) value2);
      case BinaryTypes.TYPE_FLOAT:
        // an infinity or NaN has no decimal form: ordered in double, the decimal clamped to the double range (issue #12694)
        if (!Type.isFinite((Float) value2))
          return compareDoubles(Type.finiteDoubleValue((BigDecimal) value1), ((Float) value2).doubleValue());
        return ((BigDecimal) value1).compareTo(Type.floatToBigDecimal((Float) value2));
      case BinaryTypes.TYPE_DOUBLE:
        if (!Type.isFinite((Double) value2))
          return compareDoubles(Type.finiteDoubleValue((BigDecimal) value1), (Double) value2);
        return ((BigDecimal) value1).compareTo(BigDecimal.valueOf((Double) value2));
      case BinaryTypes.TYPE_STRING:
        return ((BigDecimal) value1).compareTo(new BigDecimal((String) value2));
      }
      break;
    }

    case BinaryTypes.TYPE_COMPRESSED_RID:
    case BinaryTypes.TYPE_RID: {
      switch (type2) {
      case BinaryTypes.TYPE_COMPRESSED_RID:
      case BinaryTypes.TYPE_RID:
        return ((Identifiable) value1).getIdentity().compareTo(value2);
      }
    }

    case BinaryTypes.TYPE_LIST: {
      switch (type2) {
      case BinaryTypes.TYPE_LIST:
        final List v1 = value1.getClass().isArray() ? arrayToList(value1) : (List) value1;
        final List v2 = value2.getClass().isArray() ? arrayToList(value2) : (List) value2;

        // the total order of index keys: a lookup list with an element no stored element can be ordered against matches nothing
        // instead of throwing (issue #13425)
        return CollectionUtils.compareIndexKeys(v1, v2);
      }
      if (isArrayOfType(type2))
        return compareSequences(value1, value2);
      break;
    }

    case BinaryTypes.TYPE_ARRAY_OF_SHORTS:
    case BinaryTypes.TYPE_ARRAY_OF_INTEGERS:
    case BinaryTypes.TYPE_ARRAY_OF_LONGS:
    case BinaryTypes.TYPE_ARRAY_OF_FLOATS:
    case BinaryTypes.TYPE_ARRAY_OF_DOUBLES:
      // Element by element, a shorter array that is a prefix of a longer one first, as compareTo() orders them: an
      // LSM_TREE index on such a property compares its keys here, and had no order for them (issue #11596)
      if (isArrayOfType(type2) || type2 == BinaryTypes.TYPE_LIST)
        return compareSequences(value1, value2);
      break;

    case BinaryTypes.TYPE_MAP: {
      switch (type2) {
      case BinaryTypes.TYPE_MAP:
        return CollectionUtils.compare((Map) value1, (Map) value2);
      }
      break;
    }

    }

    throw unsupportedPair(type1, type2);
  }

  /**
   * The openCypher order of two zoned datetimes: by instant, then by offset (west to east), then by zone name - the order
   * {@code CypherDateTime} applies (issue #8300). It answers 0 exactly when {@code ZonedDateTime.equals()} does, which is
   * what evaluates a predicate when no index is used: the same instant in two zones is two values to Neo4j, to the row
   * filter and now to the index too, rather than one key the filter then tells apart (issue #9648).
   */
  private static int compareZoned(final ZonedDateTime value1, final ZonedDateTime value2) {
    final int cmp = value1.toInstant().compareTo(value2.toInstant());
    if (cmp != 0)
      return cmp;
    final int offsetCmp = Integer.compare(value1.getOffset().getTotalSeconds(), value2.getOffset().getTotalSeconds());
    return offsetCmp != 0 ? offsetCmp : value1.getZone().getId().compareTo(value2.getZone().getId());
  }

  /** An {@code OffsetDateTime} is serialized as the zoned datetime whose zone is its offset, so it compares as that. */
  private static ZonedDateTime zonedOf(final Object value) {
    return value instanceof OffsetDateTime offset ? offset.toZonedDateTime() : (ZonedDateTime) value;
  }

  /**
   * Two points in time by their epoch second, then by their nanosecond, which the full range of every java.time value has:
   * {@link #NOT_INSTANTS} when either operand is not one, left to the timestamp conversion. Nothing is allocated, but for a
   * {@code java.sql.Timestamp}.
   */
  private static int compareInstants(final Object a, final Object b) {
    final long secondA = epochSecond(a);
    if (secondA == NO_EPOCH_SECOND)
      return NOT_INSTANTS;
    final long secondB = epochSecond(b);
    if (secondB == NO_EPOCH_SECOND)
      return NOT_INSTANTS;
    final int result = Long.compare(secondA, secondB);
    return result != 0 ? result : Integer.compare(nanoOfSecond(a), nanoOfSecond(b));
  }

  /**
   * A date-time text as the date-time it names, exactly as the timestamp conversion parses it, and a bare epoch count as the instant
   * it names at the precision its digit count tells, exactly too: converted to nanoseconds, a count of seconds past 2262-04-11
   * saturated and compared equal to every date-time past it (issue #15004). Any other value as it is. Throws what the timestamp
   * conversion throws for a text it cannot read.
   */
  private static Object pointInTime(final Object value) {
    if (!(value instanceof String string))
      return value;
    return FileUtils.isLong(string) ? DateUtils.epochCountAsInstant(Long.parseLong(string)) : DateUtils.parseDateTime(null, string);
  }

  private static Class<?> optionalClass(final String name) {
    try {
      return Class.forName(name);
    } catch (final ClassNotFoundException | LinkageError e) {
      return null;
    }
  }

  /**
   * The epoch second of a DATE (its UTC midnight) or of a date-time, an openCypher one included, {@link #NO_EPOCH_SECOND} for any
   * other value.
   */
  private static long epochSecond(final Object value) {
    if (value instanceof LocalDateTime dateTime)
      return dateTime.toEpochSecond(ZoneOffset.UTC);
    if (value instanceof Instant instant)
      return instant.getEpochSecond();
    if (value instanceof LocalDate date)
      return date.toEpochDay() * 86_400L;
    if (value instanceof ZonedDateTime zoned)
      return zoned.toEpochSecond();
    if (value instanceof OffsetDateTime offset)
      return offset.toEpochSecond();
    // the milliseconds, as the timestamp conversion reads a Date (a java.sql.Date has no toInstant()). A java.sql.Timestamp has
    // the same second there: its getTime() carries the milliseconds of its nanoseconds, never a whole second of them
    if (value instanceof Date date)
      return Math.floorDiv(date.getTime(), 1_000L);
    if (value instanceof Calendar calendar)
      return Math.floorDiv(calendar.getTimeInMillis(), 1_000L);
    // last, so the engine's own classes pay nothing for them: the openCypher temporals that name a moment (issue #10441)
    if (value instanceof CypherDateTime dateTime)
      return dateTime.getValue().toEpochSecond();
    if (value instanceof CypherLocalDateTime dateTime)
      return dateTime.getValue().toEpochSecond(ZoneOffset.UTC);
    if (value instanceof CypherDate date)
      return date.getValue().toEpochDay() * 86_400L;
    return NO_EPOCH_SECOND;
  }

  /** The nanosecond of the second of a value {@link #epochSecond} answers for. */
  private static int nanoOfSecond(final Object value) {
    if (value instanceof LocalDateTime dateTime)
      return dateTime.getNano();
    if (value instanceof Instant instant)
      return instant.getNano();
    if (value instanceof ZonedDateTime zoned)
      return zoned.getNano();
    if (value instanceof OffsetDateTime offset)
      return offset.getNano();
    if (value instanceof Date date)
      // a java.sql.Timestamp keeps the nanoseconds getTime() drops, which a comparison against a DATE read before (issue #11625)
      return SQL_TIMESTAMP != null && SQL_TIMESTAMP.isInstance(date) ?
          date.toInstant().getNano() :
          (int) Math.floorMod(date.getTime(), 1_000L) * 1_000_000;
    if (value instanceof Calendar calendar)
      return (int) Math.floorMod(calendar.getTimeInMillis(), 1_000L) * 1_000_000;
    if (value instanceof CypherDateTime dateTime)
      return dateTime.getValue().getNano();
    if (value instanceof CypherLocalDateTime dateTime)
      return dateTime.getValue().getNano();
    return 0;
  }

  private static IllegalArgumentException unsupportedPair(final byte type1, final byte type2) {
    return new IllegalArgumentException("Comparison between type " + type1 + " and " + type2 + " not supported");
  }

  /**
   * Shared comparison for a {@code value1} declared as {@code INT}, {@code SHORT} or {@code BYTE} - all of which
   * fit losslessly in a Java {@code int} - against any {@code type2}. The other operand is promoted to whichever
   * width it actually needs (int/long/double) rather than narrowed to {@code value1}'s declared width, so no
   * operand is ever truncated.
   */
  private static int compareNarrowIntegral(final Number value1, final byte type2, final Object value2) {
    switch (type2) {
    case BinaryTypes.TYPE_INT:
    case BinaryTypes.TYPE_SHORT:
    case BinaryTypes.TYPE_BYTE:
      return Integer.compare(value1.intValue(), ((Number) value2).intValue());

    case BinaryTypes.TYPE_BOOLEAN:
      return Integer.compare(value1.intValue(), (Boolean) value2 ? 1 : 0);

    case BinaryTypes.TYPE_LONG:
      return Long.compare(value1.longValue(), ((Number) value2).longValue());

    case BinaryTypes.TYPE_DATETIME:
    case BinaryTypes.TYPE_DATE:
    case BinaryTypes.TYPE_DATETIME_SECOND:
    case BinaryTypes.TYPE_DATETIME_MICROS:
    case BinaryTypes.TYPE_DATETIME_NANOS:
      return Long.compare(value1.longValue(), temporalAsLong(value2, type2));

    case BinaryTypes.TYPE_DECIMAL:
    case BinaryTypes.TYPE_FLOAT:
    case BinaryTypes.TYPE_DOUBLE:
      return compareIntegralAgainstFloating(value1.longValue(), (Number) value2, type2);

    case BinaryTypes.TYPE_STRING:
      return compareAgainstNumericString(value1, (String) value2);

    default:
      return -1;
    }
  }

  /**
   * The {@code long} a temporal operand compares as.
   * <p>
   * A temporal column is STORED as a long but MATERIALISED through the configured
   * {@code arcadedb.dateTimeImplementation}/{@code dateImplementation}, so a value reaching this comparator can be
   * a {@code LocalDateTime}, {@code Date}, {@code Calendar}, {@code ZonedDateTime} or {@code Instant} just as
   * easily as a {@code Number}. Casting it straight to {@code Number} threw {@code ClassCastException} - for
   * {@code DATE} and {@code DATETIME} that predates this class's current shape, and #7628 extended the same cast
   * to the three sub-millisecond types, turning their wrong answer into a crash instead of fixing it (found
   * in review).
   * <p>
   * The conversion is the one the {@code DATE}/{@code DATETIME} branch of {@link #compare} already applies in the
   * opposite direction, which is why that direction answered instead of throwing - so normalising here is what
   * makes the two agree rather than a second opinion about what a timestamp means.
   *
   * @param value the operand, a {@link Number} or any supported temporal representation
   * @param type  its {@link BinaryTypes} code, which fixes the precision its long is counted in
   */
  private static long temporalAsLong(final Object value, final byte type) {
    // The stored form, and the overwhelmingly common one on an index seek: no conversion, no allocation.
    if (value instanceof Number number)
      return number.longValue();
    // A DATE's long is a count of DAYS, not a timestamp at some sub-day precision, so it converts through its own
    // helper - the one BinarySerializer writes and reads it with. Asking dateTimeToTimestamp* for a DATE raises
    // IllegalArgumentException, which would trade one thrown exception for another.
    if (type == BinaryTypes.TYPE_DATE)
      return DateUtils.dateToEpochDays(value);
    return DateUtils.dateTimeToTimestampInferringStringPrecision(value, DateUtils.getPrecisionFromBinaryType(type));
  }

  /**
   * Widens a numeric operand to {@code double} for comparison. A {@code FLOAT} goes through its decimal form
   * ({@link Type#widenFloat}) rather than {@link Number#doubleValue()}: the primitive widening is exact on the
   * bits and so reproduces the single precision rounding error as a double, which would make this comparator
   * disagree with {@link #equals(Object, Object)} - that one routes through {@link Type#castComparableNumber},
   * which reads the decimal. The two entry points of this class have to answer the same (issue #7609, the same
   * invariant #6997 established for strings).
   *
   * @param value the operand (never {@code null})
   * @param type  its {@link BinaryTypes} code
   *
   * @return the operand as a double
   */
  private static double toDouble(final Object value, final byte type) {
    if (type == BinaryTypes.TYPE_FLOAT)
      return Type.widenFloat((Float) value);
    return ((Number) value).doubleValue();
  }

  /**
   * Shared comparison for a {@code value1} declared as {@code LONG} (or a timestamp type using the same
   * {@code long} representation) against any {@code type2}. {@code INT}/{@code SHORT}/{@code BYTE} widen
   * losslessly into {@code long} so they join the same-width bucket here, unlike in
   * {@link #compareNarrowIntegral}; a {@code DECIMAL}/{@code FLOAT}/{@code DOUBLE} operand is promoted to
   * {@code double} rather than narrowed via {@code longValue()}, which would silently drop its fraction.
   */
  private static int compareWideningLong(final Number value1, final byte type2, final Object value2) {
    switch (type2) {
    case BinaryTypes.TYPE_INT:
    case BinaryTypes.TYPE_SHORT:
    case BinaryTypes.TYPE_BYTE:
    case BinaryTypes.TYPE_LONG:
      return Long.compare(value1.longValue(), ((Number) value2).longValue());

    case BinaryTypes.TYPE_DATETIME:
    case BinaryTypes.TYPE_DATE:
    case BinaryTypes.TYPE_DATETIME_SECOND:
    case BinaryTypes.TYPE_DATETIME_MICROS:
    case BinaryTypes.TYPE_DATETIME_NANOS:
      return Long.compare(value1.longValue(), temporalAsLong(value2, type2));

    case BinaryTypes.TYPE_BOOLEAN:
      return Long.compare(value1.longValue(), (Boolean) value2 ? 1L : 0L);

    case BinaryTypes.TYPE_DECIMAL:
    case BinaryTypes.TYPE_FLOAT:
    case BinaryTypes.TYPE_DOUBLE:
      return compareIntegralAgainstFloating(value1.longValue(), (Number) value2, type2);

    case BinaryTypes.TYPE_STRING:
      return compareAgainstNumericString(value1, (String) value2);

    default:
      return -1;
    }
  }

  /**
   * Compares an integral operand against a {@code DECIMAL}/{@code FLOAT}/{@code DOUBLE} one. The natural meeting
   * point is {@code double}, but it is only lossless while both operands fit in its 53-bit mantissa: a {@code long}
   * past 2^53 shares its double with the neighbours two or more apart from it, and a {@code DECIMAL} carries
   * arbitrary precision by definition. Either of those routes the pair through {@link BigDecimal} instead, so this
   * comparator keeps answering what the {@code DECIMAL} branch of {@link #compare} and
   * {@link Type#castComparableNumber} answer for the same pair - the three have to agree, or ordering and equality
   * disagree at the same magnitude (issues #7609, #7614, #7628).
   * <p>
   * NaN and the infinities have no decimal form at all and stay in {@code double}, where {@link Double#compare}
   * already orders them totally.
   *
   * @param value1 the integral operand, exact as a {@code long}
   * @param value2 the floating point or decimal operand
   * @param type2  {@code value2}'s {@link BinaryTypes} code
   *
   * @return the sign of {@code value1 - value2}
   */
  private static int compareIntegralAgainstFloating(final long value1, final Number value2, final byte type2) {
    if (type2 == BinaryTypes.TYPE_DECIMAL)
      return BigDecimal.valueOf(value1).compareTo((BigDecimal) value2);

    if (Type.isExactAsDouble(value1) || !Type.isFinite(value2))
      return compareDoubles(value1, toDouble(value2, type2));

    return BigDecimal.valueOf(value1).compareTo(Type.floatingToBigDecimal(value2));
  }

  /**
   * Widens to whichever precision the string's own format needs - {@code double} for a fractional/exponent
   * literal or one of the {@code Double} special values, {@code long} otherwise - so an integral string is
   * compared without the precision loss a double round-trip would introduce for large longs, and a fractional
   * string doesn't hard-fail a {@code long} parse. {@code value1} is always integral here: this helper is only
   * reached from {@link #compareNarrowIntegral} and {@link #compareWideningLong}, both of which declare
   * {@code value1} as {@code INT}/{@code SHORT}/{@code BYTE}/{@code LONG}.
   * <p>
   * An integral string outside {@code long}'s range (e.g. 20+ digits, issue #5945) falls back to
   * {@link BigDecimal}, which compares it exactly rather than losing precision through a {@code double}
   * round-trip. The same catch also covers a string that isn't numeric at all (e.g. {@code "abc"}): the
   * {@code BigDecimal} constructor throws its own {@code NumberFormatException} for that case, so behaviour is
   * unchanged there, this method has never guaranteed a result for a non-numeric string.
   */
  private static int compareAgainstNumericString(final Number value1, final String string) {
    switch (string) {
    case "NaN":
    case "+NaN":
    case "-NaN":
    case "Infinity":
    case "+Infinity":
    case "-Infinity":
      return compareDoubles(value1.doubleValue(), Double.parseDouble(string));
    }

    if (string.indexOf('.') >= 0 || string.indexOf('e') >= 0 || string.indexOf('E') >= 0)
      return compareDoubles(value1.doubleValue(), Double.parseDouble(string));

    try {
      return Long.compare(value1.longValue(), Long.parseLong(string));
    } catch (final NumberFormatException e) {
      return BigDecimal.valueOf(value1.longValue()).compareTo(new BigDecimal(string));
    }
  }

  public int compareBytes(final byte[] buffer1, final Binary buffer2) {
    if (buffer1 == null)
      return -1;
    if (buffer2 == null)
      return 1;

    final long b1Size = buffer1.length;
    final long b2Size = buffer2.getUnsignedNumber();

    final int minSize = (int) Math.min(b1Size, b2Size);

    // Compare bytes UNSIGNED to stay consistent with every other string/byte comparison in the engine
    // (UnsignedBytesComparator, the static compareBytes and compare() for TYPE_STRING). A signed comparison
    // sorts UTF-8 continuation/lead bytes (>= 0x80, negative as a Java byte) before ASCII, which desynchronizes
    // the LSM binary-search seek from the range-cursor stop condition and makes partial-prefix lookups on
    // composite indexes return rows of unrelated keys when the key holds accented/multi-byte characters (#5321).
    // The getUnsignedNumber() above consumed the stored run's length prefix, which is what leaves buffer2 sitting on
    // the first content byte that mismatch() reads from here.
    // The common prefix is skipped in bulk (issue #7840). mismatch() advances the position the way the
    // byte-at-a-time loop this replaces did, which is what lets the caller go straight on to the next component of a
    // composite key, so the differing byte is read back relative to where it left off rather than from a position
    // captured before the call.
    final int mismatch = buffer2.mismatch(buffer1, minSize);
    if (mismatch < 0)
      return Long.compare(b1Size, b2Size);

    return Integer.compare(buffer1[mismatch] & 0xFF, buffer2.getByte(buffer2.position() - 1) & 0xFF);
  }

  /**
   * The exact twin of {@link #equals(Object, Object)} for key matching inside hash chains, where the FLOAT/DOUBLE
   * looseness of {@link Type#numbersEqual} would let a Double key overwrite a Float one (issue #8882).
   */
  public static boolean equalsExact(final Object a, final Object b) {
    if (a instanceof BigDecimal && b instanceof BigDecimal)
      // scale-sensitive on purpose: BigDecimal.hashCode() is, and these keys pick their slot by hash
      return a.equals(b);
    if ((a instanceof List && b instanceof List) || (a instanceof Map && b instanceof Map))
      // the elements of a list or map key follow Object.equals() too, not the numeric rule equals() applies to them (issue #10448)
      return a.equals(b);
    if (!(a != null && b != null && !a.getClass().equals(b.getClass()) && a instanceof Number number && b instanceof Number number1))
      return equals(a, b);
    final Number[] pair = Type.castComparableNumber(number, number1);
    return pair[0].equals(pair[1]);
  }

  /** Numbers of different classes follow {@link Type#numbersEqual}: not transitive, so never a hash or grouping key. */
  public static boolean equals(final Object a, final Object b) {
    if (a == b)
      return true;
    else if (a == null || b == null)
      return false;
    else if (a instanceof String string && b instanceof String string1)
      return equalsString(string, string1);
    else if (a instanceof byte[] bytes && b instanceof byte[] bytes1)
      return equalsBytes(bytes, bytes1);
    else if (a instanceof Binary binary && b instanceof Binary binary1)
      return equalsBinary(binary, binary1);
    else if (!a.getClass().equals(b.getClass()) &&//
        a instanceof Number number && b instanceof Number number1) {
      return Type.numbersEqual(number, number1);
    } else if (a instanceof BigDecimal decimal && b instanceof BigDecimal decimal1)
      // compareTo, not equals(): 19.9 and 19.90 are one value, as the index, GROUP BY and the range answer
      return decimal.compareTo(decimal1) == 0;
    else if (a instanceof Double d && b instanceof Double d1)
      // Double.equals() separates -0.0 from 0.0, which IEEE 754, openCypher and the index all treat as one value (issue #8920)
      return d.equals(d1) || (d == 0.0d && d1 == 0.0d);
    else if (a instanceof Float f && b instanceof Float f1)
      return f.equals(f1) || (f == 0.0f && f1 == 0.0f);
    else if (a instanceof Date date && b instanceof Date date1 && !a.getClass().equals(b.getClass()))
      // one instant, from whichever side: java.sql.Timestamp.equals(Date) is false for a Date that is no Timestamp where
      // Date.equals(Timestamp) is true, so a Timestamp parameter on the left of "=" missed the very value it matched on the right
      // (issue #10595). Two values of one class keep their own equals(), which compares a Timestamp's nanoseconds too. The class is
      // not named: java.sql is not a module every runtime image of the engine carries
      return date.getTime() == date1.getTime();
    else if (a instanceof OffsetDateTime && b instanceof ZonedDateTime || a instanceof ZonedDateTime && b instanceof OffsetDateTime)
      // the zoned datetime an OffsetDateTime is stored and indexed as, so the filter answers what the index does (issue #9648)
      return zonedOf(a).equals(zonedOf(b));
    else if (a instanceof List<?> list && b instanceof List<?> list1)
      return listsEqual(list, list1, BinaryComparator::equals);
    else if (a instanceof Set<?> set && b instanceof Set<?> set1)
      // the element rule of a list holds for a set too: a set of Long and the same set of Integer are one value (issue #10736)
      return setsEqual(set, set1, BinaryComparator::equals);
    else if (a instanceof Map<?, ?> map && b instanceof Map<?, ?> map1)
      return mapsEqual(map, map1, BinaryComparator::equals);
    return a.equals(b);
  }

  /**
   * Two lists are equal when they have the same size and their elements are equal pairwise in order, each pair under
   * {@code elementEquals}. {@link #equals(Object, Object)} passes itself: a list of {@code Long} and the same list of
   * {@code Integer} are one value, as the scalars are (issue #10448). SQL {@code =} passes its own scalar rule, so that two values
   * it reports equal are equal as elements too - the same instant as a {@code Date} and as a {@code LocalDateTime} (issue
   * #10595) - instead of this class keeping a second equality that has to be kept in step with it. Any two collections are compared
   * this way, in the order they iterate: SQL {@code =} compares a set against a list so (issue #10736).
   *
   * @param elementEquals the rule for a pair of elements, either of which can be {@code null}
   */
  public static boolean listsEqual(final Collection<?> a, final Collection<?> b, final BiPredicate<Object, Object> elementEquals) {
    if (a.size() != b.size())
      return false;
    final Iterator<?> it = a.iterator();
    final Iterator<?> it1 = b.iterator();
    while (it.hasNext() && it1.hasNext())
      if (!elementEquals.test(it.next(), it1.next()))
        return false;
    return !it.hasNext() && !it1.hasNext();
  }

  /**
   * Two sets are equal when they have the same size and every element of one pairs off with a distinct element of the other under
   * {@code elementEquals}, whatever the order they iterate in (issue #10736). Sets that are equal by their own {@code equals()} are
   * answered without pairing: an element is equal to itself under every element rule. A sorted set asked for an element its
   * comparator cannot take throws instead of answering, and is then paired off like any other.
   * <p>
   * The pairing is quadratic in the size of the sets, and is reached only when {@code equals()} says no, typically for sets whose
   * elements differ by class only (a set of {@code Long} against one of {@code Integer}). Each element takes the first unpaired one
   * equal to it, which is exact for an element rule that is an equivalence, as both rules passed here are.
   *
   * @param elementEquals the rule for a pair of elements, either of which can be {@code null}
   */
  public static boolean setsEqual(final Set<?> a, final Set<?> b, final BiPredicate<Object, Object> elementEquals) {
    if (a.size() != b.size())
      return false;
    try {
      if (a.equals(b))
        return true;
    } catch (final RuntimeException e) {
      // a comparator that refuses the other set's elements: no answer, pair them off below. Not only a ClassCastException: a RID
      // compared with a String parses it and raises an IllegalArgumentException
    }
    final Object[] others = b.toArray();
    final boolean[] paired = new boolean[others.length];
    for (final Object element : a) {
      boolean found = false;
      for (int i = 0; i < others.length; i++)
        if (!paired[i] && elementEquals.test(element, others[i])) {
          paired[i] = true;
          found = true;
          break;
        }
      if (!found)
        return false;
    }
    return true;
  }

  /**
   * Two maps are equal when they hold the same keys and the values of each key are equal under {@code elementEquals}, so a value
   * of {@code Long} 1 and one of {@code Integer} 1 are one value (issue #10448) - and, under SQL {@code =}, so are the two
   * representations of one instant (issue #10595). The keys are matched by the map itself, that is by
   * {@code equals()}/{@code hashCode()}: a map keyed by {@code Long} 1 is not one keyed by {@code Integer} 1, as a document's MAP
   * property is keyed by String. A key mapped to {@code null} is a key, as in {@link Map#equals}.
   *
   * @param elementEquals the rule for a pair of values, either of which can be {@code null}
   */
  public static boolean mapsEqual(final Map<?, ?> a, final Map<?, ?> b, final BiPredicate<Object, Object> elementEquals) {
    if (a.size() != b.size())
      return false;
    for (final Map.Entry<?, ?> entry : a.entrySet()) {
      final Object other;
      try {
        final Object key = entry.getKey();
        other = b.get(key);
        if (other == null && !b.containsKey(key))
          return false;
      } catch (final ClassCastException | NullPointerException e) {
        // a sorted or null-hostile map asked for a key of a class it cannot hold: not one of its keys. Only the lookup is guarded, so
        // a failure of the comparison of the values below is not taken for a missing key
        return false;
      }
      if (!elementEquals.test(entry.getValue(), other))
        return false;
    }
    return true;
  }

  public static boolean equalsString(final String buffer1, final String buffer2) {
    if (buffer1 == null || buffer2 == null)
      return false;

    if (buffer1.isEmpty() && buffer2.isEmpty())
      return true;

    return equalsBytes(buffer1.getBytes(DatabaseFactory.getDefaultCharset()),
        buffer2.getBytes(DatabaseFactory.getDefaultCharset()));
  }

  public static boolean equalsBytes(final byte[] buffer1, final byte[] buffer2) {
    if (buffer1 == null || buffer2 == null)
      return false;

    if (buffer1.length != buffer2.length)
      return false;

    if (buffer1.length == 0)
      // BOTH EMPTY, SO EQUAL: THE FAST PATH BELOW WOULD READ INDEX -1 (ISSUE #6998)
      return true;

    if (buffer1[buffer1.length - 1] != buffer2[buffer2.length - 1])
      // OPTIMIZATION: CHECK THE LAST BYTE IF IT'S THE SAME FIRST
      return false;

    return equalsBytes(buffer1, buffer2, buffer1.length);
  }

  public static boolean equalsBinary(final Binary buffer1, final Binary buffer2) {
    if (buffer1 == null || buffer2 == null)
      return false;

    if (buffer1.size() != buffer2.size())
      return false;

    return equalsBytes(buffer1.getContent(), buffer2.getContent(), buffer1.size());
  }

  public static boolean equalsBytes(final byte[] buffer1, final byte[] buffer2, final int length) {
    if (length == 0)
      // NOTHING TO COMPARE, SO EQUAL, WHICHEVER COMPARATOR IMPLEMENTATION IS SELECTED (ISSUE #7890)
      return true;
    return UnsignedBytesComparator.BEST_COMPARATOR.equals(buffer1, buffer2, length);
  }

  /**
   * Compare 2 values. If strings or byte[] the unsafe native comparator will be used.
   */
  public static int compareTo(final Object a, final Object b) {
    if (a == null && b == null)
      return 0;
    else if (a != null && b == null)
      return 1;
    else if (a == null)
      return -1;
    else if (a instanceof String string && b instanceof String string1)
      return compareStrings(string, string1);
    else if (a instanceof byte[] bytes && b instanceof byte[] bytes1)
      return compareBytes(bytes, bytes1);
    else if (a instanceof Map map && b instanceof Map map1)
      return CollectionUtils.compare(map, map1);
    else if (a instanceof List<?> list && b instanceof List<?> list1)
      // Mirrors the Map arm above: TransactionIndexContext.ComparableKey already calls CollectionUtils.compare(List,
      // List) directly for exactly this pair, so this class' own fallthrough must agree instead of casting an
      // ArrayList to Comparable - which it is not - and throwing (issue #7879).
      return CollectionUtils.compare(list, list1);
    else if (isSequenceArray(a) ? isSequenceArray(b) || b instanceof List : isSequenceArray(b) && a instanceof List)
      // An ARRAY_OF_* value is a sequence, ordered with the lists element by element, as openCypher orders it (issue #10380): the
      // array has no compareTo, so two of them fell to a cast that threw, and ORDER BY to the text of their identity (issue #10697)
      return compareSequences(a, b);
    else if (a instanceof ChronoLocalDate aDate && b instanceof ChronoLocalDate bDate)
      return aDate.compareTo(bDate);
    else if (a instanceof ChronoLocalDateTime<?> aDate && b instanceof ChronoLocalDateTime<?> bDate)
      return aDate.compareTo(bDate);
    else if (a instanceof ZonedDateTime && (b instanceof ZonedDateTime || b instanceof OffsetDateTime)
        || a instanceof OffsetDateTime && b instanceof ZonedDateTime)
      // the ZONED_DATETIME order, not the timestamp below: the same instant in two zones is two values (issue #9648). Two
      // OffsetDateTime values keep the timestamp: undeclared, that class is stored as a DATETIME, which is an instant. So
      // across the three classes this is not one total order (two OffsetDateTime of one instant are equal here, and each
      // differs from a ZonedDateTime in a third zone): a property holds one of the two kinds, never both
      return compareZoned(zonedOf(a), zonedOf(b));
    else if (a instanceof OffsetTime aTime && b instanceof OffsetTime bTime)
      return aTime.compareTo(bTime);
    else if (DateUtils.isDate(a) || DateUtils.isDate(b)) {
      // The untyped twin of the refusal in the typed compare(): a Boolean has no timestamp meaning, and the helper
      // below answers null for it, which NPE'd on unboxing (issue #7754). The operators already catch this
      // IllegalArgumentException and report "not comparable".
      if (a instanceof Boolean || b instanceof Boolean)
        throw new IllegalArgumentException(
            "Comparison between " + a.getClass().getName() + " and " + b.getClass().getName() + " not supported");
      // the untyped twin of the exact-instant arm of the typed compare(): the NANOS conversion below saturates outside 1677-2262,
      // so two different instants there would compare equal (issues #11625, #15004). A string is the instant it names, a bare
      // epoch count included, which is what an index range bound of a DATETIME key is converted to (numericStringAsDateTime)
      final int exact = compareInstants(pointInTime(a), pointInTime(b));
      if (exact != NOT_INSTANTS)
        return exact;
      final Long timestampA = DateUtils.dateTimeToTimestampInferringStringPrecision(a, ChronoUnit.NANOS);
      final Long timestampB = DateUtils.dateTimeToTimestampInferringStringPrecision(b, ChronoUnit.NANOS);
      // The same refusal for every other operand the helper has no timestamp for (a list, a map): it answers null for them too, which
      // NPE'd on the unboxing of the comparison of a date against one (issue #10541)
      if (timestampA == null || timestampB == null)
        throw new IllegalArgumentException(
            "Comparison between " + a.getClass().getName() + " and " + b.getClass().getName() + " not supported");
      return timestampA.compareTo(timestampB);
    } else if (a instanceof Double da && b instanceof Double db)
      // Double.compareTo orders -0.0 below 0.0 (issue #8920)
      return compareDoubles(da, db);
    else if (a instanceof Float fa && b instanceof Float fb)
      return Float.compare(fa + 0.0f, fb + 0.0f);
    else if (a.getClass() == b.getClass())
      // Deliberately unguarded, unlike the class-mismatch branches below: two instances of the SAME class that
      // does not implement Comparable is exactly the case LtOperatorTest/GeOperatorTest/LeOperatorTest pin as
      // "genuinely not orderable" and expect to throw ClassCastException here (they wrap it in a try/catch and
      // fail the test if none is thrown), not to silently answer 0 from a class-name tiebreak that is identical
      // for both operands. A CodeRabbit suggestion to guard this arm with `a instanceof Comparable` was tried and
      // reverted for exactly that reason (issue #7879 review).
      return ((Comparable<Object>) a).compareTo(b);
    else if (a instanceof Number numberA && b instanceof Number numberB)
      // A schemaless property mixes boxed widths routinely - any value read back from JSON, or written by a
      // client that does not pin the width - so two different Number subclasses have to widen and compare rather
      // than fall through to the cast below, which throws ClassCastException for any two classes (issue #7879).
      return compareMixedNumbers(numberA, numberB);
    else if (a instanceof Comparable) {
      // Some types compare across a class mismatch on purpose - RID#compareTo(Object) parses a String operand
      // as "#bucket:position" and Gt/Lt/Ge/LeOperator rely on exactly that (issue #6188), throwing their own
      // IllegalArgumentException/IndexOutOfBoundsException for a string that isn't RID-shaped, which those
      // operators catch to report "not comparable" instead of failing the query. Try the real compareTo() first
      // and let any exception OTHER than ClassCastException propagate unchanged; only a ClassCastException - the
      // blind-cast failure of a compareTo() typed to its own class, e.g. String#compareTo(Object) on an Integer -
      // falls back to the class-name tiebreak below (issue #7879).
      try {
        return ((Comparable<Object>) a).compareTo(b);
      } catch (final ClassCastException e) {
        // The forward attempt failing does not mean the pair is incomparable: RID#compareTo(String) succeeds,
        // but the reverse call has String#compareTo(Object) blind-cast the RID and throw - and answering that
        // direction from the class-name tiebreak instead of the real (negated) comparison breaks antisymmetry
        // (CodeRabbit review, issue #7879). Try the reverse direction before giving up, still only absorbing
        // ClassCastException - a domain-specific exception from b's own compareTo() (e.g. RID's parse failure)
        // must propagate exactly as it would have from the forward attempt.
        if (b instanceof Comparable) {
          try {
            // Integer.compare(0, reversed), not -reversed: negating a raw compareTo() result overflows when it
            // is Integer.MIN_VALUE (-Integer.MIN_VALUE == Integer.MIN_VALUE in two's complement), silently
            // breaking antisymmetry for that one pair - the classic gotcha Effective Java's comparator item
            // warns against. Latent today (RID#compareTo() is hand-bounded to {-1, 0, 1}), but this is a
            // general-purpose utility, not RID-specific (CodeRabbit review, issue #7879).
            final int reversed = ((Comparable<Object>) b).compareTo(a);
            return Integer.compare(0, reversed);
          } catch (final ClassCastException e2) {
            // Neither direction knows how to compare the other: genuinely unrelated types, fall through.
          }
        }
        return a.getClass().getName().compareTo(b.getClass().getName());
      }
    }
    // a is not even a Comparable: the same class-name tiebreak CollectionUtils.compareKeys() uses for a
    // heterogeneous key set, so the order stays total and antisymmetric instead of throwing (issue #7879).
    return a.getClass().getName().compareTo(b.getClass().getName());
  }

  private static boolean isArrayOfType(final byte type) {
    return type == BinaryTypes.TYPE_ARRAY_OF_SHORTS || type == BinaryTypes.TYPE_ARRAY_OF_INTEGERS
        || type == BinaryTypes.TYPE_ARRAY_OF_LONGS || type == BinaryTypes.TYPE_ARRAY_OF_FLOATS
        || type == BinaryTypes.TYPE_ARRAY_OF_DOUBLES;
  }

  /** Any Java array but a {@code byte[]}, which is the BINARY scalar. */
  private static boolean isSequenceArray(final Object value) {
    return value.getClass().isArray() && !(value instanceof byte[]);
  }

  /**
   * Orders two sequences, an array that is no {@code byte[]} or a list, element by element as {@link CollectionUtils#compare(List, List)}
   * orders two lists, a shorter sequence that is a prefix of a longer one sorting first. Two arrays of one integral type are compared
   * without boxing their elements.
   */
  private static int compareSequences(final Object a, final Object b) {
    if (a instanceof int[] ints && b instanceof int[] ints1)
      return Arrays.compare(ints, ints1);
    if (a instanceof long[] longs && b instanceof long[] longs1)
      return Arrays.compare(longs, longs1);
    if (a instanceof short[] shorts && b instanceof short[] shorts1)
      return Arrays.compare(shorts, shorts1);

    // a list without constant-time access (a LinkedList) is read once into an array rather than walked by index
    final Object seqA = a instanceof List<?> list && !(list instanceof RandomAccess) ? list.toArray() : a;
    final Object seqB = b instanceof List<?> list && !(list instanceof RandomAccess) ? list.toArray() : b;
    final int sizeA = seqA instanceof List<?> list ? list.size() : Array.getLength(seqA);
    final int sizeB = seqB instanceof List<?> list ? list.size() : Array.getLength(seqB);
    final int length = Math.min(sizeA, sizeB);
    for (int i = 0; i < length; i++) {
      final Object elementA = seqA instanceof List<?> list ? list.get(i) : Array.get(seqA, i);
      final Object elementB = seqB instanceof List<?> list ? list.get(i) : Array.get(seqB, i);
      final int cmp = compareTo(elementA, elementB);
      if (cmp != 0)
        return cmp;
    }
    return Integer.compare(sizeA, sizeB);
  }

  /**
   * Orders two numbers by their value, the order {@link #compareTo(Object, Object)} gives them, without walking its arms for
   * every other kind first: a caller that already knows both operands are numbers (an aggregation, a sort comparator) pays one
   * class test per pair of the common classes. Two operands of one class compare in that class, negative zero equal to zero
   * ({@link #compareDoubles}); two of different classes widen as {@link #compareMixedNumbers} widens them, so an integer past
   * 2^53 is never read as the double it rounds to. NaN sorts above every other number.
   */
  public static int compareNumbers(final Number a, final Number b) {
    if (a instanceof Long longA && b instanceof Long longB)
      return Long.compare(longA, longB);
    if (a instanceof Double doubleA && b instanceof Double doubleB)
      return compareDoubles(doubleA, doubleB);
    if (a instanceof Integer intA && b instanceof Integer intB)
      return Integer.compare(intA, intB);
    if (a instanceof Float floatA && b instanceof Float floatB)
      return Float.compare(floatA + 0.0f, floatB + 0.0f);
    return compareMixedNumbers(a, b);
  }

  /**
   * Widens two {@link Number}s of different classes to a common precision and orders them - the value-side
   * counterpart of the numeric widening {@link #compare(Object, byte, Object, byte)} already applies to typed
   * operands. Two integral operands ({@code Byte}/{@code Short}/{@code Integer}/{@code Long}/{@code BigInteger})
   * meet in {@code long}, or in {@link BigInteger} when either actually is one, so magnitude is never lost.
   * {@code BigInteger} against a floating operand follows the same finite-double clamp every other
   * {@code BigInteger} comparison in this class uses ({@link Type#finiteDoubleValue}) so an enormous-but-finite
   * value never compares equal to an infinity. Two floating operands ({@code Float}/{@code Double}/
   * {@code BigDecimal}) meet in {@link BigDecimal} through {@link Type#floatingToBigDecimal} - exact for the
   * shortest decimal each reads as - unless either is NaN or infinite, where only {@code double} has an ordering
   * at all.
   */
  private static int compareMixedNumbers(final Number a, final Number b) {
    final boolean integralA = isIntegral(a);
    final boolean integralB = isIntegral(b);

    if (integralA && integralB) {
      if (a instanceof BigInteger || b instanceof BigInteger)
        return toBigInteger(a).compareTo(toBigInteger(b));
      return Long.compare(a.longValue(), b.longValue());
    }

    if (a instanceof BigInteger bigIntegerA)
      return compareBigIntegerAgainstFloating(bigIntegerA, b);
    if (b instanceof BigInteger bigIntegerB)
      return -compareBigIntegerAgainstFloating(bigIntegerB, a);

    if (integralA)
      return compareIntegralAgainstFloatingNumber(a.longValue(), b);
    if (integralB)
      return -compareIntegralAgainstFloatingNumber(b.longValue(), a);

    if (!Type.isFinite(a) || !Type.isFinite(b))
      // a decimal past the double range still orders below an infinity: clamped, not read as the infinity it overflows to (#12694)
      return compareDoubles(a instanceof BigDecimal decimalA ? Type.finiteDoubleValue(decimalA) : a.doubleValue(),
          b instanceof BigDecimal decimalB ? Type.finiteDoubleValue(decimalB) : b.doubleValue());
    return Type.floatingToBigDecimal(a).compareTo(Type.floatingToBigDecimal(b));
  }

  private static int compareBigIntegerAgainstFloating(final BigInteger a, final Number b) {
    if (b instanceof BigDecimal bigDecimal)
      return new BigDecimal(a).compareTo(bigDecimal);
    if (!Type.isFinite(b))
      return compareDoubles(Type.finiteDoubleValue(a), b.doubleValue());
    return new BigDecimal(a).compareTo(Type.floatingToBigDecimal(b));
  }

  private static int compareIntegralAgainstFloatingNumber(final long a, final Number b) {
    if (b instanceof BigDecimal bigDecimal)
      return BigDecimal.valueOf(a).compareTo(bigDecimal);
    if (Type.isExactAsDouble(a) || !Type.isFinite(b))
      // a Float reads as its shortest decimal (Type.widenFloat), as the typed path's toDouble() and every other arm of
      // compareMixedNumbers read it: its exact binary expansion can put an integer on the other side of the float and make
      // the order intransitive (issue #8252)
      return compareDoubles(a, b instanceof Float float1 ? Type.widenFloat(float1) : b.doubleValue());
    return BigDecimal.valueOf(a).compareTo(Type.floatingToBigDecimal(b));
  }

  private static boolean isIntegral(final Number value) {
    return value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long
        || value instanceof BigInteger;
  }

  private static BigInteger toBigInteger(final Number value) {
    return value instanceof BigInteger bigInteger ? bigInteger : BigInteger.valueOf(value.longValue());
  }

  /**
   * Orders two strings exactly as the unsigned UTF-8 encodings the LSM pages hold would order them, without encoding
   * either: UTF-8 byte order is Unicode code point order, and the only place UTF-16 code unit order departs from it is
   * the surrogate block ({@code 0xD800-0xDFFF}), which UTF-16 places BELOW {@code 0xE000-0xFFFF} while the code points
   * it encodes ({@code U+10000} and above) sort ABOVE every BMP character. The first differing pair of units is
   * therefore remapped so that the two blocks swap places, which is all it takes to sort UTF-16 as UTF-8.
   * <p>
   * This is the one ordering for a String pair, shared by {@link #compare(Object, byte, Object, byte)} and
   * {@link #compareTo(Object, Object)} so the two entry points cannot answer differently again (issue #6997). It also
   * sidesteps the two {@code byte[]} allocations that encoding both operands cost on every comparison, which the index
   * cursor pays once per key while it walks a range. Both sides used to encode with
   * {@link DatabaseFactory#getDefaultCharset()}, which is UTF-8 (issue #6998): the invariant this relies on.
   * <p>
   * The remap is only right for well-formed UTF-16. An isolated surrogate has no code point: the encoder writes the
   * replacement byte {@code '?'} for it, which sorts below almost everything, while the remap would sort it above the
   * whole BMP. So when the first difference sits on or right after a surrogate that is not part of a pair, the pages'
   * own encoding is compared instead - the rare path, and the only one that allocates.
   */
  public static int compareStrings(final String a, final String b) {
    final int aLength = a.length();
    final int bLength = b.length();
    final int length = Math.min(aLength, bLength);
    for (int i = 0; i < length; i++) {
      int ca = a.charAt(i);
      int cb = b.charAt(i);
      if (ca != cb) {
        if (isolatedSurrogateAround(a, i) || isolatedSurrogateAround(b, i))
          return compareBytes(a.getBytes(DatabaseFactory.getDefaultCharset()), b.getBytes(DatabaseFactory.getDefaultCharset()));

        if (ca >= 0xD800 && cb >= 0xD800) {
          // BOTH UNITS ARE IN THE SURROGATE-OR-ABOVE REGION, THE ONLY PLACE THE TWO ORDERS DISAGREE: MOVE THE SURROGATE
          // BLOCK ABOVE THE REST OF THE BMP, WHERE THE 4-BYTE UTF-8 FORM OF WHAT IT ENCODES SORTS
          ca += ca >= 0xE000 ? -0x800 : 0x2000;
          cb += cb >= 0xE000 ? -0x800 : 0x2000;
        }
        return ca - cb;
      }
    }
    return aLength - bLength;
  }

  /**
   * True when the unit at {@code i} is a surrogate without its partner, or when the unit before it is a high surrogate
   * that this unit does not complete: both shapes are encoded as a replacement byte rather than as the code point the
   * UTF-16-as-UTF-8 remap assumes.
   */
  private static boolean isolatedSurrogateAround(final String s, final int i) {
    final char c = s.charAt(i);
    if (Character.isHighSurrogate(c))
      return i + 1 >= s.length() || !Character.isLowSurrogate(s.charAt(i + 1));
    if (Character.isLowSurrogate(c))
      return i == 0 || !Character.isHighSurrogate(s.charAt(i - 1));
    return i > 0 && Character.isHighSurrogate(s.charAt(i - 1));
  }

  /**
   * {@link Double#compare} with negative zero equal to zero, as IEEE 754 and openCypher have it (issue #8920): the total order
   * {@code Double.compare} implements puts -0.0 below 0.0, so a stored -0.0 would be equal to 0.0 and less than it at once.
   * Adding 0.0 maps -0.0 onto 0.0 and changes no other value, NaN included, which keeps {@code Double.compare}'s total order.
   */
  public static int compareDoubles(final double a, final double b) {
    return Double.compare(a + 0.0, b + 0.0);
  }

  public static int compareBytes(final byte[] buffer1, final byte[] buffer2) {
    return UnsignedBytesComparator.BEST_COMPARATOR.compare(buffer1, buffer2);
  }

  /**
   * Rewrites a value whose SERIALIZED FORM distinguishes values this comparator treats as EQUAL, so that equal
   * values serialize to equal bytes.
   * <p>
   * Every index family eventually compares serialized key bytes rather than values: the LSM index hashes them for
   * its bloom filter, and the HASH index hashes them to route a key and then compares them raw to settle equality.
   * Wherever that happens, a type whose serialized form is STRICTER than the comparator breaks the index's notion
   * of key identity - two spellings of one key land in different places, so a lookup for one cannot find the other
   * and a unique constraint does not see the collision.
   * <p>
   * {@link BigDecimal} is that type, and negative zero the other (issue #8920). Serialization writes the SCALE followed by the
   * unscaled bytes, while the comparator goes through {@code BigDecimal.compareTo}, which ignores scale: {@code 5}
   * and {@code 5.00} are one key to the comparator and two byte strings to the serializer (issues #7613, #7767).
   * {@code stripTrailingZeros} maps every {@code compareTo}-equal BigDecimal onto one representation, which is the
   * same rule {@link Type#castComparableNumber} applies to a BigDecimal couple and
   * {@link Type#normalizeNumberForKey} applies to a GROUP BY key.
   * <p>
   * Lives here, next to the comparator whose notion of equality it reconciles the bytes with, so a future value
   * type in the same position has ONE place to be handled rather than one per index family.
   *
   * @param value the key component to canonicalize; {@code null} and every other type are returned unchanged
   *
   * @return the canonical representation, or {@code value} itself when it needs no rewriting
   */
  public static Object canonicalizeForByteEquality(final Object value) {
    final Object rewritten = rewriteForByteEquality(value);
    return rewritten != null ? rewritten : value;
  }

  /**
   * The key with every floating-point zero turned into negative zero, or null when it has none. A series compacted before
   * negative zero was canonicalised (issue #8920) hashed such a key under its negative spelling in the bloom filter, so a
   * lookup probes that spelling too.
   */
  public static Object[] withNegativeZeros(final Object[] keys) {
    Object[] negated = null;
    for (int i = 0; i < keys.length; i++) {
      final Object zero;
      if (keys[i] instanceof Double d && d == 0.0d)
        zero = -0.0d;
      else if (keys[i] instanceof Float f && f == 0.0f)
        zero = -0.0f;
      else
        continue;
      if (negated == null)
        negated = keys.clone();
      negated[i] = zero;
    }
    return negated;
  }

  /**
   * The array form of {@link #canonicalizeForByteEquality(Object)}, for a composite key.
   *
   * @return {@code keys} ITSELF when no component needed rewriting - which is every index that has no DECIMAL
   * component, i.e. this costs one instanceof per component and no allocation on the common path - and a rewritten
   * copy otherwise, leaving the caller's array untouched
   */
  public static Object[] canonicalizeForByteEquality(final Object[] keys) {
    Object[] canonical = keys;
    boolean copied = false;

    for (int i = 0; i < keys.length; i++) {
      final Object rewritten = rewriteForByteEquality(keys[i]);
      if (rewritten == null)
        continue;

      if (!copied) {
        canonical = keys.clone();
        copied = true;
      }
      canonical[i] = rewritten;
    }

    return canonical;
  }

  /**
   * The rule both public forms share, answering {@code null} for "this value already serializes the way the
   * comparator compares it". Saying it with {@code null} rather than by handing the value back unchanged is what
   * lets the array form tell "nothing to do" from "rewritten" without comparing object references.
   */
  private static Object rewriteForByteEquality(final Object value) {
    if (value instanceof BigDecimal decimal) {
      final BigDecimal stripped = decimal.stripTrailingZeros();
      // Equal scales mean equal unscaled values too (same number, same scale), so the bytes already match and the
      // original instance is kept rather than a copy of it.
      if (stripped.scale() != decimal.scale())
        return stripped;
    } else if (value instanceof Double d) {
      // -0.0 and 0.0 are one key to the comparator and two bit patterns to the serializer (issue #8920)
      if (d == 0.0d && Double.doubleToRawLongBits(d) != 0L)
        return 0.0d;
    } else if (value instanceof Float f) {
      if (f == 0.0f && Float.floatToRawIntBits(f) != 0)
        return 0.0f;
    }
    // A ZonedDateTime and an OffsetTime need no rewriting: the comparator tells two zones of one instant apart, as their
    // serialized bytes do (issue #9648)
    return null;
  }
}
