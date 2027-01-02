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
package com.arcadedb.index;

import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.utility.DateUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;

/**
 * Maps a numeric bound onto the keys of an integral index (BYTE, SHORT, INTEGER, LONG) without changing the answer
 * (issue #9021).
 * <p>
 * An index converts a bound to its key type before it seeks, and {@link Type#convert} truncates a fraction ({@code 12.5}
 * becomes {@code 12}) and wraps or clamps a value out of the key's range ({@code 1e19} becomes {@code Long.MAX_VALUE}). A
 * scan compares the exact values instead, so {@code i = 12.5} found the 12 through the index and nothing without it, and
 * {@code i < 12.5} lost the 12. A bound no key equals is therefore turned into the key that bounds the same set of keys,
 * inclusive: the smallest key above it for a lower bound, the largest key below it for an upper bound, and no key at all
 * for an equality. NaN reads as the greatest number, as the scan orders it.
 * <p>
 * A DATE key is integral too, a count of days: a datetime bound with a time of day ({@code 2021-02-03T12:00}) was narrowed
 * to its day, so {@code d = ?} found the rows of that day through the index and none in a scan, which compares the day at
 * midnight (issue #10206). Such a bound maps onto the following day as a lower bound and onto its own day as an upper one,
 * through {@link #ceilingKey}/{@link #floorKey}.
 */
public final class IntegralKeyBound {
  /** 2^53: below it a {@code double} holds every integer exactly, and its decimal reading has the same integral part. */
  private static final double EXACT_DOUBLE_LIMIT = 0x1p53;
  /** 2^24: up to it a {@code float} reads as the integer its bits hold. */
  private static final float  EXACT_FLOAT_LIMIT  = 0x1p24f;

  private IntegralKeyBound() {
  }

  /**
   * The value to look an integral key up with: for a FLOAT the number it is compared as ({@link Type#widenFloat}), which past 2^24 is not
   * the integer its bits hold, the one the index would convert it to: 33554448f reads as 33554450 (issue #16338). Any other value is
   * answered as it is. For the lookups of the query languages, not for the conversion of the index: the writes share that one, and an
   * entry stays under the key it has always had.
   */
  public static Object asCompared(final byte keyType, final Object value) {
    return value instanceof Float f && (keyType == BinaryTypes.TYPE_LONG || keyType == BinaryTypes.TYPE_INT) && Math.abs(f) > EXACT_FLOAT_LIMIT
        && Float.isFinite(f) ? (Object) Type.widenFloat(f) : value;
  }

  /**
   * True when {@code keyType} is an integral binary key type and {@code bound} is a number no key of that type equals: one with
   * a fraction, NaN, an infinity, or one past the range of the key type. Allocates nothing for an integral bound, nor for a
   * {@code Double} or {@code Float} below 2^53 in magnitude.
   */
  public static boolean isInexact(final byte keyType, final Object bound) {
    if (keyType == BinaryTypes.TYPE_DATE)
      return dateTimeOf(bound) instanceof LocalDateTime dateTime && !dateTime.toLocalTime().equals(LocalTime.MIDNIGHT);
    if (!(bound instanceof Number number))
      return false;
    final long min, max;
    switch (keyType) {
    case BinaryTypes.TYPE_BYTE -> {
      min = Byte.MIN_VALUE;
      max = Byte.MAX_VALUE;
    }
    case BinaryTypes.TYPE_SHORT -> {
      min = Short.MIN_VALUE;
      max = Short.MAX_VALUE;
    }
    case BinaryTypes.TYPE_INT -> {
      min = Integer.MIN_VALUE;
      max = Integer.MAX_VALUE;
    }
    case BinaryTypes.TYPE_LONG -> {
      min = Long.MIN_VALUE;
      max = Long.MAX_VALUE;
    }
    default -> {
      return false;
    }
    }
    if (number instanceof Byte || number instanceof Short || number instanceof Integer || number instanceof Long) {
      final long value = number.longValue();
      return value < min || value > max;
    }
    if (!Type.isFinite(number))
      return true;
    if (number instanceof Double || number instanceof Float) {
      final double value = number.doubleValue();
      // below 2^53 every double reads as the same number in binary and in the decimal form the scan compares: no BigDecimal
      if (Math.abs(value) < EXACT_DOUBLE_LIMIT)
        return value != Math.rint(value) || value < min || value > max;
    }
    final BigDecimal exact = toBigDecimal(number);
    if (exact == null)
      // not a standard number class: leave it to the conversion the index has always applied
      return false;
    if (exact.signum() != 0 && exact.stripTrailingZeros().scale() > 0)
      return true;
    return exact.compareTo(BigDecimal.valueOf(min)) < 0 || exact.compareTo(BigDecimal.valueOf(max)) > 0;
  }

  /**
   * The smallest key of {@code keyType} that is greater than or equal to {@code bound}, or {@code null} when no key is. Called
   * for a bound {@link #isInexact} accepts; a lower bound becomes this key, inclusive whatever the operator was.
   */
  public static Number ceiling(final byte keyType, final Number bound) {
    if (isNaN(bound))
      return null;
    if (isInfinite(bound))
      return bound.doubleValue() > 0 ? null : minOf(keyType);
    // the ceiling is the negated floor of the negated bound, and a bound is the client's: floorOrBeyondLong does not ask BigDecimal
    // for the digits of a 1E+999999999
    final BigDecimal rounded = DateUtils.floorOrBeyondLong(toBigDecimal(bound).negate()).negate();
    if (rounded.compareTo(BigDecimal.valueOf(maxOf(keyType).longValue())) > 0)
      return null;
    if (rounded.compareTo(BigDecimal.valueOf(minOf(keyType).longValue())) < 0)
      return minOf(keyType);
    return box(keyType, rounded.longValue());
  }

  /**
   * The greatest key of {@code keyType} that is lower than or equal to {@code bound}, or {@code null} when no key is. Called for
   * a bound {@link #isInexact} accepts; an upper bound becomes this key, inclusive whatever the operator was.
   */
  public static Number floor(final byte keyType, final Number bound) {
    if (isNaN(bound) || (isInfinite(bound) && bound.doubleValue() > 0))
      return maxOf(keyType);
    if (isInfinite(bound))
      return null;
    final BigDecimal rounded = DateUtils.floorOrBeyondLong(toBigDecimal(bound));
    if (rounded.compareTo(BigDecimal.valueOf(minOf(keyType).longValue())) < 0)
      return null;
    if (rounded.compareTo(BigDecimal.valueOf(maxOf(keyType).longValue())) > 0)
      return maxOf(keyType);
    return box(keyType, rounded.longValue());
  }

  /**
   * {@link #ceiling} for any key type {@link #isInexact} accepts, a DATE key included: the day after a datetime bound with a
   * time of day. Only for a bound {@code isInexact} accepted: anything else is not a bound this maps.
   */
  public static Object ceilingKey(final byte keyType, final Object bound) {
    if (keyType == BinaryTypes.TYPE_DATE)
      return dateTimeOf(bound).toLocalDate().plusDays(1);
    return ceiling(keyType, (Number) bound);
  }

  /**
   * {@link #floor} for any key type {@link #isInexact} accepts, a DATE key included: the day of a datetime bound with a time
   * of day.
   */
  public static Object floorKey(final byte keyType, final Object bound) {
    if (keyType == BinaryTypes.TYPE_DATE)
      return dateTimeOf(bound).toLocalDate();
    return floor(keyType, (Number) bound);
  }

  /**
   * True when two exact bounds of one key, as {@link #ceilingKey}/{@link #floorKey} answer them, admit no key: the lower one
   * past the upper one ({@code 11.5 < i < 11.9} maps to {@code 12 <= i <= 11}). An index is not asked to read such a range.
   */
  public static boolean isEmptyRange(final Object lower, final Object upper) {
    // longValue(): the bounds are the integral keys or days ceilingKey/floorKey answer, never a BigDecimal or a fraction
    if (lower instanceof Number from && upper instanceof Number to)
      return from.longValue() > to.longValue();
    return lower instanceof LocalDate from && upper instanceof LocalDate to && from.isAfter(to);
  }

  /**
   * A bound of a range on an index key, as {@link #mapRangeBound} answers it: the key to seek and whether the keys equal to it are
   * in the range. A key with fewer items than the index bounds every key that starts with it.
   */
  public record RangeBound(Object[] key, boolean inclusive) {
  }

  /**
   * True when an item of {@code key}, one item per indexed property, is a bound no key of its component equals ({@link #isInexact}):
   * an equality on such a key matches no key. {@code keyTypes} are the binary key types of the index, null when not known.
   */
  public static boolean hasInexactItem(final byte[] keyTypes, final Object[] key) {
    return firstInexactItem(keyTypes, key, false) >= 0;
  }

  /**
   * Maps a lower or upper bound of a range on an index key, one item per indexed property, onto a bound of the same keys when an
   * item of it is one no key of its component equals (issues #9021, #14522). The keys are compared item by item, so the first such
   * item decides on its own and the items after it bound nothing: the bound ends at that item, replaced by the smallest key above it
   * for a lower bound or the largest below it for an upper one, and is read inclusive. {@code [a, b] >= [1.5, 'x']} is
   * {@code [a] >= [2]}, every key with {@code a >= 2}. When no key of the component lies on that side ({@code [1, 3e9]} against an
   * INTEGER), the bound is the items before it, read exclusive: {@code [a, b] >= [1, 3e9]} is every key after those that start with
   * {@code [1]}.
   *
   * @param keyTypes  the binary key types of the index, null when not known
   * @param key       the bound, not modified
   * @param lower     true for a lower bound, false for an upper one
   * @param inclusive whether the bound includes the keys equal to it, as the condition reads it
   *
   * @return the bound to seek, {@code key} and {@code inclusive} themselves when no item needed mapping, or null when no key lies on
   * the bounded side
   */
  public static RangeBound mapRangeBound(final byte[] keyTypes, final Object[] key, final boolean lower, final boolean inclusive) {
    return mapRangeBound(keyTypes, key, lower, inclusive, false);
  }

  /**
   * True when an item of {@code key}, as given to an index lookup ({@code Index.get}, {@code Database.lookupByKey}), is a number no key
   * of its BYTE, SHORT, INTEGER or LONG component equals ({@link #isInexact}): a fraction, NaN, an infinity or a number past the range
   * of the component. The index converts such a number to its key type, which truncates it ({@code 5.9} read as {@code 5}), and found
   * the records of another key, where the same predicate matches none (issue #14393). Only the numeric key types: a DATE or DATETIME
   * key keeps the conversion it has, as {@link #mapRangeBound} maps it for the SQL lookups only.
   */
  public static boolean hasInexactNumberItem(final byte[] keyTypes, final Object[] key) {
    return firstInexactItem(keyTypes, key, true) >= 0;
  }

  /**
   * {@link #mapRangeBound} for a bound as given to an index range ({@code RangeIndex.range}, {@code RangeIndex.iterator}), on its BYTE,
   * SHORT, INTEGER and LONG components only (see {@link #hasInexactNumberItem}). A fractional bound was truncated to the key type, so
   * {@code >= 4.5} answered the 4 (issue #14393).
   */
  public static RangeBound mapNumberRangeBound(final byte[] keyTypes, final Object[] key, final boolean lower, final boolean inclusive) {
    return mapRangeBound(keyTypes, key, lower, inclusive, true);
  }

  private static RangeBound mapRangeBound(final byte[] keyTypes, final Object[] key, final boolean lower, final boolean inclusive,
      final boolean numbersOnly) {
    final int inexact = firstInexactItem(keyTypes, key, numbersOnly);
    if (inexact < 0)
      return new RangeBound(key, inclusive);

    final byte boundType = boundTypeOf(keyTypes[inexact]);
    final Object mapped = lower ? ceilingKey(boundType, key[inexact]) : floorKey(boundType, key[inexact]);
    if (mapped == null)
      // past every key of the component: only the keys after (or before) every key starting with the items before it remain
      return inexact == 0 ? null : new RangeBound(Arrays.copyOf(key, inexact), false);

    final Object[] mappedKey = Arrays.copyOf(key, inexact + 1);
    mappedKey[inexact] = mapped;
    return new RangeBound(mappedKey, true);
  }

  /**
   * The position of the first item of {@code key} that is a bound no key of its component equals ({@link #isInexact}), or -1 when
   * there is none or the key types are not known. With {@code numbersOnly} only the BYTE, SHORT, INTEGER and LONG components are
   * asked about.
   */
  private static int firstInexactItem(final byte[] keyTypes, final Object[] key, final boolean numbersOnly) {
    if (keyTypes == null || key == null)
      return -1;
    for (int i = 0; i < key.length && i < keyTypes.length; i++) {
      final byte keyType = keyTypes[i];
      if (numbersOnly ? isIntegralNumberType(keyType) && isInexact(keyType, key[i]) : isInexact(boundTypeOf(keyType), key[i]))
        return i;
    }
    return -1;
  }

  private static boolean isIntegralNumberType(final byte keyType) {
    return keyType == BinaryTypes.TYPE_BYTE || keyType == BinaryTypes.TYPE_SHORT || keyType == BinaryTypes.TYPE_INT
        || keyType == BinaryTypes.TYPE_LONG;
  }

  /**
   * True when two bounds of a range on an index key, as {@link #mapRangeBound} answers them, admit no key because their first items
   * do: the lower one past the upper one on a BYTE, SHORT, INTEGER or LONG first component, or two days in that order. Every key
   * between two composite bounds has its first item between theirs, whatever the items after it ({@code 11.5 <= i <= 11.9} maps to
   * {@code 12 <= i <= 11}). An index is not asked to read such a range.
   *
   * @param keyTypes the binary key types of the index, null when not known
   */
  public static boolean isEmptyKeyRange(final byte[] keyTypes, final Object[] from, final Object[] to) {
    if (from == null || to == null || from.length == 0 || to.length == 0)
      return false;
    if (from[0] instanceof LocalDate)
      return isEmptyRange(from[0], to[0]);
    if (!(from[0] instanceof Number) || keyTypes == null || keyTypes.length == 0)
      return false;
    return switch (boundTypeOf(keyTypes[0])) {
      case BinaryTypes.TYPE_BYTE, BinaryTypes.TYPE_SHORT, BinaryTypes.TYPE_INT, BinaryTypes.TYPE_LONG -> isEmptyRange(from[0], to[0]);
      default -> false;
    };
  }

  /**
   * The UTC wall clock of a datetime value, the reading of every conversion of one to a DATE, or null for anything else (a
   * {@link LocalDate} is not a datetime: it never needs mapping).
   */
  private static LocalDateTime dateTimeOf(final Object bound) {
    if (bound instanceof LocalDate || !DateUtils.isDate(bound))
      return null;
    if (bound instanceof LocalDateTime dateTime)
      return dateTime;
    return LocalDateTime.ofInstant(DateUtils.toInstant(bound), ZoneOffset.UTC);
  }

  /**
   * The key type a numeric bound of an SQL lookup is mapped by: a DATETIME key is a count of epoch milliseconds, and a number is
   * epoch milliseconds in SQL, so {@code dt >= 2000.5} maps as {@code >= 2001} on a LONG key (issue #10560). The index would
   * convert 2000.5 to the datetime at 2000 and answer for another bound than the scan, which compares the number exactly. The other
   * datetime precisions are not counts of milliseconds and keep the conversion they have.
   */
  public static byte boundTypeOf(final byte keyType) {
    return keyType == BinaryTypes.TYPE_DATETIME ? BinaryTypes.TYPE_LONG : keyType;
  }

  /** Maps a {@link Type} to the binary key type {@link #isInexact} takes, or -1 for a type that is not integral. */
  public static byte binaryTypeOf(final Type type) {
    return type == null ? -1 : switch (type) {
      case BYTE, SHORT, INTEGER, LONG -> type.getBinaryType();
      default -> -1;
    };
  }

  private static BigDecimal toBigDecimal(final Number number) {
    if (number instanceof BigDecimal decimal)
      return decimal;
    if (number instanceof BigInteger integer)
      return new BigDecimal(integer);
    if (number instanceof Double || number instanceof Float)
      // the number the scan compares (BinaryComparator, Type.castComparableNumber)
      return Type.floatingToBigDecimal(number);
    if (number instanceof Byte || number instanceof Short || number instanceof Integer || number instanceof Long)
      return BigDecimal.valueOf(number.longValue());
    return null;
  }

  private static boolean isNaN(final Number number) {
    return (number instanceof Double d && d.isNaN()) || (number instanceof Float f && f.isNaN());
  }

  private static boolean isInfinite(final Number number) {
    return (number instanceof Double d && d.isInfinite()) || (number instanceof Float f && f.isInfinite());
  }

  private static Number minOf(final byte keyType) {
    return switch (keyType) {
      case BinaryTypes.TYPE_BYTE -> Byte.MIN_VALUE;
      case BinaryTypes.TYPE_SHORT -> Short.MIN_VALUE;
      case BinaryTypes.TYPE_INT -> Integer.MIN_VALUE;
      default -> Long.MIN_VALUE;
    };
  }

  private static Number maxOf(final byte keyType) {
    return switch (keyType) {
      case BinaryTypes.TYPE_BYTE -> Byte.MAX_VALUE;
      case BinaryTypes.TYPE_SHORT -> Short.MAX_VALUE;
      case BinaryTypes.TYPE_INT -> Integer.MAX_VALUE;
      default -> Long.MAX_VALUE;
    };
  }

  private static Number box(final byte keyType, final long value) {
    return switch (keyType) {
      case BinaryTypes.TYPE_BYTE -> (byte) value;
      case BinaryTypes.TYPE_SHORT -> (short) value;
      case BinaryTypes.TYPE_INT -> (int) value;
      default -> value;
    };
  }
}
