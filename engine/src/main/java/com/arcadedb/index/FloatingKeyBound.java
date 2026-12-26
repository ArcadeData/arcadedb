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

import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * Tells when a bound cannot be held by a floating point index key (DOUBLE, FLOAT) and widens it to the keys that can answer for it
 * (issue #8970).
 * <p>
 * An index converts a bound to its key type before it seeks, and rounds a bound it cannot hold: {@code 2^53 + 1} becomes
 * {@code 2^53} on a DOUBLE, a {@code BigDecimal} becomes the double nearest to it. A scan compares the exact values instead, so the
 * index answered for another bound than the scan. The planner leaves a literal bound like that to the scan, but a plan with a
 * parameter is cached and the decision depends on the value, so it is taken when the step runs.
 * <p>
 * The key a bound rounds to is at most one step away from the keys the exact comparison selects, so the seek is widened by one
 * representable value on each side (inclusive) and the caller checks each entry it gets against the original condition. Unlike
 * {@link IntegralKeyBound} there is no exact key to map to: the scan reads a {@code BigDecimal} of up to 17 significant digits as
 * the double it narrows to, which the check reuses instead of repeating.
 * <p>
 * A DECIMAL key is held to it too, for a DOUBLE or FLOAT bound (issue #14700): the scan calls a decimal of at most 17 digits equal to
 * the double it narrows to ({@link Type#numbersEqual}), and the index converts the bound to the exact decimal of its shortest
 * spelling and seeks that key alone. So is a FLOAT bound on a DOUBLE key (issue #15884): the scan calls every double that narrows to the
 * float equal to it. Such a bound is {@link #isLoose loose}: it equals several keys, where the others are only rounded.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class FloatingKeyBound {
  /** 2^53: up to it a {@code double} holds every integer exactly. */
  private static final long EXACT_DOUBLE_LIMIT = 1L << 53;
  /** 2^24: up to it a {@code float} holds every integer exactly. */
  private static final long EXACT_FLOAT_LIMIT  = 1L << 24;

  private FloatingKeyBound() {
  }

  /** True when {@code keyType} is DOUBLE or FLOAT. */
  public static boolean isFloating(final byte keyType) {
    return keyType == BinaryTypes.TYPE_DOUBLE || keyType == BinaryTypes.TYPE_FLOAT;
  }

  /** True when a bound can be lossy for {@code keyType}: a DOUBLE or FLOAT key, and a DECIMAL one read against a DOUBLE or FLOAT bound. */
  public static boolean isWidenable(final byte keyType) {
    return isFloating(keyType) || keyType == BinaryTypes.TYPE_DECIMAL;
  }

  /**
   * True when {@code bound} is a number the floating point key type {@code keyType} cannot hold: an integer past the range a
   * double (2^53) or a float (2^24) holds exactly, or a {@code BigDecimal} that is not exactly a double (a float). A {@code Double}
   * bound is not, nor a {@code Float} one on a FLOAT key: it is read as the key it narrows to, on both sides (issue #8882). Allocates
   * nothing for an integer or a floating point bound; a {@code BigDecimal} bound allocates its decimal reading of the key. A
   * {@link #isLoose loose} bound is lossy too: it selects every key that narrows to it, not the one key the index converts it to.
   */
  public static boolean isLossy(final byte keyType, final Object bound) {
    if (isLoose(keyType, bound))
      return true;
    // A DECIMAL key holds every decimal, so only a loose bound is lossy for it: an integer or a decimal one is the exact key
    if (!isFloating(keyType))
      return false;
    final boolean isDouble = keyType == BinaryTypes.TYPE_DOUBLE;
    final long limit = isDouble ? EXACT_DOUBLE_LIMIT : EXACT_FLOAT_LIMIT;
    if (bound instanceof Long value)
      return value > limit || value < -limit;
    if (bound instanceof Integer value)
      return !isDouble && (value > limit || value < -limit);
    if (bound instanceof BigInteger value)
      // longValue() keeps only the low 64 bits, so it is read only once the value is known to fit a long
      return value.bitLength() > 63 || value.longValue() > limit || value.longValue() < -limit;
    if (bound instanceof BigDecimal value) {
      final Number key = isDouble ? Double.valueOf(value.doubleValue()) : Float.valueOf(value.floatValue());
      // an overflow to an infinity holds no exact value either
      if (Double.isInfinite(key.doubleValue()))
        return true;
      // The key as the scan reads it: the shortest decimal that round-trips it, not its binary expansion. A bound that is exactly
      // the binary expansion of the key (new BigDecimal(0.1d)) is still not equal to the key the scan compares with
      return Type.floatingToBigDecimal(key).compareTo(value) != 0;
    }
    return false;
  }

  /**
   * True when the scan calls {@code bound} equal to several keys of {@code keyType}, each held by the index under an entry of its own: a
   * finite {@code Double} or {@code Float} on a DECIMAL key, equal to every decimal of at most 17 digits that narrows to it (issue
   * #14700), and a finite {@code Float} on a DOUBLE key, equal to every double that narrows to it (issue #15884). Even an equality is
   * then a range of keys, which an index with no key order cannot read. Allocates nothing.
   */
  public static boolean isLoose(final byte keyType, final Object bound) {
    if (bound instanceof Float f)
      return (keyType == BinaryTypes.TYPE_DOUBLE || keyType == BinaryTypes.TYPE_DECIMAL) && Float.isFinite(f);
    return keyType == BinaryTypes.TYPE_DECIMAL && bound instanceof Double d && Double.isFinite(d);
  }

  /** True when a bound can be {@link #isLoose loose} for {@code keyType}. */
  public static boolean canBeLoose(final Type keyType) {
    return keyType == Type.DOUBLE || keyType == Type.DECIMAL;
  }

  /** The key {@code bound} rounds to, in the key type: what the index stores, and what a lookup of an unordered index reports back. */
  public static Number rounded(final byte keyType, final Object bound) {
    final Number number = (Number) bound;
    if (keyType == BinaryTypes.TYPE_DECIMAL)
      // what the index converts a bound to: the decimal of the shortest spelling of the double or the float
      return new BigDecimal(number.toString());
    if (keyType == BinaryTypes.TYPE_DOUBLE)
      // a float is converted through its decimal reading: 0.1f is the key 0.1, not 0.10000000149011612
      return number instanceof Float f ? Type.widenFloat(f) : number.doubleValue();
    return number.floatValue();
  }

  /** The key one step below the one {@code bound} rounds to: the lower end of a seek that holds every key the bound can select. */
  public static Number below(final byte keyType, final Object bound) {
    final Number number = (Number) bound;
    if (keyType == BinaryTypes.TYPE_DECIMAL)
      return neighbourDecimal(number, false);
    // not a ternary: the two branches would be promoted to one double type
    if (keyType == BinaryTypes.TYPE_DOUBLE)
      return number instanceof Float f ? neighbourDouble(f, false) : Math.nextDown(number.doubleValue());
    return Math.nextDown(number.floatValue());
  }

  /** The key one step above the one {@code bound} rounds to: the upper end of a seek that holds every key the bound can select. */
  public static Number above(final byte keyType, final Object bound) {
    final Number number = (Number) bound;
    if (keyType == BinaryTypes.TYPE_DECIMAL)
      return neighbourDecimal(number, true);
    if (keyType == BinaryTypes.TYPE_DOUBLE)
      return number instanceof Float f ? neighbourDouble(f, true) : Math.nextUp(number.doubleValue());
    return Math.nextUp(number.floatValue());
  }

  /**
   * Whether a slot of {@code key} holds a bound that is {@link #isLoose loose} for the key type {@code keyTypes} gives it, a key an
   * index with a key order is read around. Named after the DECIMAL key it was written for (issue #14700), it answers for a FLOAT on a DOUBLE
   * key too (issue #15884).
   */
  public static boolean hasLossyDecimal(final Type[] keyTypes, final Object[] key) {
    if (keyTypes == null || key == null)
      return false;
    for (int i = 0; i < key.length && i < keyTypes.length; i++)
      if (canBeLoose(keyTypes[i]) && isLoose(keyTypes[i].getBinaryType(), key[i]))
        return true;
    return false;
  }

  /**
   * A copy of {@code key} with each slot {@link #hasLossyDecimal} reports replaced by the key {@link #below} or {@link #above} it: the two
   * ends of a seek that holds every key the bound is equal to. The seek holds others too, so its reader checks the equality on what it
   * finds. A copy, as the array can be the one another seek holds.
   */
  public static Object[] widenedDecimals(final Type[] keyTypes, final Object[] key, final boolean above) {
    final Object[] widened = key.clone();
    for (int i = 0; i < key.length && i < keyTypes.length; i++)
      if (canBeLoose(keyTypes[i])) {
        final byte keyType = keyTypes[i].getBinaryType();
        if (isLoose(keyType, key[i]))
          widened[i] = above ? above(keyType, key[i]) : below(keyType, key[i]);
      }
    return widened;
  }

  /**
   * The double of the float next to a finite FLOAT bound, above or below it: every double that narrows to the bound lies between its two
   * neighbours, the double of its shortest text included. One double step, as for the other bounds of a DOUBLE key, is far too short.
   * Past the greatest finite float the neighbour is an infinity: twice the value is above every double that narrows to it.
   */
  private static double neighbourDouble(final float bound, final boolean above) {
    final float neighbour = above ? Math.nextUp(bound) : Math.nextDown(bound);
    return Float.isInfinite(neighbour) ? bound * 2d : neighbour;
  }

  /**
   * The exact decimal of the double (the float) next to a finite DOUBLE or FLOAT bound, above or below it. Every decimal that narrows to
   * the bound lies between its two neighbours (the rounding interval of a floating point number is half a step on each side), so the
   * seek from one to the other holds every key the bound is equal to. Past the greatest finite value the neighbour is an infinity,
   * which has no decimal: twice the value is above every decimal that narrows to it.
   */
  private static BigDecimal neighbourDecimal(final Number bound, final boolean above) {
    // a float widens to a double exactly, an infinity stays one
    final double neighbour = bound instanceof Float f ?
        (above ? Math.nextUp(f) : Math.nextDown(f)) :
        (above ? Math.nextUp(bound.doubleValue()) : Math.nextDown(bound.doubleValue()));
    // the exact binary expansion of the double is wanted here: BigDecimal.valueOf or a String would read its shortest text instead
    return Double.isInfinite(neighbour) ?
        new BigDecimal(bound.doubleValue()).multiply(BigDecimal.TWO) : // NOPMD: the exact decimal of the double, not its shortest text
        new BigDecimal(neighbour); // NOPMD: the exact decimal of the double, not its shortest text
  }
}
