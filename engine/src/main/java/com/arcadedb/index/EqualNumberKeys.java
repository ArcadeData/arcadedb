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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.schema.Type;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

/**
 * The second key a large number is looked up under in the index of a property nothing declares (issue #16311).
 * <p>
 * Such an index keys a number by its text, one text per number whatever type it was written with ({@link Type#canonicalNumberKey}). The
 * text of a floating point number is its shortest decimal, which is the number itself up to 2^53 and can be another one past it: -2^63
 * is keyed {@code -9223372036854775808} as a LONG and {@code -9223372036854776000} as a DOUBLE. openCypher compares the two exactly and
 * calls them equal, so a query looks under both texts.
 * <p>
 * The entries keep the text they have always had: another text for the same value would hide the entries of the existing indexes, and
 * those a node of another version writes or looks up during a rolling upgrade.
 * <p>
 * The entries found are a superset, as the shortest decimal is also the text of another integer ({@code 1152921504606847000} for
 * 2^60): the reader compares the records it gets, as it does for a number and the string that spells it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class EqualNumberKeys {
  private static final double LONG_RANGE_END = 0x1p63;
  private static final double EXACT_LIMIT    = 0x1p53;

  private EqualNumberKeys() {
  }

  /**
   * The keys to look {@code key} up under: itself first, then the ones where a number is replaced by the equal one the index holds
   * under another text; null when there is no other, which is nearly always and allocates nothing.
   */
  static List<Object[]> of(final DatabaseInternal database, final TypeIndex index, final Object[] key) {
    if (key == null)
      return null;
    List<Object[]> keys = null;
    Type[] keyTypes = null;
    for (int i = 0; i < key.length; i++) {
      if (!isLarge(key[i]))
        continue;
      if (keyTypes == null) {
        keyTypes = index.getKeyTypes();
        if (keyTypes == null)
          return null;
      }
      if (i >= keyTypes.length || keyTypes[i] != Type.STRING
          || !LSMTreeIndexAbstract.isUndeclaredProperty(database, index.getTypeName(), index.getPropertyNames(), i))
        continue;
      final Number other = equalNumberOf((Number) key[i]);
      if (other == null)
        continue;
      if (keys == null) {
        keys = new ArrayList<>(2);
        keys.add(key);
      }
      for (int k = 0, size = keys.size(); k < size; k++) {
        final Object[] otherKey = keys.get(k).clone();
        otherKey[i] = other;
        keys.add(otherKey);
      }
    }
    return keys;
  }

  /** Whether the value is a finite number past 2^53, below which a number has one text. */
  private static boolean isLarge(final Object value) {
    if (value instanceof Long l)
      return !Type.isExactAsDouble(l);
    if (value instanceof Double || value instanceof Float || value instanceof BigDecimal || value instanceof BigInteger) {
      final double magnitude = Math.abs(((Number) value).doubleValue());
      return magnitude >= EXACT_LIMIT && magnitude <= Double.MAX_VALUE;
    }
    return false;
  }

  /**
   * The number equal to {@code number} that is keyed under another text: the double of an integer or a decimal, the integer of a double or
   * a float. Null when no double equals it, or when the shortest decimal of the double is the exact number.
   */
  static Number equalNumberOf(final Number number) {
    if (number instanceof Long l) {
      final double d = l;
      // 2^63 is past the range of a long: the cast back saturates to Long.MAX_VALUE, which is not that number
      return d < LONG_RANGE_END && (long) d == l && !isExactText(d) ? d : null;
    }
    if (number instanceof BigInteger integer) {
      final double d = integer.doubleValue();
      return new BigDecimal(d).compareTo(new BigDecimal(integer)) == 0 && !isExactText(d) ? d : null; // NOPMD: the exact decimal is wanted
    }
    if (number instanceof BigDecimal decimal) {
      // openCypher compares a decimal with a double in double precision: it equals the double it narrows to
      final double d = decimal.doubleValue();
      return BigDecimal.valueOf(d).compareTo(decimal) != 0 ? d : null;
    }
    // a float is keyed, and compared, by its decimal reading
    final double d = number instanceof Float f ? Type.widenFloat(f) : number.doubleValue();
    return isExactText(d) ? null : new BigDecimal(d); // NOPMD: the exact decimal of the double, not its shortest text
  }

  /** Whether the shortest decimal of a finite double, the text it is keyed under, is the exact number it holds. */
  private static boolean isExactText(final double d) {
    return new BigDecimal(d).compareTo(BigDecimal.valueOf(d)) == 0; // NOPMD: the exact decimal of the double, not its shortest text
  }
}
