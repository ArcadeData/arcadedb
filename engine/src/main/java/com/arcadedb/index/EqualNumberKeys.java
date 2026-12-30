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

import com.arcadedb.database.CommittedReadScope;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredReadEvents;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BiPredicate;

/**
 * The second key a large number is looked up under in the index of a property nothing declares (issue #16311), and the one the
 * uniqueness of such an index is checked under too (issue #16337).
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
 * 2^60): the reader compares the records it gets, as it does for a number and the string that spells it. The uniqueness check has only
 * the stored text to start from, {@link #ofStored}, and compares the records of the two texts too, {@link #holdEqualNumbers}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class EqualNumberKeys {
  private static final double LONG_RANGE_END = 0x1p63;
  private static final double EXACT_LIMIT    = 0x1p53;

  private static final BinaryComparator COMPARATOR = new BinaryComparator();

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

  /** Whether a key component of the index can be the text of a number: a property nothing declares, keyed as a STRING. */
  static boolean hasUndeclaredKeys(final DatabaseInternal database, final TypeIndex index) {
    final Type[] keyTypes = index.getKeyTypes();
    if (keyTypes != null)
      for (int i = 0; i < keyTypes.length; i++)
        if (isUndeclared(database, index, keyTypes, i))
          return true;
    return false;
  }

  private static boolean isUndeclared(final DatabaseInternal database, final TypeIndex index, final Type[] keyTypes, final int i) {
    return i < keyTypes.length && keyTypes[i] == Type.STRING
        && LSMTreeIndexAbstract.isUndeclaredProperty(database, index.getTypeName(), index.getPropertyNames(), i);
  }

  /** Whether an item of a stored key can have an {@link #equalTextOf equal text}, judged from its length and its digits only. */
  public static boolean mayHaveEqualText(final Object[] storedKey) {
    for (final Object item : storedKey)
      if (item instanceof String text && isLargeIntegerText(text))
        return true;
    return false;
  }

  /**
   * The other keys the numbers of {@code storedKey}, a key as the index stores it, can be under when one record holds an integer and
   * another the equal FLOAT; null when there is none, which is nearly always. A text does not say which of the two its record holds, or
   * whether it holds the string that spells it: {@link #holdEqualNumbers} tells.
   */
  static List<Object[]> ofStored(final DatabaseInternal database, final TypeIndex index, final Object[] storedKey) {
    if (storedKey == null || !mayHaveEqualText(storedKey))
      return null;
    final Type[] keyTypes = index.getKeyTypes();
    if (keyTypes == null)
      return null;
    List<Object[]> keys = null;
    for (int i = 0; i < storedKey.length; i++) {
      final String other = storedKey[i] instanceof String text ? equalTextOf(text) : null;
      if (other == null || !isUndeclared(database, index, keyTypes, i))
        continue;
      if (keys == null) {
        keys = new ArrayList<>(2);
        keys.add(storedKey);
      }
      for (int k = 0, size = keys.size(); k < size; k++) {
        final Object[] otherKey = keys.get(k).clone();
        otherKey[i] = other;
        keys.add(otherKey);
      }
    }
    if (keys != null)
      keys.removeFirst();
    return keys;
  }

  /**
   * The text of the number equal to the one {@code text} spells that the index keeps under another text: for the exact spelling of a
   * double its shortest decimal, and the other way round. Null when the text spells no such number.
   */
  static String equalTextOf(final String text) {
    if (!isLargeIntegerText(text))
      return null;
    final double d = Double.parseDouble(text);
    if (Double.isInfinite(d) || Math.abs(d) < EXACT_LIMIT)
      return null;
    final String shortest = Type.canonicalNumberKey(d);
    final String exact = new BigDecimal(d).toPlainString(); // NOPMD: the exact decimal of the double, not its shortest text
    if (shortest.equals(exact))
      return null;
    return text.equals(exact) ? shortest : text.equals(shortest) ? exact : null;
  }

  /** Whether {@code text} is an integer of at least 16 digits, as 2^53 has, and no more than a double can reach. */
  private static boolean isLargeIntegerText(final String text) {
    final int length = text.length();
    if (length < 16 || length > 310)
      return false;
    for (int i = text.charAt(0) == '-' ? 1 : 0; i < length; i++)
      if (text.charAt(i) < '0' || text.charAt(i) > '9')
        return false;
    return true;
  }

  /**
   * Whether two records hold equal numbers under two keys of {@link #ofStored}: the values themselves are compared, wherever the two
   * keys differ, as both languages compare a LONG with a DOUBLE. False for a record that is gone or that no longer holds its key.
   * <p>
   * The records are read one after the other. A commit that checks its keys holds the locks of the index, which keep both as they are; any
   * other caller has a match confirmed by {@link #holdEqualNumbersInOneCommit}. They are read for the index alone, so no read event fires
   * for them: a listener could answer other values than the ones indexed, or wait for a commit this read holds off.
   */
  static boolean holdEqualNumbers(final DatabaseInternal database, final TypeIndex index, final RID rid1, final Object[] storedKey1,
      final RID rid2, final Object[] storedKey2) {
    final DeferredReadEvents events = new DeferredReadEvents(database);
    events.begin();
    try {
      final List<Object[]> values1 = numbersUnder(database, index, rid1, storedKey1, storedKey2);
      return !values1.isEmpty() && anyEqual(values1, numbersUnder(database, index, rid2, storedKey2, storedKey1));
    } finally {
      events.end();
    }
  }

  /**
   * {@link #holdEqualNumbers} for a caller that holds no lock of the index, as the check of a rebuild: commits between the two reads could
   * show the value one record held before beside the one the other holds after. A match, which is rare, is read again with the commits held
   * off, and outside the transaction of the caller: under {@code REPEATABLE_READ} it goes on reading the pages it holds.
   */
  static boolean holdEqualNumbersInOneCommit(final DatabaseInternal database, final TypeIndex index, final RID rid1,
      final Object[] storedKey1, final RID rid2, final Object[] storedKey2) {
    if (!holdEqualNumbers(database, index, rid1, storedKey1, rid2, storedKey2))
      return false;
    try (final CommittedReadScope committedOnly = CommittedReadScope.open(database)) {
      return ConsistentKeyLookup.readAgainstOneCommit(database,
          () -> holdEqualNumbers(database, index, rid1, storedKey1, rid2, storedKey2), "Unique check of index '" + index.getName() + "'");
    }
  }

  private static boolean anyEqual(final List<Object[]> values1, final List<Object[]> values2) {
    for (int i = 0; i < values1.size(); i++)
      for (int j = 0; j < values2.size(); j++)
        if (areEqualNumbers(values1.get(i), values2.get(j)))
          return true;
    return false;
  }

  /**
   * Whether an item of {@code key}, the values of a lookup, is a number the index may hold other numbers under the text of: a large one
   * of a property nothing declares.
   */
  static boolean mayFindOtherNumbers(final DatabaseInternal database, final TypeIndex index, final Object[] key) {
    Type[] keyTypes = null;
    for (int i = 0; i < key.length; i++)
      if (isLarge(key[i])) {
        if (keyTypes == null && (keyTypes = index.getKeyTypes()) == null)
          return false;
        if (isUndeclared(database, index, keyTypes, i))
          return true;
      }
    return false;
  }

  /** What a record found under the text of a large number holds, see {@link #numbersOf}. */
  public enum SoughtNumbers {
    /** The numbers looked up. */
    HELD,
    /** Other numbers with the same text: the record is no match. */
    OTHERS,
    /** The record is gone, or is no longer under that text: only reading the entry again tells what its key holds now. */
    NOT_UNDER_KEY
  }

  /**
   * What the record of an entry holds for each large number {@code key} looks up in a property nothing declares: values {@code equality}
   * accepts, or others the index keys under the same text. The other items were moved onto a bound of their key type, which the index
   * compares.
   */
  static SoughtNumbers numbersOf(final DatabaseInternal database, final TypeIndex index, final RID rid, final Object[] key,
      final BiPredicate<Object, Object> equality) {
    final Type[] keyTypes = index.getKeyTypes();
    final Document document;
    // the read events fire when the record is loaded to be served, once
    final DeferredReadEvents events = new DeferredReadEvents(database);
    events.begin();
    try {
      document = load(database, rid);
    } finally {
      events.end();
    }
    if (document == null || keyTypes == null)
      return SoughtNumbers.NOT_UNDER_KEY;
    final SoughtNumbers[] result = { SoughtNumbers.NOT_UNDER_KEY };
    database.getIndexer().forEachIndexKey(index, document, values -> {
      boolean held = true;
      for (int i = 0; i < key.length; i++)
        if (isLarge(key[i]) && isUndeclared(database, index, keyTypes, i)) {
          if (!isUnderTextOf(values[i], (Number) key[i]))
            return;
          held &= equality.test(values[i], key[i]);
        }
      if (held)
        result[0] = SoughtNumbers.HELD;
      else if (result[0] == SoughtNumbers.NOT_UNDER_KEY)
        result[0] = SoughtNumbers.OTHERS;
    });
    return result[0];
  }

  /** Whether the index keys {@code value} under one of the texts {@code number} is looked up under. */
  private static boolean isUnderTextOf(final Object value, final Number number) {
    if (value == null)
      return false;
    final String stored = value instanceof Number n ? textOf(n) : value.toString();
    if (stored.equals(textOf(number)))
      return true;
    // the second key of of(): not always the text of an equal number, 1152921504606846990 is looked up as the double next to it too
    final Number other = equalNumberOf(number);
    return other != null && stored.equals(textOf(other));
  }

  private static Document load(final DatabaseInternal database, final RID rid) {
    try {
      final Record record = database.lookupByRID(rid, true);
      return record != null ? record.asDocument(true) : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  private static boolean areEqualNumbers(final Object[] numbers1, final Object[] numbers2) {
    for (int i = 0; i < numbers1.length; i++)
      if (numbers1[i] != null && !Type.numbersEqual((Number) numbers1[i], (Number) numbers2[i]))
        return false;
    return true;
  }

  /**
   * The numbers the record holds under {@code storedKey} at the positions where {@code otherKey} differs, null at the others: one array
   * per key of the record, which has several when a list is indexed {@code BY ITEM}. A key of the record that differs from
   * {@code storedKey} at any position is another one, which the record moved to since the entry was read. A record the
   * transaction updated, or holds as an after-read listener rewrote it, is indexed under other values than it answers: those are compared.
   */
  private static List<Object[]> numbersUnder(final DatabaseInternal database, final TypeIndex index, final RID rid,
      final Object[] storedKey, final Object[] otherKey) {
    final Document document = load(database, rid);
    if (document == null)
      return List.of();
    final List<Object[]> numbers = new ArrayList<>(1);
    final Document indexed = database.getIndexer().getIndexedStateIfDifferent(document);
    addNumbersUnder(database, index, indexed != null ? indexed : document, storedKey, otherKey, numbers);
    return numbers;
  }

  private static void addNumbersUnder(final DatabaseInternal database, final TypeIndex index, final Document document,
      final Object[] storedKey, final Object[] otherKey, final List<Object[]> numbers) {
    final Object[] convertedKey = index.convertLookupKeys(storedKey);
    final byte[] keyTypes = index.getBinaryKeyTypes();
    database.getIndexer().forEachIndexKey(index, document, values -> {
      final Object[] differing = new Object[storedKey.length];
      final Object[] converted = storedKey.length > 1 ? index.convertLookupKeys(values) : null;
      for (int i = 0; i < storedKey.length; i++)
        if (!Objects.equals(storedKey[i], otherKey[i])) {
          if (!(values[i] instanceof Number number) || !storedKey[i].equals(textOf(number)))
            return;
          differing[i] = number;
        } else if (converted != null && !isSameKeyItem(convertedKey[i], converted[i], keyTypes[i]))
          return;
      numbers.add(differing);
    });
  }

  /** Whether two converted items are one for the index, whose comparator has the last word. */
  private static boolean isSameKeyItem(final Object item1, final Object item2, final byte keyType) {
    if (item1 == null || item2 == null)
      return item1 == null && item2 == null;
    return BinaryComparator.equals(item1, item2) || COMPARATOR.compare(item1, keyType, item2, keyType) == 0;
  }

  /** The text the index keys {@code number} under. */
  private static String textOf(final Number number) {
    return number instanceof Double || number instanceof Float || number instanceof BigDecimal ? Type.canonicalNumberKey(number) :
        number.toString();
  }

  /** A copy of the values of a record's key where each number is the text the index keys it under. */
  static Object[] storedKeyOf(final Object[] values) {
    final Object[] stored = values.clone();
    for (int i = 0; i < stored.length; i++)
      if (stored[i] instanceof Number number)
        stored[i] = textOf(number);
    return stored;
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
