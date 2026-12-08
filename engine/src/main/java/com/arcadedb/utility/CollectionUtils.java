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
package com.arcadedb.utility;

import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.BinaryComparator;

import java.time.DateTimeException;
import java.util.*;

public class CollectionUtils {

  public static int compare(final List<?> l1, final List<?> l2) {
    final int length = Math.min(l1.size(), l2.size());

    for (int j = 0; j < length; j++) {
      final int cmp = BinaryComparator.compareTo(l1.get(j), l2.get(j));
      if (cmp != 0)
        return cmp;
    }

    if (l1.size() > l2.size())
      return 1;
    else if (l1.size() < l2.size())
      return -1;
    return 0;
  }

  /**
   * {@link #compare(List, List)} as the order of the keys of a whole-value LIST index, which has to be total: two elements
   * {@link BinaryComparator#compareTo(Object, Object)} refuses to order (a date against a string that is no date, a number against a
   * string that is no number) are ordered by the name of their class instead, as {@link #compareKeys(Object, Object)} orders map keys
   * of unrelated classes. Such elements are never equal, so a lookup list holding one matches no stored list, as the scan answers,
   * instead of failing the query on the first stored key the search meets (issue #13425). Elements of the same class still throw:
   * that is a value that cannot be ordered at all. The comparison operators keep {@link #compare(List, List)}, which reports the
   * refusal as "not comparable".
   */
  public static int compareIndexKeys(final List<?> l1, final List<?> l2) {
    final int length = Math.min(l1.size(), l2.size());

    for (int j = 0; j < length; j++) {
      final int cmp = compareIndexKeyElements(l1.get(j), l2.get(j));
      if (cmp != 0)
        return cmp;
    }

    return Integer.compare(l1.size(), l2.size());
  }

  private static int compareIndexKeyElements(final Object e1, final Object e2) {
    try {
      return BinaryComparator.compareTo(e1, e2);
    } catch (final IllegalArgumentException | DateTimeException | ClassCastException e) {
      // compareTo() answers a null element before it can throw, so both are set here
      if (e1.getClass() == e2.getClass())
        throw e;
      return e1.getClass().getName().compareTo(e2.getClass().getName());
    }
  }

  /**
   * Total order over maps, independent of their iteration order: both key sets are sorted and the two maps are compared
   * as the lexicographic sequence of their (key, value) pairs, a shorter map that is a prefix of a longer one sorting
   * first. Keys and values are ordered by {@link BinaryComparator#compareTo(Object, Object)}, a {@code null} value
   * sorting before any non-null one. The result is {@code 0} only when both maps hold the same keys with values that
   * compare equal, and {@code signum(compare(a, b)) == -signum(compare(b, a))} always holds, which is what
   * {@link BinaryComparator} needs from it to order MAP-typed index keys the same way on every build (issue #7111: the
   * former implementation walked only {@code m1}'s keys, answering "greater" in both directions for disjoint key sets,
   * and stopped at the first key whose value was {@code null} on both sides, declaring the maps equal).
   */
  public static int compare(final Map<?, Comparable> m1, final Map<?, Comparable> m2) {
    final Object[] keys1 = sortedKeys(m1);
    final Object[] keys2 = sortedKeys(m2);
    final int length = Math.min(keys1.length, keys2.length);

    for (int i = 0; i < length; i++) {
      int cmp = compareKeys(keys1[i], keys2[i]);
      if (cmp != 0)
        return cmp;

      cmp = BinaryComparator.compareTo(m1.get(keys1[i]), m2.get(keys2[i]));
      if (cmp != 0)
        return cmp;
    }

    return Integer.compare(keys1.length, keys2.length);
  }

  private static Object[] sortedKeys(final Map<?, ?> map) {
    final Object[] keys = map.keySet().toArray();
    if (keys.length > 1)
      Arrays.sort(keys, CollectionUtils::compareKeys);
    return keys;
  }

  /**
   * Orders map keys: keys of the same class by {@link BinaryComparator#compareTo(Object, Object)}, keys of different
   * classes by class name. A map holds keys of any type (a document's MAP property is String-keyed, but the API accepts
   * any key), and two keys of unrelated classes are distinct map entries whichever way they are ordered, so grouping them
   * by class keeps the order total without asking {@code compareTo} to relate e.g. a String to an Integer.
   * <p>
   * Two {@link Object#equals equal} keys are the same map entry and answer {@code 0}. Keys the comparator ranks equal but
   * the map keeps distinct ({@code BigDecimal} {@code 1.0} and {@code 1.00}) are broken by their string form and then
   * their hash, so their position in the sorted key array does not depend on insertion order and
   * {@link #compare(Map, Map)} pairs each key with its own counterpart. Only a custom key type whose distinct instances
   * share {@code compareTo}, {@code toString()} and {@code hashCode()} while differing in {@code equals()} can still tie.
   */
  private static int compareKeys(final Object k1, final Object k2) {
    if (k1 == null || k2 == null)
      return BinaryComparator.compareTo(k1, k2);
    if (k1.getClass() != k2.getClass())
      return k1.getClass().getName().compareTo(k2.getClass().getName());

    final int cmp = BinaryComparator.compareTo(k1, k2);
    if (cmp != 0 || k1.equals(k2))
      return cmp;

    final int byText = k1.toString().compareTo(k2.toString());
    return byText != 0 ? byText : Integer.compare(k1.hashCode(), k2.hashCode());
  }

  /**
   * The value {@code map} holds under {@code key}, or null when the map has no such entry <b>or cannot be asked for it</b>.
   * <p>
   * A sorted map orders the key it is asked for against its own, so a {@code TreeMap} of {@code Character} or {@code Integer} keys
   * refuses a String with a {@link ClassCastException}, and so does any sorted map whose comparator does not take one.
   * {@link Map#get} documents that refusal as optional behaviour, and it means the same as "no entry": a map that cannot hold a
   * key of that class cannot hold the entry. This is the probe for a reserved key of a map of unknown origin, such as the
   * {@code "@type"} of an embedded document, where the keys are the caller's and a refusal must not fail the write (issue #12590).
   */
  public static Object getOrNullIfKeyRefused(final Map<?, ?> map, final Object key) {
    try {
      return map.get(key);
    } catch (final ClassCastException e) {
      return null;
    }
  }

  /**
   * Returns the count of the remaining items that have not been iterated yet.<br>
   * <b>NOTE: the default implementation consumes the iterator</b>.
   */
  public static long countEntries(final Iterator<?> iterator) {
    long tot = 0;

    while (iterator.hasNext()) {
      iterator.next();
      tot++;
    }

    return tot;
  }

  public static List<Document> resultsetToListOfDocuments(final ResultSet resultset) {
    final List<Document> list = new ArrayList<>();
    while (resultset.hasNext())
      list.add(resultset.next().toElement());
    return list;
  }

  public static Document getFirstResultAsDocument(final ResultSet resultset) {
    if (resultset.hasNext())
      return resultset.next().toElement();
    return null;
  }

  public static Object getFirstResultValue(final ResultSet resultset, final String propertyName) {
    if (resultset.hasNext())
      return resultset.next().getProperty(propertyName);
    return null;
  }

  public static <T> List<T> addToUnmodifiableList(List<T> list, T objToAdd) {
    final ArrayList<T> result = new ArrayList<>(list.size() + 1);
    result.addAll(list);
    result.add(objToAdd);
    return Collections.unmodifiableList(result);
  }

  public static <T> List<T> removeFromUnmodifiableList(List<T> list, T objToRemove) {
    // Math.max guards the capacity hint: removing from an empty list (or removing an absent element)
    // must return an empty list, not throw IllegalArgumentException for a negative initial capacity.
    final ArrayList<T> result = new ArrayList<>(Math.max(0, list.size() - 1));
    for (int i = 0; i < list.size(); i++) {
      final T o = list.get(i);
      if (Objects.equals(o, objToRemove))
        continue;
      result.add(o);
    }
    return Collections.unmodifiableList(result);
  }

  public static <T> List<T> addAllToUnmodifiableList(List<T> list, List<T> objsToAdd) {
    final Set<T> result = new HashSet<>(list.size() + objsToAdd.size());
    result.addAll(list);
    result.addAll(objsToAdd);
    return Collections.unmodifiableList(new ArrayList<>(result));
  }

  public static <T> List<T> removeAllFromUnmodifiableList(List<T> list, List<T> objsToRemove) {
    // Math.max guards the capacity hint: objsToRemove may be larger than list when many of its elements
    // are absent, which must skip them gracefully rather than throw on a negative initial capacity.
    final ArrayList<T> result = new ArrayList<>(Math.max(0, list.size() - objsToRemove.size()));
    for (final T o : list) {
      boolean found = false;
      for (T t : objsToRemove) {
        if (Objects.equals(o, t)) {
          found = true;
          break;
        }
      }
      if (!found)
        result.add(o);
    }
    return Collections.unmodifiableList(result);
  }

  /**
   * Checks if a collection is not null and not empty.
   * Useful for common pattern: if (collection != null && !collection.isEmpty())
   *
   * @param collection the collection to check
   * @return true if collection is not null and not empty, false otherwise
   */
  public static boolean isNotEmpty(final Collection<?> collection) {
    return collection != null && !collection.isEmpty();
  }

  /**
   * Checks if a collection is null or empty.
   * Useful for early return patterns: if (collection == null || collection.isEmpty())
   *
   * @param collection the collection to check
   * @return true if collection is null or empty, false otherwise
   */
  public static boolean isEmpty(final Collection<?> collection) {
    return collection == null || collection.isEmpty();
  }

  /**
   * Returns an immutable map optimized for the given size.
   * For single-entry maps, returns a lightweight SingletonMap.
   * For empty maps, returns Collections.emptyMap().
   * Otherwise, returns Collections.unmodifiableMap() of the input.
   *
   * @param map the source map
   * @return an immutable map, optimized based on size
   */
  public static <K, V> Map<K, V> immutableMap(final Map<K, V> map) {
    if (map == null || map.isEmpty())
      return Collections.emptyMap();

    if (map.size() == 1) {
      final Map.Entry<K, V> entry = map.entrySet().iterator().next();
      return new SingletonMap<>(entry.getKey(), entry.getValue());
    }

    return Collections.unmodifiableMap(map);
  }

  /**
   * Creates an immutable single-entry map using lightweight SingletonMap.
   *
   * @param key the map key
   * @param value the map value
   * @return a lightweight immutable single-entry map
   */
  public static <K, V> Map<K, V> singletonMap(final K key, final V value) {
    return new SingletonMap<>(key, value);
  }

  /**
   * Creates an immutable single-element set using lightweight SingletonSet.
   *
   * @param element the set element
   * @return a lightweight immutable single-element set
   */
  public static <E> Set<E> singletonSet(final E element) {
    return new SingletonSet<>(element);
  }

  /**
   * Converts any array (including primitive arrays) to a List.
   * Handles the special case of primitive arrays which cannot be cast to Object[].
   */
  public static List<?> arrayToList(final Object array) {
    if (!array.getClass().isArray()) {
      throw new IllegalArgumentException("Input must be an array");
    }

    final Class<?> componentType = array.getClass().getComponentType();

    // Handle primitive arrays specially
    if (componentType.isPrimitive()) {
      if (componentType == float.class) {
        final float[] floatArray = (float[]) array;
        final List<Float> list = new ArrayList<>(floatArray.length);
        for (float f : floatArray) {
          list.add(f);
        }
        return list;
      } else if (componentType == int.class) {
        final int[] intArray = (int[]) array;
        final List<Integer> list = new ArrayList<>(intArray.length);
        for (int i : intArray) {
          list.add(i);
        }
        return list;
      } else if (componentType == double.class) {
        final double[] doubleArray = (double[]) array;
        final List<Double> list = new ArrayList<>(doubleArray.length);
        for (double d : doubleArray) {
          list.add(d);
        }
        return list;
      } else if (componentType == long.class) {
        final long[] longArray = (long[]) array;
        final List<Long> list = new ArrayList<>(longArray.length);
        for (long l : longArray) {
          list.add(l);
        }
        return list;
      } else if (componentType == boolean.class) {
        final boolean[] boolArray = (boolean[]) array;
        final List<Boolean> list = new ArrayList<>(boolArray.length);
        for (boolean b : boolArray) {
          list.add(b);
        }
        return list;
      } else if (componentType == byte.class) {
        final byte[] byteArray = (byte[]) array;
        final List<Byte> list = new ArrayList<>(byteArray.length);
        for (byte b : byteArray) {
          list.add(b);
        }
        return list;
      } else if (componentType == char.class) {
        final char[] charArray = (char[]) array;
        final List<Character> list = new ArrayList<>(charArray.length);
        for (char c : charArray) {
          list.add(c);
        }
        return list;
      } else if (componentType == short.class) {
        final short[] shortArray = (short[]) array;
        final List<Short> list = new ArrayList<>(shortArray.length);
        for (short s : shortArray) {
          list.add(s);
        }
        return list;
      }
    }

    // For object arrays, use Arrays.asList
    return Arrays.asList((Object[]) array);
  }

  /** What {@link #addBounded} did with the item - the whole answer, so no caller has to re-derive part of it. */
  public enum BoundedAdd {
    /** First sighting, and the set had room: it is now in {@code retained}. */
    RETAINED,
    /** First sighting, but the cap refused it: counted, never retained. The case a caller may want to log. */
    DROPPED,
    /** Already recorded. Nothing to count. */
    DUPLICATE;

    /** True when this sighting was the first, i.e. when a counter kept alongside the set should tick. */
    public boolean isFirstSighting() {
      return this != DUPLICATE;
    }
  }

  /**
   * Records {@code item} in a de-duplicating set that must not grow past {@code max}, and answers what became of it.
   * <p>
   * Extracted by #5773 so the two {@code CHECK DATABASE} counters (warnings and corrupted records, in
   * {@code DatabaseChecker} and {@code GraphDatabaseChecker}) cannot drift apart again: they had four near-identical
   * copies of this rule and two of them disagreed past the cap. There is one rule now, and it is this method.
   * <p>
   * De-duplication is EXACT while the set is under the cap - the set itself answers "have I seen this". Past the cap
   * it degrades to what the retained set can still answer: an item already in it is recognised, but one the cap
   * refused to retain cannot be, so a later sighting of that item counts again. Deliberate: keeping it exact past the
   * cap needs a second, unbounded collection of every item ever seen, which is precisely the memory the cap exists to
   * refuse.
   * <p>
   * {@link Set}, not {@link Collection}, is the parameter type on purpose: the whole rule rests on {@code add()}
   * answering "was it already there", which a {@code List} never does - it would return true every time and the
   * counter would count occurrences instead of distinct items, which is the exact bug #5773 fixed.
   * <p>
   * NOT thread-safe, and neither is the read-then-add it performs: {@code size()} is read before {@code add()}, so
   * concurrent callers can both see room under the cap. Every caller today drives it from a single-threaded scan.
   * Anything that parallelises such a scan has to supply its own synchronisation or a concurrent set.
   * <p>
   * The three-valued return is what keeps the cap rule in this method ALONE. A plain boolean answers "count it?" but
   * not "was it kept?", so a caller needing the second - to log what the cap forced it to drop - would have to either
   * mirror the {@code size() < max} test before the call or re-interrogate the set after it. Both are the rule
   * written down twice, which is the drift this method was extracted to end.
   *
   * @param retained the bounded, de-duplicating set; not added to once it holds {@code max} items
   * @param max      the retention cap
   * @param item     the item to record
   *
   * @return whether {@code item} was retained, dropped by the cap, or already known
   */
  public static <T> BoundedAdd addBounded(final Set<T> retained, final int max, final T item) {
    if (retained.size() < max)
      return retained.add(item) ? BoundedAdd.RETAINED : BoundedAdd.DUPLICATE;
    return retained.contains(item) ? BoundedAdd.DUPLICATE : BoundedAdd.DROPPED;
  }
}
