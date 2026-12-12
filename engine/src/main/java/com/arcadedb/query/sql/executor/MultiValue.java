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

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.function.DistinctValueSet;
import com.arcadedb.graph.IterableGraph;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.Callable;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.IterableObject;
import com.arcadedb.utility.IterableObjectArray;
import com.arcadedb.utility.LongRangeList;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.ResettableIterator;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Level;
import java.util.stream.StreamSupport;

/**
 * Handles Multi-value types such as Arrays, Collections and Maps. It recognizes special Arcade collections.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
@SuppressWarnings("unchecked")
public class MultiValue {

  /**
   * Checks if a class is a multi-value type.
   *
   * @param iType Class to check
   *
   * @return true if it's an array, a collection or a map, otherwise false
   */
  public static boolean isMultiValue(final Class<?> iType) {
    return Collection.class.isAssignableFrom(iType) || Map.class.isAssignableFrom(iType) || MultiIterator.class.isAssignableFrom(
        iType) || (Iterable.class.isAssignableFrom(iType) && !Identifiable.class.isAssignableFrom(iType)) || iType.isArray()
        || ResultSet.class.isAssignableFrom(iType);
  }

  /**
   * Checks if the object is a multi-value type.
   *
   * @param iObject Object to check
   *
   * @return true if it's an array, a collection or a map, otherwise false
   */
  public static boolean isMultiValue(final Object iObject) {
    return iObject != null && isMultiValue(iObject.getClass());
  }

  /**
   * Checks if the object is an array that is a SEQUENCE of values, i.e. any array but a {@code byte[]}: that is how a
   * {@code BINARY} property is represented - an opaque blob rather than a sequence - and iterating it one byte at a
   * time would turn a megabyte into a million elements. Shared by {@code ExpandStep} and {@code UnwindStep} so that
   * the two steps cannot drift apart on what an array is.
   *
   * @param iObject Object to check
   *
   * @return true if it's an array whose component type is not {@code byte}, otherwise false
   */
  public static boolean isSequenceArray(final Object iObject) {
    if (iObject == null)
      return false;
    final Class<?> type = iObject.getClass();
    return type.isArray() && type.getComponentType() != byte.class;
  }

  public static boolean isIterable(final Object iObject) {
    return iObject instanceof Iterable<?> || iObject instanceof Iterator<?>;
  }

  /**
   * Returns the estimated size of the multi-value object.
   *
   * @param object Multi-value object (array, collection or map)
   *
   * @return the size of the multi value object
   */
  public static int getSize(final Object object) {
    if (object == null)
      return 0;

    if (!isMultiValue(object))
      return 0;

    if (object instanceof Collection<?> collection)
      return collection.size();
    else if (object instanceof Map<?, ?> map)
      return map.size();
    else if (object.getClass().isArray())
      return Array.getLength(object);
    else if (object instanceof ResettableIterator<?> resettableIterator)
      return (int) resettableIterator.countEntries();
    else if (object instanceof IterableGraph<?> ig)
      return ig.size();
    else if (object instanceof Iterable<?> iterable)
      return (int) StreamSupport.stream(iterable.spliterator(), false).count();
    else if (object instanceof Iterator<?> iterator)
      return (int) CollectionUtils.countEntries(iterator);

    return 0;
  }

  /**
   * Returns the size of the multi-value object only if the size is available without computing.
   *
   * @param object Multi-value object (array, collection or map)
   *
   * @return the size of the multi value object, -1 if the size is not available without computing
   */
  public static int getSizeIfAvailable(final Object object) {
    if (object == null)
      return 0;

    if (object instanceof Collection<?> collection)
      return collection.size();
    else if (object instanceof Map<?, ?> map)
      return map.size();
    else if (object.getClass().isArray())
      return Array.getLength(object);
    return -1;
  }

  /**
   * Returns the first item of the Multi-value object (array, collection or map)
   *
   * @param object Multi-value object (array, collection or map)
   *
   * @return The first item if any
   */
  public static Object getFirstValue(final Object object) {
    if (object == null)
      return null;

    if (!isMultiValue(object))
      return null;

    if (getSizeIfAvailable(object) == 0)
      return null;

    try {
      if (object instanceof List<?> list)
        return list.getFirst();
      else if (object instanceof Iterable<?> iterable)
        return iterable.iterator().next();
      else if (object instanceof Map<?, ?> map)
        return map.values().iterator().next();
      else if (object.getClass().isArray())
        return Array.get(object, 0);
    } catch (final RuntimeException e) {
      // IGNORE IT
      LogManager.instance()
          .log(object, Level.FINE, "Error on reading the first item of the Multi-value field '%s'", null, object, e);
    }

    return null;
  }

  /**
   * Returns the last item of the Multi-value object (array, collection or map)
   *
   * @param object Multi-value object (array, collection or map)
   *
   * @return The last item if any
   */
  public static Object getLastValue(final Object object) {
    if (object == null)
      return null;

    if (!isMultiValue(object))
      return null;

    if (getSizeIfAvailable(object) == 0)
      return null;

    try {
      if (object instanceof List<?> list)
        return list.getLast();
      else if (object instanceof Iterable<?> iterable) {
        Object last = null;
        for (final Object o : iterable)
          last = o;
        return last;
      } else if (object instanceof Map<?, ?> map) {
        Object last = null;
        for (final Object o : map.values())
          last = o;
        return last;
      } else if (object.getClass().isArray())
        return Array.get(object, Array.getLength(object) - 1);
    } catch (final RuntimeException e) {
      // IGNORE IT
      LogManager.instance()
          .log(object, Level.FINE, "Error on reading the last item of the Multi-value field '%s'", null, object, e);
    }

    return null;
  }

  /**
   * Returns the iIndex item of the Multi-value object (array, collection or map)
   *
   * @param iObject Multi-value object (array, collection or map)
   * @param iIndex  integer as the position requested
   *
   * @return The first item if any
   */
  public static Object getValue(final Object iObject, final int iIndex) {
    if (iObject == null)
      return null;

    if (!isMultiValue(iObject))
      return null;

    final int size = MultiValue.getSizeIfAvailable(iObject);

    if (size > -1 && !(iObject instanceof Iterator) && iIndex > size)
      return null;

    try {
      if (iObject instanceof List<?> list)
        return list.get(iIndex);
      else if (iObject instanceof Set<?> set) {
        int i = 0;
        for (final Object o : set) {
          if (i++ == iIndex) {
            return o;
          }
        }
      } else if (iObject instanceof Map<?, ?> map) {
        int i = 0;
        for (final Object o : map.values()) {
          if (i++ == iIndex) {
            return o;
          }
        }
      } else if (iObject.getClass().isArray()) {
        if (iIndex >= Array.getLength(iObject))
          return null;
        return Array.get(iObject, iIndex);
      } else if (iObject instanceof Iterator<?> || iObject instanceof Iterable<?>) {

        final Iterator<Object> it = iObject instanceof Iterable<?> ?
            ((Iterable<Object>) iObject).iterator() :
            (Iterator<Object>) iObject;
        if (it.hasNext()) {
          for (int i = 0; it.hasNext(); ++i) {
            final Object o = it.next();
            if (i == iIndex) {
              if (it instanceof ResettableIterator<?> resettableIterator)
                resettableIterator.reset();
              return o;
            }
          }

          if (it instanceof ResettableIterator<?> resettableIterator)
            resettableIterator.reset();
        }
      }
    } catch (final RuntimeException e) {
      // IGNORE IT
      LogManager.instance()
          .log(iObject, Level.FINE, "Error on reading the first item of the Multi-value field '%s'", null, iObject, e);
    }
    return null;
  }

  /**
   * Sets the value of the Multi-value object (array or collection) at index
   *
   * @param multiValue Multi-value object (array, collection)
   * @param value      The value to set at this specified index.
   * @param index      integer as the position requested
   */
  public static void setValue(final Object multiValue, final Object value, final int index) {
    if (multiValue instanceof List list) {
      list.set(index, value);
    } else if (multiValue.getClass().isArray()) {
      Array.set(multiValue, index, value);
    } else {
      throw new IllegalArgumentException("Can only set positional indices for Lists and Arrays");
    }
  }

  /**
   * Returns an {@literal Iterable<Object>} object to browse the multi-value instance (array, collection or map).
   *
   * @param iObject Multi-value object (array, collection or map)
   */
  public static Iterable<?> getMultiValueIterable(final Object iObject) {
    if (iObject == null)
      return null;

    if (iObject instanceof Iterable<?> iterable)
      return iterable;
    else if (iObject instanceof Collection<?> collection)
      return collection;
    else if (iObject instanceof Map<?, ?> map)
      return map.values();
    else if (iObject.getClass().isArray())
      return new IterableObjectArray<>(iObject);
    else if (iObject instanceof Iterator<?> iterator) {
      final List<Object> temp = new ArrayList<>();
      while (iterator.hasNext()) {
        temp.add(iterator.next());
      }
      return temp;
    }

    return new IterableObject<>(iObject);
  }

  /**
   * Returns an {@literal Iterable<Object>} object to browse the multi-value instance (array, collection or map).
   *
   * @param iObject             Multi-value object (array, collection or map)
   * @param iForceConvertRecord allow to force settings to convert RIDs to records while browsing.
   */
  public static Iterable<Object> getMultiValueIterable(final Object iObject, final boolean iForceConvertRecord) {
    if (iObject == null)
      return null;

    if (iObject instanceof Iterable<?>)
      return (Iterable<Object>) iObject;
    else if (iObject instanceof Collection<?>)
      return (Collection<Object>) iObject;
    else if (iObject instanceof Map<?, ?>)
      return ((Map<?, Object>) iObject).values();
    else if (iObject.getClass().isArray())
      return new IterableObjectArray<>(iObject);
    else if (iObject instanceof Iterator<?>) {
      final List<Object> temp = new ArrayList<>();
      for (final Iterator<Object> it = (Iterator<Object>) iObject; it.hasNext(); )
        temp.add(it.next());
      return temp;
    }

    return new IterableObject<>(iObject);
  }

  /**
   * Returns an {@literal Iterator<Object>} object to browse the multi-value instance (array, collection or map)
   *
   * @param iObject             Multi-value object (array, collection or map)
   * @param iForceConvertRecord allow to force settings to convert RIDs to records while browsing.
   */

  public static Iterator<?> getMultiValueIterator(final Object iObject, final boolean iForceConvertRecord) {
    if (iObject == null)
      return null;

    if (iObject instanceof Iterator<?> iterator)
      return iterator;
    if (iObject instanceof Iterable<?> iterable)
      return iterable.iterator();
    if (iObject instanceof Map<?, ?> map)
      return map.values().iterator();
    if (iObject.getClass().isArray())
      return new IterableObjectArray<>(iObject).iterator();

    return new IterableObject<>(iObject);
  }

  /**
   * Returns an {@literal Iterator<Object>} object to browse the multi-value instance (array, collection or map)
   *
   * @param iObject Multi-value object (array, collection or map)
   */

  public static Iterator<?> getMultiValueIterator(final Object iObject) {
    if (iObject == null)
      return null;

    if (iObject instanceof Iterator<?> iterator)
      return iterator;

    if (iObject instanceof Iterable<?> iterable)
      return iterable.iterator();
    if (iObject instanceof Map<?, ?> map)
      return map.values().iterator();
    if (iObject.getClass().isArray())
      return new IterableObjectArray<>(iObject).iterator();

    return new IterableObject<>(iObject);
  }

  /**
   * Returns a stringified version of the multi-value object.
   *
   * @param iObject Multi-value object (array, collection or map)
   *
   * @return a stringified version of the multi-value object.
   */
  public static String toString(final Object iObject) {
    final StringBuilder sb = new StringBuilder(2048);

    if (iObject instanceof Iterable<?>) {
      final Iterable<Object> coll = (Iterable<Object>) iObject;

      sb.append('[');
      for (final Iterator<Object> it = coll.iterator(); it.hasNext(); ) {
        try {
          final Object e = it.next();
          sb.append(e == iObject ? "(this Collection)" : e);
          if (it.hasNext())
            sb.append(", ");
        } catch (final NoSuchElementException ignore) {
          // IGNORE THIS
        }
      }
      return sb.append(']').toString();
    } else if (iObject instanceof Map<?, ?>) {
      final Map<String, Object> map = (Map<String, Object>) iObject;

      Map.Entry<String, Object> e;

      sb.append('{');
      for (final Iterator<Map.Entry<String, Object>> it = map.entrySet().iterator(); it.hasNext(); ) {
        try {
          e = it.next();

          sb.append(e.getKey());
          sb.append(":");
          sb.append(e.getValue() == iObject ? "(this Map)" : e.getValue());
          if (it.hasNext())
            sb.append(", ");
        } catch (final NoSuchElementException ignore) {
          // IGNORE THIS
        }
      }
      return sb.append('}').toString();
    }

    return iObject.toString();
  }

  /**
   * Utility function that add a value to the main object. It takes care about collections/array and single values.
   *
   * @param iObject MultiValue where to add value(s)
   * @param iToAdd  Single value, array of values or collections of values. Map are not supported.
   *
   * @return
   */
  public static Object add(final Object iObject, final Object iToAdd) {
    if (iObject != null) {
      if (iObject instanceof Collection<?>) {
        final Collection coll = (Collection) iObject;

        if (!(iToAdd instanceof Map) && isMultiValue(iToAdd)) {
          // COLLECTION - COLLECTION
          for (final Object o : getMultiValueIterable(iToAdd, false)) {
            if (!(o instanceof Map) && isMultiValue(o))
              add(coll, o);
            else
              coll.add(o);
          }
        } else if (iToAdd != null && iToAdd.getClass().isArray()) {
          // ARRAY - COLLECTION
          for (int i = 0; i < Array.getLength(iToAdd); ++i) {
            final Object o = Array.get(iToAdd, i);
            if (!(o instanceof Map) && isMultiValue(o))
              add(coll, o);
            else
              coll.add(o);
          }

        } else if (iToAdd instanceof Map<?, ?>) {
          // MAP
          coll.add(iToAdd);
        } else if (iToAdd instanceof final Iterator<?> it) {
          // ITERATOR
          for (; it.hasNext(); )
            coll.add(it.next());
        } else
          coll.add(iToAdd);

      } else if (iObject.getClass().isArray()) {
        // ARRAY - ?

        final Object[] copy;
        if (iToAdd instanceof Collection<?>) {
          // ARRAY - COLLECTION
          final int tot = Array.getLength(iObject) + ((Collection<Object>) iToAdd).size();
          copy = Arrays.copyOf((Object[]) iObject, tot);
          final Iterator<Object> it = ((Collection<Object>) iToAdd).iterator();
          for (int i = Array.getLength(iObject); i < tot; ++i)
            copy[i] = it.next();

        } else if (iToAdd != null && iToAdd.getClass().isArray()) {
          // ARRAY - ARRAY
          final int tot = Array.getLength(iObject) + Array.getLength(iToAdd);
          copy = Arrays.copyOf((Object[]) iObject, tot);
          System.arraycopy(iToAdd, 0, copy, Array.getLength(iObject), Array.getLength(iToAdd));

        } else {
          copy = Arrays.copyOf((Object[]) iObject, Array.getLength(iObject) + 1);
          copy[copy.length - 1] = iToAdd;
        }
        return copy;
      }
    }

    return iObject;
  }

  /**
   * Returns a shallow mutable copy of the given multi-value (Collection or Map), preserving the iteration order.
   * Used by copy-on-write SQL methods (e.g. remove/removeAll) so they do not mutate the source value in place: an
   * in-place mutation would make UPDATE ... SET compare the new and the current value as the same object, skip the
   * write and leave the change unpersisted (issue #4730). Arrays and non multi-values are returned unchanged
   * (remove() already produces a fresh array for arrays).
   */
  public static Object copy(final Object iObject) {
    if (iObject instanceof Set<?> set)
      return new LinkedHashSet<>(set);
    if (iObject instanceof Collection<?> coll)
      return new ArrayList<>(coll);
    if (iObject instanceof Map<?, ?> map)
      return new LinkedHashMap<>(map);
    return iObject;
  }

  /**
   * Utility function that remove a value from the main object. It takes care about collections/array and single values.
   *
   * @param iObject         MultiValue where to add value(s)
   * @param iToRemove       Single value, array of values or collections of values. A Map is a single value: it is removed
   *                        as one element of a collection (equal by content) and as one key of a map.
   * @param iAllOccurrences True if the all occurrences must be removed or false of only the first one (Like
   *                        java.util.Collection.remove())
   *
   * @return
   */
  public static Object remove(Object iObject, Object iToRemove, final boolean iAllOccurrences) {
    if (iObject != null) {
      if (iObject instanceof MultiIterator<?>) {
        final Collection<Object> list = new LinkedList<>();
        for (final Object o : ((MultiIterator<?>) iObject))
          list.add(o);
        iObject = list;
      }

      if (iToRemove instanceof MultiIterator<?>) {
        // TRANSFORM IN SET ONCE TO OPTIMIZE LOOPS DURING REMOVE
        final Set<Object> set = new HashSet<>();
        for (final Object o : ((MultiIterator<?>) iToRemove))
          set.add(o);
        iToRemove = set;
      }

      if (iObject instanceof Collection<?>) {
        final Collection coll = (Collection) iObject;

        if (iToRemove instanceof Collection<?>) {
          // COLLECTION - COLLECTION. The same collection on both sides (REMOVE tags = tags) is iterated as a snapshot: removing
          // from the collection being iterated skipped elements or failed with a ConcurrentModificationException (issue #12794)
          final boolean aliased = iToRemove == iObject; // NOPMD: by identity, only the same instance is mutated while iterated
          final Collection<Object> toRemove = aliased ? new ArrayList<>(coll) : (Collection<Object>) iToRemove;
          removeAllFromCollection(iObject, coll, toRemove, iAllOccurrences);
        } else if (iToRemove != null && iToRemove.getClass().isArray()) {
          // ARRAY - COLLECTION
          removeAllFromCollection(iObject, coll, new IterableObjectArray<>(iToRemove), iAllOccurrences);

        } else if (iToRemove instanceof Iterator<?>) {
          // ITERATOR
          if (iToRemove instanceof MultiIterator<?>)
            ((MultiIterator<?>) iToRemove).reset();

          if (iAllOccurrences) {
            final Collection<Object> collection = (Collection) iObject;
            final MultiIterator<?> it = (MultiIterator<?>) iToRemove;
            batchRemove(collection, it);
          } else {
            final Iterator<?> it = (Iterator<?>) iToRemove;
            if (it.hasNext()) {
              final Object itemToRemove = it.next();
              coll.remove(itemToRemove);
            }
          }
        } else
          // A single value, a Map included: a map in a list of maps (or embedded documents) is one element of it, never the
          // list of its keys, which is how a Map to remove was read before (issue #12085)
          removeFromCollection(iObject, coll, iToRemove, iAllOccurrences);

      } else if (iObject.getClass().isArray()) {
        // ARRAY - ?

        final Object[] copy;
        if (iToRemove instanceof Collection<?> toRemoveItems) {
          // ARRAY - COLLECTION. The copy is sized by what is kept, not by the source length minus the items asked for: an item
          // the array does not hold, or holds twice, used to leave trailing nulls or overflow the copy
          final int sourceTot = Array.getLength(iObject);
          final List<Object> kept = new ArrayList<>(sourceTot);
          for (int i = 0; i < sourceTot; ++i) {
            final Object o = Array.get(iObject, i);
            if (o != null) {
              boolean found = false;
              for (final Object toRemove : toRemoveItems) {
                if (sameItem(toRemove, o)) {
                  // SKIP
                  found = true;
                  break;
                }
              }

              if (!found)
                kept.add(o);
            }
          }
          copy = kept.toArray();

        } else if (iToRemove != null && iToRemove.getClass().isArray()) {
          throw new UnsupportedOperationException("Cannot execute remove() against an array");

        } else {
          throw new UnsupportedOperationException("Cannot execute remove() against an array");
        }
        return copy;

      } else if (iObject instanceof Map) {
        ((Map) iObject).remove(iToRemove);
      } else
        throw new IllegalArgumentException("Object " + iObject + " is not a multi value");
    }

    return iObject;
  }

  /**
   * Removes every value of {@code toRemove} from {@code coll} as {@link #removeFromCollection} removes one, in one pass over
   * {@code coll}: a pass per value made m values out of n items cost n * m membership keys (issue #14565). The key of each value is
   * computed once, and the pass takes an item whose key is among them. Without {@code iAllOccurrences} each value takes one item
   * away, the first of its key that the values before it left, so a key counts its values. A value that is itself a multi-value
   * removes its own items, and a value {@link #hasHashableKey} does not vouch for is removed on its own, as before.
   */
  private static void removeAllFromCollection(final Object iObject, final Collection<Object> coll, final Iterable<?> toRemove,
      final boolean iAllOccurrences) {
    // A set that keys its items by the same membership key finds each value in O(1) already, and so does any set for a value that
    // needs no key (a string, a boolean, null): one pass over the set would cost those n instead of 1
    final boolean set = iObject instanceof Set;
    final boolean distinctSet = coll instanceof DistinctValueSet;
    HashMap<Object, int[]> counts = null;
    int total = 0;
    for (final Object o : toRemove) {
      if (isMultiValue(o))
        remove(coll, o, iAllOccurrences);
      else if (distinctSet || !hasHashableKey(o) || set && !DistinctNumericKey.needsKey(o))
        removeFromCollection(iObject, coll, o, iAllOccurrences);
      else {
        if (counts == null)
          counts = new HashMap<>();
        counts.computeIfAbsent(membershipKey(o), k -> new int[1])[0]++;
        ++total;
      }
    }

    if (counts == null || coll.isEmpty())
      return;

    final HashMap<Object, int[]> keys = counts;
    if (iAllOccurrences || set)
      // A set built by Java equals() can hold 1 and 1L both: both are the item asked for
      coll.removeIf(element -> keys.containsKey(membershipKey(element)));
    else {
      // removeIf tests each item once, in order: the first items of a key are the ones taken, as one value at a time took them. Once
      // every value has taken its item the rest is kept without computing its key, as the scan of one value stopped at its match
      final int[] remaining = { total };
      coll.removeIf(element -> {
        if (remaining[0] == 0)
          return false;
        final int[] left = keys.get(membershipKey(element));
        if (left == null || left[0] == 0)
          return false;
        left[0]--;
        remaining[0]--;
        return true;
      });
    }
  }

  /**
   * The key {@link #sameItem} compares two items by: the {@link DistinctNumericKey} of a number, a record or a nested value, the item
   * itself for anything else (a string, a boolean, null). The two kinds never meet, so one hash map holds both.
   */
  private static Object membershipKey(final Object item) {
    return DistinctNumericKey.needsKey(item) ? DistinctNumericKey.canonicalize(item) : item;
  }

  /**
   * Whether a hash map of membership keys finds exactly the items {@link #sameItem} finds for {@code value}: null, a string, a
   * boolean, a character, a number (its key is a Long, a Double or a BigDecimal) and a stored record (its key is its RID), whose keys
   * have an equals() and a hashCode() that agree, and whose same-class Java equals() never reaches past the key. Anything else keeps
   * the scan of its own: a temporal (a stored openCypher local datetime equals one a query built, under another key), a lightweight
   * edge (two twins share their RID), a record with no RID yet, and any other class, whose hashCode() the map would have to trust.
   */
  private static boolean hasHashableKey(final Object value) {
    if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean || value instanceof Character)
      return true;
    if (value instanceof Identifiable identifiable) {
      final RID rid = identifiable.getIdentity();
      return rid != null && !(rid instanceof LightEdgeRID);
    }
    return false;
  }

  protected static void removeFromCollection(final Object iObject, final Collection<Object> coll, final Object iToRemove,
      final boolean iAllOccurrences) {
    // An item is the one asked for under the membership key set() uses (DistinctNumericKey), not under Java equals(): a list written
    // by openCypher holds Longs, one written by SQL holds Integers, and remove(2) has to find the 2 in both, as =, IN and CONTAINS
    // do (issue #11774). The key unifies the number classes only, it converts nothing else, so remove('2') never takes a 2
    if (!DistinctNumericKey.needsKey(iToRemove)) {
      // A string, a boolean, null: Java equals() is the key. Objects.equals and not iToRemove::equals: binding a method reference
      // on a null receiver throws before the first element is looked at, so removeAll(null) was an NPE (issue #7889)
      if (iAllOccurrences && !(iObject instanceof Set))
        coll.removeIf(element -> Objects.equals(iToRemove, element));
      else
        coll.remove(iToRemove);
      return;
    }

    if (coll instanceof DistinctValueSet) {
      coll.remove(iToRemove);
      return;
    }

    final Object key = DistinctNumericKey.canonicalize(iToRemove);
    if (iAllOccurrences || iObject instanceof Set)
      // A set built by Java equals() can hold 1 and 1L both: both are the item asked for
      coll.removeIf(element -> sameItemAsKey(key, iToRemove, element));
    else
      for (final Iterator<Object> it = coll.iterator(); it.hasNext(); )
        if (sameItemAsKey(key, iToRemove, it.next())) {
          it.remove();
          break;
        }
  }

  /**
   * Whether two items of a collection are one item under the membership key of the SQL collection functions
   * ({@link DistinctNumericKey}): numbers equal across their Java classes, records by identity, everything else by Java equals().
   */
  public static boolean sameItem(final Object item, final Object element) {
    if (!DistinctNumericKey.needsKey(item))
      return Objects.equals(item, element);
    return sameItemAsKey(DistinctNumericKey.canonicalize(item), item, element);
  }

  private static boolean sameItemAsKey(final Object key, final Object item, final Object element) {
    if (element == null)
      return false;
    // The commonest case, two numbers or two records of one class equal by equals(), needs no key of the element: two equal values
    // always share their key. A list or a map that holds another one is left to its key, which reads a container held at several
    // positions once
    if (element.getClass() == item.getClass() && holdsNoContainer(item) && element.equals(item))
      return true;
    return DistinctNumericKey.needsKey(element) && key.equals(DistinctNumericKey.canonicalize(element));
  }

  /** Whether {@code item} is no list or map, or one whose items are none: its {@code equals()} reads each of them once. */
  private static boolean holdsNoContainer(final Object item) {
    if (item instanceof LongRangeList)
      return true;
    final Iterable<?> items = item instanceof Map<?, ?> map ? map.values() : item instanceof List<?> list ? list : null;
    if (items == null)
      return true;
    for (final Object element : items)
      if (element instanceof Collection || element instanceof Map || element instanceof Object[])
        return false;
    return true;
  }

  private static void batchRemove(final Collection<Object> coll, final Iterator<?> it) {
    int approximateRemainingSize = -1;

    while (it.hasNext()) {
      final Set<?> batch = prepareBatch(it, approximateRemainingSize);
      coll.removeAll(batch);
      approximateRemainingSize -= batch.size();
    }
  }

  private static Set<?> prepareBatch(final Iterator<?> it, final int approximateRemainingSize) {
    final HashSet<Object> batch;
    if (approximateRemainingSize > -1) {
      if (approximateRemainingSize > 10000)
        batch = new HashSet<>(13400);
      else
        batch = new HashSet<>((int) (approximateRemainingSize / 0.75));
    } else {
      batch = new HashSet<>();
    }

    int count = 0;
    while (count < 10000 && it.hasNext()) {
      batch.add(it.next());
      count++;
    }

    return batch;
  }

  public static Object[] array(final Object iValue) {
    return array(iValue, Object.class);
  }

  public static <T> T[] array(final Object iValue, final Class<? extends T> iClass) {
    return array(iValue, iClass, null);
  }

  public static <T> T[] array(final Object iValue, final Class<? extends T> iClass, final Callable<Object, Object> iCallback) {
    if (iValue == null)
      return null;

    final T[] result;

    if (isMultiValue(iValue)) {
      // CREATE STATIC ARRAY AND FILL IT
      result = (T[]) Array.newInstance(iClass, getSize(iValue));
      int i = 0;
      for (final Iterator<T> it = (Iterator<T>) getMultiValueIterator(iValue, false); it.hasNext(); ++i)
        result[i] = (T) convert(it.next(), iCallback);
    } else if (isIterable(iValue)) {
      // SIZE UNKNOWN: USE A LIST AS TEMPORARY OBJECT
      final List<T> temp = new ArrayList<>();
      for (final Iterator<T> it = (Iterator<T>) getMultiValueIterator(iValue, false); it.hasNext(); )
        temp.add((T) convert(it.next(), iCallback));

      if (iClass.equals(Object.class))
        result = (T[]) temp.toArray();
      else
        // CONVERT THEM
        result = temp.toArray((T[]) Array.newInstance(iClass, getSize(iValue)));

    } else {
      result = (T[]) Array.newInstance(iClass, 1);
      result[0] = (T) convert(iValue, iCallback);
    }

    return result;
  }

  public static Object convert(final Object iObject, final Callable<Object, Object> iCallback) {
    return iCallback != null ? iCallback.call(iObject) : iObject;
  }

  public static boolean equals(final Collection<Object> col1, final Collection<Object> col2) {
    if (col1.size() != col2.size())
      return false;
    return col1.containsAll(col2) && col2.containsAll(col1);
  }

  public static boolean contains(final Object iObject, final Object iItem) {
    if (iObject == null)
      return false;

    if (iObject instanceof Collection)
      return ((Collection) iObject).contains(iItem);

    else if (iObject.getClass().isArray()) {
      final int size = Array.getLength(iObject);
      for (int i = 0; i < size; ++i) {
        final Object item = Array.get(iObject, i);
        if (item != null && item.equals(iItem))
          return true;
      }
    }

    return false;
  }

  public static int indexOf(final Object iObject, final Object iItem) {
    if (iObject == null)
      return -1;

    if (iObject instanceof List)
      return ((List) iObject).indexOf(iItem);

    else if (iObject.getClass().isArray()) {
      final int size = Array.getLength(iObject);
      for (int i = 0; i < size; ++i) {
        final Object item = Array.get(iObject, i);
        if (item != null && item.equals(iItem))
          return i;
      }
    }

    return -1;
  }

  public static Object toSet(final Object o) {
    if (o instanceof Set<?>)
      return o;
    else if (o instanceof Collection<?>)
      return new HashSet<Object>((Collection<?>) o);
    else if (o instanceof Map<?, ?>) {
      final Collection values = ((Map) o).values();
      return values instanceof Set ? values : new HashSet(values);
    } else if (o.getClass().isArray()) {
      final HashSet set = new HashSet();
      final int tot = Array.getLength(o);
      for (int i = 0; i < tot; ++i) {
        set.add(Array.get(o, i));
      }
      return set;
    } else if (o instanceof MultiValue) {
    } else if (o instanceof Iterator<?>) {
      final HashSet set = new HashSet();
      while (((Iterator<?>) o).hasNext()) {
        set.add(((Iterator<?>) o).next());
      }

      return set;
    } else if (o instanceof Iterable && !(o instanceof Identifiable)) {
      final Iterator iterator = ((Iterable) o).iterator();
      final Set result = new HashSet();
      while (iterator.hasNext()) {
        result.add(iterator.next());
      }
      return result;
    }

    final HashSet set = new HashSet(1);
    set.add(o);
    return set;
  }

  public static <T> List<T> getSingletonList(final T item) {
    final List<T> list = new ArrayList<>(1);
    list.add(item);
    return list;
  }

  /**
   * Coerces a list-like value into a {@link List}. Returns the value itself if it is already a {@link List}, a wrapper view if it
   * is an {@code Object[]}, a copy if it is a {@link Collection}, and a boxed copy if it is a primitive array such as
   * {@code long[]} or {@code double[]}; returns {@code null} for any other (scalar) value. Query parameters that are JSON numeric
   * arrays arrive as primitive arrays, so consumers needing Cypher/SQL list semantics use this to treat them uniformly.
   * <p>
   * For an {@code Object[]} the returned list is a fixed-size {@link Arrays#asList} view sharing the backing array - mutating it
   * via {@link List#set} writes through to the array. Callers that need an independent copy must wrap the result themselves.
   */
  public static List<Object> getMultiValueAsList(final Object iObject) {
    if (iObject == null)
      return null;
    if (iObject instanceof List)
      return (List<Object>) iObject;
    if (iObject instanceof Object[] objects)
      return Arrays.asList(objects);
    if (iObject instanceof Collection)
      return new ArrayList<>((Collection<Object>) iObject);
    if (iObject.getClass().isArray()) {
      final int length = Array.getLength(iObject);
      final List<Object> list = new ArrayList<>(length);
      for (int i = 0; i < length; i++)
        list.add(Array.get(iObject, i));
      return list;
    }
    return null;
  }
}
