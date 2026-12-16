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
package com.arcadedb.function;

import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;

/**
 * The keys of the lists and maps that hold other lists or maps, which {@link DistinctNumericKey#canonicalize(Object)} answers
 * in place of the plain list or map it answers for one holding scalars only.
 * <p>
 * A value is a graph of containers: a list can hold one nested list at several positions, and that is one object held several
 * times. The {@code hashCode()} and {@code equals()} of the JDK lists and maps read it once per position, so a key made of them
 * costs the positions of the value and not its containers. A key built here costs the containers:
 * <ul>
 *   <li>{@link Walker} builds the key of each distinct container once: a container reached again answers the key it got the
 *   first time, so the key keeps the sharing of the value;</li>
 *   <li>the hash of a key is computed when it is first asked, from the hashes its elements carry, and read as it is after;</li>
 *   <li>{@link Comparison} compares two keys container by container, answers at once for the very same container and for
 *   two with another size or, once both are hashed, another hash, and remembers the pairs it found equal, so a pair reached again from another container
 *   is not compared again.</li>
 * </ul>
 * A key is a {@link java.util.List} or a {@link Map} that keeps their contracts, so it equals the plain list or map holding the
 * same items and hashes as it does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class DistinctNestedKeys {
  /**
   * Pairs compared before the first one is remembered. A value compared once holds no pair twice, and remembering costs a set
   * and an entry per pair, so the comparison of a small value pays nothing; what is long enough to hold a pair twice gets past
   * the count in its first levels, whatever the shape.
   */
  private static final int PAIRS_BEFORE_REMEMBERING = 64;

  private DistinctNestedKeys() {
  }

  /** The key of {@code container}, a list, another collection, an array of objects or a map, and of every container it holds. */
  static Object of(final Object container) {
    return new Walker().key(container);
  }

  private static final class Walker {
    /** The key of each container met, by its identity: a container held twice is keyed once. */
    private final IdentityHashMap<Object, Object> keys = new IdentityHashMap<>();

    private Object key(final Object container) {
      final Object known = keys.get(container);
      if (known != null)
        return known;

      final Object key;
      if (container instanceof Map<?, ?> map) {
        final LinkedHashMap<Object, Object> entries = LinkedHashMap.newLinkedHashMap(map.size());
        for (final Map.Entry<?, ?> entry : map.entrySet())
          entries.put(entry.getKey(), element(entry.getValue()));
        key = new MapKey(entries);
      } else {
        final Object[] items = container instanceof Object[] array ? Arrays.copyOf(array, array.length, Object[].class) : ((Collection<?>) container).toArray();
        for (int i = 0; i < items.length; i++)
          items[i] = element(items[i]);
        key = new ListKey(items);
      }
      keys.put(container, key);
      return key;
    }

    private Object element(final Object element) {
      final Object canonical = DistinctNumericKey.canonicalizeShallow(element);
      return canonical == DistinctNumericKey.NESTED ? key(element) : canonical;
    }
  }

  /** Two keys compared, with the pairs found equal. */
  private static final class Comparison {
    private int               compared;
    private Set<IdentityPair> equalPairs;

    @SuppressWarnings("PMD.CompareObjectsWithEquals") // the same container is equal to itself, which no walk is needed to say
    private boolean equal(final Object first, final Object second) {
      if (first == second)
        return true;
      if (first instanceof ListKey a && second instanceof ListKey b)
        return equalLists(a, b);
      if (first instanceof MapKey a && second instanceof MapKey b)
        return equalMaps(a, b);
      return first != null && first.equals(second);
    }

    private boolean equalLists(final ListKey first, final ListKey second) {
      if (first.items.length != second.items.length || first.hash != 0 && second.hash != 0 && first.hash != second.hash)
        return false;
      if (isKnownEqual(first, second))
        return true;
      for (int i = 0; i < first.items.length; i++)
        if (!equal(first.items[i], second.items[i]))
          return false;
      rememberEqual(first, second);
      return true;
    }

    private boolean equalMaps(final MapKey first, final MapKey second) {
      if (first.entries.size() != second.entries.size() || first.hash != 0 && second.hash != 0 && first.hash != second.hash)
        return false;
      if (isKnownEqual(first, second))
        return true;
      for (final Map.Entry<Object, Object> entry : first.entries.entrySet()) {
        final Object other = second.entries.get(entry.getKey());
        if (other == null && !second.entries.containsKey(entry.getKey()))
          return false;
        if (!equal(entry.getValue(), other))
          return false;
      }
      rememberEqual(first, second);
      return true;
    }

    private boolean isKnownEqual(final Object first, final Object second) {
      return equalPairs != null && equalPairs.contains(new IdentityPair(first, second));
    }

    private void rememberEqual(final Object first, final Object second) {
      if (++compared <= PAIRS_BEFORE_REMEMBERING)
        return;
      if (equalPairs == null)
        equalPairs = new HashSet<>();
      equalPairs.add(new IdentityPair(first, second));
    }
  }

  /** Two containers, equal to another pair when both are the same objects. */
  private record IdentityPair(Object first, Object second) {
    @Override
    @SuppressWarnings("PMD.CompareObjectsWithEquals") // a pair is told by the identity of its two containers
    public boolean equals(final Object obj) {
      return obj instanceof IdentityPair other && first == other.first && second == other.second;
    }

    @Override
    public int hashCode() {
      return 31 * System.identityHashCode(first) + System.identityHashCode(second);
    }
  }

  /**
   * The key of a list, a set, an array or a collection: the canonical items, in order, with the hash of {@link java.util.List} read
   * from the items' own, once. A list holding a list is a list of keys, which carry their hash and compare as one.
   */
  static final class ListKey extends AbstractList<Object> implements RandomAccess {
    private final Object[] items;
    // 0 until computed, as the hash of a String is: a hash that is 0 is computed again, which costs the same as the first time
    private       int      hash;

    private ListKey(final Object[] items) {
      this.items = items;
    }

    @Override
    public Object get(final int index) {
      return items[index];
    }

    @Override
    public int size() {
      return items.length;
    }

    /** Computed on the first call, from the hashes the items carry, and kept: a key that is only compared never pays for it. */
    @Override
    public int hashCode() {
      int h = hash;
      if (h == 0) {
        h = 1;
        for (final Object item : items)
          h = 31 * h + (item == null ? 0 : item.hashCode());
        hash = h;
      }
      return h;
    }

    @Override
    public boolean equals(final Object obj) {
      if (this == obj)
        return true;
      if (obj instanceof ListKey other)
        return new Comparison().equalLists(this, other);
      return super.equals(obj);
    }
  }

  /** The key of a map: the canonical values under their keys, with the hash of {@link Map} read from the values' own, once. */
  static final class MapKey extends AbstractMap<Object, Object> {
    private final LinkedHashMap<Object, Object> entries;
    // 0 until computed, as the hash of a String is: a hash that is 0 is computed again, which costs the same as the first time
    private       int                           hash;

    private MapKey(final LinkedHashMap<Object, Object> entries) {
      this.entries = entries;
    }

    @Override
    public Set<Map.Entry<Object, Object>> entrySet() {
      return Collections.unmodifiableMap(entries).entrySet();
    }

    @Override
    public Object get(final Object key) {
      return entries.get(key);
    }

    @Override
    public boolean containsKey(final Object key) {
      return entries.containsKey(key);
    }

    @Override
    public int size() {
      return entries.size();
    }

    /** Computed on the first call, from the hashes the values carry, and kept: a key that is only compared never pays for it. */
    @Override
    public int hashCode() {
      int h = hash;
      if (h == 0) {
        for (final Map.Entry<Object, Object> entry : entries.entrySet())
          h += (entry.getKey() == null ? 0 : entry.getKey().hashCode()) ^ (entry.getValue() == null ? 0 : entry.getValue().hashCode());
        hash = h;
      }
      return h;
    }

    @Override
    public boolean equals(final Object obj) {
      if (this == obj)
        return true;
      if (obj instanceof MapKey other)
        return new Comparison().equalMaps(this, other);
      return super.equals(obj);
    }
  }
}
