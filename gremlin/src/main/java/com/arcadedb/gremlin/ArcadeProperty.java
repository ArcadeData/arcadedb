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
package com.arcadedb.gremlin;

import com.arcadedb.database.MutableDocument;
import com.arcadedb.schema.Type;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.BulkSet;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.util.ElementHelper;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Created by Enrico Risa on 30/07/2018.
 */
public class ArcadeProperty<T> implements Property<T> {

  /** The most elements the {@link BulkSet}s of one property value can be stored as, the values nested in them included. */
  public static final int MAX_BULK_ELEMENTS = 1_000_000;

  protected final ArcadeElement element;
  protected final String        key;
  protected final ArcadeGraph   graph;
  protected       T             value;
  protected       boolean       removed = false;

  protected ArcadeProperty(final ArcadeElement element, final String key, final T value) {
    this.element = element;
    this.key = key;
    this.value = value;
    this.graph = (ArcadeGraph) element.graph();
  }

  @Override
  public String key() {
    return key;
  }

  @Override
  public T value() throws NoSuchElementException {
    return value;
  }

  @Override
  public boolean isPresent() {
    return value != null;
  }

  @Override
  public Element element() {
    return element;
  }

  @Override
  public void remove() {
    if (this.removed)
      return;
    this.graph.tx().readWrite();

    final MutableDocument mutableElement = element.baseElement.modify();
    // The key and value come from the traversal, not from the record read: no stale-read refusal (#8610, #8707)
    mutableElement.clearBasedOnStaleRead();
    mutableElement.remove(key);
    mutableElement.save();
    if (mutableElement != element.baseElement)
      // REPLACE WITH MUTABLE ELEMENT
      element.baseElement = mutableElement;

    this.removed = true;
  }

  @Override
  public final boolean equals(final Object object) {
    return ElementHelper.areEqual(this, object);
  }

  @Override
  public int hashCode() {
    return ElementHelper.hashCode(this);
  }

  @Override
  public String toString() {
    return StringFactory.propertyString(this);
  }

  private static boolean isStoredAsArray(final Object value) {
    return value instanceof byte[] || value instanceof short[] || value instanceof int[] || value instanceof long[]
        || value instanceof float[] || value instanceof double[];
  }

  public static void validateValue(final Object value) {
    if (value != null) {
      // AN ARRAY IS REFUSED WHEN ARCADEDB WOULD STORE IT AS A LIST: ONLY byte[] AND THE PRIMITIVE NUMERIC ARRAYS COME BACK AS
      // THE ARRAY THEY WERE (BINARY, ARRAY_OF_*), WHICH A GRAPH IMPORT OF THEM NEEDS (issue #10202)
      if (value.getClass().isArray() && !isStoredAsArray(value))
        throw new IllegalArgumentException("Array type is not supported");
      Type.validateValue(value);
    }
  }

  /**
   * {@code value} as a property stores it: every {@link BulkSet} in it, at any depth, as the list of its elements. A value that
   * holds none is returned as it is.
   *
   * @throws IllegalArgumentException when the {@link BulkSet}s stand for more than {@link #MAX_BULK_ELEMENTS} elements
   */
  public static Object storedForm(final Object value) {
    if (!holdsBulkSet(value))
      return value;
    chargeBulkElements(value, MAX_BULK_ELEMENTS);
    return expandBulkSets(value);
  }

  /** Whether there is a {@link BulkSet} in {@code value}, at any depth. It stops at the first one, without reading it. */
  private static boolean holdsBulkSet(final Object value) {
    if (value instanceof BulkSet)
      return true;
    if (value instanceof Collection<?> collection) {
      for (final Object item : collection)
        if (holdsBulkSet(item))
          return true;
    } else if (value instanceof Map<?, ?> map) {
      for (final Map.Entry<?, ?> entry : map.entrySet())
        if (holdsBulkSet(entry.getKey()) || holdsBulkSet(entry.getValue()))
          return true;
    } else if (value instanceof Object[] array) {
      for (final Object item : array)
        if (holdsBulkSet(item))
          return true;
    }
    return false;
  }

  /**
   * Takes from {@code budget} the elements the {@link BulkSet}s of {@code value} stand for and returns what is left of it. The
   * counts are read, the elements are not iterated, so the check costs the same whatever a count says.
   *
   * @throws IllegalArgumentException when they are more than the budget
   */
  public static long chargeBulkElements(final Object value, final long budget) {
    return charge(value, 1L, false, budget);
  }

  /**
   * {@code copies} is how many times {@code value} is stored because of the counts of the {@link BulkSet}s around it, and
   * {@code inBulk} whether there is any: only then its elements are taken from the budget.
   */
  private static long charge(final Object value, final long copies, final boolean inBulk, long budget) {
    if (value instanceof BulkSet<?> bulk) {
      for (final Map.Entry<?, Long> entry : bulk.asBulk().entrySet()) {
        // AS THE ITERATOR OF A BulkSet DOES, AN ENTRY IS THERE ONCE WHATEVER ITS COUNT SAYS
        final long count = Math.max(1L, entry.getValue());
        // DIVIDED, NOT MULTIPLIED: A COUNT CAN BE ANY LONG
        if (count > budget / copies)
          throw new IllegalArgumentException("A property value cannot hold a BulkSet of more than " + MAX_BULK_ELEMENTS + " elements");
        budget = charge(entry.getKey(), copies * count, true, budget - copies * count);
      }
    } else if (value instanceof Collection<?> collection) {
      for (final Object item : collection)
        budget = chargeElement(item, copies, inBulk, budget);
    } else if (value instanceof Map<?, ?> map) {
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        budget = chargeElement(entry.getKey(), copies, inBulk, budget);
        budget = charge(entry.getValue(), copies, inBulk, budget);
      }
    } else if (value instanceof Object[] array) {
      for (final Object item : array)
        budget = chargeElement(item, copies, inBulk, budget);
    }
    return budget;
  }

  private static long chargeElement(final Object element, final long copies, final boolean inBulk, final long budget) {
    if (inBulk && copies > budget)
      throw new IllegalArgumentException("A property value cannot hold a BulkSet of more than " + MAX_BULK_ELEMENTS + " elements");
    return charge(element, copies, inBulk, inBulk ? budget - copies : budget);
  }

  /**
   * {@code value} with every {@link BulkSet} in it as the list of its elements, the same instance when it holds none. To be called
   * after {@link #chargeBulkElements}, which bounds what is built here.
   */
  public static Object expandBulkSets(final Object value) {
    if (!holdsBulkSet(value))
      return value;
    if (value instanceof BulkSet<?> bulk) {
      final List<Object> list = new ArrayList<>(bulk.uniqueSize());
      for (final Map.Entry<?, Long> entry : bulk.asBulk().entrySet()) {
        final Object element = expandBulkSets(entry.getKey());
        for (long i = Math.max(1L, entry.getValue()); i > 0; --i)
          list.add(element);
      }
      return list;
    }
    if (value instanceof Collection<?> collection) {
      final List<Object> list = new ArrayList<>(collection.size());
      for (final Object item : collection)
        list.add(expandBulkSets(item));
      return list;
    }
    if (value instanceof Map<?, ?> map) {
      final Map<Object, Object> copy = new LinkedHashMap<>();
      for (final Map.Entry<?, ?> entry : map.entrySet())
        copy.put(expandBulkSets(entry.getKey()), expandBulkSets(entry.getValue()));
      return copy;
    }
    final Object[] array = (Object[]) value;
    final Object[] copy = new Object[array.length];
    for (int i = 0; i < array.length; i++)
      copy[i] = expandBulkSets(array[i]);
    return copy;
  }
}
