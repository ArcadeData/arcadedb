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
package com.arcadedb.index.vector;

import com.arcadedb.database.DatabaseInternal;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

/** Walks the references of a vector graph, so a test can tell what the graph keeps on the heap. */
final class VectorHeapWalk {
  private VectorHeapWalk() {
  }

  /**
   * The objects reachable from {@code root}, walking the fields of the engine's and jvector's objects and the contents of the
   * JDK's containers. The walk stops at the index, the database and the location map, which are left out: a graph's reader
   * refers to them legitimately, and they lead to everything else the index holds, the search cache included.
   */
  static Set<Object> reachableFrom(final Object root) {
    final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<Object> pending = new ArrayDeque<>();
    pending.add(root);
    while (!pending.isEmpty()) {
      final Object current = pending.poll();
      if (isBoundary(current) || !seen.add(current) || current instanceof VectorFloat<?>)
        continue;
      final Class<?> type = current.getClass();
      if (type.isArray()) {
        if (!type.getComponentType().isPrimitive())
          for (int i = 0; i < Array.getLength(current); i++)
            enqueue(pending, Array.get(current, i));
      } else if (current instanceof Collection<?> collection)
        for (final Object element : collection)
          enqueue(pending, element);
      else if (current instanceof Map<?, ?> map)
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
          enqueue(pending, entry.getKey());
          enqueue(pending, entry.getValue());
        }
      else if (current instanceof AtomicReference<?> reference)
        enqueue(pending, reference.get());
      else if (current instanceof AtomicReferenceArray<?> references)
        for (int i = 0; i < references.length(); i++)
          enqueue(pending, references.get(i));
      else if (!isJdk(type))
        for (Class<?> c = type; c != null && !isJdk(c); c = c.getSuperclass())
          for (final Field field : c.getDeclaredFields())
            if (!Modifier.isStatic(field.getModifiers()) && !field.getType().isPrimitive()) {
              field.setAccessible(true);
              try {
                enqueue(pending, field.get(current));
              } catch (final IllegalAccessException e) {
                throw new IllegalStateException(e);
              }
            }
    }
    return seen;
  }

  private static void enqueue(final ArrayDeque<Object> pending, final Object value) {
    if (value != null)
      pending.add(value);
  }

  private static boolean isBoundary(final Object object) {
    return object instanceof LSMVectorIndex || object instanceof DatabaseInternal || object instanceof VectorLocationIndex
        || object instanceof Thread || object instanceof Class<?> || object instanceof ClassLoader;
  }

  private static boolean isJdk(final Class<?> type) {
    final String name = type.getName();
    return name.startsWith("java.") || name.startsWith("javax.") || name.startsWith("jdk.") || name.startsWith("sun.");
  }
}
