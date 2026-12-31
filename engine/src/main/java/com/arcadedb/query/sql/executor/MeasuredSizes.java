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

import java.lang.ref.WeakReference;

/**
 * The sizes of the large containers a query measured last, by identity: a list a query carries along (a parameter, a collected list) is
 * often a part of a value built for each row, and its elements are walked once rather than once per row.
 * <p>
 * It does not keep the containers in memory. A container that changed its number of elements is measured again.
 * <p>
 * Thread-safe: it belongs to the query, whose parallel workers share it. Only containers of {@link #MIN_ELEMENTS} elements are looked
 * for, so the monitor costs little beside the walk it saves.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MeasuredSizes {
  /** The smallest container remembered: a smaller one is walked faster than it is looked for. */
  static final         int MIN_ELEMENTS = 256;
  private static final int CAPACITY     = 32;

  @SuppressWarnings({ "unchecked", "rawtypes" })
  private final WeakReference<Object>[] containers = new WeakReference[CAPACITY];
  private final int[]                   elements   = new int[CAPACITY];
  private final long[]                  bytes      = new long[CAPACITY];
  private       int                     next;
  private volatile boolean              empty      = true;

  boolean isEmpty() {
    return empty;
  }

  /** The size of {@code container}, which holds {@code size} elements, or -1 when it is not remembered. */
  synchronized long get(final Object container, final int size) {
    for (int i = 0; i < CAPACITY && containers[i] != null; i++)
      if (elements[i] == size && containers[i].refersTo(container))
        return bytes[i];
    return -1L;
  }

  synchronized void put(final Object container, final int size, final long measured) {
    containers[next] = new WeakReference<>(container);
    elements[next] = size;
    bytes[next] = measured;
    next = (next + 1) % CAPACITY;
    empty = false;
  }

  /** The size of {@code container} on its own, walked when it is not remembered. */
  long measure(final Object container, final int size) {
    final long known = get(container, size);
    if (known >= 0L)
      return known;
    final long measured = HeapEstimator.estimate(container);
    put(container, size, measured);
    return measured;
  }

  /** The size of a value a row is about to hold beside others, its large parts walked once for all the rows. */
  long sizeOf(final Object value) {
    return new HeapEstimator.Shared(this, true).add(value);
  }
}
