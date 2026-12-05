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

import java.util.AbstractList;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.RandomAccess;

/**
 * The {@code $path} (the identities from the entry point to the row) or the {@code $stack} (the same, row first) of a TRAVERSE
 * row, as an immutable list that shares its hops with the row it was reached from.
 * <p>
 * A row used to copy both lists of its parent and add one identity, so a traversal of a chain of n records allocated, and kept
 * for as long as a caller held its rows, two lists of up to n slots per row: n squared slots in all (a chain of 40,000 records
 * allocated 14GB, and 30,000 collected rows ran a 2GB heap out of memory). A row now adds one hop to the hops of its parent, in
 * constant space and time, and the list is an array only for a caller that reads it by position.
 * <p>
 * A list of {@code rootFirst} order is the {@code $path}, the other one the {@code $stack}: both are one chain of hops, held
 * newest first, which {@link #reversed()} reads the other way round.
 */
final class TraverseHops extends AbstractList<Object> implements RandomAccess {
  private static final TraverseHops EMPTY_PATH  = new TraverseHops(null, true);
  private static final TraverseHops EMPTY_STACK = new TraverseHops(null, false);

  private final Hop     head;
  private final boolean rootFirst;
  // THE HOPS AS AN ARRAY, FILLED THE FIRST TIME A CALLER READS THE LIST BY POSITION: THE CONTENT NEVER CHANGES, SO A RACE ONLY BUILDS IT TWICE
  private volatile Object[] array;

  private static final class Hop {
    final Hop    previous;
    final Object identity;
    final int    size;

    Hop(final Hop previous, final Object identity) {
      this.previous = previous;
      this.identity = identity;
      this.size = previous == null ? 1 : previous.size + 1;
    }
  }

  private TraverseHops(final Hop head, final boolean rootFirst) {
    this.head = head;
    this.rootFirst = rootFirst;
  }

  /** The empty {@code $path}: {@link #with} appends. */
  static TraverseHops emptyPath() {
    return EMPTY_PATH;
  }

  /** The empty {@code $stack}: {@link #with} prepends. */
  static TraverseHops emptyStack() {
    return EMPTY_STACK;
  }

  /** This list with {@code identity} one hop further from the entry point: last of a path, first of a stack. */
  TraverseHops with(final Object identity) {
    return new TraverseHops(new Hop(head, identity), rootFirst);
  }

  /** The same hops in the other order, which is what {@link java.util.List#reversed()} asks: the stack of a path, the path of a stack. */
  @Override
  public TraverseHops reversed() {
    return head == null ? (rootFirst ? EMPTY_STACK : EMPTY_PATH) : new TraverseHops(head, !rootFirst);
  }

  @Override
  public int size() {
    return head == null ? 0 : head.size;
  }

  @Override
  public Object get(final int index) {
    return elements()[Objects.checkIndex(index, size())];
  }

  @Override
  public Iterator<Object> iterator() {
    final Object[] hops = array;
    if (hops != null)
      return new ArrayIterator(hops);
    if (rootFirst)
      // A ROW IS USUALLY ITERATED ONCE (PROJECTED, SERIALIZED): THE ARRAY IS NOT KEPT, SO A KEPT ROW HOLDS ONLY ITS HOP
      return new ArrayIterator(fill());
    // NEWEST FIRST IS THE ORDER OF THE CHAIN: NO ARRAY TO BUILD
    return new Iterator<>() {
      private Hop next = head;

      @Override
      public boolean hasNext() {
        return next != null;
      }

      @Override
      public Object next() {
        if (next == null)
          throw new NoSuchElementException();
        final Object identity = next.identity;
        next = next.previous;
        return identity;
      }
    };
  }

  @Override
  public Object[] toArray() {
    final Object[] hops = array;
    return hops != null ? hops.clone() : fill();
  }

  /**
   * The slots of the array this list keeps for reads by position, 0 when it keeps none: what it holds besides its own hop, which
   * {@link HeapEstimator#estimateTraverseEntry} charges.
   */
  int cachedSlots() {
    final Object[] hops = array;
    return hops == null ? 0 : hops.length;
  }

  private Object[] elements() {
    Object[] hops = array;
    if (hops == null) {
      hops = fill();
      array = hops;
    }
    return hops;
  }

  private Object[] fill() {
    final Object[] hops = new Object[size()];
    int i = rootFirst ? hops.length - 1 : 0;
    for (Hop hop = head; hop != null; hop = hop.previous, i += rootFirst ? -1 : 1)
      hops[i] = hop.identity;
    return hops;
  }

  private static final class ArrayIterator implements Iterator<Object> {
    private final Object[] hops;
    private       int      next;

    ArrayIterator(final Object[] hops) {
      this.hops = hops;
    }

    @Override
    public boolean hasNext() {
      return next < hops.length;
    }

    @Override
    public Object next() {
      if (next >= hops.length)
        throw new NoSuchElementException();
      return hops[next++];
    }
  }
}
