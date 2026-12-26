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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.Arrays;

/**
 * The distinct vertices the paths of a chain reach after one of its hops, each with what is left to know of those paths: which
 * relationships they used, as far as a later hop must not use them again. Used by {@link ExpandToDistinctEnds}.
 * <p>
 * A vertex can be reached by a number of paths that grows with every hop, and only one question will ever be asked about them:
 * given the relationships the hops still to come take, is there a path that uses none of those? With {@code q} such hops left, a path is
 * worth keeping only if some choice of at most {@code q} relationships meets every path kept so far and not this one. The paths that
 * pass that test are bounded by the number of hops and not by the graph: at most C(p + q, p) for paths of {@code p}
 * relationships (Bollobas' theorem on set pairs). When no choice of {@code q} relationships meets them all, which {@code q + 1}
 * paths with nothing in common are enough for, the vertex is <i>free</i>: whatever comes next, a path to it is left, and
 * nothing is kept.
 * <p>
 * A relationship is three longs: its bucket, its position, and the ids of its two ends in {@link DistinctEndsGraph}. Reused from one
 * input row to the next. Not thread-safe.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class DistinctEndsLayer {
  /** The count of the paths of a vertex that has one left whatever the next hops take. */
  static final int  FREE           = -1;
  /** The longs a relationship of a path is kept as. */
  static final int  EDGE_LONGS     = 3;
  /** The bucket of a relationship that no later hop can meet, left out of a path. */
  static final long NO_EDGE        = Long.MIN_VALUE;
  /**
   * The steps the test of one path may take before it is kept without an answer. Keeping a path that is not needed costs time and
   * memory, never a wrong row.
   */
  static final int  MAX_TEST_STEPS = 4_096;

  private static final int INITIAL_CAPACITY = 64;
  // Per vertex reached: its number, the count of its paths and the reference to them. Per vertex of the graph: its slot and its stamp
  private static final int SLOT_BYTES       = 2 * Integer.BYTES + Long.BYTES;
  private static final int INDEX_BYTES      = 2 * Integer.BYTES;

  // The longs of one path, and the hops still to come that must not use its relationships again
  private final int                width;
  private final int                hopsLeft;
  private final OperationHeapLimit limit;
  private final WorkGuard          guard;
  private final long[]             chosen;

  private int[]    vertexIds = new int[INITIAL_CAPACITY];
  private int[]    counts    = new int[INITIAL_CAPACITY];
  private long[][] paths     = new long[INITIAL_CAPACITY][];
  private int      size;
  // The slot of a vertex, valid when its stamp is the current one: nothing to wipe between two rows
  private int[]    slotOf    = new int[INITIAL_CAPACITY];
  private int[]    stamps    = new int[INITIAL_CAPACITY];
  private int      stamp;
  // What the paths take, until the layer is cleared, and what the arrays above take, until it is released
  private long     chargedBytes;
  private long     arrayBytes;
  private int      testSteps;

  /**
   * @param edgesPerPath the relationships of a path a later hop may meet
   * @param hopsLeft     the later hops that must not use one of them
   */
  DistinctEndsLayer(final int edgesPerPath, final int hopsLeft, final OperationHeapLimit limit, final WorkGuard guard) {
    this.width = edgesPerPath * EDGE_LONGS;
    this.hopsLeft = hopsLeft;
    this.limit = limit;
    this.guard = guard;
    this.chosen = new long[hopsLeft * 2];
  }

  void clear() {
    for (int i = 0; i < size; i++)
      paths[i] = null;
    size = 0;
    if (++stamp == Integer.MAX_VALUE) {
      Arrays.fill(stamps, 0);
      stamp = 1;
    }
    if (chargedBytes > 0) {
      limit.release(chargedBytes);
      chargedBytes = 0;
    }
  }

  /** Clears it and lets go of its arrays, which grow with the vertices of the graph. */
  void release() {
    clear();
    if (arrayBytes > 0) {
      limit.release(arrayBytes);
      arrayBytes = 0;
    }
    vertexIds = new int[INITIAL_CAPACITY];
    counts = new int[INITIAL_CAPACITY];
    paths = new long[INITIAL_CAPACITY][];
    slotOf = new int[INITIAL_CAPACITY];
    stamps = new int[INITIAL_CAPACITY];
  }

  int size() {
    return size;
  }

  int vertexId(final int slot) {
    return vertexIds[slot];
  }

  /** The number of paths kept for the vertex, or {@link #FREE}. */
  int count(final int slot) {
    return counts[slot];
  }

  /** The paths kept for the vertex one after the other, {@link #width()} longs each; more longs than the paths take. */
  long[] paths(final int slot) {
    return paths[slot];
  }

  int width() {
    return width;
  }

  /** Whether another path to the vertex would tell nothing new. */
  boolean isSettled(final int vertexId) {
    return vertexId < stamps.length && stamps[vertexId] == stamp && counts[slotOf[vertexId]] == FREE;
  }

  /** Records a path to the vertex, given as the relationships a later hop could meet, which are copied if they are kept. */
  void add(final int vertexId, final long[] path) {
    if (vertexId >= stamps.length) {
      final int capacity = Math.max(vertexId + 1, stamps.length << 1);
      chargeArrays((long) (capacity - stamps.length) * INDEX_BYTES);
      slotOf = Arrays.copyOf(slotOf, capacity);
      stamps = Arrays.copyOf(stamps, capacity);
    }

    final int slot;
    if (stamps[vertexId] == stamp)
      slot = slotOf[vertexId];
    else {
      if (size == vertexIds.length) {
        chargeArrays((long) size * SLOT_BYTES);
        vertexIds = Arrays.copyOf(vertexIds, size << 1);
        counts = Arrays.copyOf(counts, size << 1);
        paths = Arrays.copyOf(paths, size << 1);
      }
      slot = size++;
      vertexIds[slot] = vertexId;
      counts[slot] = 0;
      stamps[vertexId] = stamp;
      slotOf[vertexId] = slot;
      limit.check(size);
    }

    final int count = counts[slot];
    if (count == FREE)
      return;
    if (isEmpty(path)) {
      free(slot);
      return;
    }

    long[] kept = paths[slot];
    for (int i = 0; i < count; i++)
      if (isWithin(kept, i * width, path))
        // Whatever meets the kept path meets this one too
        return;
    if (count > 1 && !canMeetAll(kept, count, path))
      return;

    final int from = count * width;
    if (kept == null || from + width > kept.length) {
      final int capacity = Math.max(width, kept == null ? 0 : kept.length << 1);
      charge((long) (capacity - (kept == null ? 0 : kept.length)) * Long.BYTES);
      kept = kept == null ? new long[capacity] : Arrays.copyOf(kept, capacity);
      paths[slot] = kept;
    }
    System.arraycopy(path, 0, kept, from, width);
    counts[slot] = count + 1;
    // Fewer paths than that are always met by one relationship of each
    if (count + 1 > hopsLeft && !canMeetAll(kept, count + 1, null))
      free(slot);
  }

  private void free(final int slot) {
    counts[slot] = FREE;
    paths[slot] = null;
  }

  private void chargeArrays(final long bytes) {
    limit.charge(bytes);
    arrayBytes += bytes;
  }

  private void charge(final long bytes) {
    limit.charge(bytes);
    chargedBytes += bytes;
  }

  /** Whether at most {@link #hopsLeft} relationships, none of them of {@code avoided}, meet every one of the paths. */
  private boolean canMeetAll(final long[] kept, final int count, final long[] avoided) {
    testSteps = 0;
    return canMeetFrom(kept, 0, count, avoided, 0);
  }

  private boolean canMeetFrom(final long[] kept, final int first, final int count, final long[] avoided, final int taken) {
    int unmet = first;
    while (unmet < count && isMet(kept, unmet * width, taken))
      unmet++;
    if (unmet == count)
      return true;
    if (taken == hopsLeft)
      return false;

    guard.checkPeriodically(++testSteps);
    if (testSteps > MAX_TEST_STEPS)
      // Giving up answers "they can be met", which keeps the path and never calls the vertex free: more is kept than needed, and
      // nothing a later hop asks is answered differently
      return true;

    // One of the relationships of that path has to be taken
    final int from = unmet * width;
    for (int i = from; i < from + width; i += EDGE_LONGS) {
      if (kept[i] == NO_EDGE || (avoided != null && holds(avoided, 0, avoided.length, kept[i], kept[i + 1])))
        continue;
      chosen[taken * 2] = kept[i];
      chosen[taken * 2 + 1] = kept[i + 1];
      if (canMeetFrom(kept, unmet + 1, count, avoided, taken + 1))
        return true;
    }
    return false;
  }

  private boolean isMet(final long[] kept, final int from, final int taken) {
    for (int i = 0; i < taken; i++)
      if (holds(kept, from, from + width, chosen[i * 2], chosen[i * 2 + 1]))
        return true;
    return false;
  }

  /** Whether every relationship of the kept path is one of {@code path}. */
  private boolean isWithin(final long[] kept, final int from, final long[] path) {
    for (int i = from; i < from + width; i += EDGE_LONGS)
      if (kept[i] != NO_EDGE && !holds(path, 0, path.length, kept[i], kept[i + 1]))
        return false;
    return true;
  }

  private static boolean holds(final long[] edges, final int from, final int to, final long bucket, final long position) {
    for (int i = from; i < to; i += EDGE_LONGS)
      if (edges[i + 1] == position && edges[i] == bucket)
        return true;
    return false;
  }

  private static boolean isEmpty(final long[] path) {
    for (int i = 0; i < path.length; i += EDGE_LONGS)
      if (path[i] != NO_EDGE)
        return false;
    return true;
  }
}
