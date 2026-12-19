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
package com.arcadedb.graph;

import com.arcadedb.database.RID;
import com.arcadedb.utility.LongHashSet;
import com.arcadedb.utility.RidLongHashMap;

import java.util.HashMap;
import java.util.Map;

/**
 * Where the entry of an edge sits in a long edge list, as the removal walks of one transaction found it (issue #13490).
 * <p>
 * {@link EdgeLinkedList#removeEdge} walks a list from its newest chunk until it meets the entry, so deleting (or relabelling,
 * which deletes and re-creates) n vertices that share one neighbour walked that neighbour's list n times: the statement
 * was quadratic in the neighbour's degree. A walk that has to go deep records here, for every chunk it passes, which edges
 * the chunk holds, and the next removal from the same list goes straight to the chunk.
 * <p>
 * Nothing here is trusted: an answer is a candidate chunk, which the caller reads and checks holds the entry before it
 * takes it out, and otherwise walks as before. That is what keeps an answer correct whatever happened to the list since it
 * was recorded (an entry removed, a chunk emptied and deleted, a statement rolled back). An edge is in the list of one
 * vertex per direction, so the edge RID and the direction name the list; the owner is kept as well so that a corrupted
 * graph, with the same edge in two lists, cannot have one list's entry taken out for the other's.
 * <p>
 * Held by the transaction and dropped with it. Only the chunks of long lists are recorded (see
 * {@link EdgeLinkedList#LOCATE_FROM_DEPTH}), and at most {@link #MAX_ENTRIES} entries per transaction: past that the walks
 * go on as they did, without recording.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class EdgeEntryLocator {
  /** The most entries one transaction records, about 30 MB of primitive arrays. */
  static final int MAX_ENTRIES = 1 << 20;
  // A chunk RID packed in one long, sign bit clear: the bucket id in the high bits, the position in the low ones
  private static final int  BUCKET_BITS   = 19;
  private static final int  POSITION_BITS = 64 - 1 - BUCKET_BITS;
  private static final long POSITION_MASK = (1L << POSITION_BITS) - 1;
  private static final long NOT_LOCATED   = -1L;

  private final Map<RID, ListEntries> outLists = new HashMap<>();
  private final Map<RID, ListEntries> inLists  = new HashMap<>();
  private       int                   entries;

  /** The chunks recorded of one list: the chunk of each edge, and which chunks were recorded whole. */
  private static final class ListEntries {
    private final RidLongHashMap chunkOfEdge    = new RidLongHashMap(64);
    private final LongHashSet    recordedChunks = new LongHashSet();
  }

  /**
   * The chunk of the list of {@code owner} in {@code direction} that held {@code edge} when a walk recorded it, or
   * {@code null} when none did. A candidate: the caller checks the chunk still holds the entry.
   */
  public RID chunkOf(final RID owner, final Vertex.DIRECTION direction, final RID edge) {
    final ListEntries list = listsOf(direction).get(owner);
    if (list == null)
      return null;
    final long packed = list.chunkOfEdge.get(edge.getBucketId(), edge.getPosition(), NOT_LOCATED);
    return packed == NOT_LOCATED ? null : new RID((int) (packed >>> POSITION_BITS), packed & POSITION_MASK);
  }

  /**
   * Records the edges {@code chunk}, a chunk of the list of {@code owner} in {@code direction}, holds. A chunk recorded
   * already is not read again: it is not the head of its list, so it gains no entry (only the head chunk is appended to).
   */
  public void record(final RID owner, final Vertex.DIRECTION direction, final EdgeSegment chunk) {
    if (entries >= MAX_ENTRIES)
      return;
    final RID chunkRID = chunk.getIdentity();
    if (chunkRID == null || chunkRID.getBucketId() < 0 || chunkRID.getBucketId() >= (1 << BUCKET_BITS) || chunkRID.getPosition() < 0
        || chunkRID.getPosition() > POSITION_MASK)
      return;
    final long packed = ((long) chunkRID.getBucketId() << POSITION_BITS) | chunkRID.getPosition();
    final ListEntries list = listsOf(direction).computeIfAbsent(owner, k -> new ListEntries());
    if (!list.recordedChunks.add(packed))
      return;
    entries += chunk.recordEdgesTo(list.chunkOfEdge, packed);
  }

  private Map<RID, ListEntries> listsOf(final Vertex.DIRECTION direction) {
    return direction == Vertex.DIRECTION.OUT ? outLists : inLists;
  }
}
