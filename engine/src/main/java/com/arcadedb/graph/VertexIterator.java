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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;

import java.util.NoSuchElementException;

public class VertexIterator extends ResettableIteratorBase<Vertex> {
  // THE VERTEX AND DIRECTION OF THE LIST WALKED, FOR remove()
  private final RID              vertex;
  private final Vertex.DIRECTION direction;

  // The entry hasNext() looked ahead to, for a user with a read rule: the walk must know there is a vertex to hand out before it says so,
  // because the entries that lead to a record the user may not read are passed over
  private Vertex      pending;
  private EdgeSegment pendingContainer;
  private int         pendingBegin;
  private int         pendingEnd;
  private RID         pendingEdge;
  private RID         pendingVertex;

  /** With the vertex and direction of the list walked, so {@link #remove()} can delete the edge of the entry. */
  public VertexIterator(final DatabaseInternal database, final EdgeSegment current, final RID vertex,
      final Vertex.DIRECTION direction) {
    super(database, current);
    this.vertex = vertex;
    this.direction = direction;
  }

  @Override
  public boolean hasNext() {
    checkNotInvalidated();
    if (!readRules)
      return hasEntry();
    if (pending != null)
      return true;

    while (hasEntry()) {
      final EdgeSegment container = currentContainer;
      final int begin = currentPosition.get();
      final RID edgeRID = container.getRID(currentPosition);
      final RID rid = container.getRID(currentPosition);
      try {
        // A USER WITH A READ RULE FOLLOWS AN EDGE ONLY WHEN IT MAY READ IT (ITS OWN RULES AND BOTH ITS ENDPOINTS): THE EDGE RECORD IS
        // LOADED, WHICH A WALK OF THE VERTICES OTHERWISE NEVER DOES. A LIGHTWEIGHT EDGE HAS NO RECORD
        if (edgeRID.getPosition() > -1)
          database.lookupThroughGraph(edgeRID, walkMark);
        pending = (Vertex) database.lookupThroughGraph(rid, walkMark);
        pendingContainer = container;
        pendingBegin = begin;
        pendingEnd = currentPosition.get();
        pendingEdge = edgeRID;
        pendingVertex = rid;
        return true;
      } catch (final RecordNotFoundException e) {
        // SKIP
      }
    }
    return false;
  }

  private boolean hasEntry() {
    if (currentContainer == null)
      return false;

    while (true) {
      if (currentPosition.get() < currentContainer.getUsed())
        return true;

      if (moveToPreviousChunk() == null)
        break;

      currentPosition.set(MutableEdgeSegment.CONTENT_START_POSITION);
    }

    return false;
  }

  @Override
  public Vertex next() {
    if (readRules) {
      if (!hasNext())
        throw new NoSuchElementException();
      final Vertex result = pending;
      pending = null;
      // ONLY THE ENTRIES HANDED OUT COUNT: A HIDDEN ONE PASSED OVER MUST NOT SHOW IN countEntries()
      ++browsed;
      entryReturned(pendingContainer, pendingBegin, pendingEnd, pendingEdge, pendingVertex);
      return result;
    }

    while (true) {
      checkNotInvalidated();
      if (!hasEntry())
        throw new NoSuchElementException();

      final int begin = currentPosition.get();
      final RID edgeRID = currentContainer.getRID(currentPosition);
      final RID rid = currentContainer.getRID(currentPosition);

      ++browsed;

      try {
        // LAZY LOAD THE CONTENT TO IMPROVE PERFORMANCE WITH TRAVERSAL. NOTE: THE RECORD NOT FOUND WILL NEVER BE TRIGGERED HERE ANYMORE
        final Vertex result = (Vertex) database.lookupThroughGraph(rid, walkMark);
        entryReturned(currentContainer, begin, currentPosition.get(), edgeRID, rid);
        return result;
      } catch (final RecordNotFoundException e) {
        // SKIP
      }
    }
  }

  @Override
  public void reset() {
    super.reset();
    pending = null;
  }

  /**
   * Deletes the edge that leads to the vertex the last {@code next()} returned, see
   * {@link ResettableIteratorBase#removeReturnedEntry} (#9779).
   */
  @Override
  public void remove() {
    removeReturnedEntry(vertex, direction);
  }
}
