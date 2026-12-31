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
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.schema.DocumentType;

import java.util.NoSuchElementException;

public class EdgeIterator extends ResettableIteratorBase<Edge> {
  private final RID              vertex;
  private final Vertex.DIRECTION direction;
  private       int              lastElementPosition = currentPosition.get();
  private       RID              nextEdgeRID;
  private       RID              nextVertexRID;
  // The record handle the look-up in hasNext() produced, handed out by next() instead of looking it up a second time
  private       Record           nextEdgeRecord;
  private       boolean          pending             = false;
  // See EdgeLinkedList.edgeIteratorKnowingEndpoints()
  private final boolean          endpointsFromList;
  // See skipDeletedSelfLoops()
  private       DeletedSelfLoops deletedSelfLoops;
  // See forRemoval()
  private       boolean          forRemoval;

  public EdgeIterator(final EdgeSegment current, final RID vertex, final Vertex.DIRECTION direction) {
    this(current, vertex, direction, false);
  }

  public EdgeIterator(final EdgeSegment current, final RID vertex, final Vertex.DIRECTION direction,
      final boolean endpointsFromList) {
    super(null, current);
    this.vertex = vertex;
    this.direction = direction;
    this.endpointsFromList = endpointsFromList;
  }

  @Override
  public boolean hasNext() {
    checkNotInvalidated();
    if (pending) {
      if (nextEdgeRID.getPosition() < 0 || !deletedByTransaction(nextEdgeRID))
        return true;
      // THE TRANSACTION DELETED THE EDGE THIS CALL PEEKED BEFORE: THE CURSOR IS PAST IT ALREADY, GO ON FROM THERE (#11234)
      pending = false;
      nextEdgeRecord = null;
      nextEdgeRID = null;
      nextVertexRID = null;
    }

    if (currentContainer == null)
      return false;

    while (true) {
      if (currentPosition.get() < currentContainer.getUsed()) {
        lastElementPosition = currentPosition.get();

        nextEdgeRID = currentContainer.getRID(currentPosition);
        nextVertexRID = currentContainer.getRID(currentPosition);

        if (!matchesNeighborFilter(nextVertexRID)) {
          // FILTER IT OUT ON THE POINTER READ FROM THE SEGMENT, BEFORE ANY RECORD IS TOUCHED
          nextEdgeRID = null;
          nextVertexRID = null;
          continue;
        }

        if (deletedSelfLoops != null && nextVertexRID.getBucketId() == vertex.getBucketId()
            && nextVertexRID.getPosition() == vertex.getPosition() && deletedSelfLoops.consume(nextEdgeRID)) {
          // A SELF-LOOP THE OTHER WALK OF THIS VERTEX'S DELETION ALREADY DELETED, PASSED OVER BEFORE ITS RECORD IS TOUCHED
          nextEdgeRID = null;
          nextVertexRID = null;
          continue;
        }

        // VALIDATE A NON-LIGHTWEIGHT EDGE HERE SO A DANGLING POINTER (edge record removed but the link still in
        // the segment) IS SKIPPED WHILE PEEKING, KEEPING hasNext()/next() CONSISTENT WITH THE Iterator CONTRACT.
        // OTHERWISE next() WOULD SKIP THE RECORD AND THROW NoSuchElementException WHEN THE SEGMENT ENDS - WHICH
        // ONLY SURFACES WHEN THE CONTENT IS ACTUALLY LOADED, e.g. UNDER REPEATABLE_READ ISOLATION.
        if (nextEdgeRID.getPosition() > -1) {
          if (deletedByTransaction(nextEdgeRID)) {
            // AN EDGE THIS TRANSACTION DELETED AFTER THE WALK READ ITS SEGMENT: GONE, NOT A GHOST (#11234)
            nextEdgeRID = null;
            nextVertexRID = null;
            continue;
          }
          if (forRemoval && RID.linkOf(nextEdgeRID.getBucketId()) != 0) {
            nextEdgeRecord = new ImmutableEdge(currentContainer.getDatabase(), null, nextEdgeRID, nextVertexRID, vertex);
            pending = true;
            return true;
          }
          try {
            nextEdgeRecord = ((DatabaseInternal) currentContainer.getDatabase()).lookupThroughGraph(nextEdgeRID, walkMark);
          } catch (final RecordNotFoundException e) {
            // SKIP DANGLING EDGE
            nextEdgeRID = null;
            nextVertexRID = null;
            continue;
          }
        } else if (readRules) {
          // A LIGHTWEIGHT EDGE HAS NO RECORD TO ASK: IT IS READABLE WHEN THE VERTEX AT ITS OTHER END IS
          try {
            ((DatabaseInternal) currentContainer.getDatabase()).lookupThroughGraph(nextVertexRID, walkMark);
          } catch (final RecordNotFoundException e) {
            nextEdgeRID = null;
            nextVertexRID = null;
            continue;
          }
        }

        pending = true;
        return true;
      }

      if (moveToPreviousChunk() == null)
        break;

      currentPosition.set(MutableEdgeSegment.CONTENT_START_POSITION);
    }

    return false;
  }

  /**
   * The walk of a vertex being deleted: an edge a linked database stores (issue #15819) is given with its identity only. The delete asks that
   * database for nothing else, and the link, or the edge, can be gone.
   */
  final void forRemoval() {
    this.forRemoval = true;
  }

  /**
   * Passes over the self-loop entries (the neighbour is the list's own vertex) that {@code deleted} holds, one per occurrence
   * it holds, and consumes them: the incoming walk of a vertex being deleted, whose outgoing walk deleted those self-loops
   * already (issues #10369, #10520). Decided on the pointers read from the segment, before the edge record is touched. The
   * occurrences consumed stay consumed across a {@link #reset()}.
   *
   * @param deleted the self-loops to pass over, or {@code null} to pass over none
   */
  final void skipDeletedSelfLoops(final DeletedSelfLoops deleted) {
    this.deletedSelfLoops = deleted;
  }

  @Override
  public Edge next() {
    if (!hasNext())
      throw new NoSuchElementException();

    pending = false;
    entryReturned(currentContainer, lastElementPosition, currentPosition.get(), nextEdgeRID, nextVertexRID);

    if (nextEdgeRID.getPosition() < 0) {
      // CREATE LIGHTWEIGHT EDGE
      final DocumentType edgeType = currentContainer.getDatabase().getSchema().getTypeByBucketId(nextEdgeRID.getBucketId());

      final ImmutableLightEdge light = direction == Vertex.DIRECTION.OUT ?
          new ImmutableLightEdge(currentContainer.getDatabase(), edgeType, nextEdgeRID.getBucketId(), vertex, nextVertexRID,
              currentContainer.getIdentity(), lastElementPosition, direction, currentContainer.getUsed(), lightEdgeCensus()) :
          new ImmutableLightEdge(currentContainer.getDatabase(), edgeType, nextEdgeRID.getBucketId(), nextVertexRID, vertex,
              currentContainer.getIdentity(), lastElementPosition, direction, currentContainer.getUsed(), lightEdgeCensus());
      // ITS ENDPOINTS ARE REFERENCES THIS WALK READ (ISSUE #11713)
      light.markReachedThroughGraph(walkMark);
      return light;
    }

    ++browsed;

    // ALREADY VALIDATED IN hasNext(); LAZY LOAD THE CONTENT TO IMPROVE PERFORMANCE WITH TRAVERSAL
    final Edge edge = (Edge) nextEdgeRecord;
    nextEdgeRecord = null;
    if (endpointsFromList && edge instanceof ImmutableEdge immutable) {
      if (direction == Vertex.DIRECTION.OUT)
        immutable.setEndpointsFromEdgeList(vertex, nextVertexRID);
      else
        immutable.setEndpointsFromEdgeList(nextVertexRID, vertex);
    }
    return edge;
  }

  @Override
  public void reset() {
    super.reset();
    pending = false;
    nextEdgeRID = null;
    nextVertexRID = null;
    nextEdgeRecord = null;
    lastElementPosition = currentPosition.get();
  }

  /** See {@link ResettableIteratorBase#removeReturnedEntry}: the refusal of the delete reaches the caller (#9779). */
  @Override
  public void remove() {
    removeReturnedEntry(vertex, direction);
  }

  @Override
  protected void entriesShiftedBack(final int removed) {
    if (pending)
      // THE ENTRY hasNext() ALREADY PEEKED FOLLOWS THE REMOVED ONE IN THE SAME SEGMENT
      lastElementPosition -= removed;
  }
}
