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
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.ResettableIterator;

import java.util.ConcurrentModificationException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

public abstract class ResettableIteratorBase<T> implements ResettableIterator<T> {
  protected final DatabaseInternal database;
  private final   EdgeSegment      initialContainer;
  protected       EdgeSegment      currentContainer;
  protected final AtomicInteger    currentPosition = new AtomicInteger(MutableEdgeSegment.CONTENT_START_POSITION);
  protected       int              browsed         = 0;
  private         int              neighborBucketId = -1;
  private         long             neighborPosition = -1;
  private         boolean          neighborFiltered = false;
  private         ChainCycleGuard  cycleGuard;
  // THE ENTRY THE LAST next() RETURNED, SEE entryReturned()
  private         EdgeSegment      returnedContainer;
  private         int              returnedBegin;
  private         int              returnedEnd;
  private         RID              returnedEdge;
  private         RID              returnedVertex;
  // WHERE THE EDGE POINTER OF THE ENTRY THE LAST next() RETURNED SITS, SEE lastEntryAt()
  private         EdgeSegment      lastEntryContainer;
  private         int              lastEntryPosition;
  // SET WHEN THE WALKED LIST WAS CHANGED BY SOMETHING ELSE DURING A remove(): THE ITERATOR'S VIEW OF IT IS STALE
  private         boolean          invalidated;
  // THE MARK OF THIS WALK, TAKEN WHEN IT BEGINS: EVERY RECORD IT HANDS OUT FROM AN ENTRY CARRIES IT (ISSUE #11713, SEE
  // DatabaseInternal.lookupThroughGraph())
  protected final char             walkMark;
  // WHETHER THE USER THIS WALK RUNS FOR HOLDS A READ RULE: THE RECORDS AN ENTRY NAMES ARE THEN LOADED AT ONCE, FOR THE RULE TO
  // APPLY, AND AN ENTRY THAT LEADS TO A RECORD THE USER MAY NOT READ IS PASSED OVER
  protected final boolean          readRules;
  // THE LIST THIS ITERATION READS, WHICH COUNTS THE TWINS OF ITS LIGHTWEIGHT EDGES WHEN ASKED (ISSUE #10008)
  private         EdgeLinkedList   censusSource;

  protected ResettableIteratorBase(final DatabaseInternal database, final EdgeSegment current) {
    this(database, current, true);
  }

  /**
   * @param enforceReadRules false for a walk the engine makes for its own bookkeeping (the length of a list, which end of a pair is
   *                         shorter) and never hands to a user: it reads the stored list whatever the user may read
   */
  protected ResettableIteratorBase(final DatabaseInternal database, final EdgeSegment current, final boolean enforceReadRules) {
    if (current == null)
      throw new IllegalArgumentException("Edge chunk is null");
    this.database = database;
    this.initialContainer = current;
    this.currentContainer = walkable(current);
    this.walkMark = ((DatabaseInternal) current.getDatabase()).graphWalkMark();
    // only a record rule hides an entry of the walk: a property mask leaves every vertex and edge reachable
    this.readRules = enforceReadRules && SecurityHelper.hasFineGrainedRecordRules(current.getDatabase());
  }

  /**
   * Whether a user with a read rule may follow the entry {@code edge} / {@code vertex} of the segment: the edge record when it has
   * one (its own rules and both its endpoints), then the vertex. A lightweight edge has no record, so only the vertex decides. The
   * entries of an adjacency list answer from pointers stored inline, so a walk that does not load the records would reveal the
   * edges and neighbours a rule hides.
   */
  protected final boolean entryReadable(final RID edge, final RID vertex) {
    final DatabaseInternal db = (DatabaseInternal) currentContainer.getDatabase();
    try {
      if (edge.getPosition() > -1)
        db.lookupThroughGraph(edge, walkMark);
      db.lookupThroughGraph(vertex, walkMark);
      return true;
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /**
   * The segment a walk reads: the segment itself, or a PRIVATE COPY of it when the transaction has written it (issue #10308).
   * <p>
   * A segment the transaction wrote is the transaction's own cached instance, and a lookup hands that very instance to the walk.
   * Whatever the transaction does to the list afterwards then happens under the walk's position: an edge removed from the segment
   * moves the entries behind it back, so every second entry is never reached, and an edge added moves them forward, so some are
   * reached twice. A segment the transaction has not written is not at risk: its first write goes to a copy of the page, and the
   * walk goes on reading the version it started on.
   * <p>
   * Nothing walked a list while writing to it as long as the Gremlin neighbor expansion read the whole list up front; now the walk
   * is lazy and a traversal can drop what it walks.
   * <p>
   * The identity test relies on {@code lookupByRID} answering the transaction's cached instance for a record it has written, which
   * is what {@code getWrittenRecord} holds. The price is one copy of the segment, bounded by its size, per walk that reaches a
   * segment the transaction wrote. And the walk no longer sees an edge the transaction adds to that segment after it reached it: it
   * reads the list as it stood when it got there.
   */
  private static EdgeSegment walkable(final EdgeSegment segment) {
    final RID rid = segment != null ? segment.getIdentity() : null;
    if (rid == null)
      return segment;
    final TransactionContext tx = ((DatabaseInternal) segment.getDatabase()).getTransactionIfExists();
    return tx != null && tx.getWrittenRecord(rid) == segment ? segment.copy() : segment;
  }

  final void setCensusSource(final EdgeLinkedList list) {
    this.censusSource = list;
  }

  /** The census the lightweight edges handed out by this iteration share, or null when the iteration has none. */
  protected final LightEdgeCensus lightEdgeCensus() {
    return censusSource != null ? censusSource.lightEdgeCensus() : null;
  }

  /**
   * Restricts the iteration to the entries whose neighbour vertex is the given one.
   * <p>
   * Both the edge pointer and the neighbour pointer are stored inline in the segment, so the
   * neighbour is already in hand when an entry is examined. Rejecting on it costs two primitive
   * comparisons and, crucially, happens <b>before</b> the edge record is materialised. That is what
   * makes an "is A connected to B" probe over a super-node cost a scan of the edge list rather than
   * one record load - plus one property deserialization - per edge in it. The scan itself is
   * unchanged: the segment still yields an RID per entry whether or not the filter is set.
   *
   * @param neighbor the only neighbour vertex to accept, or {@code null} to iterate everything
   */
  public void setNeighborVertexFilter(final RID neighbor) {
    this.neighborFiltered = neighbor != null;
    this.neighborBucketId = neighbor != null ? neighbor.getBucketId() : -1;
    this.neighborPosition = neighbor != null ? neighbor.getPosition() : -1;
  }

  /** Tells whether the entry just read out of the segment survives the neighbour filter. */
  protected final boolean matchesNeighborFilter(final RID neighbor) {
    return !neighborFiltered
        || (neighbor != null && neighbor.getBucketId() == neighborBucketId && neighbor.getPosition() == neighborPosition);
  }

  @Override
  public void reset() {
    // THE MARK STAYS: THE WALK STARTS AGAIN FROM THE SEGMENT IMAGE IT BEGAN WITH, READ WHEN THE MARK WAS TAKEN
    this.currentContainer = walkable(initialContainer);
    cycleGuard = null;
    currentPosition.set(MutableEdgeSegment.CONTENT_START_POSITION);
    browsed = 0;
    returnedContainer = null;
    lastEntryContainer = null;
  }

  /**
   * Remembers where the entry {@code next()} is about to hand out begins, so its edge pointer can be decoded on demand by
   * {@link #lastEntryEdgeRID()}. The iterators that walk the vertex pointers only skip the edge pointer on the raw numbers
   * of the segment (issue #8417), and so pay for its decoding only when somebody asks for it (issue #10148).
   */
  protected final void lastEntryAt(final EdgeSegment container, final int entryBegin) {
    lastEntryContainer = container;
    lastEntryPosition = entryBegin;
  }

  /** The edge pointer of the entry registered by {@link #lastEntryAt}, decoded now. */
  protected final RID lastEntryEdgeRID() {
    if (lastEntryContainer == null)
      throw new IllegalStateException("No entry: next() has not returned one yet");
    return lastEntryContainer.getRID(new AtomicInteger(lastEntryPosition));
  }

  /**
   * Records the entry {@code next()} is about to hand out, the one a following {@link #removeReturnedEntry} is about.
   * Not the cursor: a {@code hasNext()} in between peeks the entry after it, possibly in another segment (#9715).
   */
  protected final void entryReturned(final EdgeSegment container, final int begin, final int end, final RID edge,
      final RID vertex) {
    returnedContainer = container;
    returnedBegin = begin;
    returnedEnd = end;
    returnedEdge = edge;
    returnedVertex = vertex;
  }

  /**
   * {@code Iterator.remove()} of every iterator over an edge list: DELETES the edge of the entry the last {@code next()}
   * returned, then takes the entry out of the list being walked (#9779).
   * <p>
   * The delete goes through the database like {@code edge.delete()} does - the {@code DELETE_RECORD} check, the index
   * cleanup, the delete events, the disconnection from the far endpoint - and anything it raises reaches the caller
   * with the entry still in place. A refused delete used to be logged and dropped, and the entry unlinked anyway: a
   * LIGHTWEIGHT edge the user may not delete was gone from this side and still listed on the other, a record-backed
   * one was left alive and reachable from one endpoint only.
   * <p>
   * The delete skips THIS list ({@code listOwner}, {@code listDirection}) because the entry is taken out of it here, by
   * position. Removing it by RID as well removed it twice: once the iterator's own copy of the segment was the one the
   * transaction held, the positional removal took out the entry AFTER it, dropping a sibling edge.
   * <p>
   * Only an entry that names no edge is unlinked without a delete, because unlinking it is the repair: its edge record
   * is gone, its slot holds a record that is not an edge (which must not be deleted through it), or its lightweight
   * type no longer exists.
   *
   * @throws IllegalStateException         when {@code next()} returned nothing since the last removal
   * @throws UnsupportedOperationException when the iterator does not know whose list it walks
   */
  protected final void removeReturnedEntry(final RID listOwner, final Vertex.DIRECTION listDirection) {
    checkNotInvalidated();
    if (listOwner == null || listDirection == null)
      throw new UnsupportedOperationException("remove() on an edge list iterator that does not know the vertex it walks");
    if (returnedContainer == null)
      throw new IllegalStateException("No entry to remove: next() has not been called since the last remove()");

    final EdgeSegment container = returnedContainer;
    final DatabaseInternal database = (DatabaseInternal) container.getDatabase();
    // THE TRANSACTION'S COPY, NOT THE WALKED ONE: A SEGMENT THE TRANSACTION HAD WRITTEN IS WALKED AS A PRIVATE COPY (see walkable())
    final int usedBefore = ((EdgeSegment) database.lookupByRID(container.getIdentity(), true)).getUsed();

    if (!deleteEdgeOfEntry(database, listOwner, listDirection)) {
      // VETOED BY A BEFORE-DELETE LISTENER: NOTHING WAS DELETED, SO THE ENTRY STAYS, AS WITH edge.delete()
      returnedContainer = null;
      return;
    }

    // THE DELETE RUNS THE DELETE LISTENERS AND TRIGGERS, AND THOSE CAN WRITE TO THIS VERY LIST (A CASCADE DELETE, A NEW
    // EDGE). THE POSITION IS TRUSTED ONLY ON THE TRANSACTION'S CURRENT COPY OF THE SEGMENT, AND ONLY IF THAT COPY STILL
    // HOLDS THE ENTRY THERE WITH NOTHING ELSE MOVED
    final EdgeSegment current = (EdgeSegment) database.lookupByRID(container.getIdentity(), true);
    if (current.getUsed() == usedBefore && holdsReturnedEntryAt(current))
      unlinkReturnedEntry(current);
    else {
      removeReturnedEntryByIdentity(current);
      // THE ITERATOR'S POSITIONS NO LONGER DESCRIBE THE LIST: FAIL FAST, AS java.util COLLECTIONS DO WHEN MODIFIED OUTSIDE
      // THEIR ITERATOR
      invalidated = true;
    }
  }

  /**
   * Takes the entry the last {@code next()} returned out of the list being walked, and nothing else: the second half of
   * {@link #removeReturnedEntry}, for a repair that has to prune an entry whose edge cannot be deleted.
   */
  protected final void unlinkReturnedEntry() {
    checkNotInvalidated();
    if (returnedContainer == null)
      throw new IllegalStateException("No entry to remove: next() has not been called since the last remove()");
    unlinkReturnedEntry(returnedContainer);
  }

  /** Throws when a {@code remove()} found the walked list changed under it, see {@link #removeReturnedEntry}. */
  protected final void checkNotInvalidated() {
    if (invalidated)
      throw new ConcurrentModificationException(
          "The edge list was modified during remove(), by a delete listener or trigger: open a new iterator to go on walking it");
  }

  /** Removes the returned entry, by position, from {@code target}: the iterator's own copy of the segment or the transaction's. */
  private void unlinkReturnedEntry(final EdgeSegment target) {
    final EdgeSegment container = returnedContainer;
    target.removeEntry(returnedBegin, returnedEnd);
    // NOT AN APPEND: THE PAGE MUST LEAVE THE EDGE-APPEND MERGE, OR A REBASE ON A CONCURRENT COMMIT REPLAYS THIS
    // TRANSACTION'S APPENDS TO THE SEGMENT AND DROPS THE REMOVAL, WHILE THE EDGE RECORD STAYS DELETED (#10375)
    EdgeLinkedList.updateRewrittenSegment((DatabaseInternal) target.getDatabase(), target);
    returnedContainer = null;

    // A hasNext() PEEK MAY HAVE MOVED THE CURSOR TO AN OLDER SEGMENT ALREADY: THEN NO POSITION IT HOLDS IS IN THIS ONE,
    // AND NOTHING NEEDS TO MOVE
    if (container == currentContainer) {
      // GO ON ON THE COPY THAT WAS WRITTEN
      currentContainer = target;
      // THE ENTRIES AFTER THE REMOVED ONE SHIFTED BACK, THE CURSOR AND ANY ENTRY ALREADY PEEKED WITH THEM
      final int removed = returnedEnd - returnedBegin;
      currentPosition.addAndGet(-removed);
      entriesShiftedBack(removed);
    }
  }

  private boolean holdsReturnedEntryAt(final EdgeSegment segment) {
    if (returnedEnd > segment.getUsed())
      return false;
    final AtomicInteger position = new AtomicInteger(returnedBegin);
    return returnedEdge.equals(segment.getRID(position)) && returnedVertex.equals(segment.getRID(position))
        && position.get() == returnedEnd;
  }

  /** The returned entry wherever it now is in {@code segment}: entries never move to another segment. */
  private void removeReturnedEntryByIdentity(final EdgeSegment segment) {
    returnedContainer = null;
    final int used = segment.getUsed();
    final AtomicInteger position = new AtomicInteger(MutableEdgeSegment.CONTENT_START_POSITION);
    while (position.get() < used) {
      final int begin = position.get();
      final RID edge = segment.getRID(position);
      final RID vertex = segment.getRID(position);
      if (returnedEdge.equals(edge) && returnedVertex.equals(vertex)) {
        segment.removeEntry(begin, position.get());
        // THE LISTENER THAT SENT THE REMOVAL HERE MAY HAVE APPENDED TO THIS VERY SEGMENT: SEE unlinkReturnedEntry (#10375)
        EdgeLinkedList.updateRewrittenSegment((DatabaseInternal) segment.getDatabase(), segment);
        return;
      }
    }
    // ALREADY GONE: WHATEVER CHANGED THE LIST TOOK IT OUT TOO
  }

  /**
   * Called when {@link #unlinkReturnedEntry} shifted the entries of {@link #currentContainer} that follow the removed one
   * back by {@code removed} bytes: an iterator holding the position of an entry it already peeked moves it too.
   */
  protected void entriesShiftedBack(final int removed) {
    // NOTHING TO MOVE BY DEFAULT: AN ITERATOR THAT DOES NOT PEEK HOLDS NO POSITION BUT THE CURSOR, ALREADY SHIFTED
  }

  /** @return false when a before-delete listener vetoed the delete, true when the entry is to be taken out */
  private boolean deleteEdgeOfEntry(final DatabaseInternal database, final RID listOwner, final Vertex.DIRECTION listDirection) {
    if (returnedEdge.getPosition() < 0) {
      final DocumentType edgeType = database.getSchema().getTypeByBucketId(returnedEdge.getBucketId());
      if (edgeType == null) {
        logStaleEntry(listOwner, listDirection, "its lightweight edge type no longer exists");
        return true;
      }
      final Edge edge = listDirection == Vertex.DIRECTION.OUT ?
          new ImmutableLightEdge(database, edgeType, returnedEdge.getBucketId(), listOwner, returnedVertex) :
          new ImmutableLightEdge(database, edgeType, returnedEdge.getBucketId(), returnedVertex, listOwner);
      return database.deleteEdgeSkippingEndpoint(edge, listOwner, listDirection);
    }

    final Record record;
    try {
      // LOADED, NOT LAZY: A LAZY HANDLE DOES NOT PROVE THE RECORD EXISTS, AND THE DELETE READS THE CONTENT ANYWAY
      record = database.lookupByRID(returnedEdge, true);
    } catch (final RecordNotFoundException e) {
      logStaleEntry(listOwner, listDirection, "its edge record no longer exists");
      return true;
    }

    if (record instanceof Edge edge)
      // THE EDGE'S OWN DATABASE HANDLE, SO A WRAPPED INSTANCE (SERVER, REPLICATED) SEES THE DELETE GO THROUGH ITS PIPELINE
      return ((DatabaseInternal) edge.getDatabase()).deleteEdgeSkippingEndpoint(edge, listOwner, listDirection);

    // A RECORD THAT IS NOT AN EDGE MUST NOT BE DELETED THROUGH A STALE ENTRY
    logStaleEntry(listOwner, listDirection, "its slot holds a record that is not an edge");
    return true;
  }

  /** A stale entry is repaired by the unlink alone; said at FINE so a quiet repair of corruption can still be traced. */
  private void logStaleEntry(final RID listOwner, final Vertex.DIRECTION listDirection, final String reason) {
    LogManager.instance()
        .log(this, Level.FINE, "Removing edge entry %s from the %s list of vertex %s without a delete: %s", returnedEdge, listDirection,
            listOwner, reason);
  }

  /**
   * Hops {@link #currentContainer} to the previous chunk in the edge list, exhausted-entry positioning left to the
   * caller. Guards against a chunk whose {@code previous} pointer names itself: {@code EdgeLinkedList.containsEdge},
   * {@code containsVertex}, {@code containsLightEdge} and {@code getFirstEdgeConnectedToVertex} have always broken
   * out of such a chain, and so, since #6276, has {@link EdgeVertexIterator}. This is that same guard, lifted here
   * so every chunk-hopping iterator gets it once instead of drifting copies (#6278) - {@link EdgeIterator},
   * {@link VertexIterator}, {@link RIDIterator} and {@link IteratorFilterBase} all call this instead of hopping
   * {@code currentContainer} directly.
   * <p>
   * A longer cycle (A to B to A) ends the walk the same way, detected by a {@link ChainCycleGuard} created on the first
   * hop (#8713).
   * <p>
   * On such a chain the corruption ENDS the walk silently, matching every other consumer of this guard: none of
   * them logs, so a self-loop is reported by {@code CHECK DATABASE} - which is what a corrupted database calls for
   * a diagnosis - rather than by an ordinary traversal.
   *
   * @return the new {@link #currentContainer}, or {@code null} when the walk has reached the head of the list or
   * ended early on a self-referencing chunk. Callers must not reset {@link #currentPosition} unless this returns
   * non-null.
   */
  protected final EdgeSegment moveToPreviousChunk() {
    final RID currentIdentity = currentContainer.getIdentity();
    if (cycleGuard == null)
      cycleGuard = new ChainCycleGuard(initialContainer.getIdentity());
    currentContainer = walkable(currentContainer.getPrevious(walkMark));
    if (currentContainer != null) {
      final RID previousIdentity = currentContainer.getIdentity();
      // THE CHUNK'S "previous" POINTER NAMES ITSELF, OR THE CHAIN CLOSES ON A CHUNK ALREADY WALKED: STOP INSTEAD OF LOOPING FOREVER
      if ((currentIdentity != null && currentIdentity.equals(previousIdentity))
          || (previousIdentity != null && cycleGuard.revisits(previousIdentity)))
        currentContainer = null;
    }
    return currentContainer;
  }

  /**
   * Whether the open transaction deleted the edge record {@code edge} names: the walk reads a segment as it stood when it reached
   * it (see {@link #walkable}), so an entry the transaction removed after that is still in the walk's copy (issue #11234). Such an
   * edge is gone, and handing it out would give the caller a record that no longer exists, which reads like a ghost edge when it
   * is loaded. For the iterators that hand out edges, which pay a lookup per entry anyway.
   */
  protected final boolean deletedByTransaction(final RID edge) {
    final TransactionContext tx = ((DatabaseInternal) currentContainer.getDatabase()).getTransactionIfExists();
    return tx != null && tx.isDeletedInTransaction(edge.getBucketId(), edge.getPosition());
  }

  @Override
  public long countEntries() {
    long total = browsed;

    final EdgeSegment savedContainer = currentContainer;
    final int savedCurrentPosition = currentPosition.get();
    final int savedBrowsed = browsed;
    final ChainCycleGuard savedGuard = cycleGuard == null ? null : cycleGuard.copy();
    // THE COUNT WALKS THROUGH next(): THE ENTRY A FOLLOWING remove() IS ABOUT MUST SURVIVE IT
    final EdgeSegment savedReturnedContainer = returnedContainer;
    final int savedReturnedBegin = returnedBegin;
    final int savedReturnedEnd = returnedEnd;
    final RID savedReturnedEdge = returnedEdge;
    final RID savedReturnedVertex = returnedVertex;

    try {
      while (hasNext()) {
        next();
        ++total;
      }
    } finally {
      // RESTORE SAVED POSITION
      currentContainer = savedContainer;
      currentPosition.set(savedCurrentPosition);
      browsed = savedBrowsed;
      cycleGuard = savedGuard;
      returnedContainer = savedReturnedContainer;
      returnedBegin = savedReturnedBegin;
      returnedEnd = savedReturnedEnd;
      returnedEdge = savedReturnedEdge;
      returnedVertex = savedReturnedVertex;
    }

    return total;
  }

  @Override
  public long getBrowsed() {
    return browsed;
  }
}
