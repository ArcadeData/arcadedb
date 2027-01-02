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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.BrokenChunkChainException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.Pair;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.logging.Level;

/**
 * Linked list uses to manage edges in vertex. The edges are stored in reverse order from insertion. The last item is the first in the list.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class EdgeLinkedList {
  /**
   * How many chunks a removal walk passes before it records the chunks it reads in the transaction's
   * {@link EdgeEntryLocator} (issue #13490). The first chunks of a list are its smallest (they double in size up to
   * {@code LocalDatabase.MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE}), so a list this short costs little to walk and nothing is
   * recorded for the common vertex of a few edges.
   */
  static final int LOCATE_FROM_DEPTH = 3;
  /** The most bytes one entry takes in a chunk: its four numbers (edge and vertex bucket and position), at most 10 bytes each. */
  private static final int MAX_ENTRY_SIZE = 4 * 10;

  protected final Vertex vertex;
  protected final Vertex.DIRECTION direction;
  private EdgeSegment lastSegment;
  // THE TWINS OF THE LIGHTWEIGHT EDGES THE ITERATIONS OF THIS LIST READ, COUNTED ONLY WHEN ASKED (ISSUE #10008). A CHAIN
  // OF A STRIPED LIST SHARES THE ONE OF THE WHOLE LIST, WHICH IS WHAT IT COUNTS
  private EdgeLinkedList  censusOwner;
  private LightEdgeCensus census;

  public EdgeLinkedList(final Vertex vertex, final Vertex.DIRECTION direction, final EdgeSegment lastSegment) {
    this.vertex = vertex;
    this.direction = direction;
    this.lastSegment = lastSegment;
  }

  public Iterator<Pair<RID, RID>> entryIterator(final String... edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0)
      return new EdgeVertexIterator(lastSegment, vertex.getIdentity(), direction);
    return new EdgeVertexIteratorFilter((DatabaseInternal) vertex.getDatabase(), lastSegment, edgeTypes, vertex.getIdentity(),
        direction);
  }

  /**
   * {@link #entryIterator} for a caller that takes an entry it does not find for a removed one: a part of the list that cannot be read
   * right now is a {@link ConcurrentModificationException} to retry, never a shorter list.
   */
  public Iterator<Pair<RID, RID>> wholeEntryIterator() {
    return entryIterator();
  }

  public Iterator<Edge> edgeIterator(final String... edgeTypes) {
    if (isUnfiltered(edgeTypes))
      return withCensus(new EdgeIterator(lastSegment, vertex.getIdentity(), direction));
    return withCensus(new EdgeIteratorFilter((DatabaseInternal) vertex.getDatabase(), vertex, direction, lastSegment, edgeTypes));
  }

  /**
   * The census of the lightweight edges of this list (see {@link LightEdgeCensus}), created on the first lightweight
   * edge an iteration hands out: one small object per list read that holds lightweight edges, the counting itself
   * deferred until an edge needs its occurrence twice.
   */
  LightEdgeCensus lightEdgeCensus() {
    if (censusOwner != null)
      return censusOwner.lightEdgeCensus();
    if (census == null)
      census = new LightEdgeCensus((DatabaseInternal) vertex.getDatabase(), vertex.getIdentity(), direction);
    return census;
  }

  /** Makes this chain of a striped list count its twins with the whole list it belongs to. */
  void shareCensusWith(final EdgeLinkedList owner) {
    this.censusOwner = owner;
  }

  private <T extends ResettableIteratorBase<Edge>> T withCensus(final T iterator) {
    iterator.setCensusSource(this);
    return iterator;
  }

  /**
   * {@link #edgeIterator}, with every edge it yields already knowing its two endpoints: the entry it is read from is
   * the pair (edge RID, vertex at the other end) and this list belongs to the vertex at this end, so
   * {@link Edge#getOut()}, {@link Edge#getIn()} and their vertex twins answer without loading the edge record (issue
   * #8537). The record is read only when the edge's own content is.
   * <p>
   * FOR A CALLER THAT FOLLOWS EDGES WITHOUT READING THEM - an anonymous relationship of a traversal, kept only to tell
   * one edge from another. The price is the one the neighbour walk ({@link #vertexIterator}) has always paid: a ghost,
   * an entry whose edge record is gone, is not noticed by following it, because noticing it is exactly the record read
   * this avoids. A caller that hands the edge to a user, or reads its properties, uses {@link #edgeIterator}, where
   * following a ghost fails and the traversals skip it.
   */
  public Iterator<Edge> edgeIteratorKnowingEndpoints(final String... edgeTypes) {
    if (isUnfiltered(edgeTypes))
      return withCensus(new EdgeIterator(lastSegment, vertex.getIdentity(), direction, true));
    return withCensus(
        new EdgeIteratorFilter((DatabaseInternal) vertex.getDatabase(), vertex, direction, lastSegment, edgeTypes, true));
  }

  /**
   * #5680: {@link #edgeIterator} for a caller that is about to REMOVE every edge it yields (today,
   * {@code GraphEngine.deleteVertex}), so a part of the list that cannot be read must surface rather than be
   * skipped - the caller deletes the vertex record on top of whatever this walk returned, and an entry silently
   * dropped here outlives its endpoint.
   * <p>
   * On the classic layout the walk is a single chain and the two are the same iterator: an unreadable hop already
   * escapes, and the caller maps it to a retryable conflict. The distinction exists for the striped layout, where
   * {@link StripedEdgeList} composes one iterator per stripe chain and a chain whose head cannot be read is
   * legitimately skipped on a READ - see {@code StripedEdgeList.addChain}.
   */
  public Iterator<Edge> edgeIteratorForRemoval() {
    return edgeIteratorForRemoval(null);
  }

  /**
   * {@link #edgeIteratorForRemoval()} that passes over the self-loops {@code deletedSelfLoops} holds, on the pointers read from
   * the segment: the incoming walk of a vertex being deleted, whose outgoing walk already deleted them (issues #10369, #10520).
   * Only those: a self-loop entry the outgoing walk did not delete is yielded like any other.
   *
   * @param deletedSelfLoops the self-loops to pass over, or {@code null} to yield every entry
   */
  Iterator<Edge> edgeIteratorForRemoval(final DeletedSelfLoops deletedSelfLoops) {
    final EdgeIterator iterator = withCensus(new EdgeIterator(lastSegment, vertex.getIdentity(), direction));
    iterator.skipDeletedSelfLoops(deletedSelfLoops);
    iterator.forRemoval();
    return iterator;
  }

  /**
   * #5725: brings EVERY page of this list into the transaction, at the version the caller is about to read the
   * list at, for a caller that is going to remove the whole list and then delete the vertex that owns it (today,
   * {@code GraphEngine.deleteVertex}).
   * <p>
   * Without this the collection walk leaves no MVCC footprint at all - it reads the chunks through plain
   * {@code lookupByRID}, which under READ_COMMITTED does not retain their pages - while the writes that follow
   * capture each page only LATER, at whatever version it has by then. An edge appended between the walk and those
   * writes is therefore already IN the page the removal rebuilds and the drain deletes: the commit-time check
   * compares the newer version against itself, finds no conflict, and the vertex goes away with an edge it never
   * collected. The edge record survives naming a vertex that no longer exists - the same silent graph corruption
   * #5670/#5680 fixed from the removal side, arriving from the append side. This is the read-modify-write gap
   * #5147 closed on the append path ({@code GraphEngine.anchorHeadChunkPage}), on the walk that removes.
   * <p>
   * Every chunk, not just the head: an appender resolves the head from its own handle of the vertex, so a handle
   * that predates a head flip appends into a chunk that is no longer the head but is still in the chain. Anchoring
   * the whole chain costs nothing at the peak either - {@link #deleteAll} deletes every one of these chunks, so
   * their pages end up in the transaction regardless; this only brings them in EARLY ENOUGH to be worth something.
   * <p>
   * Reading through {@link #loadChunkForWrite} is what makes the anchor mean something: it anchors the page and
   * then re-reads the chunk THROUGH it, so the {@code previous} pointer this walk follows comes from the version
   * it just pinned rather than from one a concurrent commit may have replaced in between.
   */
  public void anchorForFullRemoval() {
    lastSegment = anchorChain(lastSegment.getIdentity());
  }

  /**
   * Anchors every page of the chunk chain starting at {@code headRID}, returning the head re-read through its
   * anchored page. Shared with {@link StripedEdgeList}, which applies it to one stripe chain at a time.
   * <p>
   * A hop this walk cannot follow STOPS the pinning instead of failing it - the pages up to the break stay pinned
   * and the caller carries on. The reason is that this pass must not become the thing that reports a broken chain:
   * the collection walk that runs immediately after follows the same pointers in the same order, so it meets the
   * same wall, and the policy for what to do about it already lives there and is carefully split (a chunk that
   * cannot be FOUND is retryable and only {@code force} absorbs it; a chunk that cannot be DECODED is tolerated
   * even without {@code force}, so a vertex whose list is corrupt stays deletable - #4420/#4432). Raising from
   * here would pre-empt all of that with a failure BEFORE a single edge has been collected, so a delete that used
   * to disconnect everything in front of the break from its neighbours would now disconnect nothing and leave those
   * far-end pointers dangling. Nothing is hidden by stopping quietly: the next walk raises what this one saw.
   * <p>
   * The HEAD load is deliberately outside that tolerance. It is where an append lands, and unlike the hops it is
   * not re-read by the collection walk - {@code lastSegment} is already materialised - so continuing past a head
   * this walk could not pin would leave the collection reading a page it never pinned, which is the exact window
   * this whole mechanism exists to close.
   * <p>
   * The cycle guard matches every other walk in this class: a chunk pointing at itself, or a longer cycle (#8713),
   * ends the chain instead of looping forever.
   */
  protected final EdgeSegment anchorChain(final RID headRID) {
    final EdgeSegment head = loadChunkForWrite(headRID);
    EdgeSegment current = head;
    final ChainCycleGuard guard = new ChainCycleGuard(headRID);
    while (true) {
      try {
        final RID previousRID = current.getPreviousRID();
        if (previousRID == null || previousRID.equals(current.getIdentity()) || guard.revisits(previousRID))
          return head;
        current = loadChunkForWrite(previousRID);
      } catch (final ConcurrentModificationException | BrokenChunkChainException | SerializationException
                     | NegativeArraySizeException | BufferUnderflowException | IndexOutOfBoundsException
                     | IllegalArgumentException | ClassCastException | SchemaException e) {
        // "This chunk cannot be read", in the shapes the chain can produce it: loadChunkForWrite maps a vanished
        // record to a retryable conflict, a segment too big for its page whose chunk chain is structurally broken
        // now says so outright (#6258), and a corrupted body fails to decode. All stop the pinning here and are
        // re-raised by the collection walk. Anything else - an I/O fault surfacing as a plain
        // DatabaseOperationException - is not a broken chain and must not be mistaken for one, because the
        // collection walk might then read a chunk this pass failed to pin.
        return head;
      }
    }
  }

  /**
   * Same as {@link #edgeIterator(String...)} but yielding only the edges that reach the given
   * neighbour vertex.
   * <p>
   * The filter is applied to the neighbour pointer stored beside each edge pointer in the segment,
   * so a non-matching edge is discarded without its record being loaded. Use this instead of
   * iterating every edge and comparing endpoints whenever the far end is already known.
   */
  public Iterator<Edge> edgeIteratorConnectedTo(final RID neighbor, final String... edgeTypes) {
    final ResettableIteratorBase<Edge> iterator;
    if (isUnfiltered(edgeTypes))
      iterator = new EdgeIterator(lastSegment, vertex.getIdentity(), direction);
    else
      iterator = new EdgeIteratorFilter((DatabaseInternal) vertex.getDatabase(), vertex, direction, lastSegment, edgeTypes);
    iterator.setNeighborVertexFilter(neighbor);
    iterator.setCensusSource(this);
    return iterator;
  }

  public Iterator<Vertex> vertexIterator(final String... edgeTypes) {
    if (isUnfiltered(edgeTypes))
      return new VertexIterator((DatabaseInternal) vertex.getDatabase(), lastSegment, vertex.getIdentity(), direction);
    return new VertexIteratorFilter((DatabaseInternal) vertex.getDatabase(), lastSegment, edgeTypes, vertex.getIdentity(),
        direction);
  }

  public Iterator<RID> ridIterator(final String... edgeTypes) {
    return entryRidIterator(edgeTypes);
  }

  /**
   * {@link #ridIterator}, with the RID of the edge each entry names available on request: no record is read, and the edge pointer
   * is decoded only if it is asked for (issue #10148, see {@link EdgeEntryRIDIterator}).
   */
  public EdgeEntryRIDIterator entryRidIterator(final String... edgeTypes) {
    if (isUnfiltered(edgeTypes))
      return new RIDIterator(lastSegment);
    return new RIDIteratorFilter((DatabaseInternal) vertex.getDatabase(), lastSegment, edgeTypes);
  }

  /**
   * Every entry of the list, one per step and in no particular order, no record read: for a caller that decides from how
   * long the list is. Null when a part of the list cannot be loaded, where a read walk would skip it and the list would
   * look shorter than it is (see {@code StripedEdgeList.addChain}). On the classic layout the list is one chain, and a
   * chunk of it that cannot be loaded escapes as it does from every walk.
   */
  Iterator<RID> wholeEntryRidIterator() {
    return rawEntryRidIterator();
  }

  /**
   * {@link #entryRidIterator} over every entry of the stored list, whatever a read rule hides from the user: for the engine's own
   * bookkeeping (the length of a list, which end of a pair is the shorter), never for an answer a user sees.
   */
  EdgeEntryRIDIterator rawEntryRidIterator() {
    return new RIDIterator(lastSegment, false);
  }

  /**
   * True if the list already holds a lightweight edge of the given type reaching the given vertex. Backs the
   * {@link com.arcadedb.schema.EdgeType#isUnique()} check, which has no index to consult and therefore walks the
   * whole chain: O(degree).
   */
  public boolean containsLightEdge(final int edgeTypeBucketId, final RID vertexRID) {
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      if (current.containsLightEdge(edgeTypeBucketId, vertexRID))
        return true;

      current = previousOf(current, guard, walkMark);
    }

    return false;
  }

  public boolean containsEdge(final RID rid) {
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      if (current.containsEdge(rid))
        return true;

      current = previousOf(current, guard, walkMark);
    }

    return false;
  }

  public JSONArray toJSON() {
    final JSONArray array = new JSONArray();

    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      final JSONObject j = current.toJSON(false);
      if (j.has("entries")) {
        final JSONArray a = j.getJSONArray("entries");
        for (int i = 0; i < a.length(); ++i)
          array.put(a.getJSONObject(i));
      }
      current = previousOf(current, guard, walkMark);
    }

    return array;
  }

  public RID getFirstEdgeConnectedToVertex(final RID ridVertex, final int[] edgeBucketFilter) {
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      final RID edgeConnectedToVertex = current.getFirstEdgeConnectedToVertex(ridVertex, edgeBucketFilter);
      if (edgeConnectedToVertex != null)
        return edgeConnectedToVertex;

      current = previousOf(current, guard, walkMark);
    }

    return null;
  }


  /**
   * The chains a NEIGHBOUR-keyed probe has to consult to answer about {@code neighbour}, in the order
   * {@link #containsVertex} consults them. A classic list is one chain: itself.
   * <p>
   * Exists so {@link AdjacencyProbeCache} can memoise the WALK of each chain (issue #6062) while leaving the
   * SELECTION here, where the striped override keeps its own semantics - only the stripes that can hold the
   * neighbour, and strict about a head it cannot resolve. A cache that picked the chains itself, or that indexed
   * the whole list, would answer "not connected" where {@link StripedEdgeList} promises a retryable conflict.
   */
  List<EdgeLinkedList> chainsForNeighbourProbe(final RID neighbour) {
    return List.of(this);
  }

  /**
   * The head segment of THIS chain, or null when the object is a directory of chains rather than one chain (a
   * {@link StripedEdgeList}). It is the identity {@link AdjacencyProbeCache} keys a chain image by.
   */
  RID getChainHeadRID() {
    return lastSegment != null ? lastSegment.getIdentity() : null;
  }

  public boolean containsVertex(final RID rid, final int[] edgeBucketFilter) {
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      final RID edgeConnectedToVertex = current.getFirstEdgeConnectedToVertex(rid, edgeBucketFilter);
      if (edgeConnectedToVertex != null)
        return true;

      current = previousOf(current, guard, walkMark);
    }

    return false;
  }

  private ChainCycleGuard newCycleGuard() {
    return new ChainCycleGuard(lastSegment == null ? null : lastSegment.getIdentity());
  }

  /**
   * For the walks that delete what they visit: O(chunks) memory, allocated lazily on the first hop.
   */
  private ChainCycleGuard newExactCycleGuard() {
    return ChainCycleGuard.exact(lastSegment == null ? null : lastSegment.getIdentity());
  }

  /**
   * The chunk before {@code current} in the chain, or null at the head of the list AND on a chunk whose previous
   * pointer names the chunk itself: that corruption ENDS the walk instead of looping forever, the policy every walker
   * of the chain shares (see {@link ResettableIteratorBase#moveToPreviousChunk()}) and {@code CHECK DATABASE} reports.
   * Every walk in this class hops through here or {@link #previousRIDOf}, so none can be the one left without the
   * guard: {@link #count} was, and hung the thread running an ordinary degree query on such a chain (issue #8568).
   * <p>
   * The hop itself is {@link EdgeSegment#getPrevious(char)}, the resolver the iterators use, with the mark the walk took when it
   * began: a chunk a concurrent commit deleted behind the walk's image is passed, or answers the retryable conflict, instead of
   * the {@link RecordNotFoundException} a raw lookup answered to the degree count and the containment probes (issue #12019).
   */
  private static EdgeSegment previousOf(final EdgeSegment current, final ChainCycleGuard guard, final char walkMark) {
    final RID previousRID = previousRIDOf(current, guard);
    if (previousRID == null)
      return null;
    // THE SAME RESOLVER THE ITERATORS HOP THROUGH (#12019): A CHUNK THE OPEN TRANSACTION DELETED IS PASSED (#11234), AND ONE A COMMIT
    // DELETED SINCE THE WALK BEGAN IS PASSED FROM THE NEWEST COMMITTED IMAGE OF CURRENT, OR ANSWERS THE RETRYABLE CONFLICT WHEN THE
    // WALK LOST ITS PLACE (#11713). ONLY A POINTER DANGLING WITH NO COMMIT IN BETWEEN STILL ANSWERS RecordNotFoundException
    final EdgeSegment previous = current.getPrevious(walkMark);
    if (previous == null)
      return null;
    // THE CHUNK REACHED THROUGH A RELINK IS NOT THE ONE THE GUARD WAS SHOWN: IT ENDS THE WALK ON THE SAME TERMS
    final RID reached = previous.getIdentity();
    if (!reached.equals(previousRID) && (reached.equals(current.getIdentity()) || (guard != null && guard.revisits(reached))))
      return null;
    return previous;
  }

  /**
   * The chunk before {@code current} for the callers that do not walk the chain (only the self-pointer is checked).
   */
  private EdgeSegment previousOf(final EdgeSegment current) {
    return previousOf(current, null, walkMark());
  }

  /**
   * The mark of a walk of this list that begins now, taken once per walk (as {@link ResettableIteratorBase} does): a chunk found
   * gone during the walk is judged against the commits published since then (issue #12019).
   */
  private char walkMark() {
    return ((DatabaseInternal) vertex.getDatabase()).graphWalkMark();
  }

  /**
   * {@link #previousOf} for the walks that hop by RID; null on a self-referencing chunk.
   */
  private static RID previousRIDOf(final EdgeSegment current, final ChainCycleGuard guard) {
    final RID previousRID = current.getPreviousRID();
    if (previousRID == null || previousRID.equals(current.getIdentity()))
      return null;
    // A LONGER CYCLE (A -> B -> A) ENDS THE WALK TOO (#8713)
    return guard != null && guard.revisits(previousRID) ? null : previousRID;
  }

  /**
   * Whether a walk yields every entry. With no type asked for it does, unless the list can hold edges of a linked database the caller may
   * not access (issue #15819): those are left out, by the filter a walk over some types has anyway.
   */
  private boolean isUnfiltered(final String[] edgeTypes) {
    return (edgeTypes == null || edgeTypes.length == 0) && (direction == Vertex.DIRECTION.OUT || !DatabaseLinks.canHideEdges(
        (DatabaseInternal) vertex.getDatabase()));
  }

  private static RID previousRIDOf(final EdgeSegment current) {
    return previousRIDOf(current, null);
  }

  /**
   * Counts the items in the linked list.
   *
   * @param edgeTypes Types of edges to filter for the counting. If null or empty, any type is counted.
   *                  Non-existent edge type names are skipped (matching the behaviour of
   *                  {@link IteratorFilterBase}), so callers - e.g. range evaluation through
   *                  {@code MultiValue.getSize} - do not see a {@code SchemaException}.
   */
  public long count(final String... edgeTypes) {
    // THE SAME PRIMITIVE BUCKET MASK THE FILTERED ITERATORS USE (#8417): NO BOXED SET BUILT AND PROBED PER CALL (#9539)
    final EdgeBucketMask mask;
    if (!isUnfiltered(edgeTypes)) {
      mask = EdgeBucketMask.of((DatabaseInternal) vertex.getDatabase(), edgeTypes);
      if (mask == null)
        return 0;
    } else
      mask = null;

    long total = 0;
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      total += current.count(mask);
      current = previousOf(current, guard, walkMark);
    }

    return total;
  }

  /**
   * Counts the entries of the list against several filters in one walk of the chain: {@code counts[i]} is incremented
   * for every entry whose edge bucket {@code edgeMasks[i]} accepts (null for any) and whose far-end vertex bucket
   * {@code neighborMasks[i]} accepts (null for any), leaving out the self loops of the filters {@code skipSelfLoops}
   * flags (null for none). Neither the edge nor the neighbor record is loaded, so a light edge counts like a regular
   * one and a label on the far end is checked on the bucket the entry already carries (issue #9539). See
   * {@link EdgeSegment#countInto}.
   */
  public void countInto(final EdgeBucketMask[] edgeMasks, final EdgeBucketMask[] neighborMasks, final boolean[] skipSelfLoops,
      final long[] counts) {
    final RID owner = skipSelfLoops != null ? vertex.getIdentity() : null;
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      current.countInto(edgeMasks, neighborMasks, skipSelfLoops, owner, counts);
      current = previousOf(current, guard, walkMark);
    }
  }

  public void add(final RID edgeRID, final RID vertexRID) {
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      // #15840: whichever way this append is committed, the vertex must not have been deleted meanwhile
      tx.noteEdgeListOwner(vertex.getIdentity());
    if (lastSegment.add(edgeRID, vertexRID)) {
      database.updateRecord(lastSegment);
      // Record the in-chunk append as commutative: at commit, a page-version conflict on this chunk caused only
      // by concurrent appends can be resolved by replaying the append instead of retrying the whole transaction.
      if (tx != null)
        tx.trackEdgeAppend(lastSegment.getIdentity(), edgeRID, vertexRID, vertex.getIdentity(), direction == Vertex.DIRECTION.OUT);
    } else {
      // CHUNK FULL: the one place that already rewrites the vertex record, so promotion to the super-node
      // striped layout (#5156) costs no extra write here.
      if (tryPromoteToSuperNode(database, edgeRID, vertexRID))
        return;

      // HEAD FLIP: the vertex record is rewritten, so materialise the mutable copy only here - keeping plain
      // appends off the vertex file's commit lock (the hot-vertex serialisation point). modify() reloads the
      // record when it is not in the transaction: if the head moved in the meantime, flipping it to our chunk
      // would orphan the concurrent chunk (lost edges) - surface a retryable conflict instead.
      final MutableVertex modifiableV = vertex.modify();
      final RID reloadedHead = direction == Vertex.DIRECTION.OUT ?
          modifiableV.peekOutEdgesHeadChunk() :
          modifiableV.peekInEdgesHeadChunk();
      if (reloadedHead != null && !reloadedHead.equals(lastSegment.getIdentity()))
        throw new ConcurrentModificationException(
            "Edge list " + direction + " head of vertex " + vertex.getIdentity() + " changed by a concurrent transaction");

      // ALLOCATE A NEW, BIGGER CHUNK
      final MutableEdgeSegment newChunk = new MutableEdgeSegment(database, computeBestSize());

      newChunk.add(edgeRID, vertexRID);
      newChunk.setPrevious(lastSegment);

      // createRecord poisons the new chunk's page for the append-merge (a new chunk cannot be rebased).
      database.createRecord(newChunk, database.getSchema().getBucketById(lastSegment.getIdentity().getBucketId()).getName());

      lastSegment = newChunk;

      GraphEngine.writeEdgeListHead(database, modifiableV, direction, newChunk.getIdentity());
    }
  }

  public void addAll(final List<Pair<Identifiable, Identifiable>> entries) {
    final Set<Record> recordsToUpdate = new HashSet<>();

    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      // #15840: see add()
      tx.noteEdgeListOwner(vertex.getIdentity());

    Vertex currentVertex = vertex;

    for (int i = 0; i < entries.size(); ++i) {
      final Pair<Identifiable, Identifiable> entry = entries.get(i);

      final RID edgeRID = entry.getFirst() != null ? entry.getFirst().getIdentity() : null;
      final RID vertexRID = entry.getSecond().getIdentity();

      if (lastSegment.add(edgeRID, vertexRID))
        recordsToUpdate.add(lastSegment);
      else {
        // CHUNK FULL, ALLOCATE A NEW ONE
        final MutableEdgeSegment newChunk = new MutableEdgeSegment(database, computeBestSize());

        newChunk.add(edgeRID, vertexRID);
        newChunk.setPrevious(lastSegment);

        database.createRecord(newChunk, database.getSchema().getBucketById(lastSegment.getIdentity().getBucketId()).getName());

        final MutableVertex modifiableV = currentVertex.modify();
        if (currentVertex == vertex) {
          // First flip of this batch: same stale-head guard as add() (modify() may have reloaded the record).
          final RID reloadedHead = direction == Vertex.DIRECTION.OUT ?
              modifiableV.peekOutEdgesHeadChunk() :
              modifiableV.peekInEdgesHeadChunk();
          if (reloadedHead != null && !reloadedHead.equals(lastSegment.getIdentity()))
            throw new ConcurrentModificationException(
                "Edge list " + direction + " head of vertex " + vertex.getIdentity() + " changed by a concurrent transaction");
        }
        currentVertex = modifiableV;

        // The pointer is written with the batch below, without events: the edits the instance carries are not (issue #10207)
        GraphEngine.saveUnannouncedEdits(database, modifiableV);
        if (direction == Vertex.DIRECTION.OUT)
          modifiableV.setOutEdgesHeadChunk(newChunk.getIdentity());
        else
          modifiableV.setInEdgesHeadChunk(newChunk.getIdentity());

        lastSegment = newChunk;

        recordsToUpdate.add(modifiableV);
      }
    }

    // addAll batches its updateRecord calls and does not register individual appends: every touched segment is
    // written as a rewrite, excluding its page from the append-merge so a concurrent-append rebase can never lose these
    // edges.
    for (final Record r : recordsToUpdate) {
      // A vertex is in the set for its head pointer only: its own bookkeeping, which no listener hears (issue #10207)
      if (r instanceof MutableVertex)
        database.updateRecordWithoutEvents(r);
      else if (r instanceof EdgeSegment segment) {
        updateRewrittenSegment(database, segment);
        // #11590: the batch read this chunk to append to it, which is not a read of the application
        if (tx != null && segment.getIdentity() != null)
          tx.noteChunkAppendedInWindow(segment.getIdentity());
      }
      else
        // THE SET HOLDS NOTHING BUT THE VERTEX AND THE SEGMENTS THE BATCH WROTE TO
        throw new IllegalStateException("Unexpected record " + r.getIdentity() + " in the batch of edge list " + direction
            + " of vertex " + vertex.getIdentity());
    }
  }

  /**
   * Removes the entry of {@code edge} from this list.
   *
   * @return the number of entries removed: 1, or 0 when the list, as this transaction reads it, holds none
   */
  public int removeEdge(final Edge edge) {
    final RID rid = edge.getIdentity();
    final boolean byEdgeRID = rid.getPosition() > -1;
    // A lightweight edge has no record to point at, so it is located by (edge type bucket, far endpoint) instead -
    // never by the far endpoint alone, which would unlink whichever other edge happens to reach the same neighbour
    // first, of any type, regular ones included.
    final int edgeTypeBucketId = rid.getBucketId();
    final RID targetVertexRID = byEdgeRID ? null : (direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut());

    // #13490: a removal from a long list goes straight to the chunk an earlier walk of this transaction found the entry in
    final TransactionContext tx = byEdgeRID ? ((DatabaseInternal) vertex.getDatabase()).getTransactionIfExists() : null;
    if (tx != null && removeFromLocatedChunk(tx, rid))
      return 1;

    RID prevBrowsedRID = null;
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    int depth = 0;
    while (current != null) {
      // #5155: walk the chain with unanchored reads. A chunk that does not hold the target is read-only, so
      // anchoring it (loadChunkForWrite -> fetchPageInTransaction -> page.modify()) would copy its whole page
      // buffer into the tx for nothing (churn/GC on wide super-nodes; the copy is dropped again at commit
      // because an unwritten page is pruned before the version check). Anchor a chunk ONLY once a read-only
      // probe proves it holds the target, right before the mutating removeEdge/removeLightEdge.
      final boolean present = byEdgeRID ?
          current.containsEdge(rid) :
          current.containsLightEdge(edgeTypeBucketId, targetVertexRID);

      if (present) {
        final EdgeSegment modifiable = loadChunkForWrite(current.getIdentity());
        final int deleted = byEdgeRID ?
            modifiable.removeEdge(rid) :
            modifiable.removeLightEdge(edgeTypeBucketId, targetVertexRID);
        if (deleted > 0) {
          // What is left of the chunk is recorded too: in a list emptied oldest first, the next removals are its own entries
          if (tx != null && depth >= LOCATE_FROM_DEPTH)
            tx.getEdgeEntryLocator(true).record(vertex.getIdentity(), direction, modifiable);
          updateSegment(modifiable, prevBrowsedRID);
          return 1;
        }
      }

      // #13490: a chunk this deep into the list is recorded, so that the next removal of one of its entries does not walk here
      if (tx != null && depth >= LOCATE_FROM_DEPTH)
        tx.getEdgeEntryLocator(true).record(vertex.getIdentity(), direction, current);
      ++depth;

      prevBrowsedRID = current.getIdentity();
      final RID prevRID = previousRIDOf(current, guard);
      current = prevRID == null ? null : readChunk(prevRID);
    }
    return 0;
  }

  /**
   * Takes the entry of the edge {@code rid} out of the chunk an earlier removal walk of the transaction found it in (issue
   * #13490), without walking the list to it.
   * <p>
   * The chunk is only a candidate ({@link EdgeEntryLocator}): it is read and must still hold the entry, or the removal walks as
   * it always did.
   *
   * @return true when the entry was taken out
   */
  private boolean removeFromLocatedChunk(final TransactionContext tx, final RID rid) {
    final EdgeEntryLocator locator = tx.getEdgeEntryLocator(false);
    if (locator == null || lastSegment == null)
      return false;
    final RID chunkRID = locator.chunkOf(vertex.getIdentity(), direction, rid);
    if (chunkRID == null || tx.isDeletedInTransaction(chunkRID))
      return false;

    final EdgeSegment chunk;
    try {
      if (!(((DatabaseInternal) vertex.getDatabase()).lookupByRID(chunkRID, true) instanceof EdgeSegment segment))
        return false;
      chunk = segment;
    } catch (final RecordNotFoundException e) {
      // Deleted since it was recorded: the walk answers
      return false;
    }
    if (!chunk.containsEdge(rid))
      return false;

    // Read-only probe above, anchored write below: the same two steps as the walk (#5155)
    final EdgeSegment modifiable = loadChunkForWrite(chunkRID);
    // A chunk the removal empties is deleted and the chain relinked around it, from the chunk in front of it (see updateSegment),
    // which has to be found in THIS chain: a striped list keeps several chains for one vertex, and the located chunk can be in
    // another one, whose own removal then takes the entry out. Whether it empties is read on the anchored copy, which a
    // concurrent commit may have changed since the probe, and the entries are counted only when they can be a single one.
    RID inFront = null;
    if (!chunkRID.equals(lastSegment.getIdentity())
        && modifiable.getUsed() - MutableEdgeSegment.CONTENT_START_POSITION <= MAX_ENTRY_SIZE && modifiable.count(null) < 2) {
      inFront = chunkInFrontOf(chunkRID);
      if (inFront == null)
        return false;
    }
    if (modifiable.removeEdge(rid) == 0)
      return false;
    updateSegment(modifiable, inFront);
    return true;
  }

  /**
   * The chunk of this chain whose previous pointer names {@code chunkRID}, found by following the pointers from the head without
   * reading any entry, or {@code null} when the chain does not reach it.
   */
  private RID chunkInFrontOf(final RID chunkRID) {
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    while (current != null) {
      final RID prevRID = previousRIDOf(current, guard);
      if (chunkRID.equals(prevRID))
        return current.getIdentity();
      current = prevRID == null ? null : readChunk(prevRID);
    }
    return null;
  }

  public void removeEdgeRID(final RID edge) {
    RID prevBrowsedRID = null;
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newCycleGuard();
    while (current != null) {
      // #5155: probe read-only, anchor only the chunk that actually holds the edge (see removeEdge).
      if (current.containsEdge(edge)) {
        final EdgeSegment modifiable = loadChunkForWrite(current.getIdentity());
        if (modifiable.removeEdge(edge) > 0) {
          updateSegment(modifiable, prevBrowsedRID);
          break;
        }
      }
      prevBrowsedRID = current.getIdentity();
      final RID prevRID = previousRIDOf(current, guard);
      current = prevRID == null ? null : readChunk(prevRID);
    }
  }

  public void removeVertex(final RID vertexRID) {
    RID prevBrowsedRID = null;
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newExactCycleGuard();
    while (current != null) {
      final RID nextRID = previousRIDOf(current, guard);
      // #5155: a chunk with no edge to the vertex is read-only during this removal - probe unanchored and skip
      // anchoring it. Only when the chunk holds at least one matching edge do we anchor and drain it.
      if (current.getFirstEdgeConnectedToVertex(vertexRID, null) != null) {
        final EdgeSegment modifiable = loadChunkForWrite(current.getIdentity());
        boolean deleted = false;
        while (modifiable.removeVertex(vertexRID) > 0)
          deleted = true;
        if (deleted) {
          final boolean segmentWillBeDeleted = prevBrowsedRID != null && modifiable.isEmpty() && nextRID != null;
          updateSegment(modifiable, prevBrowsedRID);
          if (!segmentWillBeDeleted)
            prevBrowsedRID = current.getIdentity();
        } else
          prevBrowsedRID = current.getIdentity();
      } else
        prevBrowsedRID = current.getIdentity();
      current = nextRID == null ? null : readChunk(nextRID);
    }
  }

  /**
   * #5147/#5153: loads an edge-list chunk for a WRITE (remove/relink), anchoring its page in the transaction at
   * the version it is read - and reading its content from that anchored page. Without the anchor the chunk is
   * read via an immutable lookup that (under READ_COMMITTED) does not retain the page, and the deferred
   * updateRecord captures the page only later, at the newer version if a concurrent transaction modified the
   * same chunk in between. The commit-time MVCC check would then compare matching versions, miss the conflict,
   * and let the stale chunk buffer silently overwrite the concurrent change (a lost update / dropped edge).
   * <p>
   * A chunk that is not readable at all maps to a retryable {@link ConcurrentModificationException}: the directory
   * page and the chunk page of a concurrent commit are published one page at a time (readers take no commit lock),
   * so a freshly-read head RID can momentarily point to a record whose page is not visible yet. That is transient
   * by construction - surfacing it as a conflict lets the transaction retry loop re-read a consistent view instead
   * of raising a "record not found" that reads like a fact about the graph, and that a caller further up was
   * entitled to take for "there was nothing here to remove" (#5670).
   */
  protected EdgeSegment loadChunkForWrite(final RID chunkRID) {
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    // The transaction's own WRITTEN copy carries its pending (deferred) appends: it is the only correct base
    // for a further write, and its page is already anchored from the first write.
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.getWrittenRecord(chunkRID) instanceof EdgeSegment written)
      return written;
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(chunkRID.getBucketId());
    // #12644: a chunk the committed page has and the transaction's own image of its page does not (the image predates the commit
    // that created it) can be read, but not written: the write goes through that image. Refused here, at the statement, rather
    // than at the commit, and with the reason: a retry starts from the current page
    if (bucket.isRecordHiddenByOwnPageImage(chunkRID))
      throw new ConcurrentModificationException(
          "Edge list " + direction + " chunk " + chunkRID + " of vertex " + vertex.getIdentity()
              + " is not in the transaction's own copy of its page, which predates the commit that created it. Please retry the operation");
    try {
      bucket.fetchPageInTransaction(chunkRID);
      // Read THROUGH the anchored page, bypassing the record cache: a cached copy read before the anchor can be
      // one version older than the page just anchored - writing that stale buffer back at commit would pass the
      // MVCC check (the version matches) and silently erase a concurrent append.
      return new MutableEdgeSegment(database, chunkRID, bucket.getRecord(chunkRID).copyOfContent());
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on loading edge chunk page " + chunkRID, e);
    } catch (final RecordNotFoundException e) {
      throw new ConcurrentModificationException(
          "Edge list " + direction + " chunk " + chunkRID + " of vertex " + vertex.getIdentity()
              + " not visible yet (concurrent commit in flight)", e);
    }
  }

  /**
   * Super-node promotion (#5156): when this vertex's approximate degree crosses
   * {@link GlobalConfiguration#GRAPH_SUPERNODE_THRESHOLD}, its edge list is converted to the striped layout - a
   * {@link StripeDirectory} listing N per-stripe chains hosted in a per-type pool of dedicated buckets, so
   * concurrent appends land on different files (different commit locks) instead of serialising on this one
   * head chunk. The existing chain is untouched (it becomes generation 0), the vertex head pointer flips to the
   * directory, and the pending edge is appended through the striped path. Called ONLY from the chunk-full
   * branch, which already rewrites the vertex record, so the check costs nothing on the append hot path.
   *
   * @return true if the vertex was promoted and the pending edge appended, false to continue on the classic path.
   */
  private boolean tryPromoteToSuperNode(final DatabaseInternal database, final RID edgeRID, final RID vertexRID) {
    final int threshold = database.getConfiguration().getValueAsInteger(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD);
    if (threshold < 1)
      return false;

    // Approximate degree derived from the geometric chunk-size schedule (64, 128, ... doubling): the cumulative
    // bytes so far ~= 2 x the current chunk size, and an entry (2 compressed RIDs) averages ~8 bytes. No degree
    // counter and no chain walk on the common path - NOTE: only while the estimate can reach the threshold;
    // once chunks hit the size cap the estimate saturates (~2K edges), so for larger thresholds (incl. the
    // 4096 default) every cap-chunk-full falls into the bounded walk below until the vertex promotes - a
    // handful of walks over a short chain, then never again.
    final int currentChunkSize = lastSegment.getRecordSize();
    long estimatedEdges = (2L * currentChunkSize) / 8;
    if (estimatedEdges < threshold) {
      if (currentChunkSize < LocalDatabase.MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE)
        return false;
      // At the chunk-size cap the geometric estimate is only a lower bound: walk the chain once (this runs at
      // most once per ~1000 appends) to honour thresholds larger than the cap estimate. The walk is BOUNDED:
      // a corrupted cyclic chain longer than a self-loop must not hang the thread, and past the bound the
      // accumulated bytes already exceed any practical threshold anyway (4096 cap-size chunks ~= 4M edges).
      long totalBytes = 0;
      EdgeSegment segment = lastSegment;
      final ChainCycleGuard guard = newCycleGuard();
      final char walkMark = walkMark();
      for (int walked = 0; segment != null && walked < 4096; ++walked) {
        totalBytes += segment.getRecordSize();
        segment = previousOf(segment, guard, walkMark);
      }
      estimatedEdges = totalBytes / 8;
      if (estimatedEdges < threshold)
        return false;
    }

    final int stripes = database.getConfiguration().getValueAsInteger(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES);
    if (stripes < 2)
      return false;

    if (!StripedEdgeList.ensureStripePool(database, vertex.getTypeName(), stripes))
      // POOL NOT READY (ON SERVER/HA IT IS CREATED OUTSIDE THIS TRANSACTION): PROMOTE AT A LATER CHUNK-FULL
      return false;

    if (!coverStripePoolWithExplicitLock(database, vertex.getTypeName(), stripes))
      // A STRIPE THIS EXPLICITLY LOCKED TRANSACTION CANNOT HAVE NOW: STAY CLASSIC, PROMOTE AT A LATER CHUNK-FULL
      return false;

    // The promotion rewrites the vertex record: materialise the mutable copy and re-validate the head (same
    // stale-head guard as the flip path above) BEFORE creating the directory and stripe chunks.
    final MutableVertex modifiableV = vertex.modify();
    final RID reloadedHead = direction == Vertex.DIRECTION.OUT ?
        modifiableV.peekOutEdgesHeadChunk() :
        modifiableV.peekInEdgesHeadChunk();
    if (reloadedHead != null && !reloadedHead.equals(lastSegment.getIdentity()))
      throw new ConcurrentModificationException(
          "Edge list " + direction + " head of vertex " + vertex.getIdentity() + " changed by a concurrent transaction");

    // THE DIRECTORY LIVES IN THE SAME BUCKET AS THE (NOW GENERATION-0) CLASSIC CHAIN. Every stripe gets its
    // first (tiny) chunk EAGERLY here: lazy per-stripe initialisation would rewrite the directory once per
    // stripe, each rewrite serialising concurrent appenders on the directory file's commit lock for a full
    // replication round - a thundering herd right after promotion. Pre-warming collapses that to this single
    // transaction; after it, appends touch the directory again only at a stripe chunk-full (~1000 appends).
    final StripeDirectory directory = new StripeDirectory(database, lastSegment.getIdentity(), stripes);
    final String typeName = vertex.getTypeName();
    for (int i = 0; i < stripes; i++) {
      final MutableEdgeSegment stripeChunk = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(0));
      database.createRecord(stripeChunk, StripedEdgeList.stripeBucketName(typeName, i));
      directory.setHead(1, i, stripeChunk.getIdentity());
    }
    database.createRecord(directory, database.getSchema().getBucketById(lastSegment.getIdentity().getBucketId()).getName());

    GraphEngine.writeEdgeListHead(database, modifiableV, direction, directory.getIdentity());

    // APPEND THE PENDING EDGE THROUGH THE STRIPED LAYOUT (ALLOCATES ITS STRIPE'S FIRST CHUNK LAZILY)
    new StripedEdgeList(modifiableV, direction, directory).add(edgeRID, vertexRID);
    return true;
  }

  /**
   * Issue #15542: a transaction that took an explicit lock ({@code LOCK TYPE}) commits only the files it locked, and the
   * promotion writes the stripe pool of the vertex's type, which the lock could not name when the pool did not exist yet (this
   * promotion creating it, or a server's helper thread having created it since). The pool takes over the appends of this
   * vertex's edge list, so it is taken into the explicit lock when that lock holds the file of the list, which is what locking
   * the vertex's type locked: the application asked for the type, the pool is part of it (issue #9780). A lock that does not
   * hold the list's file is left alone (its commit is refused for that file anyway), and a stripe another transaction holds is
   * not waited for: either way the vertex stays in the classic layout, which promotion only ever optimises.
   *
   * @return whether the promotion can write the pool: always for a transaction with no explicit lock
   */
  private boolean coverStripePoolWithExplicitLock(final DatabaseInternal database, final String typeName, final int stripes) {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx == null || !tx.holdsExplicitLocks())
      return true;

    if (!tx.holdsExplicitLockOn(lastSegment.getIdentity().getBucketId()))
      return false;

    // ensureStripePool answered every slot ready; a slot gone since (a concurrent drop) is no pool to promote into
    final Schema schema = database.getSchema();
    final int[] pool = new int[stripes];
    for (int i = 0; i < stripes; i++) {
      final Bucket stripe = schema.getBucketByNameIfExists(StripedEdgeList.stripeBucketName(typeName, i));
      if (stripe == null)
        return false;
      pool[i] = stripe.getFileId();
    }
    return tx.tryExtendExplicitLock(pool);
  }

  /**
   * #5155: reads an edge-list chunk for a read-only walk hop, WITHOUT anchoring its page in the transaction.
   * Used while scanning the chain for the chunk to modify; the modified chunk (and, on an empty-chunk relink,
   * the previous-browsed chunk) is re-loaded through {@link #loadChunkForWrite} before being mutated.
   * <p>
   * #5670: called ONLY from the three removal walks, so a chunk that cannot be read is a retryable conflict, never
   * a reason to stop walking. The hop pointer this transaction is following was read before the walk reached it,
   * and a concurrent commit can have relinked that chunk out of the chain (an emptied chunk is deleted, see
   * {@link #updateSegment}) or not published its page yet. Abandoning the walk there would end the removal without
   * having removed anything, while the caller goes on to delete the edge record - leaving a back-reference to a
   * record that no longer exists. Retrying re-reads the chain from the vertex's current head instead.
   */
  private EdgeSegment readChunk(final RID chunkRID) {
    try {
      return (EdgeSegment) ((DatabaseInternal) vertex.getDatabase()).lookupByRID(chunkRID, true);
    } catch (final RecordNotFoundException e) {
      throw new ConcurrentModificationException(
          "Edge list " + direction + " chunk " + chunkRID + " of vertex " + vertex.getIdentity()
              + " is no longer readable (concurrent commit in flight)", e);
    }
  }

  private int computeBestSize() {
    return LocalDatabase.getNewEdgeListSize(lastSegment.getRecordSize());
  }

  private void updateSegment(final EdgeSegment current, final RID prevBrowsedRID) {
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    // Edge removal/relink does not commute with a concurrent append: exclude the touched pages from the merge.
    final TransactionContext tx = database.getTransactionIfExists();
    // The guarded predecessor: a chunk whose previous pointer names itself ends the chain like a tail does, so it is
    // never deleted and relinked around - that would point the chunk in front of it at the chunk just deleted (#8568)
    // (single hops below: nothing to loop on, so the self-pointer check is all they need)
    if (prevBrowsedRID != null && current.isEmpty() && previousRIDOf(current) != null) {
      // SEGMENT EMPTY: DELETE ONLY IF IT IS NOT THE FIRST SEGMENT. DELETE CURRENT SEGMENT AND REATTACH THE LINKED LIST.
      // #5155: the previous-browsed chunk was only read unanchored during the walk; anchor it now, before its
      // relink write, so the modification lands on a tx-retained page and is MVCC-version-checked at commit.
      final EdgeSegment prevBrowsed = loadChunkForWrite(prevBrowsedRID);
      final EdgeSegment relinkedTo = previousOf(current);
      prevBrowsed.setPrevious(relinkedTo);
      // The pages are excluded BEFORE the writes: a write to a segment on an excluded page is replayed by the
      // disjoint-slot merge, which keeps two transactions touching different segments of one page from failing (#9208)
      if (tx != null)
        tx.poisonEdgeAppendPage(current.getIdentity());
      updateRewrittenSegment(database, prevBrowsed);
      database.getGraphEngine().deleteEdgeListRecord(current);
      // A WALK OF THIS LIST STILL GOING MAY HOLD THE SEGMENT IN FRONT AS IT WAS BEFORE THE RELINK: IT GOES ON WHERE THE CHAIN NOW
      // GOES (#11234)
      if (tx != null)
        tx.edgeSegmentDeleted(current.getIdentity(), relinkedTo.getIdentity());
    } else
      updateRewrittenSegment(database, current);
  }

  /**
   * Writes a segment this transaction changed in any way but an in-chunk append of {@link #add} - an entry taken out, a
   * relink, a batch of entries nobody tracked - and excludes its page from the commit-time edge-append merge first.
   * Every such write goes through here, never through {@code updateRecord} directly ({@code Issue10375} pins it with a
   * census of the callers).
   * <p>
   * The exclusion is not optional, and the coverage proof of #5596 does not make it so. The merge rebases a conflicting
   * page as committed image plus this transaction's TRACKED appends, and {@code LocalBucket.updateRecord} declares a
   * segment write replayable when the segment has tracked appends and its page is not excluded. The declaration covers
   * the segment's final buffer as a whole, so a buffer carrying this transaction's appends AND a removal looks exactly
   * like an append-only one: without the exclusion the removal is rebased away at commit, while the edge record it named
   * stays deleted (#10375). Excluded, the page is left to the disjoint-slot merge, whose pre-image check of the slot
   * turns a concurrent change of the same segment into a retryable conflict (#9208).
   */
  static void updateRewrittenSegment(final DatabaseInternal database, final EdgeSegment segment) {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      tx.poisonEdgeAppendPage(segment.getIdentity());
    database.updateRecord(segment);
  }

  public void deleteAll() {
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    final TransactionContext tx = database.getTransactionIfExists();
    EdgeSegment current = lastSegment;
    final ChainCycleGuard guard = newExactCycleGuard();
    final char walkMark = walkMark();
    while (current != null) {
      final EdgeSegment prev = previousOf(current, guard, walkMark);
      // Deleting a chunk does not commute with a concurrent append on its page: exclude the page from the
      // append-merge so a rebase can never re-derive it from committed-state + appends and lose the deletion
      // (uniformly enforces the "every non-append edge-list write poisons its page" invariant).
      if (tx != null)
        tx.poisonEdgeAppendPage(current.getIdentity());
      database.getGraphEngine().deleteEdgeListRecord(current);
      // THE WHOLE LIST GOES: A WALK OF IT STILL GOING ENDS WHERE IT WOULD HAVE STEPPED ONTO A DELETED SEGMENT (#11234)
      if (tx != null)
        tx.edgeSegmentDeleted(current.getIdentity(), null);
      current = prev;
    }
  }
}
