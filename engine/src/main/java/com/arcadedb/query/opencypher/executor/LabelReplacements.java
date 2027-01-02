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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.VertexNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeLinkedList;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.LongRangeList;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Level;

/**
 * Carries out a Cypher label write and remembers what it displaced.
 * <p>
 * ArcadeDB derives a record's type from the bucket it lives in, so there is no in-place retype: changing the label
 * set of a vertex means writing a new record under the new type and deleting the old one. Both the new vertex and
 * every edge re-attached to it get fresh RIDs, which leaves every other reference to the original - the same node
 * bound to a second alias in the row, the same node reached again by a later row of the same clause - pointing at a
 * record that no longer exists. Touching one of those fails with {@code RecordNotFoundException}, either directly or
 * as an "edge list not fully visible" complaint from the vertex delete that follows its dangling edge-list chunk
 * (issues #6312 and #6313).
 * <p>
 * One instance is held per running <b>statement</b> - {@link #of(CommandContext)} keeps it on the command context -
 * so a node replaced while processing one row is redirected to its live replacement on every later row, and the write
 * becomes idempotent instead of fatal. The edges re-attached on the way are tracked the same, lightweight ones
 * included: they have no record to address, but their identity is the (type, out vertex, in vertex) triple, and that
 * is what moved.
 * <p>
 * The scope is the statement and not the step because a {@code CALL { }} body is <b>re-planned for every outer
 * row</b> ({@code SubqueryStep.executeInnerQuery} builds a fresh {@code CypherExecutionPlan} each time): a per-step
 * instance there lives for exactly one row, so the second outer row met the vertex the first one had deleted and the
 * label write followed a RID that was gone (issue #6977). {@link #inherit} is what carries the enclosing statement's
 * map into such a nested plan's own context.
 * <p>
 * <b>What the wider scope costs.</b> The map is keyed by RID, and a RID is a physical position, so a slot freed
 * by the delete inside {@link #replace} could be handed to a record created later - which {@link #resolve} would then
 * answer for with the replacement of the record that used to live there. Inside one transaction that cannot happen: a
 * slot freed by a transaction is not reused by it. Across the committed batches of {@code CALL { ... } IN TRANSACTIONS}
 * it did: the engine handed a slot a committed delete freed to a later insert, a replacement (issue #11764, where two
 * replacement chains could form a cycle), a plain {@code CREATE} of the statement, or a concurrent transaction (issue
 * #12336), and a binding of that new record, read back by a later MATCH, was redirected to the old record's replacement:
 * same RID, same bucket, same type, nothing to tell the two apart. So the RID is never reused while the map can hold it:
 * every key is held in its bucket ({@link LocalBucket#holdPosition}) from the moment it is recorded until the statement
 * ends ({@link #endOfStatement}), and no insert of any transaction takes a held slot. The old bindings keep resolving
 * through the map and a record created later always has a RID of its own, so the map needs no fencing, and the outer
 * rows of a batch no refresh. The holds cost what the map already costs: one entry per replaced record (and per
 * re-attached heavy edge) in its bucket, for the length of the statement, and a page whose next append slot is held is
 * passed over until the statement ends.
 * <p>
 * <b>What a statement that keeps writing labels costs.</b> Every replacement leaves heap behind until the statement ends: its
 * entries here, and the records the transaction rewrote for it, whose freed slots it does not reuse. A statement that relabels
 * the same node once per row - a {@code SET n:L} and a {@code REMOVE n:L} over millions of rows, a net change of nothing -
 * therefore held heap in proportion to its rows, which no limit saw, and ended the JVM with an {@code OutOfMemoryError} (issue
 * #15421). So each replacement is charged to the heap budget of the queries before it writes anything
 * ({@link #chargeHeap}), and the charge is given back with the held positions: such a statement is refused alone, with the
 * error of the budget, and its transaction rolls back.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class LabelReplacements {
  private static final Object[] NO_PROPERTIES = new Object[0];
  /**
   * Where {@link #of} parks the statement-wide instance. Held as a context <i>cached value</i> rather than as a
   * context variable: cached values are engine-internal, while variables are reachable from a query through
   * {@code $CONTEXT} and fall back to the database's global variables when missing.
   */
  private static final String   CONTEXT_KEY   = "$cypher.labelReplacements";
  // From this depth the lists and maps of a row value are remembered while it is redirected: they may be shared at every level
  private static final int      REDIRECT_SHARED_DEPTH = 3;
  /** What the heap budget is charged for, as its refusal names it. */
  static final         String   HEAP_OPERATION = "label write";
  /**
   * The heap one replaced vertex leaves behind until the statement ends, its properties aside: the entries of the maps here, the
   * held position, and what the transaction keeps of the deleted record and of its copy. Measured (issue #15421) at about 700
   * bytes for a vertex with no property, over 40,000 replacements of one vertex in one transaction.
   */
  static final         int      REPLACED_VERTEX_BYTES = 704;
  /** The same for each edge re-attached to the replacement, measured at 460 (lightweight) to 830 bytes with no property. */
  static final         int      REPLACED_EDGE_BYTES   = 768;

  private final Map<RID, Vertex> vertices = new HashMap<>();
  private final Map<RID, Edge>   edges    = new HashMap<>();
  // EVERY REPLACEMENT RECORD (VERTEX OR RE-ATTACHED EDGE) TO THE RECORD AT THE START OF ITS CHAIN, AS THE ROWS READ IT: THE
  // IDENTITY A DISTINCT KEYS IT BY, SO A NODE HELD AS THE ORIGINAL BY ONE ROW AND AS A REPLACEMENT BY ANOTHER IS ONE VALUE
  // (ISSUE #10614). A VERTEX MAPS TO A VERTEX AND AN EDGE TO AN EDGE
  private final Map<RID, Identifiable> origins = new HashMap<>();
  // THE SAME FOR A RE-ATTACHED LIGHTWEIGHT EDGE, BY THE OBJECT THE REDIRECT HANDS OUT: ITS IDENTITY IS THE (TYPE, OUT, IN)
  // TRIPLE, WHICH A PARALLEL TWIN CREATED LATER SHARES, SO KEYING IT BY RID WOULD MERGE TWO RELATIONSHIPS UNDER DISTINCT
  private final Map<Edge, Edge>        lightweightOrigins = new IdentityHashMap<>();
  // The nested lists and maps of the value being redirected, each with its live form; null when there is none
  private       Map<Object, Object>    redirected;
  // The context of the statement this map belongs to, which alone ends it (see endOfStatement); null for a private map
  private final CommandContext   owner;
  // What the records the statement wrote held before, which follows a re-attached edge to its new identity (issue #16158)
  private       MatchedContent   matchedContent;
  // The database the held positions live in, set by the first hold
  private       Database         database;
  // Set once the holds were given back: each one is released exactly once, since a hold is counted per holder in the bucket
  private       boolean          positionsReleased;
  // HOW MANY VERTICES {@link #replace} REWROTE: A CHANGE DETECTOR, SO A CALLER RE-WALKS ITS ROW ONLY WHEN SOMETHING MOVED
  private       long             replacements;
  // WHAT EVERY PUT ON THE FOUR MAPS ABOVE REPLACED, IN ORDER, SO A SNAPSHOT IS A POSITION HERE AND RESTORING IT UNDOES THE TAIL.
  // KEPT ONLY WHILE A SNAPSHOT IS LIVE AND EMPTIED WHEN THE LAST ONE IS RELEASED: A STATEMENT THAT TAKES NONE (A PLAIN SET OR
  // REMOVE OF A LABEL) JOURNALS NOTHING, AND A MERGE HOLDS THE ENTRIES OF ITS CURRENT ROW ONLY
  private final List<Undo> journal = new ArrayList<>();
  // HOW MANY SNAPSHOTS copy() HANDED OUT THAT release() HAS NOT TAKEN BACK YET
  private       int        liveSnapshots;
  // WHAT THE REPLACEMENTS ARE CHARGED TO, THE HEAP BUDGET OF THE QUERIES (ISSUE #15421): CREATED BY THE FIRST REPLACEMENT OF A
  // STATEMENT'S MAP, AND NEVER FOR A PRIVATE MAP, WHICH HAS NO QUERY TO CHARGE
  private       OperationHeapLimit heap;
  // SET ONCE THE CHARGE WAS GIVEN BACK: THE STATEMENT IS OVER, AND NOTHING WOULD GIVE A LATER CHARGE BACK
  private       boolean            heapReleased;

  private record Undo(Map<Object, Object> map, Object key, Object previous) {
  }

  /** Puts {@code key} in one of the replacement maps and, while a snapshot is live, journals the value it replaced for {@link #restore}. */
  @SuppressWarnings("unchecked")
  private <K, V> V put(final Map<K, V> map, final K key, final V value) {
    final V previous = map.put(key, value);
    if (liveSnapshots > 0)
      journal.add(new Undo((Map<Object, Object>) map, key, previous));
    return previous;
  }

  /**
   * The replacement map of the statement {@code context} belongs to, created on first use.
   * <p>
   * Every label write of one statement shares it: the three steps that perform one ({@code SET}, {@code REMOVE} and
   * {@code MERGE}'s {@code ON CREATE}/{@code ON MATCH SET}) and, through {@link #inherit}, every plan nested inside
   * it. Allocated only when a write step actually asks for it, so a read-only statement never builds one.
   * <p>
   * A {@code null} context has no statement to share through, so the caller gets a private map rather than an
   * exception: it is still correct for a single step, only unshared. No call site passes one today - every step
   * that asks is constructed with the plan's context - and a new one that did would get the pre-#6977 behaviour
   * back for itself, which is why the fallback is spelled out here rather than left to be inferred.
   */
  public static LabelReplacements of(final CommandContext context) {
    if (context == null)
      return new LabelReplacements();
    if (context.getCachedValue(CONTEXT_KEY) instanceof LabelReplacements existing)
      return existing;
    final LabelReplacements created = new LabelReplacements(context);
    context.setCachedValue(CONTEXT_KEY, created);
    return created;
  }

  /**
   * A private map, owned by no statement: the caller ends it with {@link #releaseHeldPositions()} when nothing can hold one
   * of the replaced RIDs anymore.
   */
  public LabelReplacements() {
    this(null);
  }

  private LabelReplacements(final CommandContext owner) {
    this.owner = owner;
  }

  /**
   * Ends the replacement map of the statement {@code context} runs, if {@code context} is the statement's own: the positions
   * of the records it replaced are handed back to their buckets, for any later insert to reuse. A nested plan's context, which
   * only borrows the enclosing statement's map ({@link #inherit}), ends nothing. Called once the statement has produced every
   * row, when no binding of a replaced record is left to resolve; a statement that writes is drained before it answers.
   */
  public static void endOfStatement(final CommandContext context) {
    if (context != null && context.getCachedValue(CONTEXT_KEY) instanceof LabelReplacements replacements && replacements.owner == context)
      replacements.releaseHeldPositions();
  }

  /**
   * Hands back the position of every record this map replaced, which {@link #replace} held so that no insert could reuse the
   * RID while a binding may still name it (issue #12336), and gives back the heap the replacements were charged. The map itself
   * is left as it is.
   */
  public void releaseHeldPositions() {
    // The statement is over: what its replacements were charged goes back to the heap budget (issue #15421)
    heapReleased = true;
    if (heap != null)
      heap.release();
    if (database == null || positionsReleased)
      return;
    positionsReleased = true;
    for (final RID rid : vertices.keySet())
      releasePosition(rid);
    for (final RID rid : edges.keySet())
      releasePosition(rid);
  }

  /**
   * The map of the statement {@code context} runs, or {@code null} when no step of it can write a label: what a DISTINCT asks
   * before keying a row (see {@link #distinctKey}), without creating a map no write step asked for. A step that can write a
   * label creates the map when it is first pulled, so it exists before the first row of the statement is keyed.
   */
  public static LabelReplacements existing(final CommandContext context) {
    return context != null && context.getCachedValue(CONTEXT_KEY) instanceof LabelReplacements replacements ? replacements : null;
  }

  /**
   * The value a DISTINCT keys {@code value} by (issue #10614): a replacement record - a relabelled vertex, an edge re-attached
   * to one - is keyed by the RID of the record its chain started from, inside a list, a map or a path too, and everything else
   * is {@code value} itself. A row projected before a later row's label write holds the original, a row projected after it the
   * replacement: one node, which Neo4j answers once, but the DISTINCT told the two apart by RID - and before any SKIP or LIMIT,
   * which a second pass over the answered rows could not undo. Keying by the origin matches the original too, since a DISTINCT
   * reads a record, and a path, by RID. A value holding no replacement is answered as it is, so the keys a DISTINCT built
   * before the first replacement, or before this map existed, still compare equal to the ones it builds after.
   */
  @SuppressWarnings("PMD.CompareObjectsWithEquals") // identity says whether the element was replaced: a copy is built only then
  public Object distinctKey(final Object value) {
    if (origins.isEmpty())
      return value;
    return distinctKey(value, value instanceof List<?> || value instanceof Map<?, ?> ? new IdentityHashMap<>() : null);
  }

  /**
   * @param keys the key of each list and map met so far, by identity: a container held at several positions is read once.
   *             {@code null} for a value that is no container, which holds nothing to remember
   */
  @SuppressWarnings("PMD.CompareObjectsWithEquals") // identity says whether the element was replaced: a copy is built only then
  private Object distinctKey(final Object value, final IdentityHashMap<Object, Object> keys) {
    if (value instanceof Vertex || value instanceof Edge) {
      final Identifiable origin = originOf((Identifiable) value);
      return origin != null ? origin.getIdentity() : value;
    }

    if (value instanceof TraversalPath path) {
      // Rebuilt around the original records, whose RIDs are what a path compares and hashes by
      final List<Vertex> pathVertices = path.getVertices();
      final List<Edge> pathEdges = path.getEdges();
      boolean moved = false;
      final List<Vertex> keyVertices = new ArrayList<>(pathVertices.size());
      for (final Vertex vertex : pathVertices) {
        final Identifiable origin = originOf(vertex);
        moved |= origin != null;
        keyVertices.add(origin != null ? (Vertex) origin : vertex);
      }
      final List<Edge> keyEdges = new ArrayList<>(pathEdges.size());
      for (final Edge edge : pathEdges) {
        final Identifiable origin = originOf(edge);
        moved |= origin != null;
        keyEdges.add(origin != null ? (Edge) origin : edge);
      }
      if (!moved || keyVertices.isEmpty())
        return value;
      final TraversalPath key = new TraversalPath(keyVertices.get(0));
      for (int i = 0; i < keyEdges.size(); i++)
        key.addStep(keyEdges.get(i), keyVertices.get(i + 1));
      return key;
    }

    // A lazy range holds numbers only: walking it would materialise what it exists not to
    if (value instanceof List<?> list && !(value instanceof LongRangeList)) {
      final Object known = keys.get(value);
      if (known != null)
        return known;
      List<Object> rebuilt = null;
      for (int i = 0; i < list.size(); i++) {
        final Object element = list.get(i);
        final Object key = distinctKey(element, containerKeys(element, keys));
        if (key != element && rebuilt == null)
          rebuilt = new ArrayList<>(list);
        if (rebuilt != null)
          rebuilt.set(i, key);
      }
      final Object answer = rebuilt != null ? rebuilt : value;
      keys.put(value, answer);
      return answer;
    }

    if (value instanceof Map<?, ?> map) {
      final Object known = keys.get(value);
      if (known != null)
        return known;
      Map<Object, Object> rebuilt = null;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final Object element = entry.getValue();
        final Object key = distinctKey(element, containerKeys(element, keys));
        if (key != element && rebuilt == null)
          rebuilt = new LinkedHashMap<>(map);
        if (rebuilt != null)
          rebuilt.put(entry.getKey(), key);
      }
      final Object answer = rebuilt != null ? rebuilt : value;
      keys.put(value, answer);
      return answer;
    }

    return value;
  }

  /** The memory of the containers met, for an element that is one: an element that is not holds nothing to remember. */
  private static IdentityHashMap<Object, Object> containerKeys(final Object element, final IdentityHashMap<Object, Object> keys) {
    return element instanceof List<?> || element instanceof Map<?, ?> ? keys : null;
  }

  /**
   * Makes a nested plan's context answer {@link #of} with the enclosing statement's map, so a label write inside a
   * {@code CALL { }} body is seen by the next outer row even though the body is re-planned for each one.
   */
  public static void inherit(final CommandContext inner, final CommandContext outer) {
    if (inner == null || outer == null)
      return;
    inner.setCachedValue(CONTEXT_KEY, of(outer));
  }

  /**
   * Increases every time a vertex is replaced, and never goes back (a {@link #restore} does not rewind it): a caller that
   * compares two readings knows whether anything moved in between, and skips the walk of a row when nothing did.
   */
  public long getReplacementCount() {
    return replacements;
  }

  /**
   * The live form of a single value - a vertex, an edge, or a path, list or map holding them - or the value itself when
   * nothing inside it was replaced. What {@link #redirect} does for each value of a row, for a caller binding one value.
   */
  public Object resolveValue(final Object value) {
    return vertices.isEmpty() ? value : redirectValue(value);
  }

  public boolean isEmpty() {
    return vertices.isEmpty();
  }

  /**
   * Returns a snapshot of the current replacement state: a position in the undo journal, taken in constant time.
   * <p>
   * Mirrors {@code QueryStatistics.copy()}: a step that retries its own auto-commit mini-transaction
   * (issue #6367) needs to undo whatever a failed, rolled-back attempt recorded here before re-running,
   * exactly as it resets its statistics counters, and for the same reason - {@link #replace} both
   * writes records (a new vertex, its re-attached edges, the deleted original) and remembers the move
   * in {@link #vertices}/{@link #edges} in the same call. A transaction rollback undoes the writes but
   * leaves an untouched Java map still pointing at a vertex that no longer exists, which {@link #resolve}
   * would then hand back to the retried attempt as if it were live.
   * <p>
   * Every snapshot must be handed back with {@link #release} once it can no longer be restored (in a {@code finally}), and
   * snapshots nest like a stack: one is restored or released only while every snapshot taken after it has been released.
   */
  public Snapshot copy() {
    ++liveSnapshots;
    return new Snapshot(journal.size(), chargedHeapBytes());
  }

  /**
   * Restores the replacement state to the given snapshot, discarding any entries recorded since it was
   * taken - the counterpart of {@code QueryStatistics.restore(snapshot)}. The snapshot stays live, so it can be restored again
   * by the next attempt.
   */
  @SuppressWarnings("PMD.CompareObjectsWithEquals") // which of the four maps the entry was put in
  public void restore(final Snapshot snapshot) {
    if (snapshot.released)
      throw new IllegalStateException("Label replacement snapshot restored after it was released");
    // Undo, newest first, what was recorded since the snapshot: the rolled-back attempt deleted nothing in the end, so the
    // positions it held are given back, and an entry it overwrote gets its old value back
    for (int i = journal.size() - 1; i >= snapshot.mark; --i) {
      final Undo undo = journal.remove(i);
      if (undo.previous != null)
        undo.map.put(undo.key, undo.previous);
      else {
        undo.map.remove(undo.key);
        // The replacements of the rolled-back attempt never existed: their RIDs may be handed to unrelated records later
        if (database != null && !positionsReleased && (undo.map == (Object) vertices || undo.map == (Object) edges))
          releasePosition((RID) undo.key);
      }
    }
    // ... and they hold no heap: what they were charged since the snapshot goes back (issue #15421)
    if (heap != null && heap.getChargedBytes() > snapshot.chargedHeapBytes)
      heap.release(heap.getChargedBytes() - snapshot.chargedHeapBytes);
  }

  /**
   * Hands back a snapshot {@link #copy()} returned, which can no longer be restored: once none is live, the journal is emptied
   * and the puts stop being journaled. Releasing the same snapshot twice is a no-op.
   */
  public void release(final Snapshot snapshot) {
    if (snapshot.released)
      return;
    snapshot.released = true;
    if (--liveSnapshots == 0)
      journal.clear();
  }

  /**
   * The estimated bytes the replacements recorded so far hold charged to the heap budget of the queries: none for a private map,
   * while the budget is disabled, and once the statement has ended.
   */
  long chargedHeapBytes() {
    return heap != null ? heap.getChargedBytes() : 0L;
  }

  /**
   * Charges the heap budget of the queries for one replacement, before it writes anything: a refusal leaves the vertex as it was
   * (issue #15421). An estimate, as every charge to the budget is: the fixed cost of a replaced record plus what its properties
   * take, which the replacement holds in memory until the statement ends.
   */
  private void chargeHeap(final MutableVertex newVertex, final List<EdgeToMigrate> toMigrate) {
    if (owner == null || heapReleased)
      return;
    if (heap == null)
      heap = OperationHeapLimit.of(owner, HEAP_OPERATION);
    if (!heap.isCharging())
      return;
    long bytes = REPLACED_VERTEX_BYTES + (long) REPLACED_EDGE_BYTES * toMigrate.size();
    for (final Object value : newVertex.propertiesAsMap().values())
      bytes += HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.estimate(value);
    for (final EdgeToMigrate edge : toMigrate) {
      final Object[] properties = edge.properties;
      // Alternating name and value: the names are shared by every record of the type
      for (int i = 1; i < properties.length; i += 2)
        bytes += HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.estimate(properties[i]);
    }
    heap.charge(bytes);
  }

  /** How many undo entries the journal holds: for tests, which check it is emptied once no snapshot is live. */
  int journalSize() {
    return journal.size();
  }

  /**
   * A position in the journal of what {@link #replace} recorded ({@link #copy()}). Not a copy of the maps: one is taken for every
   * input row of a MERGE, and a copy of a map that holds one entry per node relabelled so far made the statement O(n^2) (issue #13476).
   */
  public static final class Snapshot {
    private final int     mark;
    // What the replacements recorded before the snapshot were charged to the heap budget
    private final long    chargedHeapBytes;
    private       boolean released;

    private Snapshot(final int mark, final long chargedHeapBytes) {
      this.mark = mark;
      this.chargedHeapBytes = chargedHeapBytes;
    }
  }

  /**
   * Follows the replacement chain of a vertex - a node can be relabelled more than once in the same clause - and
   * returns the live record, or the argument itself when it was never replaced. The entry of the record asked for is
   * pointed straight at the live record on the way, so a chain is walked once from each record it holds.
   */
  public Vertex resolve(final Vertex vertex) {
    if (vertex == null || vertices.isEmpty())
      return vertex;
    final RID rid = vertex.getIdentity();
    if (rid == null)
      return vertex;
    Vertex current = vertices.get(rid);
    if (current == null)
      return vertex;
    Vertex next;
    boolean chained = false;
    while ((next = vertices.get(current.getIdentity())) != null) {
      current = next;
      chained = true;
    }
    // The next reading of the same binding takes one step: the rows a barrier holds all name the node as it was matched, and a
    // statement that relabels it once per row walked a chain one replacement longer for each of them (issue #15421)
    if (chained)
      put(vertices, rid, current);
    return current;
  }

  /**
   * Follows the replacement chain of an edge and returns the live record, or the argument itself when it was never
   * re-attached. An edge moves once per endpoint relabelled: relabelling its source re-creates it, and relabelling its
   * target later re-creates that copy again, so the first replacement is itself deleted by then and a path redirected to it
   * reported a relationship incident to neither of its live endpoints (issue #11763).
   */
  public Edge resolveEdge(final Edge edge) {
    if (edge == null || edges.isEmpty())
      return edge;
    final RID rid = edge.getIdentity();
    if (rid == null)
      return edge;
    Edge current = edges.get(rid);
    if (current == null)
      return edge;
    Edge next;
    boolean chained = false;
    while ((next = edges.get(current.getIdentity())) != null) {
      current = next;
      chained = true;
    }
    // As for a vertex: the next reading of the same binding takes one step
    if (chained)
      put(edges, rid, current);
    return current;
  }

  /**
   * Points every alias of a row that still refers to a replaced vertex or to one of its re-attached edges at the
   * live record. Called before a row is written to and again after each replacement, so all aliases of the same
   * node observe the same state.
   * <p>
   * A row does not hold records only under their own name: a path variable, a {@code collect()} list or a map holds
   * them too, and one left pointing at the deleted original answers with the state the node had before the write -
   * the labels it no longer has - or fails outright the moment something re-reads it. Those are rebuilt around the
   * live records, and only when something inside them actually moved.
   * <p>
   * The descent into collections is charged to every row of the step once any row has triggered a replacement, not
   * only to the rows that carry the replaced node - the map is the only thing that knows a node moved, and it is
   * step-wide. That is a deliberate trade: a clause with no label write at all pays a single
   * {@link Map#isEmpty()} check per row and never walks anything, and correctness after a write is not something a
   * large {@code collect()} list should be able to opt out of.
   */
  public void redirect(final Result row) {
    if (row == null || vertices.isEmpty())
      return;
    // The ResultInternal cast below is unguarded where SubqueryStep.refreshDocumentBindings guards its own, and
    // deliberately so rather than by oversight. Both plan shapes feed the write steps ResultInternal rows -
    // the optimizer is not disabled by a REMOVE/SET after the MATCH, but its NodeByLabelScan/ExpandAll chain
    // materializes ResultInternal, and the one Result that is not (GAVResult, from the fused GAV chain) has
    // no path into a label write today. Should one appear, failing loudly is the answer that matches what
    // this method is for: skipping silently would leave the row pointing at the record the write deleted,
    // which is the defect the class exists to prevent, whereas the refresh next door is an optimisation that
    // is allowed to decline.
    for (final String name : row.getPropertyNames()) {
      final Object value = row.getProperty(name);
      final Object live = redirectValue(value);
      if (live != value)
        ((ResultInternal) row).setProperty(name, live);
    }
    // A RETURN of a single node or relationship also carries it as the row's element, which is what a client is answered
    // with (the HTTP JSON flattens the row through it): it follows the move too (issue #10614)
    if (row.isElement() && row instanceof ResultInternal internal) {
      final Document element = internal.getElement().orElse(null);
      final Object live = redirectValue(element);
      // redirectValue answers a vertex with a vertex and an edge with an edge, and any other document with itself
      if (live != element)
        internal.setElement((Document) live);
    }
  }

  /**
   * Returns the live form of a row value, or the value itself - by identity, so the caller can tell whether
   * anything moved - when nothing inside it was replaced.
   */
  private Object redirectValue(final Object value) {
    try {
      return redirectValue(value, 0);
    } finally {
      redirected = null;
    }
  }

  /** The live form of a list or map met inside other ones, rebuilt once whatever the number of references the value holds to it. */
  private Object redirectNested(final Object container, final int depth) {
    if (depth < REDIRECT_SHARED_DEPTH)
      return redirectContainer(container, depth);
    if (redirected == null)
      redirected = new IdentityHashMap<>();
    final Object known = redirected.get(container);
    if (known != null)
      return known;
    final Object live = redirectContainer(container, depth);
    redirected.put(container, live);
    return live;
  }

  private Object redirectValue(final Object value, final int depth) {
    if (value instanceof Vertex vertex)
      return resolve(vertex);

    if (value instanceof Edge edge)
      return resolveEdge(edge);

    if (value instanceof TraversalPath path)
      return redirectPath(path);

    // A lazy range holds numbers only, and every row served after a label write is walked: it is not materialised for that
    if (value instanceof List<?> && !(value instanceof LongRangeList) || value instanceof Map<?, ?>)
      return redirectNested(value, depth);

    return value;
  }

  private Object redirectContainer(final Object value, final int depth) {
    if (value instanceof List<?> list) {
      List<Object> rebuilt = null;
      for (int i = 0; i < list.size(); i++) {
        final Object element = list.get(i);
        final Object live = redirectValue(element, depth + 1);
        if (live != element && rebuilt == null)
          rebuilt = new ArrayList<>(list);
        if (rebuilt != null)
          rebuilt.set(i, live);
      }
      return rebuilt != null ? rebuilt : value;
    }

    if (value instanceof Map<?, ?> map) {
      Map<Object, Object> rebuilt = null;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final Object element = entry.getValue();
        final Object live = redirectValue(element, depth + 1);
        if (live != element && rebuilt == null)
          rebuilt = new LinkedHashMap<>(map);
        if (rebuilt != null)
          rebuilt.put(entry.getKey(), live);
      }
      return rebuilt != null ? rebuilt : value;
    }

    return value;
  }

  /**
   * Rebuilds a path around the live records when one of its members was replaced, keeping its shape.
   */
  private TraversalPath redirectPath(final TraversalPath path) {
    final List<Vertex> pathVertices = path.getVertices();
    if (pathVertices.isEmpty())
      return path;
    final List<Edge> pathEdges = path.getEdges();

    boolean moved = false;
    final List<Vertex> liveVertices = new ArrayList<>(pathVertices.size());
    for (final Vertex vertex : pathVertices) {
      final Vertex live = resolve(vertex);
      moved |= live != vertex;
      liveVertices.add(live);
    }
    final List<Edge> liveEdges = new ArrayList<>(pathEdges.size());
    for (final Edge edge : pathEdges) {
      final Object live = resolveEdge(edge);
      moved |= live != edge;
      liveEdges.add((Edge) live);
    }
    if (!moved)
      return path;

    final TraversalPath rebuilt = new TraversalPath(liveVertices.get(0));
    for (int i = 0; i < liveEdges.size(); i++)
      rebuilt.addStep(liveEdges.get(i), liveVertices.get(i + 1));
    // The rebuilt path reads what the statement deleted as the original did (issue #12548)
    final DeletedReferences.Deletions deletions = path.getDeletions();
    return deletions != null ? rebuilt.withDeletions(deletions) : rebuilt;
  }

  /**
   * Rewrites {@code matched} under {@code newTypeName}, carrying over its properties and its edges (with their own
   * properties, which a plain re-link would silently drop), deletes the original and records the replacement.
   * <p>
   * <b>This is a write proportional to the vertex's degree, and it changes RIDs.</b> Every incident edge is
   * re-created in both directions, which also mutates each neighbour's edge list, so {@code SET n:Label} on a
   * vertex with a million edges rewrites a million edge records for what the user wrote as a metadata change - and
   * it undoes the locality the striping and append-merge paths build. The vertex's RID changes and so does every
   * edge's, which leaves anything holding one across the write - an application-side reference, a stored link from
   * a non-graph type, an external index, a client that cached an earlier result - pointing at a deleted record. The
   * query's own row follows the move ({@link #redirect}); nothing can make an outside reference follow it.
   * <p>
   * None of that is fixable while a label is a type and a type is a bucket, so the two knobs of issue #6335 make it
   * visible rather than silent: {@code arcadedb.opencypher.labelWriteDegreeWarning} logs what the write cost, and
   * {@code arcadedb.opencypher.labelWriteDegreeLimit} (off by default) refuses it outright above a degree, before
   * any record has moved.
   *
   * <p>
   * The copy is taken from the latest committed record, not from the image the row read (issue #8538): a vertex deleted
   * concurrently since that read therefore fails the write with a retryable {@link ConcurrentModificationException},
   * rather than being resurrected from a stale copy.
   *
   * @return the vertex that now holds the identity of the original
   */
  public MutableVertex replace(final Vertex matched, final String newTypeName) {
    return replace(matched, newTypeName, false);
  }

  /**
   * {@link #replace(Vertex, String)}, optionally writing the replacement before it satisfies the existence constraints ({@code
   * MANDATORY}, {@code NOTNULL}) of the new type (issue #14509): a SET clause moves the node at its label item, and the items that
   * follow it are what supplies the property the new label requires. The caller owes the check back on the vertex this returns, once
   * the clause has applied every item ({@link DocumentValidator#requireExistenceConstraints}); every other constraint is checked at
   * the write as always.
   *
   * @param deferExistenceChecks whether the replacement may be written without the properties the new type requires yet
   */
  public MutableVertex replace(final Vertex matched, final String newTypeName, final boolean deferExistenceChecks) {
    // #8538: the rewrite copies the vertex's properties and deletes it, so it must copy the LATEST committed record,
    // not the image the row read: a commit landing in between would otherwise vanish with the deleted original, and the
    // delete, taken on a page loaded fresh, has no older image left to refuse it against. modify() pins the page and
    // reloads a record whose page moved on, so a commit landing AFTER this point fails the commit-time version check.
    final Vertex vertex;
    try {
      vertex = matched.modify();
    } catch (final RecordNotFoundException e) {
      // A retryable conflict, not a hard error: the retry re-runs the statement against the committed delete (a MERGE
      // then takes its ON CREATE branch)
      throw new ConcurrentModificationException(
          "Vertex " + matched.getIdentity() + " was deleted by a concurrent transaction before its label write. Please retry the operation");
    }
    final Database database = vertex.getDatabase();
    final RID originalRid = vertex.getIdentity();
    final String originalTypeName = vertex.getTypeName();

    // THE ORIGINAL IS DELETED WITH ALL ITS RELATIONSHIPS AND REBUILT FROM WHAT THE USER READS: A HIDDEN PROPERTY OR RELATIONSHIP
    // WOULD BE LOST
    SecurityHelper.requireFullyReadable(vertex, "change the label of a vertex");
    ((DatabaseInternal) database).getGraphEngine().requireEveryEdgeReadable(vertex, "change the label of a vertex");

    final int limit = database.getConfiguration().getValueAsInteger(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT);
    if (limit > 0) {
      final long degree = countEdgesToMigrate(vertex, originalRid);
      if (degree > limit)
        throw new CommandExecutionException(
            "Label write on " + originalRid + " (" + originalTypeName + " -> " + newTypeName + ") rejected: the vertex has "
                + degree + " edges and arcadedb.opencypher.labelWriteDegreeLimit is " + limit
                + ". A label change rewrites the vertex and every one of its edges under the new type, so it costs a write "
                + "per edge and changes every RID involved. Model the distinction as a property, or raise the limit if the "
                + "cost is acceptable");
    }

    // #13477: everything the rewrite needs is read from the original first, the original (and its edges) is deleted next, and
    // only then are the copy and its edges written. The copy inherits the original's indexes (the composite type extends the
    // original label), so writing it while the original was still live met the original's key in a UNIQUE index of the same
    // transaction and failed with a DuplicatedKeyException; the delete turns the original's keys into REMOVE entries first.
    // The same holds for an edge whose type has a UNIQUE index: it is re-created only once the original edge is gone.
    final MutableVertex newVertex = unsavedCopyOf(database, newTypeName, vertex);

    final List<EdgeToMigrate> toMigrate = new ArrayList<>();
    // Outgoing first, so a self-loop is migrated exactly once: the incoming pass below skips it rather than
    // re-creating it as a second edge between the same pair.
    // #15729: the edges are read from pages already in the transaction, so a commit that changes one of them, or the lists, from
    // here on refuses this one: what is re-created is what the delete below removes
    final EdgeLinkedList outgoing = edgeListForRewrite((VertexInternal) vertex, Vertex.DIRECTION.OUT);
    final EdgeLinkedList incoming = edgeListForRewrite((VertexInternal) vertex, Vertex.DIRECTION.IN);
    for (final Iterator<Edge> it = edgesOf(outgoing); it.hasNext(); ) {
      final Edge edge = it.next();
      readListedEdge(database, edge, originalRid, Vertex.DIRECTION.OUT);
      final RID in = edge.getIn();
      toMigrate.add(new EdgeToMigrate(edge, edge.getTypeName(), null, originalRid.equals(in) ? null : in, propertiesOf(edge)));
    }
    final boolean anyUnidirectional = database.getSchema().hasUnidirectionalEdgeTypes();
    for (final Iterator<Edge> it = edgesOf(incoming); it.hasNext(); ) {
      final Edge edge = it.next();
      // A pointer a bulk load stored for a unidirectional type is migrated with the edges below, which answer for it
      if (anyUnidirectional && isUnidirectional(database, edge))
        continue;
      if (RID.linkOf(edge.getIdentity().getBucketId()) != 0)
        // The edge is stored in the linked database and has to be created again there (issue #15819): refused before anything is written
        throw new UnsupportedOperationException("The label of " + originalRid + " cannot be changed: its edge " + edge.getIdentity()
            + " is stored in a linked database. Delete the edge, change the label and create the edge again");
      readListedEdge(database, edge, originalRid, Vertex.DIRECTION.IN);
      if (originalRid.equals(edge.getOut()))
        continue;
      toMigrate.add(new EdgeToMigrate(edge, edge.getTypeName(), edge.getOut(), null, propertiesOf(edge)));
    }
    // The edges of a unidirectional type that end in the vertex are stored on their source only: the delete below would
    // drop them, so they are migrated like the others (issue #8629). The same edges the delete finds.
    if (anyUnidirectional)
      for (final Edge edge : IncomingEdgeLookup.getIncomingUnidirectionalEdges((DatabaseInternal) database, originalRid)) {
        if (originalRid.equals(edge.getOut()))
          continue;
        toMigrate.add(new EdgeToMigrate(edge, edge.getTypeName(), edge.getOut(), null, propertiesOf(edge)));
      }

    // What the replacement leaves in heap until the statement ends is charged before anything is written (issue #15421)
    chargeHeap(newVertex, toMigrate);

    // The delete also deletes every edge collected above, on both of its endpoints. A step a listener or a trigger refuses fails
    // the statement (issue #14975): a refused delete would otherwise leave the original beside its copy, a refused create would
    // lose the vertex. The delete veto is checked before anything is touched; a create veto is rolled back with the statement
    try {
      if (!((DatabaseInternal) database).deleteRecordReportingVeto(vertex))
        throw RecordVetoedException.ofDelete(originalRid);
    } catch (final VertexNotFoundException e) {
      // The content of the vertex was read before the commit that deleted it, and its page after: the conflict modify() reports above
      if (!originalRid.equals(e.getRID()))
        throw e;
      throw new ConcurrentModificationException(
          "Vertex " + originalRid + " was deleted by a concurrent transaction during its label write. Please retry the operation", e);
    }

    // The records the statement created whose type has a READONLY property: a replacement of one is still being created by it (#14551)
    final CreatedReadonlyRecords createdRecords = CreatedReadonlyRecords.existing(owner);
    try (final DocumentValidator.ExistenceDeferral ignored = deferExistenceChecks ? DocumentValidator.deferExistenceChecks(newVertex) : null) {
      writeReplacement(database, newVertex, originalRid, toMigrate, createdRecords);
    }
    final long migratedEdges = toMigrate.size();

    if (put(vertices, originalRid, newVertex) == null)
      holdPosition(database, originalRid);
    final Identifiable vertexOrigin = originOf(vertex);
    put(origins, newVertex.getIdentity(), vertexOrigin != null ? vertexOrigin : vertex);
    ++replacements;

    // Counted while migrating rather than measured up front: the count is exact and costs nothing, and a report of
    // what the write actually did is what explains a stall that has already happened.
    final int warnAbove = database.getConfiguration()
        .getValueAsInteger(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_WARNING);
    if (warnAbove > 0 && migratedEdges >= warnAbove)
      LogManager.instance().log(this, Level.WARNING,
          "Cypher label write on %s (%s -> %s) rewrote the vertex and %d incident edges: a label change moves the record to "
              + "a new type, so it is O(degree) and every RID involved (the vertex and all its edges) changed. Set "
              + "arcadedb.opencypher.labelWriteDegreeWarning to 0 to silence this, or "
              + "arcadedb.opencypher.labelWriteDegreeLimit to refuse it",
          originalRid, originalTypeName, newTypeName, migratedEdges);

    return newVertex;
  }

  /**
   * The edge list of the vertex {@link #replace} rewrites, with its pages in the transaction, or null when there is none. Every
   * neighbour the list names is one the commit checks (issue #15729): the RID of an edge whose neighbour a concurrent label write
   * moved can hold another edge by the time its record is read, which names other vertices, or none when the record is gone.
   */
  private static EdgeLinkedList edgeListForRewrite(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    final EdgeLinkedList edges = database.getGraphEngine().getEdgeListForRewrite(vertex, direction);
    if (edges == null)
      return null;
    final RID vertexRid = vertex.getIdentity();
    final TransactionContext tx = database.getTransaction();
    for (final Iterator<RID> it = edges.ridIterator(); it.hasNext(); ) {
      final RID neighbour = it.next();
      // A dangling entry can name a bucket that was dropped, which the commit could not lock
      if (!vertexRid.equals(neighbour) && database.getSchema().getBucketByIdIfExists(neighbour.getBucketId()) != null)
        tx.requireVertexNotDeletedSinceBegin(neighbour);
    }
    return edges;
  }

  private static Iterator<Edge> edgesOf(final EdgeLinkedList edges) {
    return edges != null ? edges.edgeIteratorKnowingEndpoints() : Collections.emptyIterator();
  }

  /**
   * Reads the record of an edge reached through the {@code direction} list of {@code vertexRid}, and refuses one that does not join
   * the two vertices the entry of the list does (issue #15729). The RID of a relationship a concurrent label write re-created is
   * free, and another relationship can have taken it after the list was read: re-created from that record, the relationship became a
   * self loop. Refused as a conflict, like a list the delete cannot read; one that stays after a retry is a damaged list, and the
   * delete would remove a relationship of other vertices through it.
   */
  private static void readListedEdge(final Database database, final Edge edge, final RID vertexRid, final Vertex.DIRECTION direction) {
    // What the list says, as long as the record was not loaded: the iterator hands the endpoints over
    final RID listedOut = edge.getOut();
    final RID listedIn = edge.getIn();
    RecordNotFoundException missing = null;
    try {
      ((DatabaseInternal) database).getGraphEngine().readEdgeForRewrite(edge);
    } catch (final RecordNotFoundException e) {
      missing = e;
    }
    if (missing != null || !vertexRid.equals(direction == Vertex.DIRECTION.OUT ? edge.getOut() : edge.getIn())
        || !Objects.equals(listedOut, edge.getOut()) || !Objects.equals(listedIn, edge.getIn()))
      throw new ConcurrentModificationException("The " + direction + " edge list of vertex " + vertexRid + " names edge "
          + edge.getIdentity() + " (" + listedOut + " -> " + listedIn + "), whose record "
          + (missing != null ? "is gone" : "joins " + edge.getOut() + " -> " + edge.getIn())
          + ": a concurrent transaction changed it. Please retry the operation. If it persists the list is damaged: run `CHECK DATABASE RECORD "
          + vertexRid + " FIX`", missing);
  }

  /** Saves the replacement of a vertex that was just deleted and re-creates its edges on it, as {@link #replace} left them to do. */
  private void writeReplacement(final Database database, final MutableVertex newVertex, final RID originalRid,
      final List<EdgeToMigrate> toMigrate, final CreatedReadonlyRecords createdRecords) {
    // A create a listener or a trigger refuses fails the statement before anything reads the copy's identity (issue #14975): the
    // original is deleted already, and the statement's rollback brings it back
    if (!newVertex.saveReportingVeto())
      throw RecordVetoedException.ofCreate(newVertex.getTypeName());
    if (createdRecords != null)
      createdRecords.moved(originalRid, newVertex);
    // The vertex at the other end of each edge is named by the RID read from the edge list, before this vertex was created. When a
    // concurrent label write moved that vertex and committed, its RID is free, and the new vertex can have taken it: the edges
    // would then join the new vertex to itself, and the commit accepts them (a vertex created on a RID freed since the transaction
    // began is taken for the transaction's own, issue #11592). The neighbour is gone: a conflict with that commit (issue #14065)
    final RID createdRid = newVertex.getIdentity();
    for (final EdgeToMigrate edge : toMigrate)
      if (createdRid.equals(edge.from) || createdRid.equals(edge.to))
        throw new ConcurrentModificationException("A vertex at the other end of " + originalRid
            + " was moved or deleted by a concurrent transaction before its label write, and its RID taken by the moved vertex. Please retry the operation");
    // The same holds for a RID taken by a vertex ANOTHER transaction created: a concurrent label write that moved the neighbour away
    // and moved a vertex (the neighbour itself, or this one's previous image) onto its old RID leaves the RID naming a live vertex,
    // so the edges below would join this vertex to whatever is there now (issue #15007). No read here can tell the two apart, and
    // the delete can commit after this point: the commit refuses it, under its lock
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    for (final EdgeToMigrate edge : toMigrate) {
      if (edge.from != null)
        tx.requireVertexNotDeletedSinceBegin(edge.from);
      if (edge.to != null)
        tx.requireVertexNotDeletedSinceBegin(edge.to);
    }
    for (final EdgeToMigrate edge : toMigrate) {
      final Edge replacement;
      try {
        if (edge.from == null)
          // An outgoing edge, or a self-loop when it has no other endpoint
          replacement = newVertex.newEdge(edge.typeName, edge.to != null ? edge.to : newVertex, edge.properties);
        else
          // The source is loaded after the delete, which rewrote its edge list
          replacement = edge.from.asVertex(true).newEdge(edge.typeName, newVertex, edge.properties);
      } catch (final RecordNotFoundException e) {
        // The vertex at the other end was read from the edge list of the original, and a concurrent label write has moved or
        // deleted it since: a conflict with that commit, which the retry re-runs against (issue #14066). Not a 404 nothing retries
        throw new ConcurrentModificationException("A vertex at the other end of " + originalRid
            + " was moved or deleted by a concurrent transaction before its label write. Please retry the operation", e);
      }
      track(edge.original, replacement);
      if (createdRecords != null)
        createdRecords.moved(edge.original.getIdentity(), replacement);
    }
  }

  /**
   * The number of edges {@link #replace} would re-create, counted the same way the migration counts them so that the
   * limit refuses on the number the warning would have reported.
   * <p>
   * Not {@code countEdges(BOTH)}: that sums the two edge lists independently, so a self-loop - which is in both -
   * counts twice, while the migration deliberately re-creates it once. The IN pass walks the connected RIDs rather
   * than the edges, so the skip costs a list walk and not a record load per edge.
   */
  private static long countEdgesToMigrate(final Vertex vertex, final RID originalRid) {
    long count = vertex.countEdges(Vertex.DIRECTION.OUT);
    final Database database = vertex.getDatabase();
    if (!database.getSchema().hasUnidirectionalEdgeTypes()) {
      for (final RID neighbour : vertex.getConnectedVertexRIDs(Vertex.DIRECTION.IN))
        if (!originalRid.equals(neighbour))
          ++count;
      return count;
    }
    // The incoming edges of a unidirectional type are counted from the edges that end in the vertex, and a pointer a
    // bulk load stored for one is left out of the stored ones, as the migration does (issue #8629)
    for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.IN))
      if (!originalRid.equals(edge.getOut()) && !isUnidirectional(database, edge))
        ++count;
    for (final Edge edge : IncomingEdgeLookup.getIncomingUnidirectionalEdges((DatabaseInternal) database, originalRid))
      if (!originalRid.equals(edge.getOut()))
        ++count;
    return count;
  }

  private static boolean isUnidirectional(final Database database, final Edge edge) {
    return DatabaseLinks.typeOf(database, edge.getIdentity()) instanceof EdgeType type
        && !type.isBidirectional();
  }

  /** Tells {@code matchedContent} the identities the edges the next replacements re-attach are given. */
  public void trackIn(final MatchedContent matchedContent) {
    this.matchedContent = matchedContent;
  }

  private void track(final Edge original, final Edge replacement) {
    final RID rid = original.getIdentity();
    // Every edge reached through a vertex is keyed here, lightweight ones included: a lightweight edge has no
    // record and therefore no address, but it does have an identity - its LightEdgeRID carries the
    // (type, out vertex, in vertex) triple and hashes on it, so it keys this map exactly like the address of a
    // heavy edge does, and the re-attached copy hanging off the replacement vertex is a different key rather than
    // the same one. Only the null is guarded: an edge that came out of getEdges() always has a bucket.
    if (rid == null)
      return;
    if (put(edges, rid, replacement) == null)
      holdPosition(original.getDatabase(), rid);
    final Identifiable origin = originOf(original);
    final Identifiable root = origin != null ? origin : original;
    final RID replacementRid = replacement.getIdentity();
    if (matchedContent != null)
      matchedContent.moved(rid, replacementRid);
    if (replacementRid instanceof LightEdgeRID)
      put(lightweightOrigins, replacement, (Edge) root);
    else if (replacementRid != null)
      put(origins, replacementRid, root);
  }

  /**
   * The record at the start of the replacement chain {@code record} belongs to, or {@code null} when it is no replacement.
   */
  private Identifiable originOf(final Identifiable record) {
    final RID rid = record.getIdentity();
    if (rid instanceof LightEdgeRID)
      return record instanceof Edge edge ? lightweightOrigins.get(edge) : null;
    return rid != null ? origins.get(rid) : null;
  }

  /**
   * Keeps the slot of a replaced record from being handed to a new record until the statement ends (issue #12336): the map
   * answers for its RID, so the RID must keep naming that record alone. A lightweight edge has no slot to hold: its identity
   * is the (type, out vertex, in vertex) triple, and the re-attached copy names the new vertex.
   */
  private void holdPosition(final Database database, final RID rid) {
    if (rid.getPosition() < 0 || positionsReleased)
      return;
    final LocalBucket bucket = bucketOf(database, rid);
    if (bucket == null)
      return;
    this.database = database;
    bucket.holdPosition(rid.getPosition());
  }

  private void releasePosition(final RID rid) {
    if (rid.getPosition() < 0)
      return;
    final LocalBucket bucket = bucketOf(database, rid);
    if (bucket != null)
      bucket.releaseHeldPosition(rid.getPosition());
  }

  private static LocalBucket bucketOf(final Database database, final RID rid) {
    final Bucket bucket = database.getSchema().getBucketByIdIfExists(rid.getBucketId());
    return bucket instanceof LocalBucket localBucket ? localBucket : null;
  }

  /**
   * A new, not yet saved, vertex of {@code typeName} carrying {@code source}'s properties: {@link #replace} saves it once the
   * original is deleted (issue #13477). It never lands on the slot of a record this statement replaced: those are held
   * ({@link #holdPosition}), so the RID keeps naming the record the map answers for.
   */
  private static MutableVertex unsavedCopyOf(final Database database, final String typeName, final Vertex source) {
    final MutableVertex created = database.newVertex(typeName);
    for (final String property : source.getPropertyNames())
      created.set(property, source.get(property));
    return created;
  }

  /**
   * An edge of the vertex {@link #replace} rewrites, read before the vertex is deleted: {@code from} is the source of an
   * incoming edge, {@code null} for an outgoing one; {@code to} is the target of an outgoing edge, {@code null} for an incoming
   * one and for a self-loop, whose both endpoints are the replacement.
   */
  private record EdgeToMigrate(Edge original, String typeName, RID from, RID to, Object[] properties) {
  }

  /**
   * Flattens an edge's properties into the alternating name/value array {@code Vertex.newEdge()} expects. Returns
   * an empty array for a lightweight edge, whose type rejects any property at all. A reserved name is left behind, as
   * {@code GraphEngine.moveEdge} leaves it: an edge can carry a phantom {@code @in} / {@code @out} key (one stored before
   * #9799, or by a {@code GraphBatch}), and handed on it would name an endpoint of the new edge, which is wired to the vertex its
   * record names (issue #12247) instead of the one it is re-attached to.
   */
  private static Object[] propertiesOf(final Edge edge) {
    // THE EDGE IS RE-CREATED FROM THIS COPY AND THE ORIGINAL DELETED: A HIDDEN PROPERTY WOULD BE LOST
    SecurityHelper.requireFullyReadable(edge, "change the label of a vertex");
    final Set<String> names = edge.getPropertyNames();
    if (names.isEmpty())
      return NO_PROPERTIES;
    final List<Object> flattened = new ArrayList<>(names.size() * 2);
    for (final String name : names) {
      if (MutableDocument.isReservedName(name))
        continue;
      flattened.add(name);
      flattened.add(edge.get(name));
    }
    return flattened.isEmpty() ? NO_PROPERTIES : flattened.toArray();
  }
}
