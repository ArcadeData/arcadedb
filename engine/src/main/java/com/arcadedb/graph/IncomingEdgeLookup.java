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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.DatabaseLinks.EdgeHolder;
import com.arcadedb.database.RID;
import com.arcadedb.database.RecordCallback;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.MultiIterator;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * The incoming side of the edge types declared unidirectional, for the query languages (issue #8625).
 * <p>
 * A unidirectional edge type writes the outgoing pointer only, so a vertex holds no trace of the edges of such a type
 * that point AT it: walking IN (or BOTH) from it over the type answers nothing, or only half. The vertex API keeps
 * that contract - it is what the type was declared for - but a query pattern is not a walk: {@code (t)<-[:X]-(q)} and
 * {@code {t}.in('X'){q}} ask which edges end in {@code t}, and the answer cannot depend on which end the edges happen
 * to be stored on. The planners walk such a pattern from its source side whenever they can; this class answers it
 * when they cannot (the target is bound by an earlier clause, the hop is undirected, a pattern expression starts from
 * the target), and makes every IN walk over such a type complete instead of silently empty.
 * <p>
 * The answer comes from one scan per unidirectional type, taken the first time a query needs that type and shared by
 * the whole query (its sub-queries and parallel workers included, through the root {@link CommandContext}): the edge
 * records of the type, plus the outgoing lists of the vertices for a type that is stored lightweight (one vertex walk
 * serves every lightweight type a walk needs at once). A scan is sorted by target into primitive arrays, so each later
 * lookup is a binary search rather than another scan, and the heap it takes is charged to the query's budget like any
 * other in-heap buffer: a type too large to index in heap fails the query loudly rather than filling the heap.
 * <p>
 * Edges of a bidirectional type are read from the vertex as usual. An incoming pointer found on a vertex for a
 * unidirectional type - written by a bulk load that did not follow the type - is skipped, since the scan already
 * answers for that edge.
 * <p>
 * A scan is a snapshot of the edges visible when it is taken, and stays the one the query reads: the edges its own
 * transaction creates or deletes afterwards are added or left out from the {@link UnidirectionalEdgeChanges} the
 * transaction keeps, so a {@code MERGE} or a script that writes such edges and then reads them sees them without
 * paying for a new scan. A scan is taken again only when the transaction it was taken in ended since (a script that
 * commits statement by statement), because the changes it missed are no longer kept. Other transactions' changes are not
 * seen, as a query does not see them in the records it already read either.
 * <p>
 * An edge or a source vertex another transaction deletes after the scan is still in it: the Cypher expansions meet the
 * missing record as they meet a ghost edge-list entry and skip it through {@link GhostEdgeReporter}; elsewhere the
 * {@code RecordNotFoundException} fails the query, as a record deleted under any running read does. With an overlay
 * (the query's own writes since the scan), the edges of the target are materialized rather than streamed.
 * <p>
 * A scan reads the edge records of the type, which are the edges the source vertices list: an edge record that no
 * vertex lists (the leftover of a failed write, which {@code CHECK DATABASE} reports) would be answered here and not by
 * a walk from its source.
 * <p>
 * The heap a scan takes is charged to the query when it is taken and given back when the scan is replaced. Nothing ends
 * a query explicitly, so the last scans are given back with the query's {@code QueryHeapTracker}, when the query is no
 * longer reachable - which is also when their arrays stop taking heap.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class IncomingEdgeLookup {
  private static final long       LIGHTWEIGHT_POSITION = -1L;
  // SCANS TAKEN SINCE THE JVM STARTED, ONE PER TYPE: WHAT A TEST READS TO TELL A KEPT SCAN FROM A REPEATED ONE
  private static final AtomicLong SCANS_TAKEN          = new AtomicLong();
  // PER-VERTEX SCANS A DELETE TOOK BECAUSE THE TYPES COULD NOT BE INDEXED IN HEAP: WHAT A TEST READS TO TELL THE FALLBACK TAKEN
  private static final AtomicLong FALLBACK_SCANS = new AtomicLong();
  // WHETHER THE PER-VERTEX FALLBACK OF A DELETE WAS REPORTED AT WARNING ALREADY
  private static final AtomicBoolean FALLBACK_WARNED = new AtomicBoolean();
  // THE LAST CLOSURE THE STATIC CHECKS COMPUTED ON THIS THREAD: STEPS ASK PER ROW FOR THE SAME TYPES
  private static final ThreadLocal<CachedClosure> LAST_STATIC_CLOSURE = new ThreadLocal<>();
  // HOW MANY PATTERN WALKS THE THREAD IS INSIDE: THE SQL GRAPH FUNCTIONS ANSWER THE INCOMING SIDE ONLY THERE
  private static final ThreadLocal<int[]> PATTERN_WALKS = ThreadLocal.withInitial(() -> new int[1]);

  // WHETHER THE SCANS READ THE BUCKETS WHATEVER THE CALLER MAY READ: THE LOOKUP OF A VERTEX DELETE, WHICH DELETES THE EDGES AS A
  // CONSEQUENCE OF THE VERTEX AND NEVER RETURNS THEM, AS THE WALK OF THE VERTEX'S OWN EDGE LISTS DOES
  private final boolean unchecked;

  // CREATED ON FIRST USE: A QUERY OVER A SCHEMA WITHOUT UNIDIRECTIONAL TYPES NEVER NEEDS IT
  private volatile Map<String, Snapshot> snapshots;
  // THE STEPS ASK ONCE PER ROW, MOSTLY FOR THE SAME TYPES: THE LAST ANSWER AND THE UNTYPED ONE ARE KEPT, UNTIL THE
  // TYPES CHANGE (A SCRIPT MAY CREATE OR DROP AN EDGE TYPE BETWEEN TWO STATEMENTS THAT SHARE THIS LOOKUP)
  private volatile ClosureEntry          lastClosure;
  private volatile Closure               untypedClosure;
  private volatile long                  memoizedAt = -1L;
  // THE LOOKUPS OF THE LINKED DATABASES THE QUERY REACHES, BY PATH (ISSUE #15819)
  private          Map<String, IncomingEdgeLookup> linkedDatabases;
  // THE LINKED DATABASES THAT CAN HOLD EDGES INTO THE VERTICES OF ANOTHER ONE, BY THE LINK NUMBER OF THE LATTER
  private          Map<Integer, List<EdgeHolder>>  edgeHolders;

  public IncomingEdgeLookup() {
    this(false);
  }

  IncomingEdgeLookup(final boolean unchecked) {
    this.unchecked = unchecked;
  }

  private static boolean isReadable(final DatabaseInternal database, final Bucket bucket, final boolean unchecked) {
    return unchecked || SecurityHelper.canAccessFile(database, bucket.getFileId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /**
   * The edges of {@code vertex} in {@code direction} over {@code edgeTypes} (all when empty), as
   * {@link Vertex#getEdges(Vertex.DIRECTION, String...)} answers them, completed with the incoming edges of the
   * unidirectional types among them.
   */
  public static Iterator<Edge> getEdges(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    if (vertex instanceof LinkedVertex linked)
      return getEdgesOfLinked(context, linked, direction, edgeTypes);
    final Involved involved = involved(context, vertex, direction, edgeTypes);
    return getEdges(involved, vertex, direction, edgeTypes);
  }

  /**
   * The edges of a vertex of a linked database (issue #15819): the ones that database holds, completed with the scans of its own
   * unidirectional types, and the edges of this and of the other linked databases that end in the vertex, always of a unidirectional type. Each
   * database has a lookup of its own, as a type of the same name is another type in the other one.
   */
  private static Iterator<Edge> getEdgesOfLinked(final CommandContext context, final LinkedVertex vertex,
      final Vertex.DIRECTION direction, final String... edgeTypes) {
    final IncomingEdgeLookup lookup = context != null ? context.getIncomingEdgeLookup() : null;
    if (lookup == null || direction == Vertex.DIRECTION.OUT)
      return vertex.getEdges(direction, edgeTypes).iterator();

    final MultiIterator<Edge> result = new MultiIterator<>();
    final String[] typesOfTheTarget = vertex.typesOfTheTarget(direction, edgeTypes);
    if (typesOfTheTarget != null)
      result.addIterator(vertex.withPending(vertex.getEdges(
          origin -> getEdges(involved(context, lookup.ofLinkedDatabase(origin.getDatabase()), origin.getDatabase(), direction, typesOfTheTarget),
              origin, direction, typesOfTheTarget)), direction, edgeTypes));
    final Involved involved = involved(context, lookup, vertex.getDatabase(), direction, edgeTypes);
    if (involved != null)
      for (final Snapshot snapshot : involved.snapshots)
        result.addIterator(snapshot.edgesInto(vertex.getIdentity()));

    lookup.addEdgesHeldElsewhere(result, context, (DatabaseInternal) vertex.getDatabase(), vertex.getLinkedDatabase(), vertex.getIdentity(),
        direction, edgeTypes);
    return result;
  }

  /**
   * {@link #getEdges} for the search of a path (issue #15819): a vertex of this database gets the edges its linked databases store towards it
   * too. A search walks from both ends, and the walk from the target would not meet the edges the one from the source follows. A pattern
   * reads the vertices of this database without them: it would depend on every linked database, also when it never leaves this one.
   */
  public static Iterator<Edge> getEdgesOfPath(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    final Iterator<Edge> edges = getEdges(context, vertex, direction, edgeTypes);
    final Iterator<Edge> held = heldByLinkedDatabases(context, vertex, direction, edgeTypes);
    if (held == null)
      return edges;
    final MultiIterator<Edge> result = new MultiIterator<>();
    result.addIterator(edges);
    result.addIterator(held);
    return result;
  }

  /** {@link #getVertices} for the search of a path, see {@link #getEdgesOfPath}. */
  public static Iterator<Vertex> getVerticesOfPath(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    final Iterator<Vertex> vertices = getVertices(context, vertex, direction, edgeTypes);
    final Iterator<Edge> held = heldByLinkedDatabases(context, vertex, direction, edgeTypes);
    if (held == null)
      return vertices;
    final MultiIterator<Vertex> result = new MultiIterator<>();
    result.addIterator(vertices);
    result.addIterator(new SourceVertices(held));
    return result;
  }

  /** The edges the linked databases store towards a vertex of this one, null when there is none to look for. */
  private static Iterator<Edge> heldByLinkedDatabases(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String[] edgeTypes) {
    final IncomingEdgeLookup lookup = context != null ? context.getIncomingEdgeLookup() : null;
    if (lookup == null || direction == Vertex.DIRECTION.OUT || vertex instanceof LinkedVertex || !DatabaseLinks.hasLinks(vertex.getDatabase()))
      return null;
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    final MultiIterator<Edge> result = new MultiIterator<>();
    lookup.addEdgesHeldElsewhere(result, context, database, database, vertex.getIdentity(), direction, edgeTypes);
    return result;
  }

  /** The edges into {@code vertex}, of {@code vertexDatabase}, that the linked databases of {@code source} other than that one store. */
  private void addEdgesHeldElsewhere(final MultiIterator<Edge> result, final CommandContext context, final DatabaseInternal source,
      final DatabaseInternal vertexDatabase, final RID vertex, final Vertex.DIRECTION direction, final String[] edgeTypes) {
    visitHeldElsewhere(context, source, vertexDatabase, vertex, direction, edgeTypes,
        (holder, snapshot, target) -> result.addIterator(LinkedVertex.edgesHeldBy(source, holder, () -> snapshot.edgesInto(target))));
  }

  /** The unidirectional edges a linked database holds into {@code vertex}, which it knows as {@code target}. */
  private interface HeldElsewhere {
    void visit(EdgeHolder holder, Snapshot snapshot, RID target);
  }

  private void visitHeldElsewhere(final CommandContext context, final DatabaseInternal source, final DatabaseInternal vertexDatabase,
      final RID vertex, final Vertex.DIRECTION direction, final String[] edgeTypes, final HeldElsewhere visitor) {
    for (final EdgeHolder holder : edgeHoldersInto(source, vertexDatabase, vertex)) {
      final DatabaseInternal database = holder.database();
      final String[] types = LinkedVertex.typesOf(database, edgeTypes);
      if (types == null)
        continue;
      final Involved held = DatabaseLinks.readAsCaller(source, database,
          () -> involved(context, ofLinkedDatabase(database), database, direction, types));
      if (held == null)
        continue;
      final RID target = new RID(RID.linkedBucketId(holder.linkToVertex(), RID.localBucketOf(vertex.getBucketId())), vertex.getPosition());
      for (final Snapshot snapshot : held.snapshots)
        visitor.visit(holder, snapshot, target);
    }
  }

  /** Asked per row: the links are read once per query for each linked database. */
  private synchronized List<EdgeHolder> edgeHoldersInto(final DatabaseInternal source, final DatabaseInternal vertexDatabase, final RID vertex) {
    if (edgeHolders == null)
      edgeHolders = new HashMap<>();
    return edgeHolders.computeIfAbsent(RID.linkOf(vertex.getBucketId()), link -> DatabaseLinks.edgeHoldersInto(source, vertexDatabase));
  }

  private synchronized IncomingEdgeLookup ofLinkedDatabase(final Database database) {
    if (linkedDatabases == null)
      linkedDatabases = new HashMap<>();
    return linkedDatabases.computeIfAbsent(database.getDatabasePath(), path -> new IncomingEdgeLookup(unchecked));
  }

  private static Iterator<Edge> getEdges(final Involved involved, final Vertex vertex, final Vertex.DIRECTION direction,
      final String[] edgeTypes) {
    if (involved == null)
      return vertex.getEdges(direction, edgeTypes).iterator();

    final MultiIterator<Edge> result = new MultiIterator<>();
    if (direction == Vertex.DIRECTION.BOTH)
      result.addIterator(vertex.getEdges(Vertex.DIRECTION.OUT, edgeTypes).iterator());
    if (hasStoredIncoming(vertex, involved))
      result.addIterator(new StoredIncomingEdges(vertex.getEdges(Vertex.DIRECTION.IN, edgeTypes).iterator(), involved.schema));
    for (final Snapshot snapshot : involved.snapshots)
      result.addIterator(snapshot.edgesInto(vertex.getIdentity()));
    return result;
  }

  /**
   * The vertices adjacent to {@code vertex} in {@code direction} over {@code edgeTypes}, as
   * {@link Vertex#getVertices(Vertex.DIRECTION, String...)} answers them, completed with the sources of the incoming
   * edges of the unidirectional types among them.
   */
  public static Iterator<Vertex> getVertices(final CommandContext context, final Vertex vertex,
      final Vertex.DIRECTION direction, final String... edgeTypes) {
    if (vertex instanceof LinkedVertex linked)
      return new FarEnds(getEdgesOfLinked(context, linked, direction, edgeTypes), linked.getIdentity());
    final Involved involved = involved(context, vertex, direction, edgeTypes);
    if (involved == null)
      return vertex.getVertices(direction, edgeTypes).iterator();

    final MultiIterator<Vertex> result = new MultiIterator<>();
    if (direction == Vertex.DIRECTION.BOTH)
      result.addIterator(vertex.getVertices(Vertex.DIRECTION.OUT, edgeTypes).iterator());
    addIncomingVertices(result, vertex, edgeTypes, involved);
    return result;
  }

  /**
   * The incoming half of {@link #getVertices}: what it answers besides the stored outgoing list of an undirected hop, which the caller
   * reads itself. A walk that wants to ask, entry by entry, whether the edge an adjacency entry names still has its record cannot do it
   * on vertices the stored list answered (they carry no edge RID); it reads that list by its entries and takes the rest from here
   * (issue #10463). Nothing for {@link Vertex.DIRECTION#OUT}, and what the vertex API answers for the incoming side when no
   * unidirectional type is involved.
   */
  public static Iterator<Vertex> getIncomingVertices(final CommandContext context, final Vertex vertex,
      final Vertex.DIRECTION direction, final String... edgeTypes) {
    if (direction == Vertex.DIRECTION.OUT)
      return Collections.emptyIterator();
    if (vertex instanceof LinkedVertex linked)
      return new SourceVertices(getEdgesOfLinked(context, linked, Vertex.DIRECTION.IN, edgeTypes));
    final Involved involved = involved(context, vertex, direction, edgeTypes);
    if (involved == null)
      return vertex.getVertices(Vertex.DIRECTION.IN, edgeTypes).iterator();

    final MultiIterator<Vertex> result = new MultiIterator<>();
    addIncomingVertices(result, vertex, edgeTypes, involved);
    return result;
  }

  /**
   * Whether the incoming list of {@code vertex} can hold edges of the walked types: of a bidirectional one, or of a type of a linked database
   * (issue #15819), which the schema can lack or have as a unidirectional one.
   */
  private static boolean hasStoredIncoming(final Vertex vertex, final Involved involved) {
    return involved.closure.anyBidirectional || DatabaseLinks.hasLinks(vertex.getDatabase());
  }

  private static void addIncomingVertices(final MultiIterator<Vertex> result, final Vertex vertex, final String[] edgeTypes,
      final Involved involved) {
    if (hasStoredIncoming(vertex, involved))
      result.addIterator(new SourceVertices(
          new StoredIncomingEdges(vertex.getEdges(Vertex.DIRECTION.IN, edgeTypes).iterator(), involved.schema)));
    for (final Snapshot snapshot : involved.snapshots)
      result.addIterator(snapshot.sourcesOf(vertex.getIdentity()));
  }

  /**
   * The number of edges {@link #getEdges} answers.
   */
  public static long countEdges(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    if (vertex instanceof LinkedVertex linked)
      return countEdgesOfLinked(context, linked, direction, false, edgeTypes);
    return countEdges(involved(context, vertex, direction, edgeTypes), vertex, direction, edgeTypes);
  }

  private static long countEdges(final Involved involved, final Vertex vertex, final Vertex.DIRECTION direction, final String[] edgeTypes) {
    if (involved == null)
      return vertex.countEdges(direction, edgeTypes);

    long count = direction == Vertex.DIRECTION.BOTH ? vertex.countEdges(Vertex.DIRECTION.OUT, edgeTypes) : 0L;
    if (hasStoredIncoming(vertex, involved))
      for (final Iterator<Edge> it = new StoredIncomingEdges(vertex.getEdges(Vertex.DIRECTION.IN, edgeTypes).iterator(),
          involved.schema); it.hasNext(); it.next())
        ++count;
    for (final Snapshot snapshot : involved.snapshots)
      count += snapshot.count(vertex.getIdentity(), false);
    return count;
  }

  /**
   * The edges a relationship pattern matches from {@code vertex}: {@link #countEdges}, except that under
   * {@link Vertex.DIRECTION#BOTH} a self loop is counted once. It sits in the outgoing and in the incoming list of its
   * vertex, so the vertex API counts it twice, as a graph degree does; an undirected pattern {@code (n)-[:T]-(m)}
   * matches the relationship once, as the row pipeline, Neo4j and the openCypher TCK do (issues #8750, #9540). The
   * self loops are told apart on the far end the incoming entries carry, so no record is loaded for it.
   */
  public static long countPatternEdges(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    if (direction != Vertex.DIRECTION.BOTH)
      return countEdges(context, vertex, direction, edgeTypes);
    if (vertex instanceof LinkedVertex linked)
      return countEdgesOfLinked(context, linked, direction, true, edgeTypes);
    return countPatternEdges(involved(context, vertex, direction, edgeTypes), vertex, edgeTypes);
  }

  private static long countPatternEdges(final Involved involved, final Vertex vertex, final String[] edgeTypes) {
    if (involved == null)
      return countUndirectedEdges(vertex, edgeTypes);

    final RID identity = vertex.getIdentity();
    long count = vertex.countEdges(Vertex.DIRECTION.OUT, edgeTypes);
    if (hasStoredIncoming(vertex, involved)) {
      // THE SELF LOOPS ARE TOLD APART ON THE FAR END THE LIST ENTRY CARRIES: NO EDGE RECORD IS LOADED FOR IT, AND A GHOST
      // ENTRY DOES NOT FAIL THE COUNT
      final Iterator<Edge> stored = vertex instanceof VertexInternal internal ?
          ((DatabaseInternal) vertex.getDatabase()).getGraphEngine().getEdgesKnowingEndpoints(internal, Vertex.DIRECTION.IN, edgeTypes) :
          vertex.getEdges(Vertex.DIRECTION.IN, edgeTypes).iterator();
      for (final Iterator<Edge> it = new StoredIncomingEdges(stored, involved.schema); it.hasNext(); )
        if (!identity.equals(it.next().getOut()))
          ++count;
    }
    // A SELF LOOP OF A UNIDIRECTIONAL TYPE IS IN THE OUTGOING LIST, COUNTED ABOVE: THE SCAN ANSWERS THE OTHER EDGES ONLY
    for (final Snapshot snapshot : involved.snapshots)
      count += snapshot.count(identity, true);
    return count;
  }

  /**
   * The entries of the lists, as for a vertex of this database: no edge is loaded to be counted. Only the ones the open transaction changed
   * need the edges.
   *
   * @param selfLoopOnce under {@link Vertex.DIRECTION#BOTH}, counts a self loop once although it is in both lists
   */
  private static long countEdgesOfLinked(final CommandContext context, final LinkedVertex vertex, final Vertex.DIRECTION direction,
      final boolean selfLoopOnce, final String... edgeTypes) {
    if (direction == Vertex.DIRECTION.OUT)
      return vertex.countEdges(direction, edgeTypes);
    final RID identity = vertex.getIdentity();
    final IncomingEdgeLookup lookup = context != null ? context.getIncomingEdgeLookup() : null;
    if (lookup != null && !vertex.hasPending(direction)) {
      final String[] types = vertex.typesOfTheTarget(direction, edgeTypes);
      final long[] total = new long[1];
      if (types != null)
        total[0] = vertex.count(origin -> {
          final Involved held = involved(context, lookup.ofLinkedDatabase(origin.getDatabase()), origin.getDatabase(), direction, types);
          return selfLoopOnce ? countPatternEdges(held, origin, types) : countEdges(held, origin, direction, types);
        });
      final Involved involved = involved(context, lookup, vertex.getDatabase(), direction, edgeTypes);
      if (involved != null)
        for (final Snapshot snapshot : involved.snapshots)
          total[0] += snapshot.count(identity, false);
      final DatabaseInternal source = (DatabaseInternal) vertex.getDatabase();
      lookup.visitHeldElsewhere(context, source, vertex.getLinkedDatabase(), identity, direction, edgeTypes, (holder, snapshot, target) ->
          total[0] += DatabaseLinks.readAsCaller(source, holder.database(), () -> snapshot.count(target, false)));
      return total[0];
    }

    long count = direction == Vertex.DIRECTION.BOTH ? vertex.countEdges(Vertex.DIRECTION.OUT, edgeTypes) : 0L;
    for (final Iterator<Edge> it = getEdgesOfLinked(context, vertex, Vertex.DIRECTION.IN, edgeTypes); it.hasNext(); )
      if (!identity.equals(it.next().getOut()) || !selfLoopOnce)
        ++count;
    return count;
  }

  /**
   * {@link Vertex#countEdges} in both directions, a self loop counted once. Every vertex the engine hands a query is a
   * {@link VertexInternal}, answered off its edge lists in one walk each; another implementation of the interface is
   * answered through the API alone, its self loops told apart on the identities of its outgoing neighbors (no
   * neighbor record is loaded).
   */
  private static long countUndirectedEdges(final Vertex vertex, final String[] edgeTypes) {
    if (vertex instanceof VertexInternal internal)
      return ((DatabaseInternal) vertex.getDatabase()).getGraphEngine().countUndirectedEdges(internal, edgeTypes);

    final RID identity = vertex.getIdentity();
    long selfLoops = 0;
    for (final RID neighbor : vertex.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, edgeTypes))
      if (identity.equals(neighbor))
        ++selfLoops;
    return vertex.countEdges(Vertex.DIRECTION.BOTH, edgeTypes) - selfLoops;
  }

  /**
   * {@link #getEdgesConnectedTo(VertexInternal, Vertex.DIRECTION, RID, String...)} for a vertex that may be of a linked database (issue
   * #15819): every edge is in the outgoing list of its source, whichever database that is in.
   */
  public static Iterator<Edge> getEdgesConnecting(final Vertex vertex, final Vertex.DIRECTION direction, final RID target,
      final String... edgeTypes) {
    if (vertex instanceof VertexInternal internal)
      return getEdgesConnectedTo(internal, direction, target, edgeTypes);
    final List<Edge> connecting = new ArrayList<>();
    if (direction != Vertex.DIRECTION.IN)
      addEdgesInto(vertex, target, edgeTypes, connecting);
    if (direction != Vertex.DIRECTION.OUT && (direction == Vertex.DIRECTION.IN || !target.equals(vertex.getIdentity())))
      addEdgesInto((Vertex) vertex.getDatabase().lookupByRID(target, true), vertex.getIdentity(), edgeTypes, connecting);
    return connecting.iterator();
  }

  private static void addEdgesInto(final Vertex from, final RID to, final String[] edgeTypes, final List<Edge> into) {
    for (final Edge edge : from.getEdges(Vertex.DIRECTION.OUT, edgeTypes))
      if (to.equals(edge.getIn()))
        into.add(edge);
  }

  /**
   * The edges joining {@code vertex} to {@code target} in {@code direction} over {@code edgeTypes}, found from the end
   * that stores each of them: an incoming edge of {@code vertex} is an outgoing one of {@code target}, and the outgoing
   * side is written for every edge type. Complete for unidirectional types without the scan, and filtered on the
   * neighbour pointer the edge lists hold, so no edge that does not reach the other end is loaded. A self-loop is
   * answered once.
   */
  public static Iterator<Edge> getEdgesConnectedTo(final VertexInternal vertex, final Vertex.DIRECTION direction,
      final RID target, final String... edgeTypes) {
    final DatabaseInternal database = (DatabaseInternal) vertex.getDatabase();
    final GraphEngine graphEngine = database.getGraphEngine();
    if (direction == Vertex.DIRECTION.OUT)
      return graphEngine.getEdgesConnectedTo(vertex, Vertex.DIRECTION.OUT, target, edgeTypes);

    Iterator<Edge> incoming;
    try {
      if (database.lookupByRID(target, true) instanceof VertexInternal targetVertex)
        incoming = graphEngine.getEdgesConnectedTo(targetVertex, Vertex.DIRECTION.OUT, vertex.getIdentity(), edgeTypes);
      else {
        // A VERTEX OF A LINKED DATABASE (ISSUE #15819): ONE THAT LINKS BACK TO THIS DATABASE CAN HAVE AN EDGE INTO THE VERTEX
        final List<Edge> connected = new ArrayList<>();
        addEdgesInto((Vertex) database.lookupByRID(target, true), vertex.getIdentity(), edgeTypes, connected);
        incoming = connected.iterator();
      }
    } catch (final RecordNotFoundException e) {
      // THE OTHER END WAS DELETED: NO EDGE OF IT CAN REACH THIS VERTEX
      incoming = Collections.emptyIterator();
    }
    if (direction == Vertex.DIRECTION.IN || vertex.getIdentity().equals(target))
      return incoming;

    final MultiIterator<Edge> both = new MultiIterator<>();
    both.addIterator(graphEngine.getEdgesConnectedTo(vertex, Vertex.DIRECTION.OUT, target, edgeTypes));
    both.addIterator(incoming);
    return both;
  }

  /**
   * The edges of the unidirectional types that end in {@code target}, for the delete of that vertex (issue #8676): the
   * target holds no trace of them, so they are found here, as the edges of the incoming side a query reads. The
   * result is a list, since the caller deletes the edges while it walks it.
   * <p>
   * The deletes of a transaction share one scan per type, kept with the transaction's {@link UnidirectionalEdgeChanges}
   * (the edges the transaction deletes or creates in between are overlaid) and dropped when it ends, so deleting N
   * vertices in one transaction costs one scan rather than N. A type too large to index in heap, or a delete with no
   * transaction, is answered by a scan of its own for this vertex alone: slower, but on no heap.
   * <p>
   * The buckets are read whatever the caller may read, as the vertex's own edge lists are walked to delete it: the
   * edges go as a consequence of the vertex and are never returned. A caller that uses the answer as an existence test
   * (the Cypher {@code DELETE} of a vertex still connected) reveals that such an edge exists to a user who may delete the
   * vertex but not read its edge bucket; that is the vertex's own edge lists' behaviour too. An edge another transaction creates into the vertex after this transaction's scan
   * is not seen either, as the target holds no trace of it to conflict on.
   * <p>
   * As in the queries, a lightweight edge is looked for on a type that DECLARES itself lightweight: the deprecated
   * {@code newLightEdge()} on a regular type is not scanned for, as that would walk every vertex for every such type.
   * <p>
   * A type with no edge record is skipped without a scan; a lightweight type has none, and is scanned through the
   * outgoing lists of every vertex, which is the price of finding an edge stored only on its source.
   */
  public static List<Edge> getIncomingUnidirectionalEdges(final DatabaseInternal database, final RID target) {
    final Schema schema = database.getSchema();
    if (!schema.hasUnidirectionalEdgeTypes())
      return Collections.emptyList();

    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      // BEFORE THE SCAN, AND BEFORE TYPES WITH NO EDGE YET ARE LEFT OUT: AN EDGE COMMITTED FROM HERE ON IS ONE THE DELETE DOES
      // NOT SEE, AND ITS COMMIT MUST FAIL (ISSUE #8986)
      tx.noteUnidirectionalEdgeScan(target.getBucketId());

    final List<String> types = new ArrayList<>(2);
    for (final String name : cachedClosure(schema, null).unidirectional)
      if (schema.getType(name) instanceof EdgeType edgeType && (edgeType.isLightweight() || database.countType(name, false) > 0))
        types.add(name);
    if (types.isEmpty())
      return Collections.emptyList();

    final String[] names = types.toArray(new String[0]);
    // A FILTERED VIEW NEVER POPULATES NOR READS THE TRANSACTION'S DELETE LOOKUP: THE SNAPSHOTS IT HOLDS ARE REUSED BY WHATEVER VIEW
    // ASKS NEXT, AND A STORED-GRAPH CHECK READING A RESTRICTED USER'S SNAPSHOT WOULD MISS THE VERY EDGE IT LOOKS FOR
    if (SecurityHelper.hasFineGrainedReadRules(database))
      return Snapshot.scanEdgesInto(database, names, target);
    final UnidirectionalEdgeChanges changes = tx != null ? tx.getUnidirectionalEdgeChanges() : null;
    if (changes != null && !changes.isDeleteLookupTooLarge()) {
      try {
        final List<Edge> result = new ArrayList<>();
        for (final Snapshot snapshot : changes.getDeleteLookup().snapshots(database, names, null))
          for (final Iterator<Edge> it = snapshot.edgesInto(target); it.hasNext(); )
            result.add(it.next());
        return result;
      } catch (final HeapLimitExceededException e) {
        // ONLY THE ELEMENT CAP RAISES IT HERE: THE SNAPSHOTS ARE BUILT WITHOUT A COMMAND CONTEXT, SO NOTHING IS CHARGED TO THE QUERY
        // HEAP BUDGET AND ITS WHOLE-BUDGET REFUSAL, ALSO A HeapLimitExceededException SINCE #10160, CANNOT REACH THIS CATCH.
        // THE TYPE IS TOO LARGE TO INDEX IN HEAP: SCANNED FOR THIS VERTEX ALONE BELOW, AND FOR THE NEXT ONES OF THE TRANSACTION
        // WITHOUT TRYING TO INDEX AGAIN. SAID ONCE AT WARNING, AS EVERY DELETE PAYS FOR A FULL SCAN OF THE TYPES
        changes.markDeleteLookupTooLarge();
        LogManager.instance().log(IncomingEdgeLookup.class, FALLBACK_WARNED.compareAndSet(false, true) ? Level.WARNING : Level.FINE,
            "Cannot index the unidirectional edge types in heap to delete vertex %s in database '%s', scanning them for it alone "
                + "(every vertex delete pays a full scan of them; raise %s to index them): %s", target, database.getName(),
            GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey(), e.getMessage());
      }
    }
    return Snapshot.scanEdgesInto(database, names, target);
  }

  /**
   * Whether {@link #getEdges}, {@link #getVertices} and {@link #countEdges} answer differently from the vertex API for
   * this walk, i.e. whether it reaches the incoming side of a unidirectional edge type within a query. Cheap: the scan
   * is not built by asking.
   */
  public static boolean isNeeded(final CommandContext context, final Database database, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    if (direction == Vertex.DIRECTION.OUT || context == null)
      return false;
    final IncomingEdgeLookup lookup = context.getIncomingEdgeLookup();
    if (lookup == null)
      return false;
    final Schema schema = database.getSchema();
    if (DatabaseLinks.hasLinks(schema))
      // THE VERTEX MAY BE ONE OF A LINKED DATABASE, WHICH HAS OTHER TYPES (ISSUE #15819)
      return true;
    if (!schema.hasUnidirectionalEdgeTypes())
      return false;
    lookup.refreshMemos(schema);
    return lookup.closureOf(schema, edgeTypes).unidirectional.length > 0;
  }

  /**
   * Whether walking {@code direction} over {@code edgeTypes} (all when empty) reaches edges no vertex stores on its
   * incoming side, i.e. whether a walk from the target end needs this lookup to be complete. Planners use it to prefer
   * the source end of such a hop.
   */
  public static boolean isIncomingSideMissing(final Schema schema, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    return direction != Vertex.DIRECTION.OUT && isAnyUnidirectional(schema, edgeTypes);
  }

  /**
   * Whether any of {@code edgeTypes} (all when empty), or one of their subtypes, is declared unidirectional. Always so in a database with
   * links: a pattern can go on in a linked database, over the types of that one, and the vertices of this one do not lead back from there
   * (issue #15819).
   */
  public static boolean isAnyUnidirectional(final Schema schema, final String... edgeTypes) {
    return DatabaseLinks.hasLinks(schema) || isAnyDeclaredUnidirectional(schema, edgeTypes);
  }

  /** {@link #isAnyUnidirectional} by the declaration of the types alone, whether the database has links or not. */
  public static boolean isAnyDeclaredUnidirectional(final Schema schema, final String... edgeTypes) {
    return schema.hasUnidirectionalEdgeTypes() && cachedClosure(schema, edgeTypes).unidirectional.length > 0;
  }

  /**
   * The edge types declared unidirectional among {@code edgeTypes} (all when empty) and their subtypes, sorted; empty
   * when there is none. A caller that builds the adjacency of a whole vertex set reads them to answer their incoming
   * side from the outgoing lists of that same set, with no scan (issue #8629). The array is shared: do not modify it.
   */
  static String[] getUnidirectionalTypes(final Schema schema, final String... edgeTypes) {
    return schema.hasUnidirectionalEdgeTypes() ? cachedClosure(schema, edgeTypes).unidirectional : Closure.NONE.unidirectional;
  }

  /**
   * Runs {@code walk} as the evaluation of a pattern (on the calling thread: the SQL MATCH traversers and Cypher's
   * shortestPath() run the SQL graph functions there, never on a parallel worker): the SQL graph functions it calls ({@code in()}, {@code inE()},
   * {@code both()}, {@code bothE()}, {@code shortestPath()}) answer the incoming side of the unidirectional types.
   * Called on their own, those functions read what the vertices store, as the vertex API does - embedded, remote and
   * through Gremlin alike: a SQL {@code MATCH} or a Cypher pattern asks which edges end in a vertex, a function call
   * asks what the vertex holds. Only the hops of a {@code MATCH} are pattern walks: an {@code in()} written inside a
   * {@code where:} or {@code while:} condition is an expression, and answers as the function does anywhere else. A
   * {@code GraphTraversalProvider} (an analytical view) only accelerates them: its reverse index holds the incoming
   * side, so a function called on its own does not use it for that side and answers the same rows with and without a
   * view (issue #8939), while a pattern walk answers the incoming side either way.
   * <p>
   * The rule is the move functions' and {@code shortestPath()}'s, which name a hop of a vertex. A graph algorithm, a
   * path-finding function ({@code dijkstra()}, {@code astar()}, {@code bellmanFord()}, {@code cchShortestPath()},
   * {@code duanSSSP()}) and the {@code algo.*}, {@code path.*}, {@code node.*} and {@code refactor.*} procedures ask about
   * the graph, as an analytical view answers them, and always answer the incoming side (issue #8629).
   */
  public static <T> T walkingPattern(final Supplier<T> walk) {
    final int[] depth = PATTERN_WALKS.get();
    ++depth[0];
    try {
      return walk.get();
    } finally {
      --depth[0];
    }
  }

  /** Whether the thread is evaluating a pattern (see {@link #walkingPattern}). */
  public static boolean isWalkingPattern() {
    return PATTERN_WALKS.get()[0] > 0;
  }

  /** The per-vertex scans of a delete since the JVM started. */
  static long getFallbackScans() {
    return FALLBACK_SCANS.get();
  }

  /** The scans taken since the JVM started. */
  static long getScansTaken() {
    return SCANS_TAKEN.get();
  }

  private static Involved involved(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String[] edgeTypes) {
    if (direction == Vertex.DIRECTION.OUT || context == null)
      return null;
    final IncomingEdgeLookup lookup = context.getIncomingEdgeLookup();
    return lookup == null ? null : involved(context, lookup, vertex.getDatabase(), direction, edgeTypes);
  }

  private static Involved involved(final CommandContext context, final IncomingEdgeLookup lookup, final Database database,
      final Vertex.DIRECTION direction, final String[] edgeTypes) {
    if (direction == Vertex.DIRECTION.OUT)
      return null;
    final Schema schema = database.getSchema();
    if (!schema.hasUnidirectionalEdgeTypes())
      return null;
    lookup.refreshMemos(schema);

    final Closure closure = lookup.closureOf(schema, edgeTypes);
    if (closure.unidirectional.length == 0)
      return null;

    return new Involved(schema, closure, lookup.snapshots((DatabaseInternal) database, closure.unidirectional, context));
  }

  private void refreshMemos(final Schema schema) {
    final LocalSchema embedded = schema.getEmbedded();
    final long serial = embedded != null ? embedded.getTypesChangeSerial() : -1L;
    if (serial != memoizedAt || serial < 0) {
      untypedClosure = null;
      lastClosure = null;
      memoizedAt = serial;
    }
  }

  private Closure closureOf(final Schema schema, final String[] edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0) {
      Closure closure = untypedClosure;
      if (closure == null) {
        closure = closure(schema, null);
        untypedClosure = closure;
      }
      return closure;
    }
    final ClosureEntry last = lastClosure;
    if (last != null && Arrays.equals(last.edgeTypes, edgeTypes))
      return last.closure;
    final Closure closure = closure(schema, edgeTypes);
    lastClosure = new ClosureEntry(edgeTypes.clone(), closure);
    return closure;
  }

  /**
   * The scans of {@code unidirectionalTypes}, taking the ones this query has not taken yet, or took in a transaction
   * that has ended since (see {@link UnidirectionalEdgeChanges}). The common case - every scan present and current -
   * reads a concurrent map and takes no lock; the missing ones are taken under the lock, so parallel workers wait for
   * one scan rather than repeat it - a worker that needs a scan already taken also waits while another type is being
   * scanned, which is the price of never scanning a type twice.
   */
  private Snapshot[] snapshots(final DatabaseInternal database, final String[] unidirectionalTypes,
      final CommandContext context) {
    final TransactionContext tx = database.getTransactionIfExists();
    final UnidirectionalEdgeChanges changes = tx != null ? tx.getUnidirectionalEdgeChangesIfAny() : null;
    final Snapshot[] result = new Snapshot[unidirectionalTypes.length];
    Map<String, Snapshot> map = snapshots;
    if (map != null) {
      boolean allCurrent = true;
      for (int i = 0; i < unidirectionalTypes.length && allCurrent; i++) {
        final Snapshot snapshot = map.get(unidirectionalTypes[i]);
        if (snapshot == null || snapshot.isStale(changes, tx))
          allCurrent = false;
        else
          result[i] = snapshot;
      }
      if (allCurrent)
        return result;
    }

    synchronized (this) {
      map = snapshots;
      if (map == null) {
        map = new ConcurrentHashMap<>();
        snapshots = map;
      }
      final List<String> missing = new ArrayList<>(unidirectionalTypes.length);
      for (final String typeName : unidirectionalTypes) {
        final Snapshot snapshot = map.get(typeName);
        if (snapshot == null || snapshot.isStale(changes, tx))
          missing.add(typeName);
      }
      if (!missing.isEmpty()) {
        final UnidirectionalEdgeChanges builtBy = tx != null ? tx.getUnidirectionalEdgeChanges() : null;
        if (builtBy != null)
          builtBy.scanTaken();
        for (final Snapshot snapshot : Snapshot.build(database, missing, builtBy, context, unchecked)) {
          final Snapshot previous = map.put(snapshot.typeName, snapshot);
          if (previous != null)
            previous.limit.release();
        }
      }
      for (int i = 0; i < unidirectionalTypes.length; i++)
        result[i] = map.get(unidirectionalTypes[i]);
    }
    return result;
  }

  /**
   * The unidirectional edge types a walk over {@code edgeTypes} reaches (sorted, so equal sets share a snapshot), and
   * whether it also reaches a bidirectional one. A type reaches its subtypes, as the vertex API walks them
   * polymorphically; no type means every edge type.
   */
  private static Closure closure(final Schema schema, final String[] edgeTypes) {
    final List<String> unidirectional = new ArrayList<>(2);
    boolean anyBidirectional = false;
    if (edgeTypes == null || edgeTypes.length == 0) {
      for (final DocumentType type : schema.getTypes())
        if (type instanceof EdgeType edgeType) {
          if (edgeType.isBidirectional())
            anyBidirectional = true;
          else
            unidirectional.add(type.getName());
        }
    } else {
      final Set<String> visited = new HashSet<>();
      for (final String name : edgeTypes) {
        if (name == null)
          continue;
        final DocumentType type = schema.getTypeOrNull(name);
        if (type instanceof EdgeType)
          anyBidirectional |= collect(type, visited, unidirectional);
      }
    }

    if (unidirectional.isEmpty())
      return anyBidirectional ? Closure.BIDIRECTIONAL_ONLY : Closure.NONE;
    final String[] sorted = unidirectional.toArray(new String[0]);
    Arrays.sort(sorted);
    return new Closure(sorted, anyBidirectional);
  }

  private static boolean collect(final DocumentType type, final Set<String> visited, final List<String> unidirectional) {
    if (!visited.add(type.getName()))
      return false;
    boolean anyBidirectional = false;
    if (type instanceof EdgeType edgeType && !edgeType.isBidirectional())
      unidirectional.add(type.getName());
    else
      anyBidirectional = true;
    for (final DocumentType subType : type.getSubTypes())
      anyBidirectional |= collect(subType, visited, unidirectional);
    return anyBidirectional;
  }

  private record Closure(String[] unidirectional, boolean anyBidirectional) {
    static final Closure NONE               = new Closure(new String[0], false);
    static final Closure BIDIRECTIONAL_ONLY = new Closure(new String[0], true);
  }

  private record ClosureEntry(String[] edgeTypes, Closure closure) {
  }

  // THE SCHEMA IS HELD WEAKLY: A POOLED THREAD MUST NOT KEEP A CLOSED DATABASE REACHABLE
  private record CachedClosure(WeakReference<LocalSchema> schema, long serial, String[] edgeTypes, Closure closure) {
  }

  /**
   * {@link #closure} memoized per thread for the static checks, which steps call per row: kept while the schema, its
   * types and the requested types stay the same, so a row costs a comparison rather than a walk of the types.
   */
  private static Closure cachedClosure(final Schema schema, final String[] edgeTypes) {
    final LocalSchema embedded = schema.getEmbedded();
    if (embedded == null)
      return closure(schema, edgeTypes);
    final long serial = embedded.getTypesChangeSerial();
    final CachedClosure last = LAST_STATIC_CLOSURE.get();
    if (last != null && last.schema.get() == embedded && last.serial == serial && Arrays.equals(last.edgeTypes, edgeTypes))
      return last.closure;
    final Closure closure = closure(schema, edgeTypes);
    LAST_STATIC_CLOSURE.set(
        new CachedClosure(new WeakReference<>(embedded), serial, edgeTypes == null ? null : edgeTypes.clone(), closure));
    return closure;
  }

  private record Involved(Schema schema, Closure closure, Snapshot[] snapshots) {
  }

  /**
   * The edges of one unidirectional type, sorted by target: six parallel primitive arrays, the endpoints and the edge
   * as bucket/position pairs, so the scan holds no object per edge. A lightweight edge has no record, and is kept as its
   * type's bucket with {@link #LIGHTWEIGHT_POSITION}. The arrays are the builder's own, sorted in place and kept with
   * their growth slack (charged to the query as held), so building one never holds a second copy.
   */
  private static final class Snapshot {
    private final String                    typeName;
    // THE CHANGES OF THE TRANSACTION THE SCAN WAS TAKEN IN, AND HOW FAR THEY WENT THEN: LATER ONES ARE OVERLAID
    private final UnidirectionalEdgeChanges builtBy;
    private final long                      builtAt;
    private final long                      builtIn;
    private final long                      builtOverflow;
    private final OperationHeapLimit        limit;
    private final DatabaseInternal          database;
    private final int                       size;
    private final int[]                     targetBuckets;
    private final long[]                    targetPositions;
    private final int[]                     sourceBuckets;
    private final long[]                    sourcePositions;
    private final int[]                     edgeBuckets;
    private final long[]                    edgePositions;
    // THE MARK OF THE WALK THIS SCAN IS, FOR THE RECORDS IT HANDS OUT FROM ITS ENTRIES (ISSUE #11713)
    private final char                      walkMark;

    private Snapshot(final String typeName, final UnidirectionalEdgeChanges builtBy, final DatabaseInternal database,
        final Builder builder, final char walkMark) {
      builder.sortByTarget();
      this.typeName = typeName;
      this.builtBy = builtBy;
      this.builtAt = builtBy != null ? builtBy.getSequence() : 0L;
      this.builtIn = builtBy != null ? builtBy.getTransaction() : 0L;
      this.builtOverflow = builtBy != null ? builtBy.getOverflows() : 0L;
      this.database = database;
      this.limit = builder.limit;
      this.size = builder.size;
      this.targetBuckets = builder.targetBuckets;
      this.targetPositions = builder.targetPositions;
      this.sourceBuckets = builder.sourceBuckets;
      this.sourcePositions = builder.sourcePositions;
      this.edgeBuckets = builder.edgeBuckets;
      this.edgePositions = builder.edgePositions;
      this.walkMark = walkMark;
    }

    static List<Snapshot> build(final DatabaseInternal database, final List<String> typeNames,
        final UnidirectionalEdgeChanges builtBy, final CommandContext context, final boolean unchecked) {
      SCANS_TAKEN.addAndGet(typeNames.size());
      final Schema schema = database.getSchema();
      final Map<String, Builder> builders = new HashMap<>();
      final List<Builder> lightweight = new ArrayList<>();
      // BEFORE THE SCANS: EVERY REFERENCE THEY READ IS READ AFTER IT (ISSUE #11713)
      final char walkMark = database.graphWalkMark();
      try {
        return build(database, typeNames, builtBy, context, schema, builders, lightweight, unchecked, walkMark);
      } catch (final RuntimeException | Error e) {
        // A SCAN THAT FAILED (THE HEAP CAP, AN UNREADABLE RECORD) GIVES BACK WHAT ITS BUILDERS CHARGED AT ONCE
        for (final Builder builder : builders.values())
          builder.limit.release();
        throw e;
      }
    }

    private static List<Snapshot> build(final DatabaseInternal database, final List<String> typeNames,
        final UnidirectionalEdgeChanges builtBy, final CommandContext context, final Schema schema,
        final Map<String, Builder> builders, final List<Builder> lightweight, final boolean unchecked, final char walkMark) {
      final WorkGuard guard = WorkGuard.forCommandDeadline(context);
      for (final String typeName : typeNames) {
        final Builder builder = new Builder(OperationHeapLimit.of(context, "edges",
            "incoming-edge lookup over the unidirectional edge type " + typeName));
        builders.put(typeName, builder);

        // OWN BUCKETS ONLY: THE SUBTYPES ARE IN THE SET ON THEIR OWN. A BUCKET THE CALLER CANNOT READ IS LEFT OUT, AS IN THE
        // LIGHTWEIGHT WALK BELOW
        for (final Bucket bucket : schema.getType(typeName).getBuckets(false))
          if (isReadable(database, bucket, unchecked))
            scan(database, bucket, guard, record -> {
              final Edge edge = record.asEdge();
              builder.add(edge.getIn(), edge.getOut(), edge.getIdentity().getBucketId(), edge.getIdentity().getPosition());
              return true;
            });
        if (schema.getType(typeName) instanceof EdgeType edgeType && edgeType.isLightweight())
          lightweight.add(builder);
      }

      if (!lightweight.isEmpty())
        addLightweightEdges(database, builders, lightweight.size(), guard, unchecked);

      final List<Snapshot> result = new ArrayList<>(typeNames.size());
      for (final String typeName : typeNames) {
        final Builder builder = builders.get(typeName);
        // A query that pays for a scan says so: it is the cost a slow query over such a type is made of
        LogManager.instance().log(IncomingEdgeLookup.class, Level.FINE,
            "Scanned %d edges of the unidirectional edge type '%s' to answer its incoming side", builder.size, typeName);
        result.add(new Snapshot(typeName, builtBy, database, builder, walkMark));
      }
      return result;
    }

    /**
     * A lightweight edge lives only in the lists of its two vertices, and for a unidirectional type only in the
     * outgoing one: the vertices are walked for it, as {@code SELECT FROM} does for such a type (issue #7477), once for
     * all the lightweight types being scanned. A vertex bucket the caller cannot read is left out, like the edges it
     * holds.
     */
    private static void addLightweightEdges(final DatabaseInternal database, final Map<String, Builder> builders,
        final int lightweightTypes, final WorkGuard guard, final boolean unchecked) {
      final Schema schema = database.getSchema();
      final String[] names = new String[lightweightTypes];
      int n = 0;
      for (final Map.Entry<String, Builder> entry : builders.entrySet())
        if (schema.getType(entry.getKey()) instanceof EdgeType edgeType && edgeType.isLightweight())
          names[n++] = entry.getKey();

      for (final DocumentType type : schema.getTypes()) {
        if (type.getType() != Vertex.RECORD_TYPE)
          continue;
        for (final Bucket bucket : type.getBuckets(false)) {
          if (!isReadable(database, bucket, unchecked))
            continue;
          scan(database, bucket, guard, record -> {
            final Vertex vertex = record.asVertex();
            for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT, names)) {
              final RID identity = edge.getIdentity();
              // A RECORD-BACKED EDGE CAME FROM THE TYPE SCAN ALREADY; A TYPE NOT BEING SCANNED IS NOT ADDED
              if (identity.getPosition() >= 0)
                continue;
              final Builder builder = builders.get(edge.getTypeName());
              if (builder != null)
                builder.add(edge.getIn(), vertex.getIdentity(), identity.getBucketId(), LIGHTWEIGHT_POSITION);
            }
            return true;
          });
        }
      }
    }

    /** The edges of {@code typeNames} that end in {@code target}, found by scanning them with no index kept in heap. */
    static List<Edge> scanEdgesInto(final DatabaseInternal database, final String[] typeNames, final RID target) {
      FALLBACK_SCANS.incrementAndGet();
      final Schema schema = database.getSchema();
      final WorkGuard guard = WorkGuard.forCommandDeadline(null);
      final List<Edge> result = new ArrayList<>();
      final List<String> lightweight = new ArrayList<>();
      for (final String typeName : typeNames) {
        for (final Bucket bucket : schema.getType(typeName).getBuckets(false))
          if (isReadable(database, bucket, true))
            scan(database, bucket, guard, record -> {
              final Edge edge = record.asEdge();
              if (target.equals(edge.getIn()))
                result.add(edge);
              return true;
            });
        if (schema.getType(typeName) instanceof EdgeType edgeType && edgeType.isLightweight())
          lightweight.add(typeName);
      }
      if (lightweight.isEmpty())
        return result;

      final String[] names = lightweight.toArray(new String[0]);
      for (final DocumentType type : schema.getTypes()) {
        if (type.getType() != Vertex.RECORD_TYPE)
          continue;
        for (final Bucket bucket : type.getBuckets(false))
          if (isReadable(database, bucket, true))
            scan(database, bucket, guard, record -> {
              for (final Edge edge : record.asVertex().getEdges(Vertex.DIRECTION.OUT, names))
                if (edge.getIdentity().getPosition() < 0 && target.equals(edge.getIn()))
                  result.add(edge);
              return true;
            });
      }
      return result;
    }

    /**
     * Whether the transaction the scan was taken in ended since, so the changes it made after the scan are no longer
     * kept for the overlay. A scan read from another transaction's thread (a parallel worker) is read as taken. A scan
     * taken with no transaction on the thread has no changes to overlay, and is taken again once the thread has one:
     * other threads' writes never make it stale.
     */
    boolean isStale(final UnidirectionalEdgeChanges current, final TransactionContext tx) {
      if (builtBy == null)
        // TAKEN WITH NO TRANSACTION ON THE THREAD: ONLY THIS THREAD STARTING ONE (TO WRITE) CAN MAKE IT MISS AN EDGE
        return tx != null;
      return current == builtBy && (builtIn != builtBy.getTransaction() || builtOverflow != builtBy.getOverflows());
    }

    /** The changes to overlay: the current transaction's, when it is the one the scan was taken in and changed since. */
    private UnidirectionalEdgeChanges overlay() {
      if (builtBy == null || builtBy.getSequence() == builtAt)
        return null;
      final TransactionContext tx = database.getTransactionIfExists();
      return tx != null && tx.getUnidirectionalEdgeChangesIfAny() == builtBy ? builtBy : null;
    }

    /**
     * Scans a bucket, failing on the first record that cannot be read or indexed: the bucket scan logs such a record and
     * goes on, which here would leave a partial scan answering with no error - the heap cap included.
     */
    private static void scan(final DatabaseInternal database, final Bucket bucket, final WorkGuard guard,
        final RecordCallback callback) {
      final Throwable[] failure = new Throwable[1];
      final int[] records = new int[1];
      // THE SCAN IS PART OF THE QUERY: ITS DEADLINE (TIMEOUT, COMMAND TIMEOUT) APPLIES WHILE IT RUNS
      database.scanBucket(bucket.getName(), record -> {
        guard.checkPeriodically(++records[0]);
        return callback.onRecord(record);
      }, (rid, e) -> {
        failure[0] = e;
        return false;
      });
      if (failure[0] instanceof RuntimeException e)
        throw e;
      if (failure[0] != null)
        throw new DatabaseOperationException("Cannot scan bucket '" + bucket.getName() + "'", failure[0]);
    }

    /** The edges into {@code target}, less the ones it is the source of too when {@code skipSelfLoops}. */
    long count(final RID target, final boolean skipSelfLoops) {
      final UnidirectionalEdgeChanges changes = overlay();
      final boolean deletions = changes != null && changes.hasDeletions();
      final TwinOverlay twins = changes != null ? twinsOf(target, changes) : null;
      // COUNTED ON THE ARRAYS AND THE CHANGES ALONE: NO EDGE IS MATERIALIZED
      long count = 0;
      for (int i = firstIndex(target); i < size && isTarget(i, target); i++)
        if ((!skipSelfLoops || !isSource(i, target)) && !isDeletedSince(i, changes, deletions, twins))
          ++count;
      if (changes != null)
        for (final UnidirectionalEdgeChanges.Created created : changes.createdInto(typeName, target))
          // isLive FIRST: IT TAKES A DELETE OUT OF THE CREATED TWINS, SO EVERY CREATED ENTRY MUST BE ASKED, SELF-LOOP OR NOT
          if (isLive(created, changes, twins) && (!skipSelfLoops || !target.equals(created.edge().getOut())))
            ++count;
      return count;
    }

    Iterator<Edge> edgesInto(final RID target) {
      final UnidirectionalEdgeChanges changes = overlay();
      return changes == null ? storedEdgesInto(target) : edgesInto(target, changes);
    }

    Iterator<Vertex> sourcesOf(final RID target) {
      final UnidirectionalEdgeChanges changes = overlay();
      if (changes != null)
        return new SourceVertices(edgesInto(target, changes));

      final int from = firstIndex(target);
      if (from >= size || !isTarget(from, target))
        return Collections.emptyIterator();
      return new RangeIterator<>(from, target) {
        @Override
        Vertex get(final int i) {
          return (Vertex) database.lookupThroughGraph(database.newRID(sourceBuckets[i], sourcePositions[i]), walkMark);
        }
      };
    }

    /** The scanned edges into {@code target}, less the ones the transaction deleted since, plus the ones it created. */
    private Iterator<Edge> edgesInto(final RID target, final UnidirectionalEdgeChanges changes) {
      // STREAMED: THE SCANNED EDGES FIRST, A DELETED ONE TOLD BY THE IDENTITY THE ARRAYS HOLD, THEN THE CREATED ONES
      final boolean deletions = changes.hasDeletions();
      final TwinOverlay twins = twinsOf(target, changes);
      final Iterator<UnidirectionalEdgeChanges.Created> created = changes.createdInto(typeName, target).iterator();
      return new Iterator<>() {
        private int  index = firstIndex(target);
        private Edge next;

        @Override
        public boolean hasNext() {
          while (next == null) {
            if (index < size && isTarget(index, target)) {
              final int i = index++;
              if (!isDeletedSince(i, changes, deletions, twins))
                next = twins != null ? twins.numberScanned(edgeAt(i), i) : edgeAt(i);
            } else if (created.hasNext()) {
              final UnidirectionalEdgeChanges.Created entry = created.next();
              if (isLive(entry, changes, twins))
                next = twins != null ? twins.numberCreated(entry.edge()) : entry.edge();
            } else
              return false;
          }
          return true;
        }

        @Override
        public Edge next() {
          if (!hasNext())
            throw new NoSuchElementException();
          final Edge edge = next;
          next = null;
          return edge;
        }
      };
    }

    /**
     * Whether the scanned edge at {@code i} was deleted by the transaction since the scan. A record-backed edge is told by
     * its address; a lightweight one has none, and is deleted when one of the deletes of its triple falls on it (see
     * {@link TwinOverlay}).
     */
    private boolean isDeletedSince(final int i, final UnidirectionalEdgeChanges changes, final boolean deletions,
        final TwinOverlay twins) {
      if (edgePositions[i] == LIGHTWEIGHT_POSITION)
        return twins != null && twins.dropsScanned(i);
      return deletions && changes.isDeletedAfter(edgeIdentityAt(i), builtAt);
    }

    /**
     * Whether an edge the transaction created is still there: created after the scan and not deleted since. A lightweight
     * one is not told from its twins, so it asks {@code twins} and has to be asked once, in creation order.
     */
    private boolean isLive(final UnidirectionalEdgeChanges.Created created, final UnidirectionalEdgeChanges changes,
        final TwinOverlay twins) {
      if (created.sequence() <= builtAt)
        return false;
      final RID identity = created.edge().getIdentity();
      if (identity.getPosition() < 0)
        return twins == null || !twins.dropsCreated(identity);
      return !changes.isDeletedAfter(identity, created.sequence());
    }

    /** The identity of the edge at {@code i}, as the vertex API gives it, built from the arrays with no record load. */
    private RID edgeIdentityAt(final int i) {
      if (edgePositions[i] == LIGHTWEIGHT_POSITION)
        return new LightEdgeRID(database, edgeBuckets[i], database.newRID(sourceBuckets[i], sourcePositions[i]),
            database.newRID(targetBuckets[i], targetPositions[i]));
      return database.newRID(edgeBuckets[i], edgePositions[i]);
    }

    private Iterator<Edge> storedEdgesInto(final RID target) {
      final int from = firstIndex(target);
      if (from >= size || !isTarget(from, target))
        return Collections.emptyIterator();
      return new RangeIterator<>(from, target) {
        @Override
        Edge get(final int i) {
          return edgeAt(i);
        }
      };
    }

    private Edge edgeAt(final int i) {
      final RID source = database.newRID(sourceBuckets[i], sourcePositions[i]);
      final RID target = database.newRID(targetBuckets[i], targetPositions[i]);
      if (edgePositions[i] == LIGHTWEIGHT_POSITION) {
        final ImmutableLightEdge light = new ImmutableLightEdge(database, database.getSchema().getTypeByBucketId(edgeBuckets[i]),
            edgeBuckets[i], source, target);
        light.markReachedThroughGraph(walkMark);
        numberTwins(i, (LightEdgeRID) light.getIdentity());
        return light;
      }

      final Edge edge = (Edge) database.lookupThroughGraph(database.newRID(edgeBuckets[i], edgePositions[i]), walkMark);
      if (edge instanceof ImmutableEdge immutable)
        immutable.setEndpointsFromEdgeList(source, target);
      return edge;
    }

    /**
     * Twins - lightweight edges of one type over one ordered pair - sort next to each other (the sort key is the whole
     * triple), so which of them {@code i} is, and how many there are, is read off its run (issue #9573).
     */
    private void numberTwins(final int i, final LightEdgeRID identity) {
      int first = i;
      while (first > 0 && sameTriple(first - 1, i))
        --first;
      int last = i;
      while (last + 1 < size && sameTriple(last + 1, i))
        ++last;
      identity.numbered(i - first, last - first + 1);
    }

    private boolean sameTriple(final int a, final int b) {
      return edgePositions[a] == edgePositions[b] && edgeBuckets[a] == edgeBuckets[b] && targetBuckets[a] == targetBuckets[b]
          && targetPositions[a] == targetPositions[b] && sourceBuckets[a] == sourceBuckets[b]
          && sourcePositions[a] == sourcePositions[b];
    }

    private boolean isTarget(final int i, final RID target) {
      return targetBuckets[i] == target.getBucketId() && targetPositions[i] == target.getPosition();
    }

    private boolean isSource(final int i, final RID source) {
      return sourceBuckets[i] == source.getBucketId() && sourcePositions[i] == source.getPosition();
    }

    /** The first index whose target is not below {@code target}. */
    private int firstIndex(final RID target) {
      final int bucket = target.getBucketId();
      final long position = target.getPosition();
      int low = 0;
      int high = size;
      while (low < high) {
        final int mid = (low + high) >>> 1;
        final int cmp = targetBuckets[mid] != bucket ? Integer.compare(targetBuckets[mid], bucket) :
            Long.compare(targetPositions[mid], position);
        if (cmp < 0)
          low = mid + 1;
        else
          high = mid;
      }
      return low;
    }

    /**
     * The lightweight edges the transaction changed since the scan, for one lookup into one target (issue #10376). Twins -
     * lightweight edges of one type over one ordered pair - share their identity, so neither a delete nor a create can
     * name its twin:
     * <ul>
     * <li>a delete takes ONE twin out, whichever: the twins left are the ones the scan found plus the ones the
     * transaction created, less the deletes. Twins are indistinguishable (a lightweight edge has no property), so which of
     * them goes is free: the ones the transaction created go first, in creation order, then the last of the scanned ones,
     * which leaves the survivors numbered as a list holding only them would number them;</li>
     * <li>the twins the lookup answers are numbered across the scanned and the created ones, so a consumer that keys on the
     * occurrence (a {@code DELETE} claiming each relationship once, {@code DISTINCT}) sees as many relationships as there
     * are twins: a created edge read back is a new object with no list to be read off, which would number it 0 as well.</li>
     * </ul>
     * One lookup builds one of these. {@link #dropsScanned} answers from the run of the entry alone, so it can be asked about
     * any entry, in any order, as often as needed. {@link #dropsCreated} consumes what it answers: it is asked once per created
     * entry, in creation order, and asking twice about one entry miscounts.
     * <p>
     * Example: the scan found 2 twins of a pair, the transaction created 1 more and then deleted 2 of them. The created twin
     * takes the first delete and the last scanned one the second, so one scanned twin is left, numbered 0 of 1.
     * <p>
     * The deletes of a triple are not matched to its creates by order: a delete recorded before a twin was created can take
     * that twin out, and the twin it was recorded against stay. Twins are indistinguishable, so the count and the numbering
     * of the twins left are the same either way.
     */
    private final class TwinOverlay {
      private final UnidirectionalEdgeChanges changes;
      private final boolean                   deletions;
      // BY TRIPLE, THE TWINS THE TRANSACTION CREATED SINCE THE SCAN: A TRIPLE WITH NONE IS NOT HERE, ITS DELETES ALL FALL ON
      // SCANNED TWINS AND ARE READ OFF THE CHANGES WHEN ITS RUN IS MET. ALLOCATED WITH THE FIRST CREATED TWIN: A LOOKUP OVER
      // RECORD-BACKED EDGES, OR OVER TWINS THE TRANSACTION ONLY DELETED, NEVER NEEDS IT
      private       Map<RID, TwinGroup>       groups = Collections.emptyMap();
      // THE RUN OF SCANNED TWINS ASKED ABOUT LAST, WHERE THE ENTRIES TAKEN OUT START IN IT, AND HOW MANY CREATED TWINS ARE LIVE
      private       int                       runFirst;
      private       int                       runLast = -1;
      private       int                       runDropFrom;
      private       int                       runLiveCreated;

      TwinOverlay(final RID target, final UnidirectionalEdgeChanges changes) {
        this.changes = changes;
        this.deletions = changes.hasTwinDeletions();
        for (final UnidirectionalEdgeChanges.Created entry : changes.createdInto(typeName, target)) {
          final RID triple = entry.edge().getIdentity();
          if (entry.sequence() <= builtAt || triple.getPosition() >= 0)
            continue;
          TwinGroup group = groups.get(triple);
          if (group == null) {
            if (groups.isEmpty())
              groups = new HashMap<>();
            group = new TwinGroup(deletions ? changes.twinsDeletedAfter(triple, builtAt) : 0);
            groups.put(triple, group);
          }
          ++group.created;
        }
        for (final TwinGroup group : groups.values())
          group.settle();
      }

      /** Whether the lookup has anything to do with lightweight edges: a twin deleted or created since the scan. */
      boolean isNeeded() {
        return deletions || !groups.isEmpty();
      }

      /** Whether the delete that falls on a created twin of {@code triple} is the one asked about now. */
      boolean dropsCreated(final RID triple) {
        final TwinGroup group = groups.get(triple);
        if (group == null || group.createdToDrop == 0)
          return false;
        --group.createdToDrop;
        return true;
      }

      /** Whether the scanned twin at {@code i} is one the deletes took out. */
      boolean dropsScanned(final int i) {
        if (i < runFirst || i > runLast)
          enterRun(i);
        return i >= runDropFrom;
      }

      /** Numbers the scanned twin at {@code i}, just asked about and kept, among the twins of its triple that are left. */
      Edge numberScanned(final Edge edge, final int i) {
        if (edgePositions[i] == LIGHTWEIGHT_POSITION)
          ((LightEdgeRID) edge.getIdentity()).numbered(i - runFirst, runDropFrom - runFirst + runLiveCreated);
        return edge;
      }

      /** Numbers a created twin, just asked about and kept, after the scanned twins left and the created ones before it. */
      Edge numberCreated(final Edge edge) {
        if (!(edge.getIdentity() instanceof LightEdgeRID light))
          return edge;
        // KEYED BY THE TRIPLE ALONE: RID.equals AND hashCode LEAVE OUT THE OCCURRENCE AND THE LIST ENTRY THE IDENTITY WAS READ FROM
        final TwinGroup group = groups.get(light);
        if (group == null)
          // CREATED AFTER THIS LOOKUP COUNTED THEM: NOT NUMBERED WITH THE ONES IT KNEW
          return edge;
        if (group.scannedLive < 0) {
          final int scanned = scannedTwins(light);
          group.scannedLive = scanned - Math.min(group.scannedToDrop, scanned);
        }
        final ImmutableLightEdge numbered = new ImmutableLightEdge(database, edge.getType(), light.getBucketId(), light.getOutRID(),
            light.getInRID());
        ((LightEdgeRID) numbered.getIdentity()).numbered(group.scannedLive + group.emitted++, group.scannedLive + group.liveCreated);
        return numbered;
      }

      private void enterRun(final int i) {
        runFirst = i;
        while (runFirst > 0 && sameTriple(runFirst - 1, i))
          --runFirst;
        runLast = i;
        while (runLast + 1 < size && sameTriple(runLast + 1, i))
          ++runLast;
        final RID triple = edgeIdentityAt(i);
        final TwinGroup group = groups.get(triple);
        final int toDrop = group != null ? group.scannedToDrop : deletions ? changes.twinsDeletedAfter(triple, builtAt) : 0;
        runDropFrom = runLast + 1 - Math.min(toDrop, runLast - runFirst + 1);
        runLiveCreated = group != null ? group.liveCreated : 0;
      }
    }

    /** The twins of one triple the transaction created since the scan, and the deletes of the triple that fall on them. */
    private static final class TwinGroup {
      private final int deletes;
      private       int created;
      // SETTLED ONCE ALL THE CREATED TWINS ARE COUNTED: HOW MANY OF THEM THE DELETES TAKE (LEFT TO TAKE, WHILE THEY ARE ASKED
      // ABOUT), HOW MANY SCANNED TWINS THE REST OF THE DELETES TAKE, AND HOW MANY CREATED TWINS ARE LEFT
      private       int createdToDrop;
      private       int scannedToDrop;
      private       int liveCreated;
      // THE SCANNED TWINS LEFT, KNOWN WHEN THE FIRST CREATED TWIN IS NUMBERED (-1 BEFORE), AND THE CREATED ONES NUMBERED SO FAR
      private       int scannedLive = -1;
      private       int emitted;

      private TwinGroup(final int deletes) {
        this.deletes = deletes;
      }

      private void settle() {
        createdToDrop = Math.min(deletes, created);
        scannedToDrop = deletes - createdToDrop;
        liveCreated = created - createdToDrop;
      }
    }

    /** How many scanned twins the triple {@code twin} stands for there are: its run, found by two searches on the sort key. */
    private int scannedTwins(final LightEdgeRID twin) {
      return firstIndexOfTriple(twin, 1L) - firstIndexOfTriple(twin, 0L);
    }

    /** The first index not below the triple, the source position moved by {@code sourceShift}: the sort key of a lightweight edge. */
    private int firstIndexOfTriple(final LightEdgeRID twin, final long sourceShift) {
      final RID target = twin.getInRID();
      final RID source = twin.getOutRID();
      final long sourcePosition = source.getPosition() + sourceShift;
      int low = 0;
      int high = size;
      while (low < high) {
        final int mid = (low + high) >>> 1;
        int cmp = Integer.compare(targetBuckets[mid], target.getBucketId());
        if (cmp == 0)
          cmp = Long.compare(targetPositions[mid], target.getPosition());
        if (cmp == 0)
          cmp = Integer.compare(edgeBuckets[mid], twin.getBucketId());
        if (cmp == 0)
          cmp = Long.compare(edgePositions[mid], LIGHTWEIGHT_POSITION);
        if (cmp == 0)
          cmp = Integer.compare(sourceBuckets[mid], source.getBucketId());
        if (cmp == 0)
          cmp = Long.compare(sourcePositions[mid], sourcePosition);
        if (cmp < 0)
          low = mid + 1;
        else
          high = mid;
      }
      return low;
    }

    /** The overlay of the lightweight edges of {@code target}, or null when the transaction changed none of them since the scan. */
    private TwinOverlay twinsOf(final RID target, final UnidirectionalEdgeChanges changes) {
      // NOTHING DELETED AND NOTHING CREATED INTO THE TARGET: NO TWIN CAN HAVE CHANGED, AND THE LOOKUP COSTS WHAT IT DID BEFORE
      if (!changes.hasTwinDeletions() && changes.createdInto(typeName, target).isEmpty())
        return null;
      final TwinOverlay twins = new TwinOverlay(target, changes);
      return twins.isNeeded() ? twins : null;
    }

    private abstract class RangeIterator<T> implements Iterator<T> {
      private final RID target;
      private       int next;

      RangeIterator(final int from, final RID target) {
        this.next = from;
        this.target = target;
      }

      abstract T get(int i);

      @Override
      public boolean hasNext() {
        return next < size && isTarget(next, target);
      }

      @Override
      public T next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return get(next++);
      }
    }
  }

  /**
   * Grows the scan in parallel primitive arrays. The query's heap budget is charged for the capacity the arrays take,
   * slack included, as it grows, so a type too large to hold fails before it is held.
   */
  private static final class Builder {
    private static final int BYTES_PER_EDGE = 3 * (Integer.BYTES + Long.BYTES);

    private final OperationHeapLimit limit;
    private       int                size;
    private       int[]              targetBuckets   = new int[64];
    private       long[]             targetPositions = new long[64];
    private       int[]              sourceBuckets   = new int[64];
    private       long[]             sourcePositions = new long[64];
    private       int[]              edgeBuckets     = new int[64];
    private       long[]             edgePositions   = new long[64];

    Builder(final OperationHeapLimit limit) {
      this.limit = limit;
      limit.charge((long) targetBuckets.length * BYTES_PER_EDGE);
    }

    void add(final RID target, final RID source, final int edgeBucket, final long edgePosition) {
      limit.check(size + 1L);
      if (size == targetBuckets.length) {
        final int capacity = size + (size >> 1);
        limit.charge((long) (capacity - size) * BYTES_PER_EDGE);
        targetBuckets = Arrays.copyOf(targetBuckets, capacity);
        targetPositions = Arrays.copyOf(targetPositions, capacity);
        sourceBuckets = Arrays.copyOf(sourceBuckets, capacity);
        sourcePositions = Arrays.copyOf(sourcePositions, capacity);
        edgeBuckets = Arrays.copyOf(edgeBuckets, capacity);
        edgePositions = Arrays.copyOf(edgePositions, capacity);
      }
      targetBuckets[size] = target.getBucketId();
      targetPositions[size] = target.getPosition();
      sourceBuckets[size] = source.getBucketId();
      sourcePositions[size] = source.getPosition();
      edgeBuckets[size] = edgeBucket;
      edgePositions[size] = edgePosition;
      ++size;
    }

    /**
     * Sorts the six arrays by target, in place: an introsort - a quicksort recursing on the smaller side only, that
     * falls back to a heapsort on a range it has partitioned too many times, so no order of the targets makes it
     * quadratic.
     */
    void sortByTarget() {
      sort(0, size - 1, 2 * (32 - Integer.numberOfLeadingZeros(Math.max(size, 1))));
    }

    private void sort(int low, int high, int depth) {
      while (high - low > 16) {
        if (depth-- == 0) {
          heapSort(low, high);
          return;
        }
        final int mid = medianOfThree(low, (low + high) >>> 1, high);
        final int pivotBucket = targetBuckets[mid];
        final long pivotPosition = targetPositions[mid];
        final int pivotEdgeBucket = edgeBuckets[mid];
        final long pivotEdgePosition = edgePositions[mid];
        final int pivotSourceBucket = sourceBuckets[mid];
        final long pivotSourcePosition = sourcePositions[mid];
        int i = low;
        int j = high;
        while (i <= j) {
          while (compareTo(i, pivotBucket, pivotPosition, pivotEdgeBucket, pivotEdgePosition, pivotSourceBucket,
              pivotSourcePosition) < 0)
            ++i;
          while (compareTo(j, pivotBucket, pivotPosition, pivotEdgeBucket, pivotEdgePosition, pivotSourceBucket,
              pivotSourcePosition) > 0)
            --j;
          if (i <= j)
            swap(i++, j--);
        }
        if (j - low < high - i) {
          sort(low, j, depth);
          low = i;
        } else {
          sort(i, high, depth);
          high = j;
        }
      }
      for (int i = low + 1; i <= high; i++)
        for (int j = i; j > low && compare(j - 1, j) > 0; j--)
          swap(j - 1, j);
    }

    private void heapSort(final int low, final int high) {
      final int n = high - low + 1;
      for (int i = n / 2 - 1; i >= 0; i--)
        siftDown(low, i, n);
      for (int end = n - 1; end > 0; end--) {
        swap(low, low + end);
        siftDown(low, 0, end);
      }
    }

    private void siftDown(final int base, int node, final int n) {
      while (true) {
        int largest = node;
        final int left = 2 * node + 1;
        final int right = left + 1;
        if (left < n && compare(base + left, base + largest) > 0)
          largest = left;
        if (right < n && compare(base + right, base + largest) > 0)
          largest = right;
        if (largest == node)
          return;
        swap(base + node, base + largest);
        node = largest;
      }
    }

    private int medianOfThree(final int a, final int b, final int c) {
      if (compare(a, b) < 0) {
        if (compare(b, c) < 0)
          return b;
        return compare(a, c) < 0 ? c : a;
      }
      if (compare(a, c) < 0)
        return a;
      return compare(b, c) < 0 ? c : b;
    }

    private int compare(final int a, final int b) {
      return compareTo(a, targetBuckets[b], targetPositions[b], edgeBuckets[b], edgePositions[b], sourceBuckets[b],
          sourcePositions[b]);
    }

    /**
     * By target, then by edge and source: the edges of one target come back in a reproducible order, whatever order the
     * scan met them in (a lightweight edge has no position of its own, so its source tells it apart).
     */
    private int compareTo(final int i, final int bucket, final long position, final int edgeBucket, final long edgePosition,
        final int sourceBucket, final long sourcePosition) {
      if (targetBuckets[i] != bucket)
        return Integer.compare(targetBuckets[i], bucket);
      if (targetPositions[i] != position)
        return Long.compare(targetPositions[i], position);
      if (edgeBuckets[i] != edgeBucket)
        return Integer.compare(edgeBuckets[i], edgeBucket);
      if (edgePositions[i] != edgePosition)
        return Long.compare(edgePositions[i], edgePosition);
      if (sourceBuckets[i] != sourceBucket)
        return Integer.compare(sourceBuckets[i], sourceBucket);
      return Long.compare(sourcePositions[i], sourcePosition);
    }

    private void swap(final int a, final int b) {
      final int tb = targetBuckets[a];
      targetBuckets[a] = targetBuckets[b];
      targetBuckets[b] = tb;
      final long tp = targetPositions[a];
      targetPositions[a] = targetPositions[b];
      targetPositions[b] = tp;
      final int sb = sourceBuckets[a];
      sourceBuckets[a] = sourceBuckets[b];
      sourceBuckets[b] = sb;
      final long sp = sourcePositions[a];
      sourcePositions[a] = sourcePositions[b];
      sourcePositions[b] = sp;
      final int eb = edgeBuckets[a];
      edgeBuckets[a] = edgeBuckets[b];
      edgeBuckets[b] = eb;
      final long ep = edgePositions[a];
      edgePositions[a] = edgePositions[b];
      edgePositions[b] = ep;
    }
  }

  /** The incoming edges a vertex stores, less the ones of a unidirectional type, which the snapshot answers for. */
  private static final class StoredIncomingEdges implements Iterator<Edge> {
    private final Iterator<Edge> stored;
    private final Schema         schema;
    private       Edge           next;

    StoredIncomingEdges(final Iterator<Edge> stored, final Schema schema) {
      this.stored = stored;
      this.schema = schema;
    }

    @Override
    public boolean hasNext() {
      while (next == null && stored.hasNext()) {
        final Edge edge = stored.next();
        if (!(schema.getTypeByBucketId(edge.getIdentity().getBucketId()) instanceof EdgeType type) || type.isBidirectional())
          next = edge;
      }
      return next != null;
    }

    @Override
    public Edge next() {
      if (!hasNext())
        throw new NoSuchElementException();
      final Edge edge = next;
      next = null;
      return edge;
    }
  }

  /** The vertices at the other end of the edges of a vertex. */
  private record FarEnds(Iterator<Edge> edges, RID vertex) implements Iterator<Vertex> {
    @Override
    public boolean hasNext() {
      return edges.hasNext();
    }

    @Override
    public Vertex next() {
      final Edge edge = edges.next();
      return vertex.equals(edge.getOut()) ? edge.getInVertex() : edge.getOutVertex();
    }
  }

  private static final class SourceVertices implements Iterator<Vertex> {
    private final Iterator<Edge> edges;

    SourceVertices(final Iterator<Edge> edges) {
      this.edges = edges;
    }

    @Override
    public boolean hasNext() {
      return edges.hasNext();
    }

    @Override
    public Vertex next() {
      return edges.next().getOutVertex();
    }
  }
}
