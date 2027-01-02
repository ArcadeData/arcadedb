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
import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.DeferredExistenceChecks;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.database.RecordInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.exception.BrokenChunkChainException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.VertexNotFoundException;
import com.arcadedb.graph.olap.NodeIdMapping;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * Central class to work with graphs. This is not intended to be used by the end user, but rather from Vertex and
 * Edge classes.
 *
 * @author Luca Garulli (l.garulli@arcadedata.it)
 */
public class GraphEngine {
  public static final IterableGraph<Vertex> EMPTY_VERTEX_LIST = new IterableGraph<>() {
    @Override
    public Iterator<Vertex> iterator() {
      return Collections.emptyIterator();
    }

    @Override
    public Class<? extends Document> getEntryType() {
      return Vertex.class;
    }
  };

  public static final IterableGraph<Edge> EMPTY_EDGE_LIST = new IterableGraph<>() {
    @Override
    public Iterator<Edge> iterator() {
      return Collections.emptyIterator();
    }

    @Override
    public Class<? extends Document> getEntryType() {
      return Edge.class;
    }
  };

  // THE ONE-FILTER ARGUMENTS OF countUndirectedEdges(): ANY FAR END, AND THE SELF LOOPS LEFT OUT OF THE INCOMING LIST.
  // SHARED: countInto() ONLY READS ITS FILTER ARRAYS, IT WRITES THE COUNTS ALONE
  private static final EdgeBucketMask[] NO_NEIGHBOR_MASK = new EdgeBucketMask[1];
  private static final boolean[]        SKIP_SELF_LOOPS  = { true };

  // THE ENTRIES THE EDGE LIST OF THE NEAR END OF A BOUND PAIR IS WALKED ALONE BEFORE THE FAR END IS LOOKED AT, SEE
  // farEndIfShorter(): A SHORT LIST ANSWERS WITHOUT LOADING THE OTHER VERTEX OR ITS LIST (ISSUE #11699)
  private static final int              BOUND_PAIR_HEAD_START = 64;
  private static final String[]           ANY_EDGE_TYPE = new String[0];
  private static final Vertex.DIRECTION[] ONLY_OUT      = { Vertex.DIRECTION.OUT };
  private static final Vertex.DIRECTION[] ONLY_IN       = { Vertex.DIRECTION.IN };

  // THE EDGE LISTS OF A VERTEX THAT HAS NONE IN A DIRECTION, SEE edgeListsOf()
  private static final EdgeLinkedList[] NO_EDGE_LISTS = new EdgeLinkedList[0];

  // THE ENTRIES OF A VERTEX WITH NO EDGE LIST IN A DIRECTION
  private static final EdgeEntryRIDIterator NO_ENTRIES = new EdgeEntryRIDIterator() {
    @Override
    public boolean hasNext() {
      return false;
    }

    @Override
    public RID next() {
      throw new NoSuchElementException();
    }

    @Override
    public RID getEdgeRID() {
      throw new IllegalStateException("No entry: next() has not returned one yet");
    }
  };

  /**
   * Told about the edge writes no record event reports (issue #9572). Internal: these are not record events, so no
   * trigger or user listener sees them.
   */
  public interface EdgeWriteListener {
    /**
     * A lightweight edge was created. It has no record, so no record listener hears of its creation; its DELETION does
     * reach them, through the ordinary record delete path. Called inside the creating transaction, as an after-create
     * record event would be.
     */
    void onLightEdgeCreated(Edge edge);

    /**
     * {@link GraphBatch} finished writing edges of these types, which it writes straight into the edge lists, light
     * and regular alike, without a record event per edge. Called once the edges are durable and fully linked, outside
     * any transaction.
     */
    void onEdgesWrittenInBulk(Set<String> edgeTypeNames);
  }

  private static final EdgeWriteListener[] NO_EDGE_WRITE_LISTENERS = new EdgeWriteListener[0];
  private static final Object[]            NO_PROPERTIES           = new Object[0];

  private final    LocalDatabase       database;
  // COPY-ON-WRITE: READ ON EVERY LIGHTWEIGHT EDGE CREATED, WRITTEN ONLY WHEN A GRAPH ANALYTICAL VIEW STARTS OR STOPS
  // TRACKING CHANGES
  private volatile EdgeWriteListener[] edgeWriteListeners = NO_EDGE_WRITE_LISTENERS;

  // The graph engine of one LocalDatabase, which is the only one that builds it: the removal of an edge-list record is a method of that class
  public GraphEngine(final LocalDatabase database) {
    this.database = database;
  }

  /**
   * Deletes a record that stores an edge list - a segment, a stripe directory - when the vertex or the list that owns it goes. The one
   * way to remove such a record: a caller that names it by its RID is refused by the database.
   */
  public void deleteEdgeListRecord(final Record record) {
    database.deleteEdgeListRecord(record);
  }

  /** Internal: public only because the graph analytical views live in another package. */
  public synchronized void registerEdgeWriteListener(final EdgeWriteListener listener) {
    final EdgeWriteListener[] current = edgeWriteListeners;
    final EdgeWriteListener[] updated = Arrays.copyOf(current, current.length + 1);
    updated[current.length] = listener;
    edgeWriteListeners = updated;
  }

  public synchronized void unregisterEdgeWriteListener(final EdgeWriteListener listener) {
    final EdgeWriteListener[] current = edgeWriteListeners;
    for (int i = 0; i < current.length; i++)
      if (current[i] == listener) {
        final EdgeWriteListener[] updated = new EdgeWriteListener[current.length - 1];
        System.arraycopy(current, 0, updated, 0, i);
        System.arraycopy(current, i + 1, updated, i, current.length - i - 1);
        edgeWriteListeners = updated;
        return;
      }
  }

  /** How many listeners are registered: one per graph analytical view tracking changes. */
  public int getEdgeWriteListenerCount() {
    return edgeWriteListeners.length;
  }

  /**
   * See {@link EdgeWriteListener#onEdgesWrittenInBulk}. Each listener is told on its own: the batch is already written,
   * so one that fails costs that view its update, never the other views theirs or the caller its outcome.
   */
  void edgesWrittenInBulk(final Set<String> edgeTypeNames) {
    for (final EdgeWriteListener listener : edgeWriteListeners)
      try {
        listener.onEdgesWrittenInBulk(edgeTypeNames);
      } catch (final RuntimeException e) {
        LogManager.instance().log(this, Level.WARNING, "Cannot notify %s of the edges a batch wrote", e, listener);
      }
  }

  /**
   * Records in the transaction an edge created over a unidirectional type, for the queries of that transaction that
   * read its incoming side through a scan they took earlier (see {@link UnidirectionalEdgeChanges}).
   */
  private void recordCreated(final DocumentType type, final Edge edge, final RID source, final RID target) {
    if (type instanceof EdgeType edgeType && !edgeType.isBidirectional()) {
      final TransactionContext tx = database.getTransactionIfExists();
      // THE TARGET HOLDS NO TRACE OF THE EDGE, SO THE COMMIT HAS TO CHECK IT STILL EXISTS (ISSUE #8986)
      // A TARGET IN A LINKED DATABASE IS NOT CHECKED AT COMMIT: THE TWO DATABASES SHARE NO TRANSACTION (#15819)
      if (tx != null && RID.linkOf(target.getBucketId()) == 0)
        tx.addUnidirectionalEdgeTarget(target);
      // ONLY WHILE A QUERY OF THE TRANSACTION HOLDS A SCAN: A BULK LOAD THAT NEVER READS THE INCOMING SIDE KEEPS NOTHING
      final UnidirectionalEdgeChanges changes = tx != null ? tx.getUnidirectionalEdgeChangesIfAny() : null;
      if (changes != null && changes.isRecording())
        changes.edgeCreated(type.getName(), edge, source, target);
    }
  }

  public static class CreateEdgeOperation {
    final String       edgeTypeName;
    final Identifiable destinationVertex;
    final Object[]     edgeProperties;

    public CreateEdgeOperation(final String edgeTypeName, final Identifiable destinationVertex,
                               final Object[] edgeProperties) {
      this.edgeTypeName = edgeTypeName;
      this.destinationVertex = destinationVertex;
      this.edgeProperties = edgeProperties;
    }
  }

  public List<Bucket> createVertexAdditionalBuckets(final LocalBucket b) {
    final Bucket[] outInBuckets = new Bucket[2];
    final String outEdgesBucket = InternalBucketNaming.outEdgesBucketName(b.getName());
    final String inEdgesBucket = InternalBucketNaming.inEdgesBucketName(b.getName());

    if (database.getSchema().existsBucket(outEdgesBucket))
      outInBuckets[0] = database.getSchema().getBucketByName(outEdgesBucket);
    else
      outInBuckets[0] = database.getSchema().createBucket(outEdgesBucket);

    if (database.getSchema().existsBucket(inEdgesBucket))
      outInBuckets[1] = database.getSchema().getBucketByName(inEdgesBucket);
    else
      outInBuckets[1] = database.getSchema().createBucket(inEdgesBucket);
    return List.of(outInBuckets);
  }

  public void dropVertexType(final VertexType type) {
    for (final Bucket b : type.getBuckets(false)) {
      final String outEdgesBucket = InternalBucketNaming.outEdgesBucketName(b.getName());
      final String inEdgesBucket = InternalBucketNaming.inEdgesBucketName(b.getName());
      if (database.getSchema().existsBucket(outEdgesBucket))
        database.getSchema().dropBucket(outEdgesBucket);
      if (database.getSchema().existsBucket(inEdgesBucket))
        database.getSchema().dropBucket(inEdgesBucket);
    }

    // DROP THE SUPER-NODE STRIPE POOL, IF THE TYPE EVER PROMOTED A VERTEX (#5156). StripedEdgeList.getStripePool walks the
    // pool of any size, past or present; a failed dropBucket is logged and does not abort the sweep (drops are
    // individually durable, not transactional as a group).
    final int configuredStripes = database.getConfiguration().getValueAsInteger(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES);
    for (final Bucket stripe : StripedEdgeList.getStripePool(database.getSchema(), type.getName(), configuredStripes)) {
      if (stripe == null)
        continue;
      try {
        database.getSchema().dropBucket(stripe.getName());
      } catch (final Exception e) {
        LogManager.instance()
            .log(this, Level.WARNING, "Error dropping super-node stripe bucket '%s' of type '%s'", e, stripe.getName(), type.getName());
      }
    }
  }

  public ImmutableLightEdge newLightEdge(final VertexInternal fromVertex, final String edgeTypeName,
                                         final Identifiable toVertex) {
    return newLightEdge(fromVertex, edgeTypeName, toVertex, true);
  }

  /**
   * Creates the lightweight edge as {@link #newLightEdge(VertexInternal, String, Identifiable)} does, but wires only its OUTGOING side:
   * the caller connects the incoming side of a bidirectional type itself, with {@link #connectIncomingEdge}, in the context that
   * owns the destination vertex (issue #12602). Engine-internal: public only because the async tasks, which write each vertex from
   * the one worker its bucket belongs to, live in another package. Every other way to create an edge wires both sides.
   */
  public ImmutableLightEdge newOutgoingOnlyLightEdge(final VertexInternal fromVertex, final String edgeTypeName,
                                                     final Identifiable toVertex) {
    return newLightEdge(fromVertex, edgeTypeName, toVertex, false);
  }

  private ImmutableLightEdge newLightEdge(final VertexInternal fromVertex, final String edgeTypeName, final Identifiable toVertex,
                                          final boolean wireIncoming) {
    if (startsOwnTransaction())
      return inOwnTransaction(() -> newLightEdge(fromVertex, edgeTypeName, toVertex, wireIncoming));

    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    final RID fromVertexRID = fromVertex.getIdentity();
    if (fromVertexRID == null)
      throw new IllegalArgumentException("Current vertex is not persistent");

    if (toVertex instanceof MutableDocument && toVertex.getIdentity() == null)
      throw new IllegalArgumentException("Target vertex is not persistent");

    final DatabaseInternal database = (DatabaseInternal) fromVertex.getDatabase();
    checkEndpointsNotDeletedInTransaction(database, fromVertexRID, toVertex.getIdentity());

    final EdgeType edgeType = getEdgeType(database, edgeTypeName);
    checkCreateGrant(database, edgeType);
    if (!edgeType.isBidirectional())
      checkUnidirectionalDestinationExists(database.getTransactionIfExists(), toVertex.getIdentity());
    else if (RID.linkOf(toVertex.getIdentity().getBucketId()) > 0)
      throw lightweightIntoLinkedDatabase(toVertex.getIdentity());

    checkLightEdgeUniqueness(fromVertex, edgeType, toVertex.getIdentity());

    final ImmutableLightEdge edge = new ImmutableLightEdge(database, edgeType, edgeType.getFirstBucketId(),
        fromVertexRID, toVertex.getIdentity());

    // the edge is its entries in the two lists, so nothing is there yet when the first one is refused
    connectOutgoingEdge(fromVertex, toVertex, edge);
    try {
      if (wireIncoming && edgeType.isBidirectional())
        connectIncomingEdge(toVertex, fromVertex.getIdentity(), edge.getIdentity());
    } catch (final RuntimeException | Error e) {
      failedHalfway(database, "creating an edge of type '" + edgeTypeName + "'", e);
      throw e;
    }

    return edge;
  }

  /**
   * Rejects a second lightweight edge of the same type between the same ordered pair, when the type asks for it.
   * <p>
   * There is no index to consult - a lightweight edge has no record - so this walks the source vertex's outgoing
   * list, which is O(degree). That is exactly why {@link EdgeType#isUnique()} is off by default: turning it on for a
   * super-node type makes every insert scan the whole chain. A type that needs the guarantee at scale is better
   * modelled as a regular edge type, where the constraint is a unique index on {@code (@out, @in)} and the check is
   * a O(log n) probe.
   */
  public void checkLightEdgeUniqueness(final VertexInternal fromVertex, final EdgeType edgeType,
                                        final RID toVertexRID) {
    if (!edgeType.isUnique())
      return;

    // Read the edge-list head from the instance this transaction holds; see getMostUpdatedVertex. SQL CREATE EDGE hands over the
    // FROM vertex it loaded before the edges it created for the previous TO vertices (#14809)
    final EdgeLinkedList outEdges = getEdgeHeadChunk(getMostUpdatedVertex(fromVertex), Vertex.DIRECTION.OUT);
    if (outEdges == null)
      return;

    if (outEdges.containsLightEdge(edgeType.getFirstBucketId(), toVertexRID))
      throw new DuplicatedKeyException(edgeType.getName() + "[@out,@in]",
          "[" + fromVertex.getIdentity() + ", " + toVertexRID + "]", fromVertex.getIdentity());
  }

  /**
   * Creates the edge and wires it into the adjacency lists of the two vertices. A before-create listener that refuses the edge
   * raises a {@link RecordVetoedException}, because this method has to return an edge and cannot answer "none": a caller that
   * counts the edges it wrote must use {@link #newEdgeReportingVeto(Vertex, String, Identifiable, Object...)} instead (issue
   * #10085). {@code fromVertex} is taken as it is: the {@link Vertex} accessors resolve its most recent version in the transaction
   * before calling, while {@code newEdgeReportingVeto} does that itself because its callers hold any {@link Vertex}. Only an edge with a
   * record can be refused: a lightweight edge type owns no record, so no record listener is consulted for it and its edges are always
   * created.
   *
   * @throws RecordVetoedException if a before-create listener vetoed the edge, in which case nothing was stored or wired
   */
  public MutableEdge newEdge(final VertexInternal fromVertex, final String edgeTypeName, final Identifiable toVertex,
                             final Object... edgeProperties) {
    final MutableEdge edge = createEdge(fromVertex, edgeTypeName, toVertex, true, null, edgeProperties);
    if (edge == null)
      throw RecordVetoedException.ofCreateEdge(edgeTypeName, fromVertex, toVertex);
    return edge;
  }

  /**
   * Creates the edge exactly as {@link #newEdge(VertexInternal, String, Identifiable, Object...)} does, but answers what the engine
   * answered, which {@code newEdge} can only raise: {@code null} when a before-create listener vetoed the edge, in which case
   * nothing was stored and neither vertex was touched. The edge-side twin of {@link MutableDocument#saveReportingVeto()}: a caller
   * that COUNTS the records it wrote - the integer a protocol replies - must use this one, or an edge a listener refused is counted
   * as written (issue #10085). Every other refusal (a constraint, a permission, a duplicated key) is thrown, as by
   * {@code newEdge}. Resolves the most recent version of {@code fromVertex} in the transaction, as {@link Vertex#newEdge} does.
   *
   * @return the created edge, or {@code null} when a before-create listener vetoed it
   */
  public MutableEdge newEdgeReportingVeto(final Vertex fromVertex, final String edgeTypeName, final Identifiable toVertex,
                                          final Object... edgeProperties) {
    return createEdge(getMostUpdatedVertex(asVertexInternal(fromVertex)), edgeTypeName, toVertex, true, null, edgeProperties);
  }

  /**
   * Creates the edge as {@link #newEdgeReportingVeto(Vertex, String, Identifiable, Object...)} does, but wires only its OUTGOING side:
   * the caller connects the incoming side of a bidirectional type itself, with {@link #connectIncomingEdge}, in the context that
   * owns the vertex the edge ends at (issue #12602). That is the vertex the edge record names ({@link #newEdgeEndpoint}), which an
   * {@code @in} among the properties can make another one than {@code toVertex}: read it back with {@link Edge#getIn()}.
   * Engine-internal: public only because the async tasks, which write each vertex from the one worker its bucket belongs to, live in
   * another package. Every other way to create an edge wires both sides.
   *
   * @return the created edge, or {@code null} when a before-create listener vetoed it, in which case nothing was stored or wired
   */
  public MutableEdge newOutgoingOnlyEdgeReportingVeto(final Vertex fromVertex, final String edgeTypeName, final Identifiable toVertex,
                                                      final Object... edgeProperties) {
    return createEdge(getMostUpdatedVertex(asVertexInternal(fromVertex)), edgeTypeName, toVertex, false, null, edgeProperties);
  }

  /**
   * {@link #newEdgeReportingVeto(Vertex, String, Identifiable, Object...)} (a distinct name, so a bare {@code null} or a callback
   * variable is never read as an edge property) for a caller that cannot name the edge's properties as
   * values before the edge exists, because building them needs the edge itself (an embedded document is created on its owner).
   * {@code initializer} sets them on the new edge before it is saved, so they are part of the CREATE: a listener's veto and a unique
   * index that refuses one of them both refuse the whole edge, and nothing is left wired the way a create followed by an update
   * would leave it (issue #10085). A lightweight edge type has no record to initialize, but the initializer still sees the edge so that
   * naming a property on it is refused as it is by {@code set()}; its uniqueness check runs before the initializer, so a duplicate edge is
   * refused first.
   *
   * @param initializer receives the new, unsaved edge; {@code null} for none
   *
   * @return the created edge, or {@code null} when a before-create listener vetoed it
   */
  public MutableEdge newEdgeInitializedReportingVeto(final Vertex fromVertex, final String edgeTypeName, final Identifiable toVertex,
                                                     final Consumer<MutableEdge> initializer) {
    return createEdge(getMostUpdatedVertex(asVertexInternal(fromVertex)), edgeTypeName, toVertex, true, initializer, NO_PROPERTIES);
  }

  /**
   * Refuses an edge with an endpoint this same transaction already deleted (issue #10196). The delete wins over a later write to
   * the vertex record (#7149), so the endpoint's adjacency update would be dropped while the edge record itself was created: the
   * commit then persisted an edge whose vertex no longer exists, and when the deleted vertex had edges of its own the append met
   * its freed head chunk and was refused as a retryable "concurrent commit in flight" that no other transaction caused. Neither
   * can ever succeed, so the answer is the not-found of the vertex, before anything is stored. One hash probe per endpoint into the
   * transaction's deleted set.
   */
  private static void checkEndpointsNotDeletedInTransaction(final DatabaseInternal database, final RID fromVertexRID,
      final RID toVertexRID) {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx == null)
      return;
    if (tx.isDeletedInTransaction(fromVertexRID))
      throw deletedEndpoint(fromVertexRID, "source");
    if (toVertexRID != null && tx.isDeletedInTransaction(toVertexRID))
      throw deletedEndpoint(toVertexRID, "destination");
  }

  /** The destination half of {@link #checkEndpointsNotDeletedInTransaction}, for a batch whose source was checked once. */
  private static void checkDestinationNotDeletedInTransaction(final TransactionContext tx, final RID toVertexRID) {
    if (tx != null && toVertexRID != null && tx.isDeletedInTransaction(toVertexRID))
      throw deletedEndpoint(toVertexRID, "destination");
  }

  /**
   * Refuses an edge of a unidirectional type whose destination does not exist when the edge is created (issue #10325). Such an
   * edge never loads its destination - it writes no incoming side - so nothing refused it up front, and the commit-time check of
   * #8986 read the missing target as a concurrent delete: a retryable conflict that no retry can satisfy. The answer is the
   * not-found a bidirectional type gives when it loads the destination; the commit keeps the retryable refusal for a target that
   * existed here and was deleted concurrently. A destination this transaction created or loaded is answered from its cache;
   * otherwise one slot lookup in the page the transaction reads anyway at commit.
   */
  private void checkUnidirectionalDestinationExists(final TransactionContext tx, final RID toVertexRID) {
    if (toVertexRID == null)
      throw new IllegalArgumentException("Target vertex is not persistent. Call save() on vertex first");
    if (RID.linkOf(toVertexRID.getBucketId()) > 0) {
      // #15819: THROWS WHEN THE RECORD DOES NOT EXIST IN THE LINKED DATABASE
      if (!(database.lookupByRID(toVertexRID, true) instanceof Vertex))
        throw new IllegalArgumentException("Record " + toVertexRID + " is not a vertex");
      return;
    }
    // A destination this transaction deleted was refused before this, by checkEndpointsNotDeletedInTransaction: a cached copy is a
    // live record
    if (tx != null && tx.getRecordFromCache(toVertexRID) != null)
      return;
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketById(toVertexRID.getBucketId(), false);
    if (bucket == null || !bucket.isRecordPresent(toVertexRID))
      throw new VertexNotFoundException("Cannot create an edge whose destination vertex " + toVertexRID + " does not exist",
          toVertexRID, null);
  }

  private static VertexNotFoundException deletedEndpoint(final RID vertexRID, final String side) {
    return new VertexNotFoundException(
        "Cannot create an edge whose " + side + " vertex " + vertexRID + " was deleted in this transaction", vertexRID, null);
  }

  /**
   * @param wireIncoming {@code false} leaves the incoming side of a bidirectional type to the caller (issue #12602, see
   *                     {@link #newOutgoingOnlyEdgeReportingVeto}); every public way to create an edge passes {@code true}
   *
   * @return the edge, or {@code null} when a before-create listener vetoed it, in which case nothing was stored or wired
   */
  private MutableEdge createEdge(final VertexInternal fromVertex, String edgeTypeName, final Identifiable toVertex,
                                 final boolean wireIncoming, final Consumer<MutableEdge> initializer,
                                 final Object... edgeProperties) {
    if (startsOwnTransaction()) {
      final String typeName = edgeTypeName;
      return inOwnTransaction(() -> createEdge(fromVertex, typeName, toVertex, wireIncoming, initializer, edgeProperties));
    }

    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    final RID fromVertexRID = fromVertex.getIdentity();
    if (fromVertexRID == null)
      throw new IllegalArgumentException("Current vertex is not persistent. Call save() on vertex first");

    if (toVertex instanceof MutableDocument && toVertex.getIdentity() == null)
      throw new IllegalArgumentException("Target vertex is not persistent. Call save() on vertex first");

    // A virtual node (create.vNode, meta.graph) is never stored: an edge to it would name a record that does not exist (issue
    // #12109)
    if (toVertex instanceof VirtualElement virtual)
      throw virtual.unsupported("connected by a stored relationship");

    final DatabaseInternal database = (DatabaseInternal) fromVertex.getDatabase();
    checkEndpointsNotDeletedInTransaction(database, fromVertexRID, toVertex.getIdentity());

    final String bucketName;
    if (edgeTypeName.startsWith("bucket:")) {
      bucketName = edgeTypeName.substring("bucket:".length());
      final DocumentType type = database.getSchema().getTypeByBucketName(bucketName);
      if (type == null)
        edgeTypeName = null;
      else
        edgeTypeName = type.getName();
    } else
      bucketName = null;

    final EdgeType type = getEdgeType(database, edgeTypeName);
    checkCreateGrant(database, type);
    if (!type.isBidirectional())
      checkUnidirectionalDestinationExists(database.getTransactionIfExists(), toVertex.getIdentity());
    else
      checkLinkedDestination(type, toVertex.getIdentity());

    if (type.isLightweight()) {
      // The storage shape is a property of the type, not of the call: on a LIGHTWEIGHT type every edge is stored
      // inside the two vertices, so there is no record to create, save or place in a bucket.
      if (describesProperties(edgeProperties))
        throw lightweightEdgeCannotHaveProperties(type.getName());
      if (bucketName != null)
        throw new IllegalArgumentException("Edge type '" + type.getName()
            + "' is declared LIGHTWEIGHT, so its edges have no record and cannot be targeted at bucket '" + bucketName
            + "'");

      checkLightEdgeUniqueness(fromVertex, type, toVertex.getIdentity());

      final MutableLightEdge lightEdge = new MutableLightEdge(database, type, fromVertexRID, toVertex.getIdentity());
      if (initializer != null)
        initializer.accept(lightEdge);
      // the edge is its entries in the two lists, so nothing is there yet when the first one is refused
      connectOutgoingEdge(fromVertex, toVertex, lightEdge);
      try {
        if (wireIncoming && type.isBidirectional())
          connectIncomingEdge(toVertex, fromVertexRID, lightEdge.getIdentity());
      } catch (final RuntimeException | Error e) {
        failedHalfway(database, "creating an edge of type '" + type.getName() + "'", e);
        throw e;
      }

      return lightEdge;
    }

    final MutableEdge edge = new MutableEdge(database, type, fromVertexRID, toVertex.getIdentity());
    if (edgeProperties != null && edgeProperties.length > 0)
      setProperties(edge, edgeProperties);
    if (initializer != null)
      initializer.accept(edge);

    // An @out / @in among the properties named another endpoint for the record (MutableEdge.setMetadata): the lists follow the
    // record (issue #12247), checked before the save so a refused endpoint stores nothing
    final VertexInternal source = (VertexInternal) newEdgeEndpoint(edge, Vertex.DIRECTION.OUT, fromVertex);
    final Identifiable destination = newEdgeEndpoint(edge, Vertex.DIRECTION.IN, toVertex);

    try {
      // A VETO LEAVES THE EDGE WITHOUT AN IDENTITY: WIRING IT WOULD HAND THE ADJACENCY LIST A null RID (issue #10085)
      if (!(bucketName != null ? edge.saveReportingVeto(bucketName) : edge.saveReportingVeto()))
        return null;

      connectOutgoingEdge(source, destination, edge);
      if (wireIncoming && type.isBidirectional())
        connectIncomingEdge(destination, source.getIdentity(), edge.getIdentity());
    } catch (final RuntimeException | Error e) {
      // without an identity the record was not stored, or its save took it back
      if (edge.getIdentity() != null)
        failedHalfway(database, "creating an edge of type '" + type.getName() + "'", e);
      throw e;
    }

    return edge;
  }

  /** Whether a write is asked with no transaction running, on a database that opens one by itself (auto-transaction). */
  private boolean startsOwnTransaction() {
    return database.isAutoTransaction() && !database.isTransactionActive();
  }

  /**
   * Runs an operation of several writes in one transaction of its own. Left to each write, the implicit transaction committed the record
   * of an edge before the lists of its vertices were written, so a failure there had nothing to take back (issue #16036).
   */
  private <T> T inOwnTransaction(final Supplier<T> operation) {
    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    db.begin();
    try {
      final T result = operation.get();
      db.commit();
      return result;
    } catch (final RuntimeException | Error e) {
      try {
        if (db.isTransactionActive())
          db.rollback();
      } catch (final RuntimeException rollbackFailure) {
        // the caller is told why the operation failed, not that its rollback did too
        e.addSuppressed(rollbackFailure);
      }
      throw e;
    }
  }

  private static boolean isDeletedInTransaction(final DatabaseInternal database, final RID rid) {
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null && rid != null && tx.isDeletedInTransaction(rid);
  }

  /** {@link TransactionContext#failedHalfway} of the transaction that runs, if one does. */
  private static void failedHalfway(final DatabaseInternal database, final String operation, final Throwable cause) {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.isActive())
      tx.failedHalfway(operation, cause);
  }

  /**
   * The vertex a new edge is wired to in {@code direction}: {@code given} (the FROM or the TO of the creation), unless the edge's
   * record names another one through an {@code @out} / {@code @in} set among its properties ({@link MutableEdge#setMetadata}).
   * Every reader of the edge trusts the record, so the adjacency lists follow it, as an UPDATE re-points an existing edge: wiring
   * the edge into the lists of {@code given} instead left a record and lists that disagreed, which CHECK DATABASE FIX then
   * resolved by deleting the edge (issue #12247). The named vertex is refused on the same terms as a FROM or TO is.
   * <p>
   * Engine-internal: public only because the SQL {@code ConnectEdgeStep}, which wires an edge after its record was saved, lives in
   * another package. Every other way to create an edge goes through {@link GraphEngine}, which calls it itself.
   *
   * @throws VertexNotFoundException  when the named vertex does not exist or was deleted in this transaction
   * @throws IllegalArgumentException when the named record is not a vertex
   */
  public Identifiable newEdgeEndpoint(final Edge edge, final Vertex.DIRECTION direction, final Identifiable given) {
    final RID named = direction == Vertex.DIRECTION.OUT ? edge.getOut() : edge.getIn();
    if (named == null || named.equals(given.getIdentity()))
      return given;

    final String side = direction == Vertex.DIRECTION.OUT ? "source" : "destination";
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.isDeletedInTransaction(named))
      throw deletedEndpoint(named, side);

    final Record record;
    try {
      record = database.lookupByRID(named, true);
    } catch (final RecordNotFoundException e) {
      throw new VertexNotFoundException("Cannot create an edge whose " + side + " vertex " + named + " does not exist", named, e);
    }
    if (!(record instanceof Vertex vertex))
      throw new IllegalArgumentException("Cannot create an edge whose " + side + " is " + named + ": it is not a vertex");
    if (direction == Vertex.DIRECTION.IN && vertex instanceof LinkedVertex) {
      // #15819: AN EDGE CAN END IN A LINKED DATABASE, ON THE SAME TERMS AS WITH A TO THAT NAMES ITS VERTEX
      if (edge.getType() instanceof EdgeType type && type.isBidirectional())
        checkLinkedDestination(type, named);
      return vertex;
    }
    return getMostUpdatedVertex(asVertexInternal(vertex));
  }

  /**
   * Checks the create grant of an edge type before anything is looked up for the edge (its destination, an edge that exists
   * already), the order a record follows through {@code LocalDatabase.createRecordNoLock}. A lightweight edge owns no record, so
   * this is the first point its grant is asked. Every bucket of a type carries the same access array, so the first one answers
   * for the type.
   */
  private static void checkCreateGrant(final DatabaseInternal database, final EdgeType edgeType) {
    SecurityHelper.checkAccessOnType(database, edgeType, SecurityDatabaseUser.ACCESS.CREATE_RECORD);
  }

  /**
   * Resolves an edge type by name validating its kind. Vertex and edge types share the same schema namespace: using a
   * vertex or document type name where an edge type is required must surface as a clean schema error, not as an
   * internal {@link ClassCastException} (issue #5194).
   */
  private static EdgeType getEdgeType(final DatabaseInternal database, final String edgeTypeName) {
    final DocumentType type = database.getSchema().getType(edgeTypeName);
    if (!(type instanceof EdgeType edgeType))
      throw new SchemaException("Type '" + edgeTypeName + "' is not an edge type (found " +
          (type instanceof VertexType ? "a vertex" : "a document") + " type with the same name)");
    return edgeType;
  }

  public void connectOutgoingEdge(final VertexInternal fromVertex, final Identifiable toVertex, final Edge edge) {
    // A lightweight edge allocates no record, so LocalBucket.createRecord - where CREATE_RECORD is enforced for every
    // other record - never runs for it (issue #9619). This append is the one point every lightweight create passes
    // through (Vertex.newEdge, the deprecated newLightEdge, SQL CREATE EDGE via ConnectEdgeStep, openCypher, Gremlin,
    // the async create task), so the grant is checked here, before either edge list is touched. The RID carries the
    // edge type's first bucket id, and a bucket's id IS its file id (LocalBucket builds every RID it hands out from its
    // fileId, and getBucketById resolves through lookupFile), so it is the key the grant array is indexed on as-is. A
    // record-backed edge was already checked when its record was saved.
    if (edge instanceof LightEdge)
      database.checkPermissionsOnFile(edge.getIdentity().getBucketId(), SecurityDatabaseUser.ACCESS.CREATE_RECORD);

    // No eager modify(): materialising the MutableVertex anchors the vertex page in the transaction, putting
    // the vertex FILE into the commit lock set of EVERY append and serialising all writers on a hot vertex
    // across the whole replication round. The rare paths that really rewrite the vertex record (first chunk,
    // head flip, super-node promotion) call modify() themselves, re-validating the head at that point.
    appendToEdgeList(fromVertex, Vertex.DIRECTION.OUT, edge.getIdentity(), toVertex.getIdentity());
    if (edge instanceof LightEdge) {
      lightEdgeEntryAppended(fromVertex.getIdentity(), Vertex.DIRECTION.OUT, edge.getIdentity().getBucketId(), toVertex.getIdentity());
      // A lightweight edge is an entry in the edge lists of its two vertices and no record of its own: see DeferredExistenceChecks
      DeferredExistenceChecks.lightEdgeConnected(database);
    }
    recordCreated(edge.getType(), edge, fromVertex.getIdentity(), toVertex.getIdentity());
    // EVERY LIGHTWEIGHT EDGE IS CREATED THROUGH HERE (Java API, SQL, Cypher, async): A REGULAR ONE WAS ALREADY REPORTED
    // BY ITS RECORD'S save(). A LISTENER THAT THROWS FAILS THE CREATION, AS A RECORD LISTENER DOES: THE APPEND ABOVE IS
    // IN THE SAME TRANSACTION, SO ITS ROLLBACK TAKES THE EDGE BACK OUT
    // (a caller that handles the failure cannot commit the entry, issue #16036)
    if (edge instanceof LightEdge)
      try {
        for (final EdgeWriteListener listener : edgeWriteListeners)
          listener.onLightEdgeCreated(edge);
      } catch (final RuntimeException | Error e) {
        failedHalfway(database, "creating an edge of type '" + edge.getTypeName() + "'", e);
        throw e;
      }
  }

  /**
   * Creates one outgoing edge from {@code sourceVertex} per connection. The incoming side of each edge follows its edge type, as on
   * {@link #newEdge(VertexInternal, String, Identifiable, Object...)}: an edge of a bidirectional type is wired into the IN list of
   * its destination, an edge of a unidirectional type never is (issue #10268).
   *
   * @param bidirectional {@code false} asks for edges without an incoming side, which only a unidirectional type can hold: a
   *                      connection on a bidirectional type is then refused, as
   *                      {@link MutableVertex#newEdge(String, Identifiable, boolean, Object...)} refuses it. This check runs on
   *                      every connection before any edge of the batch is created, as do the checks of every destination (one
   *                      this transaction deleted, or one of a unidirectional type that does not exist), so these refusals leave
   *                      nothing behind; after a failure met later, once an edge of the batch was created (a property of the next
   *                      one), the caller's transaction cannot be committed (see {@link TransactionContext#failedHalfway}).
   *                      {@code true} is what every type accepts, and a unidirectional type still gets no incoming side.
   *
   * @throws IllegalArgumentException if {@code bidirectional} is {@code false} and a connection names a bidirectional edge type
   */
  public List<Edge> newEdges(VertexInternal sourceVertex, final List<CreateEdgeOperation> connections,
                             final boolean bidirectional) {

    if (connections == null || connections.isEmpty())
      return Collections.emptyList();

    if (startsOwnTransaction()) {
      final VertexInternal source = sourceVertex;
      return inOwnTransaction(() -> newEdges(source, connections, bidirectional));
    }

    final RID sourceVertexRID = sourceVertex.getIdentity();
    checkEndpointsNotDeletedInTransaction(database, sourceVertexRID, null);
    final TransactionContext tx = database.getTransactionIfExists();

    // RESOLVE EVERY TYPE AND CHECK EVERY DESTINATION FIRST: A REFUSED CONNECTION MUST NOT LEAVE THE EDGES BEFORE IT STORED IN THE
    // CALLER'S TRANSACTION, SAVED BUT NOT YET WIRED INTO THE SOURCE'S OUT LIST (issue #10325)
    final int size = connections.size();
    final EdgeType[] edgeTypes = new EdgeType[size];
    for (int i = 0; i < size; ++i) {
      final CreateEdgeOperation connection = connections.get(i);
      final EdgeType edgeType = getEdgeType(database, connection.edgeTypeName);
      checkCreateGrant(database, edgeType);
      if (!bidirectional && edgeType.isBidirectional())
        throw new IllegalArgumentException(unidirectionalEdgeOnBidirectionalTypeMessage(edgeType.getName()));
      final RID destinationRID = connection.destinationVertex.getIdentity();
      checkDestinationNotDeletedInTransaction(tx, destinationRID);
      if (!edgeType.isBidirectional())
        checkUnidirectionalDestinationExists(tx, destinationRID);
      else
        checkLinkedDestination(edgeType, destinationRID);
      edgeTypes[i] = edgeType;
    }

    final List<Edge> edges = new ArrayList<>(size);
    final List<Pair<Identifiable, Identifiable>> outEdgePairs = new ArrayList<>();
    List<Pair<Identifiable, Identifiable>> inEdgePairs = null;

    MutableEdge last = null;
    try {
      for (int i = 0; i < size; ++i) {
        final CreateEdgeOperation connection = connections.get(i);
        final Identifiable destinationVertex = connection.destinationVertex;

        final EdgeType edgeType = edgeTypes[i];

        // THE STORAGE SHAPE IS A PROPERTY OF THE TYPE, NOT OF THE CALL: A LIGHTWEIGHT EDGE TAKES THE SINGLE-EDGE PATH, WHICH REFUSES
        // PROPERTIES, CHECKS UNIQUENESS AND CREATE_RECORD AND NOTIFIES THE LIGHT-EDGE LISTENERS, INSTEAD OF STORING A RECORD (issue #10136)
        if (edgeType.isLightweight()) {
          // AN EARLIER LIGHT EDGE OF THIS BATCH MAY HAVE CREATED THE OUT LIST ON THE TRANSACTION'S COPY OF THE VERTEX: THE UNIQUENESS
          // CHECK HAS TO READ THAT COPY, OR A UNIQUE TYPE ACCEPTS THE SAME PAIR TWICE IN ONE BATCH
          final MutableEdge lightEdge = createEdge(getMostUpdatedVertex(sourceVertex), connection.edgeTypeName, destinationVertex,
              true, null, connection.edgeProperties);
          if (lightEdge != null)
            edges.add(lightEdge);
          continue;
        }

        final MutableEdge edge = new MutableEdge(database, edgeType, sourceVertexRID, destinationVertex.getIdentity());
        last = edge;

        if (connection.edgeProperties != null && connection.edgeProperties.length > 0)
          setProperties(edge, connection.edgeProperties);

        // AN @out / @in AMONG THE PROPERTIES NAMED ANOTHER ENDPOINT FOR THE RECORD: THE LISTS FOLLOW THE RECORD (issue #12247), AND A
        // REFUSED ENDPOINT STORES NOTHING OF THIS EDGE
        final Identifiable source = newEdgeEndpoint(edge, Vertex.DIRECTION.OUT, sourceVertex);
        final Identifiable destination = newEdgeEndpoint(edge, Vertex.DIRECTION.IN, destinationVertex);

        // A REFUSED EDGE HAS NO IDENTITY TO WIRE: IT IS LEFT OUT, AND THE RETURNED LIST HOLDS ONLY THE EDGES CREATED (issue #10085)
        if (!edge.saveReportingVeto())
          continue;

        if (source != sourceVertex) {
          // THE RECORD NAMES ANOTHER SOURCE: THE EDGE BELONGS TO THE OUT LIST OF THAT VERTEX, NOT TO THE BATCH OF sourceVertex
          connectOutgoingEdge((VertexInternal) source, destination, edge);
          if (edgeType.isBidirectional())
            connectIncomingEdge(destination, source.getIdentity(), edge.getIdentity());
          edges.add(edge);
          continue;
        }

        recordCreated(edgeType, edge, sourceVertexRID, destination.getIdentity());

        final Pair<Identifiable, Identifiable> pair = new Pair<>(edge, destination);
        outEdgePairs.add(pair);
        // THE INCOMING SIDE IS A PROPERTY OF THE TYPE, NOT OF THE CALL: A UNIDIRECTIONAL TYPE HAS NONE (issue #10268)
        if (edgeType.isBidirectional()) {
          if (inEdgePairs == null)
            inEdgePairs = new ArrayList<>(size);
          inEdgePairs.add(pair);
        }

        edges.add(edge);
      }

      // EVERY EDGE WAS REFUSED: NOTHING TO WIRE, AND NO EDGE LIST TO CREATE FOR IT
      if (outEdgePairs.isEmpty())
        return edges;

      // No eager modify() - see connectOutgoingEdge.
      // #11590: inside the edge-append window, see appendToEdgeList
      if (tx != null)
        tx.beginEdgeAppend();
      try {
        getOrCreateEdgeList(sourceVertex, Vertex.DIRECTION.OUT).addAll(outEdgePairs);
      } finally {
        if (tx != null)
          tx.endEdgeAppend();
      }

      if (inEdgePairs != null)
        for (int i = 0; i < inEdgePairs.size(); ++i) {
          final Pair<Identifiable, Identifiable> edge = inEdgePairs.get(i);
          // (destination, SOURCE VERTEX, EDGE): THE LAST TWO WERE PASSED SWAPPED, SO THE IN LIST NAMED THE VERTEX AS THE EDGE
          connectIncomingEdge(edge.getSecond(), sourceVertexRID, edge.getFirst().getIdentity());
        }

      return edges;
    } catch (final RuntimeException | Error e) {
      if (!edges.isEmpty() || last != null && last.getIdentity() != null)
        failedHalfway((DatabaseInternal) database, "creating " + size + " edges", e);
      throw e;
    }
  }

  public void connectIncomingEdge(final Identifiable toVertex, final RID fromVertexRID, final RID edgeRID) {
    if (RID.linkOf(toVertex.getIdentity().getBucketId()) > 0) {
      // #15819: WRITTEN IN THE LINKED DATABASE BY THE COMMIT
      if (edgeRID.getPosition() < 0)
        throw lightweightIntoLinkedDatabase(toVertex.getIdentity());
      LinkedCommit.edgeCreated(database, edgeRID, toVertex.getIdentity(), fromVertexRID);
      return;
    }

    // No eager modify() - see connectOutgoingEdge. On a super-node target the eager MutableVertex would
    // serialise every concurrent append on the target vertex file's commit lock, which measured as THE
    // bottleneck (all writers queueing one replication round each) regardless of the edge-list layout.
    appendToEdgeList(asVertexInternal(toVertex), Vertex.DIRECTION.IN, edgeRID, fromVertexRID);
    // ONLY THE RID REACHES HERE: A LIGHTWEIGHT EDGE HAS NO RECORD, SO ITS RID CARRIES A NEGATIVE POSITION (see disconnectEndpoint)
    if (edgeRID.getPosition() < 0)
      lightEdgeEntryAppended(toVertex.getIdentity(), Vertex.DIRECTION.IN, edgeRID.getBucketId(), fromVertexRID);
  }

  /** Takes the entry of {@code edgeRID}, an edge of a linked database, out of the incoming list of {@code vertex} (issue #15819). */
  public void disconnectIncomingEdge(final Vertex vertex, final RID edgeRID) {
    final EdgeLinkedList list = getEdgeHeadChunkForWrite(getMostUpdatedVertex(asVertexInternal(vertex)), Vertex.DIRECTION.IN);
    if (list != null)
      list.removeEdgeRID(edgeRID);
  }

  static UnsupportedOperationException lightweightIntoLinkedDatabase(final RID destination) {
    return new UnsupportedOperationException("An edge of a LIGHTWEIGHT type cannot end in " + destination
        + ", a vertex of a linked database, unless the type is UNIDIRECTIONAL");
  }

  /** Refuses, before anything is stored, an edge whose destination is in a linked database that cannot hold its other end (issue #15819). */
  private void checkLinkedDestination(final EdgeType type, final RID destination) {
    if (destination == null || RID.linkOf(destination.getBucketId()) == 0)
      return;
    if (type.isLightweight())
      throw lightweightIntoLinkedDatabase(destination);
    LinkedCommit.checkDestination(database, destination);
    checkUnidirectionalDestinationExists(null, destination);
  }

  /**
   * Counts a lightweight edge entry appended by this transaction to the edge list of {@code vertex} in {@code direction}, so
   * that removing it again is not taken for the removal of a committed twin (#10315, see {@link #checkLightEdgeListNotStale}).
   * An entry with an endpoint this transaction created is not counted: no concurrent commit can append a twin of it, the
   * other transaction cannot reach that vertex, so its removals can never hide a stale view. That keeps a bulk load of new
   * vertices and their edges out of the map.
   */
  private void lightEdgeEntryAppended(final RID vertex, final Vertex.DIRECTION direction, final int edgeTypeBucketId,
      final RID neighbour) {
    if (database.getTransactionIfExists() instanceof TransactionContext tx && !tx.isCreatedInTransaction(vertex)
        && !tx.isCreatedInTransaction(neighbour))
      tx.lightEdgeEntryAppended(new TransactionContext.LightEdgeEntry(vertex, direction == Vertex.DIRECTION.OUT, edgeTypeBucketId,
          neighbour));
  }

  /**
   * Resolves an {@link Identifiable} edge endpoint to a {@link VertexInternal}, unwrapping any {@link Vertex} that is
   * not itself a {@code VertexInternal}. Notably {@link SynchronizedVertex} - the wrapper used to share a cached
   * vertex across threads - is a {@code Vertex} whose {@code asVertex()} returns the wrapper itself, so a direct
   * {@code (VertexInternal) toVertex.asVertex()} threw {@link ClassCastException} when a cached vertex was passed as an
   * edge target (e.g. {@code from.newEdge(type, cachedVertex)}). {@link Identifiable#getRecord()} delegates to the real
   * underlying record, giving back the {@code VertexInternal} the edge-list machinery needs.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static VertexInternal asVertexInternal(final Identifiable identifiable) {
    final Vertex vertex = identifiable.asVertex();
    if (vertex instanceof LinkedVertex)
      throw DatabaseLinks.readOnly("Writing the edges of", vertex.getIdentity());
    return vertex instanceof VertexInternal vertexInternal ? vertexInternal : (VertexInternal) vertex.getRecord();
  }

  /**
   * Rebuilds the OUT and/or IN adjacency list of each given vertex from scratch, by scanning every edge type in the
   * schema for edges whose {@code out}/{@code in} endpoint names one of the given vertex RIDs, and re-adding each
   * match found. Used by an emergency vertex restore (a freshly recreated vertex shell has no edges of its own;
   * this finds every surviving edge that still names it) - see {@link #restoreVertexAt}.
   * <p>
   * A LIGHTWEIGHT edge has no record for that scan to find (#10407). One of a bidirectional type is stored in both
   * endpoints' lists, so the copy in the far endpoint's list is what rebuilds it, see {@link #forEachLightEdgeFarCopy}. One
   * of a unidirectional type leaving a rebuilt vertex was stored in that vertex's own list only and cannot come back:
   * {@link #lightEdgeTypesWithoutFarCopy} names the types that may have lost edges that way.
   * <p>
   * {@code GraphDatabaseChecker}'s own rebuild-from-surviving-edges repair keeps a separate, near-identical
   * implementation of the record scan rather than calling this: it additionally excludes edges the same FIX pass is
   * about to delete and warns per unreadable edge, both of which need its {@code CheckReport}. Keep the two in sync by
   * hand if the scan-and-rewire mechanics change here. The lightweight walk is shared.
   * <p>
   * A rebuilt vertex ends up with a brand-new chain; any old, now-orphaned chunks it used to point at are left
   * untouched on disk (harmless - reclaimed by compaction). An edge this transaction cannot read is skipped, not
   * fatal: the surviving, readable edges still reconnect.
   *
   * @return the number of outgoing and incoming edge entries reconnected (index 0 = out, 1 = in), and how many of them
   * were lightweight (index 2 = out, 3 = in)
   */
  public long[] reconnectEdgesFromSurvivors(final Set<RID> reconnectOutVertices, final Set<RID> reconnectInVertices) {
    final List<EdgeType> edgeTypes = new ArrayList<>();
    for (final DocumentType schemaType : database.getSchema().getTypes())
      if (schemaType instanceof EdgeType t)
        edgeTypes.add(t);

    final List<Edge> outEdgesToReconnect = new ArrayList<>();
    final List<Edge> inEdgesToReconnect = new ArrayList<>();

    for (final EdgeType edgeType : edgeTypes) {
      final boolean bidirectional = edgeType.isBidirectional();
      database.scanType(edgeType.getName(), false, record -> {
        try {
          final Edge e = record.asEdge(true);
          if (reconnectOutVertices.contains(e.getOut()))
            outEdgesToReconnect.add(e);
          // A unidirectional edge is never stored in the target's IN list: rebuilding it there would invent
          // adjacency that never existed.
          if (bidirectional && reconnectInVertices.contains(e.getIn()))
            inEdgesToReconnect.add(e);
        } catch (final Exception ignore) {
          // Unreadable edge record: skip it, the surviving edges still reconnect.
        }
        return true;
      }, (rid, exception) -> true);
    }

    // COLLECTED BEFORE ANYTHING IS WRITTEN: THE WALK SCANS THE VERTEX BUCKETS, WHICH THE WRITES BELOW MODIFY. PRIMITIVE TRIPLES
    // PER DIRECTION: A RESTORED HUB CAN HAVE MILLIONS OF LIGHTWEIGHT EDGES
    final PendingLinks lightOut = new PendingLinks(database);
    final PendingLinks lightIn = new PendingLinks(database);
    forEachLightEdgeFarCopy(reconnectOutVertices, reconnectInVertices,
        (vertex, direction, edgeRID, farVertex) -> (direction == Vertex.DIRECTION.OUT ? lightOut : lightIn).add(vertex, edgeRID,
            farVertex));

    for (final Edge e : outEdgesToReconnect) {
      final MutableVertex vertex = e.getOutVertex().modify();
      appendToEdgeList(vertex, Vertex.DIRECTION.OUT, e.getIdentity(), e.getIn());
    }

    for (final Edge e : inEdgesToReconnect) {
      final MutableVertex vertex = e.getInVertex().modify();
      appendToEdgeList(vertex, Vertex.DIRECTION.IN, e.getIdentity(), e.getOut());
    }

    relinkAll(lightOut, Vertex.DIRECTION.OUT);
    relinkAll(lightIn, Vertex.DIRECTION.IN);

    return new long[] { outEdgesToReconnect.size() + lightOut.size(), inEdgesToReconnect.size() + lightIn.size(), lightOut.size(),
        lightIn.size() };
  }

  private void relinkAll(final PendingLinks links, final Vertex.DIRECTION direction) {
    for (int i = 0; i < links.size(); i++)
      relinkEdgeListEntry(links.vertex(i).asVertex(true), direction, links.edge(i), links.other(i));
  }

  /** Receives a lightweight edge entry that belongs in a list being rebuilt, see {@link #forEachLightEdgeFarCopy}. */
  @FunctionalInterface
  interface LightEdgeFarCopyConsumer {
    /**
     * @param vertex    the vertex whose list is being rebuilt
     * @param direction the list of {@code vertex} the entry belongs in
     * @param edgeRID   the lightweight edge's RID, as the far endpoint's list stores it
     * @param farVertex the other endpoint, whose list the copy was read from
     */
    void accept(RID vertex, Vertex.DIRECTION direction, RID edgeRID, RID farVertex);
  }

  /**
   * Finds, in the lists of every vertex, the copies of the LIGHTWEIGHT edges the given vertices had in the lists being
   * rebuilt (#10406, #10407). A lightweight edge has no record, so a rebuild from the edge records cannot see it; one of a
   * BIDIRECTIONAL type is stored in both endpoints' lists, though:
   * <ul>
   * <li>{@code v -> x}, needed in {@code v}'s OUT list, is the entry {@code (edge, v)} of {@code x}'s IN list;</li>
   * <li>{@code y -> v}, needed in {@code v}'s IN list, is the entry {@code (edge, v)} of {@code y}'s OUT list.</li>
   * </ul>
   * Each entry is handed to the consumer with the multiplicity the far lists hold: a lightweight type that is not unique
   * can link the same pair more than once.
   * <p>
   * A FULL WALK of the adjacency of every vertex, so meant for the repairs only, and only the side that can answer is
   * walked: the IN lists when an OUT list is rebuilt, the OUT lists when an IN list is. A far list that is itself being
   * rebuilt is not read - whatever it still holds is the caller's to carry over. A list is read chain by chain, best effort
   * ({@link #readEdgeListEntries}), so an unreadable part of a far list costs only the copies it held.
   * <p>
   * A lightweight SELF-LOOP {@code v -> v} is stored in {@code v}'s own two lists, so the far copy of one is in the other.
   * It is found when only one of them is being rebuilt (the usual shape for {@code CHECK DATABASE FIX}, where the other
   * list is readable), and lost when both are: on {@code RESTORE VERTEX}, where the vertex and both its lists are gone,
   * nothing holds a copy any more.
   * <p>
   * A unidirectional lightweight edge has no far copy, and none is invented: an entry of an edge type that is gone or is
   * not bidirectional is skipped.
   */
  void forEachLightEdgeFarCopy(final Set<RID> outVertices, final Set<RID> inVertices,
      final LightEdgeFarCopyConsumer consumer) {
    if (outVertices.isEmpty() && inVertices.isEmpty())
      return;

    // THE BUCKETS A LIGHTWEIGHT EDGE OF A BIDIRECTIONAL TYPE CAN NAME. EVERY BIDIRECTIONAL TYPE, NOT ONLY THE ONES DECLARED
    // LIGHTWEIGHT: THE DEPRECATED newLightEdge() STORES A LIGHTWEIGHT ENTRY UNDER A REGULAR TYPE TOO. NONE, NOTHING TO FIND
    final IntHashSet bidirectionalBuckets = new IntHashSet();
    final List<String> vertexTypes = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes())
      if (type instanceof VertexType)
        vertexTypes.add(type.getName());
      else if (type instanceof EdgeType edgeType && edgeType.isBidirectional())
        for (final int bucketId : edgeType.getBucketIds(false))
          bidirectionalBuckets.add(bucketId);
    if (bidirectionalBuckets.isEmpty())
      return;

    final long[] walked = new long[WALK_COUNTERS];
    final long beginTime = System.currentTimeMillis();

    // ONE WALK PER SIDE: AN OUT LIST BEING REBUILT IS READ FROM THE FAR IN LISTS, AN IN LIST FROM THE FAR OUT LISTS
    for (final Vertex.DIRECTION targetDirection : OUT_AND_IN) {
      final Set<RID> targets = targetDirection == Vertex.DIRECTION.OUT ? outVertices : inVertices;
      if (targets.isEmpty())
        continue;
      // AN OUT LIST BEING REBUILT IS FED BY THE FAR IN LISTS, AN IN LIST BY THE FAR OUT LISTS
      final Vertex.DIRECTION farDirection = targetDirection == Vertex.DIRECTION.OUT ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT;
      final Set<RID> farListsBeingRebuilt = targetDirection == Vertex.DIRECTION.OUT ? inVertices : outVertices;

      for (final String vertexType : vertexTypes)
        database.scanType(vertexType, false, record -> {
          if (farListsBeingRebuilt.contains(record.getIdentity()))
            return true;
          final VertexInternal far;
          try {
            far = (VertexInternal) record.asVertex(true);
          } catch (final Exception e) {
            // AN UNREADABLE VERTEX HOLDS NO COPY ANYBODY CAN READ: COUNTED, SO A PARTIAL RECOVERY IS VISIBLE
            ++walked[WALK_UNREADABLE_VERTICES];
            return true;
          }
          final RID farRID = far.getIdentity();
          ++walked[WALK_LISTS];
          final Exception unreadable = readEdgeListEntries(far, farDirection, (edgeRID, neighbour) -> {
            if (edgeRID != null && neighbour != null && edgeRID.getPosition() < 0 && bidirectionalBuckets.contains(
                edgeRID.getBucketId()) && targets.contains(neighbour)) {
              ++walked[WALK_COPIES];
              consumer.accept(neighbour, targetDirection, edgeRID, farRID);
            }
          });
          if (unreadable != null)
            ++walked[WALK_UNREADABLE_LISTS];
          return true;
        }, (rid, exception) -> {
          ++walked[WALK_UNREADABLE_VERTICES];
          return true;
        });
    }

    // A COPY IN AN UNREADABLE VERTEX OR LIST IS NOT FOUND: SAID AT WARNING, AS THE RECOVERY MAY BE PARTIAL. THE WALK'S COST AT FINE
    if (walked[WALK_UNREADABLE_VERTICES] > 0 || walked[WALK_UNREADABLE_LISTS] > 0)
      LogManager.instance().log(this, Level.WARNING,
          "Searching the lightweight edges of the edge lists being rebuilt: %d vertex record(s) and %d edge list(s) could not "
              + "be read, a lightweight edge whose only copy was there is not recovered", walked[WALK_UNREADABLE_VERTICES],
          walked[WALK_UNREADABLE_LISTS]);
    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE, "Found %d lightweight edge copies walking %d edge lists in %d ms",
          walked[WALK_COPIES], walked[WALK_LISTS], System.currentTimeMillis() - beginTime);
  }

  private static final Vertex.DIRECTION[] OUT_AND_IN               = { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN };
  // THE COUNTERS OF forEachLightEdgeFarCopy, ONE long[] RATHER THAN FOUR CAPTURED HOLDERS
  private static final int                WALK_LISTS               = 0;
  private static final int                WALK_COPIES              = 1;
  private static final int                WALK_UNREADABLE_VERTICES = 2;
  private static final int                WALK_UNREADABLE_LISTS    = 3;
  private static final int                WALK_COUNTERS            = 4;

  /**
   * The LIGHTWEIGHT edge types in which the rebuild of an OUT list may have lost an edge for good (#10407): a
   * unidirectional lightweight edge is stored only in its source's OUT list, so no other list holds a copy of it.
   */
  public List<String> lightEdgeTypesWithoutFarCopy() {
    final List<String> names = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes())
      if (type instanceof EdgeType edgeType && edgeType.isLightweight() && !edgeType.isBidirectional())
        names.add(edgeType.getName());
    return names;
  }

  /**
   * Reads every entry of the edge list of {@code vertex} in {@code direction} into {@code consumer} as (edge, other
   * endpoint), BEST EFFORT, for the repairs that read lists they cannot trust (#10377, #10406): every chain is read on its
   * own - the single chain of the classic layout, each stripe chain of a promoted list - and a chain that fails is read up
   * to where it fails, so a lost chunk or stripe costs only the entries it held.
   *
   * @return the first failure met, or null when the whole list was read
   */
  Exception readEdgeListEntries(final VertexInternal vertex, final Vertex.DIRECTION direction,
      final BiConsumer<RID, RID> consumer) {
    final RID head;
    try {
      head = direction == Vertex.DIRECTION.OUT ? vertex.getOutEdgesHeadChunk() : vertex.getInEdgesHeadChunk();
    } catch (final Exception e) {
      return e;
    }
    if (head == null)
      return null;

    Exception firstError = null;
    final List<RID> chainHeads = new ArrayList<>();
    try {
      if (database.lookupByRID(head, true) instanceof StripeDirectory directory) {
        for (int g = directory.getGenerationCount() - 1; g >= 0; g--)
          for (int s = 0; s < directory.getStripes(g); s++) {
            final RID chainHead = directory.getHead(g, s);
            if (chainHead != null)
              chainHeads.add(chainHead);
          }
      } else
        chainHeads.add(head);
    } catch (final Exception e) {
      firstError = e;
    }

    for (final RID chainHead : chainHeads) {
      try {
        final EdgeLinkedList chain = new EdgeLinkedList(vertex, direction, (EdgeSegment) database.lookupByRID(chainHead, true));
        final Iterator<Pair<RID, RID>> entries = chain.entryIterator();
        while (entries.hasNext()) {
          final Pair<RID, RID> entry = entries.next();
          consumer.accept(entry.getFirst(), entry.getSecond());
        }
      } catch (final Exception e) {
        if (firstError == null)
          firstError = e;
      }
    }
    return firstError;
  }

  /**
   * Re-adds one entry a repair recovered to the edge list of {@code vertex} (#10406, #10407), with the bookkeeping a
   * lightweight entry appended by a transaction needs (see {@link #lightEdgeEntryAppended}).
   */
  void relinkEdgeListEntry(final Vertex vertex, final Vertex.DIRECTION direction, final RID edgeRID, final RID other) {
    appendToEdgeList(vertex.modify(), direction, edgeRID, other);
    if (edgeRID.getPosition() < 0)
      lightEdgeEntryAppended(vertex.getIdentity(), direction, edgeRID.getBucketId(), other);
  }

  /**
   * Emergency repair: recreates an empty vertex shell of type {@code typeName} at the exact RID {@code targetRid}
   * used to hold, then immediately rebuilds its adjacency from surviving edge records via
   * {@link #reconnectEdgesFromSurvivors}, unconditionally - it does not rely on {@code CHECK DATABASE}'s
   * corruption heuristics, which never flag a freshly created, legitimately edge-less vertex as needing a rebuild.
   * <p>
   * Restores graph STRUCTURE only: {@code targetRid}'s original property values are not recoverable from its
   * edges and are not set here (the caller may set them afterward if known from another source). Refuses if the
   * slot is occupied (see {@link LocalBucket#restoreRecordAtPosition}) or if {@code typeName} does not own
   * {@code targetRid}'s bucket.
   * <p>
   * The type's schema applies in full (#6127, see {@link DatabaseInternal#restoreRecord}), so on a type with
   * MANDATORY properties the property-less shell this builds is refused with a {@link ValidationException}: use
   * {@code RESTORE VERTEX ... SET ...} instead, which lets the caller supply them.
   * <p>
   * The create events therefore fire on the bare vertex, before {@link #reconnectEdgesFromSurvivors} runs - see
   * {@code RestoreVertexStatement}'s javadoc for why that ordering is deliberate and what it means for a trigger
   * that derives anything from adjacency.
   */
  public Vertex restoreVertexAt(final RID targetRid, final String typeName) {
    final DocumentType type = database.getSchema().getType(typeName);
    if (!(type instanceof VertexType))
      throw new IllegalArgumentException("Type '" + typeName + "' is not a vertex type");
    if (type.getBucketIds(true).stream().noneMatch(id -> id == targetRid.getBucketId()))
      throw new IllegalArgumentException(
          "Type '" + typeName + "' does not own bucket " + targetRid.getBucketId() + ", cannot restore " + targetRid + " as this type");

    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(targetRid.getBucketId());
    final MutableVertex shell = database.newVertex(typeName);
    // The physical page write plus everything a create folds on top of it: the bucket record-count delta count(*)
    // reads (#6069), the transaction record cache, and the index entries (#6120). The SQL RESTORE statements go
    // through the same call - that shared bookkeeping is why it lives on the database and not at each call site.
    database.restoreRecord(shell, bucket, targetRid.getPosition());

    final Set<RID> asSet = Set.of(targetRid);
    final long[] counts = reconnectEdgesFromSurvivors(asSet, asSet);

    LogManager.instance().log(this, Level.WARNING,
        "Restored vertex %s (type=%s): reconnected %d outgoing and %d incoming edge(s), %d and %d of them lightweight, from surviving records and lists",
        null, targetRid, typeName, counts[0], counts[1], counts[2], counts[3]);
    // INFO, NOT WARNING: THE SCHEMA SAYS ONLY THAT SUCH EDGES CAN EXIST, NOT THAT THIS VERTEX HAD ANY
    final List<String> unrecoverable = lightEdgeTypesWithoutFarCopy();
    if (!unrecoverable.isEmpty())
      LogManager.instance().log(this, Level.INFO,
          "Restored vertex %s: any outgoing lightweight edge it had of the unidirectional type(s) %s, and any lightweight self-loop, was stored only in its own lists and cannot be restored",
          null, targetRid, unrecoverable);

    return targetRid.asVertex(true);
  }

  /**
   * Appends one entry to the edge list of {@code vertex} in {@code direction}, as {@code getOrCreateEdgeList(vertex,
   * direction).add(edgeRID, otherRID)} does, inside the transaction's edge-append window (#11590): the reads the append makes for
   * itself, the head pointer and the chunk it appends to, are not taken for reads of the application, which the commit-time merges
   * validate. A blind append to a chunk another transaction appended to meanwhile still merges.
   */
  private void appendToEdgeList(final VertexInternal vertex, final Vertex.DIRECTION direction, final RID edgeRID,
      final RID otherRID) {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx == null) {
      getOrCreateEdgeList(vertex, direction).add(edgeRID, otherRID);
      return;
    }
    tx.beginEdgeAppend();
    try {
      getOrCreateEdgeList(vertex, direction).add(edgeRID, otherRID);
    } finally {
      tx.endEdgeAppend();
    }
  }

  /**
   * Loads (or lazily creates) the edge list of a vertex for a WRITE operation, dispatching on the head record's
   * type: a classic {@link EdgeSegment} chain yields an {@link EdgeLinkedList}, a {@link StripeDirectory}
   * (super-node promoted vertex, #5156) yields a {@link StripedEdgeList}. The head page is anchored in the
   * transaction at read time (#5147/#5153).
   * <p>
   * #6586: every read of the VERTEX RECORD here is guarded, and a missing one is told apart from a missing CHUNK by
   * the same evidence #6572 used on the removal side - the RID the {@link RecordNotFoundException} names. The head
   * pointer used to be read OUTSIDE the {@code try}, so on a not-yet-materialised handle to a record that is gone
   * (the usual shape: {@code connectIncomingEdge} resolving the TARGET of a new edge, which arrives as a lazy
   * handle) the lazy load escaped as a bare {@code Record #x:y not found} - correct as a verdict, and mute as a
   * diagnosis. It now answers {@link #missingVertexOnEdgeListWrite}, exactly as {@link #getEdgeHeadChunkForWrite}
   * does for the same fact on the other side of the same list.
   */
  public EdgeLinkedList getOrCreateEdgeList(VertexInternal vertex, final Vertex.DIRECTION direction) {
    // Resolve the transaction's own WRITTEN copy of the vertex first (a cache lookup, NO page anchoring):
    // head-pointer updates are DEFERRED, so the freshest head may live only in the transaction's
    // updated-records. Reading a stale head from an older immutable copy would re-create or re-flip the chain
    // and orphan chunks appended earlier in this same transaction (lost edges). Read-only cached copies are
    // deliberately NOT consulted (see TransactionContext.getWrittenRecord).
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null) {
      final Record inTx = tx.getWrittenRecord(vertex.getIdentity());
      if (inTx instanceof VertexInternal inTxVertex && inTx != vertex)
        vertex = inTxVertex;
    }

    final RID vertexRID = vertex.getIdentity();

    final RID headRID;
    try {
      // INSIDE a try since #6586: on a lazy handle this is the read that loads the vertex record, so it is where a
      // vertex that no longer exists surfaces - one frame before the head-chunk lookup the catch below was written
      // for. A multi-page vertex body whose continuation chunk is not visible yet reaches here too, and that one IS
      // the publication window, so the two are separated by the RID the not-found names rather than by the site.
      headRID = direction == Vertex.DIRECTION.OUT ? vertex.peekOutEdgesHeadChunk() : vertex.peekInEdgesHeadChunk();
    } catch (final RecordNotFoundException e) {
      if (vertexRID != null && vertexRID.equals(e.getRID()))
        throw missingVertexOnEdgeListWrite(vertexRID, direction, e);
      // DEFENSIVE, and stated so nobody hunts for the case that reaches it: a not-found from THIS read naming a
      // record other than the vertex would have to be a continuation chunk of a multi-page vertex body, which the
      // loader reports as BrokenChunkChainException or as a conflict of its own (#6258) rather than as a bare
      // not-found. It is converted rather than rethrown because the policy for an unidentified missing record on a
      // path about to WRITE a list is #5670's - retry, do not skip the write - and that is the one thing this arm
      // must not get wrong if it ever does become reachable.
      throw new ConcurrentModificationException(
          "Vertex " + vertexRID + " is not fully visible yet (concurrent commit in flight), so its " + direction
              + " edge list cannot be extended: " + e.getMessage(), e);
    }

    if (headRID != null)
      try {
        // The transaction's own WRITTEN copy of the head (multi-append transaction) is authoritative: its
        // pending appends live only in that object until commit, and its page is already anchored.
        if (tx != null && tx.getWrittenRecord(headRID) instanceof EdgeSegment written)
          return new EdgeLinkedList(vertex, direction, written);

        // #12644: BEFORE the read below, which records a read of the transaction's own image that the commit-time merges would hold
        // against it. A head the committed page has and the transaction's image of its page cannot hold is not a publication
        // in flight: no wait makes it visible, so the list is extended without reading the head
        if (tx != null) {
          final LocalBucket hiddenHeadBucket = (LocalBucket) database.getSchema().getBucketById(headRID.getBucketId());
          if (hiddenHeadBucket.isRecordHiddenByOwnPageImage(headRID))
            return extendListInFrontOfHiddenHead(vertex, direction, headRID, hiddenHeadBucket);
        }

        final Record head = database.lookupByRID(headRID, true);
        if (head instanceof StripeDirectory directory)
          // DO NOT anchor the directory page here: an anchored-but-unmodified page still contributes its FILE
          // to the commit lock set, serialising every striped append through the directory's file across the
          // replication round. StripedEdgeList anchors it only on slot writes (~1/1000 appends).
          return new StripedEdgeList(vertex, direction, directory);
        // CLASSIC list: anchor the head chunk page at read time (#5147) - it is about to be appended to -
        // and RE-READ the chunk THROUGH the anchored page, bypassing the record cache: the dispatch read
        // above happened BEFORE the anchor, so a concurrent commit publishing in between would leave a
        // one-version-older buffer paired with the fresh page version, and writing that stale buffer back
        // at commit would silently erase the concurrent append (no MVCC conflict - the version matches).
        anchorHeadChunkPage(headRID);
        final LocalBucket headBucket = (LocalBucket) database.getSchema().getBucketById(headRID.getBucketId());
        return new EdgeLinkedList(vertex, direction,
            new MutableEdgeSegment(database, headRID, headBucket.getRecord(headRID).copyOfContent()));
      } catch (final RecordNotFoundException e) {
        // TRANSIENT by construction: a concurrent commit publishes its pages one file at a time and this
        // reader takes no commit lock, so the vertex page can expose the new head RID a moment before the
        // head chunk's page is visible. Surface a retryable conflict so the transaction retry re-reads a
        // consistent view. The previous behaviour - resetting the head to a fresh chunk - ORPHANED the whole
        // existing list here (silent edge loss) whenever this window was hit.
        throw new ConcurrentModificationException(
            "Edge list " + direction + " head chunk " + headRID + " of vertex " + vertex.getIdentity()
                + " not visible yet (concurrent commit in flight)", e);
      }

    // FIRST EDGE IN THIS DIRECTION: the vertex record itself is rewritten (head pointer), so materialise the
    // mutable copy only now - anchoring the vertex page is correct here because the vertex is in the write set.
    // modify() reloads the record when it is not already part of the transaction: re-check the head, a
    // concurrent transaction may have created it in the meantime.
    final MutableVertex mutable;
    try {
      mutable = vertex.modify();
    } catch (final RecordNotFoundException e) {
      // #6586: modify() RELOADS a handle the transaction does not already hold, so a vertex whose head pointer was
      // answered from a buffer materialised earlier - which touches no bucket and therefore raises nothing above -
      // is discovered here instead. Same fact, same answer.
      if (vertexRID != null && vertexRID.equals(e.getRID()))
        throw missingVertexOnEdgeListWrite(vertexRID, direction, e);
      // The "some OTHER record" case is rethrown here where the head read above converts it to a conflict, and the
      // asymmetry is deliberate rather than an omission. Up there the read is the FIRST thing this method does, so
      // an unidentified missing record has to be answered by the policy for a list write that has not begun -
      // #5670's, retry rather than skip. Down here the vertex has already been read successfully once, three lines
      // up, so a not-found naming anything else is not a fact about this list at all; re-typing it as a conflict on
      // this list would be inventing a diagnosis, which is the whole thing #6586 is about not doing.
      throw e;
    }
    final RID reloadedHead = direction == Vertex.DIRECTION.OUT ? mutable.peekOutEdgesHeadChunk() : mutable.peekInEdgesHeadChunk();
    if (reloadedHead != null)
      return getOrCreateEdgeList(mutable, direction);

    final MutableEdgeSegment chunk = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(0));
    database.createRecord(chunk, getEdgesBucketName(mutable.getIdentity().getBucketId(), direction));

    writeEdgeListHead(database, mutable, direction, chunk.getIdentity());

    return new EdgeLinkedList(mutable, direction, chunk);
  }

  /**
   * The list of {@code vertex} in {@code direction} whose head chunk {@code hiddenHeadRID} the committed page holds and the
   * transaction's own image of its page does not (#12644): a commit created the chunk on a page the transaction had already
   * pinned. The chunk cannot be appended to, the write would go through that image, which has no slot for it. A new chunk is put in
   * front of it instead, linked to it by its RID and made the head of the vertex, the shape {@link EdgeLinkedList#add} gives a full
   * head, and the entry goes there. The hidden chunk is never read through the image nor written.
   * <p>
   * A directory of a super node is the one head that is not a chunk: the stripes it lists are in buckets of their own, and the
   * transaction reads it from the committed page. A write of the directory itself, which takes one append in a thousand, finds the
   * slot missing in the image and is refused as a conflict at that point.
   */
  private EdgeLinkedList extendListInFrontOfHiddenHead(final VertexInternal vertex, final Vertex.DIRECTION direction,
      final RID hiddenHeadRID, final LocalBucket headBucket) {
    final Binary committedHead = headBucket.getRecordFromCommittedPage(hiddenHeadRID);
    if (committedHead == null || committedHead.size() == 0)
      // gone since the check: the same refusal the read of a head that is not there gets
      throw new ConcurrentModificationException(
          "Edge list " + direction + " head chunk " + hiddenHeadRID + " of vertex " + vertex.getIdentity()
              + " not visible yet (concurrent commit in flight)");

    if (committedHead.getByte(0) == StripeDirectory.RECORD_TYPE)
      return new StripedEdgeList(vertex, direction, new StripeDirectory(database, hiddenHeadRID, committedHead.copyOfContent()));

    final MutableVertex mutable;
    try {
      mutable = vertex.modify();
    } catch (final RecordNotFoundException e) {
      if (vertex.getIdentity() != null && vertex.getIdentity().equals(e.getRID()))
        throw missingVertexOnEdgeListWrite(vertex.getIdentity(), direction, e);
      throw e;
    }
    final RID reloadedHead = direction == Vertex.DIRECTION.OUT ? mutable.peekOutEdgesHeadChunk() : mutable.peekInEdgesHeadChunk();
    if (!hiddenHeadRID.equals(reloadedHead))
      // a concurrent commit moved the head since it was read: look again from the one the vertex has now. Each pass starts from a
      // head newer than the last, which only a commit can make, and the vertex was just reloaded (it is in the transaction now), so
      // it ends as soon as the head stops moving, as the same recursion of the first-edge branch does
      return getOrCreateEdgeList(mutable, direction);

    final MutableEdgeSegment chunk = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(committedHead.size()));
    chunk.setPrevious(hiddenHeadRID);
    database.createRecord(chunk, headBucket.getName());

    writeEdgeListHead(database, mutable, direction, chunk.getIdentity());

    return new EdgeLinkedList(mutable, direction, chunk);
  }

  /**
   * Points a vertex's edge list of one direction at a new head (its first segment, a newer segment, a stripe directory). The
   * vertex's own bookkeeping rather than an update of it, so it is written without events (issue #10207): announced as an
   * update, it fired the vertex's UPDATE triggers on some edge creations and not on others, and a BEFORE UPDATE veto dropped the
   * pointer, which left the new edge an orphan no traversal of the vertex reached.
   * <p>
   * The instance written is the caller's, so property edits it carries would ride along. Edits of an instance the transaction
   * already holds are the transaction's: they are committed with it whether or not an edge is added. An instance the
   * transaction does not hold yet would be brought into it by this write, and its edits committed unannounced, past a BEFORE
   * UPDATE trigger that validates them: those are saved first, through the ordinary update and its events. Vetoed, they are
   * discarded, as a vetoed save never applies them, and the pointer is written alone.
   */
  static void writeEdgeListHead(final DatabaseInternal database, final MutableVertex vertex, final Vertex.DIRECTION direction,
      final RID head) {
    saveUnannouncedEdits(database, vertex);

    if (direction == Vertex.DIRECTION.OUT)
      vertex.setOutEdgesHeadChunk(head);
    else
      vertex.setInEdgesHeadChunk(head);
    database.updateRecordWithoutEvents(vertex);
  }

  /** The first half of {@link #writeEdgeListHead}, for a caller that queues the write of the pointer itself. */
  static void saveUnannouncedEdits(final DatabaseInternal database, final MutableVertex vertex) {
    if (!vertex.isDirty())
      return;
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.getWrittenRecord(vertex.getIdentity()) == vertex)
      return;
    if (!database.updateRecordReportingVeto(vertex))
      vertex.reload();
  }

  public EdgeSegment createInEdgeChunk(final MutableVertex toVertex) {
    RID inEdgesHeadChunk = toVertex.peekInEdgesHeadChunk();

    EdgeSegment inChunk = null;
    if (inEdgesHeadChunk != null)
      try {
        anchorHeadChunkPage(inEdgesHeadChunk);
        inChunk = (EdgeSegment) database.lookupByRID(inEdgesHeadChunk, true);
      } catch (final RecordNotFoundException e) {
        LogManager.instance()
            .log(this, Level.SEVERE, "Record %s (inEdgesHeadChunk) not found on vertex %s. Creating a new one",
                inEdgesHeadChunk,
                toVertex);
        inEdgesHeadChunk = null;
      }

    if (inEdgesHeadChunk == null) {
      inChunk = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(0));
      database.createRecord(inChunk, getEdgesBucketName(toVertex.getIdentity().getBucketId(), Vertex.DIRECTION.IN));
      inEdgesHeadChunk = inChunk.getIdentity();

      writeEdgeListHead(database, toVertex, Vertex.DIRECTION.IN, inEdgesHeadChunk);
    }

    return inChunk;
  }

  public EdgeSegment createOutEdgeChunk(final MutableVertex fromVertex) {
    RID outEdgesHeadChunk = fromVertex.peekOutEdgesHeadChunk();

    EdgeSegment outChunk = null;
    if (outEdgesHeadChunk != null)
      try {
        anchorHeadChunkPage(outEdgesHeadChunk);
        outChunk = (EdgeSegment) database.lookupByRID(outEdgesHeadChunk, true);
      } catch (final RecordNotFoundException e) {
        LogManager.instance()
            .log(this, Level.SEVERE, "Record %s (outEdgesHeadChunk) not found on vertex %s. Creating a new one",
                outEdgesHeadChunk,
                fromVertex.getIdentity());
        outEdgesHeadChunk = null;
      }

    if (outEdgesHeadChunk == null) {
      outChunk = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(0));
      database.createRecord(outChunk, getEdgesBucketName(fromVertex.getIdentity().getBucketId(), Vertex.DIRECTION.OUT));
      outEdgesHeadChunk = outChunk.getIdentity();

      writeEdgeListHead(database, fromVertex, Vertex.DIRECTION.OUT, outEdgesHeadChunk);
    }

    return outChunk;
  }

  /**
   * #5147: brings the head chunk's page into the transaction NOW, at the version it is read, so an append is
   * anchored to that version for the commit-time MVCC check. Without this the chunk is read via an immutable
   * lookup (which, under READ_COMMITTED, does not retain the page) and the page is only captured later by the
   * deferred {@code updateRecord} - at the newer version if a concurrent transaction appended to the same
   * chunk in between. The version check would then compare the newer version against itself, find no conflict,
   * and the stale chunk buffer would silently overwrite the concurrent append (a lost update / dropped edge).
   * Anchoring here makes the conflict visible so the transaction retries and re-reads the current chunk.
   */
  private void anchorHeadChunkPage(final RID headChunkRID) {
    anchorRecordPage(headChunkRID);
  }

  /**
   * Brings a record's page into the transaction at its current version, so a write this transaction makes to that
   * page later is version-checked against the state it decided on rather than against whatever a concurrent commit
   * left there in the meantime. {@link #anchorHeadChunkPage} is the edge-list case (#5147);
   * {@link #checkEdgeListHeadsUnchanged} uses it on the vertex record itself (#5725).
   */
  private void anchorRecordPage(final RID rid) {
    try {
      ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).fetchPageInTransaction(rid);
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on loading page of record " + rid, e);
    }
  }

  /**
   * Refuses an operation that rebuilds {@code vertex} as another record (a move to another type or bucket, a label write, a merge of
   * nodes) when the user may not read every relationship of it: the copy is made from what the user reads, and the original goes with
   * all its relationships, the hidden ones included, so the hidden relationships would be lost. Compares what the user's read path
   * walks with what the stored lists hold, the incoming edges of a unidirectional type (stored on their source) among them. Free
   * for a user with no read rule.
   *
   * @throws SecurityException when a relationship of {@code vertex} is hidden from the user
   */
  public void requireEveryEdgeReadable(final Vertex vertex, final String action) {
    if (!SecurityHelper.hasFineGrainedReadRules(database))
      return;

    final long visible = edgesOf(vertex);
    final boolean previousPolicy = SecurityHelper.suspendReadPolicy(database);
    final long stored;
    try {
      stored = edgesOf(vertex);
    } finally {
      SecurityHelper.restoreReadPolicy(database, previousPolicy);
    }
    if (visible != stored)
      throw new SecurityException(
          "Cannot " + action + ": vertex " + vertex.getIdentity() + " has relationships the current user may not read");
  }

  /** The relationships {@code vertex} owns or ends, as the delete of the vertex disconnects them, counted through the current read path. */
  private long edgesOf(final Vertex vertex) {
    long total = 0L;
    for (final Edge ignored : vertex.getEdges(Vertex.DIRECTION.BOTH))
      ++total;
    return total + IncomingEdgeLookup.getIncomingUnidirectionalEdges(database, vertex.getIdentity()).size();
  }

  /** The edges of {@code vertex} the bound user may read, counted by walking them through the read path. */
  private long countVisibleEdges(final VertexInternal vertex, final Vertex.DIRECTION direction, final boolean skipSelfLoopsOnIn,
      final String... edgeTypes) {
    long total = 0L;
    if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH)
      for (final Edge ignored : getEdges(vertex, Vertex.DIRECTION.OUT, edgeTypes))
        ++total;
    if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH)
      for (final Edge edge : getEdges(vertex, Vertex.DIRECTION.IN, edgeTypes)) {
        if (skipSelfLoopsOnIn && vertex.getIdentity().equals(edge.getOut()))
          continue;
        ++total;
      }
    return total;
  }

  public long countEdges(final VertexInternal vertex, final Vertex.DIRECTION direction, final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    // THE EDGE LIST COUNTS ITS ENTRIES WITHOUT READING THEM, SO IT WOULD COUNT THE EDGES A READ RULE HIDES
    if (SecurityHelper.hasFineGrainedReadRules(database))
      return countVisibleEdges(vertex, direction, false, edgeTypes);

    long total = 0;

    switch (direction) {
      case BOTH: {
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        total += outEdges != null ? outEdges.count(edgeTypes) : 0L;

        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        total += inEdges != null ? inEdges.count(edgeTypes) : 0L;
        break;
      }

      case OUT: {
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        total += outEdges != null ? outEdges.count(edgeTypes) : 0L;
        break;
      }

      case IN: {
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        total += inEdges != null ? inEdges.count(edgeTypes) : 0L;
        break;
      }

      default:
        throw new IllegalArgumentException("Invalid direction " + direction);
    }

    return total;
  }

  /**
   * The edges an undirected relationship pattern matches from {@code vertex}: {@link #countEdges} in direction
   * {@link Vertex.DIRECTION#BOTH}, with a self loop counted once. The vertex API counts a self loop in each of the two
   * lists it sits in, as a graph degree does; a pattern {@code (n)-[:T]-(m)} matches the relationship once, as Neo4j and
   * the openCypher TCK do (issues #8750, #9540). Same cost as {@link #countEdges}: each list is walked once, the incoming
   * one telling the self loops apart on the far-end position its entries carry.
   */
  public long countUndirectedEdges(final VertexInternal vertex, final String... edgeTypes) {
    // see countEdges()
    if (SecurityHelper.hasFineGrainedReadRules(database))
      return countVisibleEdges(vertex, Vertex.DIRECTION.BOTH, true, edgeTypes);
    // THE HEADS ARE READ FROM THE TRANSACTION'S INSTANCE: A HANDLE TAKEN BEFORE AN APPEND WOULD HIDE THE NEWEST EDGES
    final VertexInternal source = getMostUpdatedVertex(vertex);
    final EdgeBucketMask mask;
    if (edgeTypes != null && edgeTypes.length > 0 || DatabaseLinks.canHideEdges(database)) {
      mask = EdgeBucketMask.of(database, edgeTypes);
      if (mask == null)
        return 0L;
    } else
      mask = null;

    final long[] counts = new long[1];
    final EdgeLinkedList outEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.OUT);
    if (outEdges != null)
      outEdges.countInto(new EdgeBucketMask[] { mask }, NO_NEIGHBOR_MASK, null, counts);
    final EdgeLinkedList inEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.IN);
    if (inEdges != null)
      inEdges.countInto(new EdgeBucketMask[] { mask }, NO_NEIGHBOR_MASK, SKIP_SELF_LOOPS, counts);
    return counts[0];
  }

  /**
   * Disconnects an edge from both its endpoints and deletes the edge record.
   * <p>
   * #5670: the two endpoint blocks tolerate a VANISHED ENDPOINT VERTEX (nothing left to disconnect) but NOT a
   * vanished piece of a still-existing vertex's edge list. Resolving the vertex and walking its chain used to sit
   * inside one {@code catch (SchemaException | RecordNotFoundException)}, so a chunk that was merely not visible
   * YET - a concurrent commit publishes the vertex page carrying the new head RID before the head chunk's own page,
   * the exact transient {@link #getOrCreateEdgeList} already turns into a retryable conflict on the append path -
   * silently skipped the removal while the edge record below was deleted anyway. The back-reference survived its
   * edge: one edge too many in the endpoint's degree and one integrity error, under concurrency only. Splitting the
   * resolution from the mutation, and reading the head through the strict {@link #getEdgeHeadChunkForWrite}, makes
   * that window a retry instead.
   *
   * @return whether the delete removed the edge (see {@link #deleteEdge(Edge, RID, Vertex.DIRECTION)})
   */
  public boolean deleteEdge(final Edge edge) {
    return deleteEdge(edge, null, null);
  }

  /**
   * {@link #deleteEdge(Edge)} for a caller that takes care of one endpoint's edge list ITSELF, so removing this edge
   * from that list here would be pure waste or, worse, a second removal of the same entry.
   * <p>
   * NOT a general-purpose "delete an edge but keep one side attached" entry point, and it cannot become one: the
   * only reason skipping is sound is that the caller handles the skipped list right afterwards. Pass a
   * {@code skipEndpoint} whose list SURVIVES with the entry in it and the result is a back-reference to a deleted edge -
   * precisely the corruption #5670 exists to prevent. It is public only because {@code LocalDatabase} dispatches to it
   * from another package. Two callers satisfy the precondition, each in its own way:
   * <ul>
   * <li>{@link #deleteVertex} (#5760), with {@code skipDirection == null}: the skipped lists are dropped WHOLESALE a
   * moment later. One of an edge's two endpoints is always the vertex being deleted, and disconnecting it means
   * walking the chain from the head probing each chunk for the entry, anchoring the chunk that holds it, compacting it,
   * and writing it back - per edge, over a list that {@link #deleteRemainingChunks} deletes in its entirety a moment
   * later. Skipping it removes the work rather than making it cheaper.</li>
   * <li>{@code Iterator.remove()} of the edge-list iterators (#9779), with the direction of the list being walked: the
   * iterator takes out the very entry it stands on, by position, once this delete has succeeded. Letting this method
   * remove it too, by RID, removed it a second time: once the iterator's own copy of the segment was the
   * transaction's, its positional removal took out the entry AFTER it, dropping a sibling edge.</li>
   * </ul>
   * <p>
   * Matched by RID against the endpoint recorded ON THE EDGE, not by which list the edge was found in: an entry
   * whose {@code out}/{@code in} does NOT name the skipped vertex is a reference into somebody else's list
   * and is disconnected normally.
   * <p>
   * With {@code skipDirection == null} a SELF-LOOP skips BOTH sides, which is correct for the vertex delete for the
   * same reason as one side: {@code A -> A} is reachable from both of A's lists and both are dropped. With a direction
   * only that side is skipped: an iterator walks ONE of A's lists, and the other one still holds the loop. What is NOT
   * skipped is the self-side READ - the strict collection walk in {@link #deleteEdgesOf} that refuses to delete a
   * vertex whose own list is not fully readable (#5670/#5680) - because that walk is what decides which edges exist to
   * disconnect at all.
   *
   * @param skipDirection the one list of {@code skipEndpoint} to leave alone, or {@code null} for both of them
   *
   * @return false when the edge record was not there to remove (issue #13190): the entries the endpoints still held are
   * disconnected all the same, but no record was removed, so the caller must not count the delete in the bucket's record
   * counter nor report it to the delete listeners. True when the record was removed, and for a lightweight edge, which
   * has no record
   */
  public boolean deleteEdge(final Edge edge, final RID skipEndpoint, final Vertex.DIRECTION skipDirection) {
    // THE DISCONNECTION WORKS ON THE STORED GRAPH, NOT ON WHAT THE USER MAY READ: SEE SecurityHelper.suspendReadPolicy
    final boolean previousPolicy = SecurityHelper.suspendReadPolicy(this.database);
    try {
      return deleteEdgeOnStoredGraph(edge, skipEndpoint, skipDirection);
    } finally {
      SecurityHelper.restoreReadPolicy(this.database, previousPolicy);
    }
  }

  private boolean deleteEdgeOnStoredGraph(final Edge edge, final RID skipEndpoint, final Vertex.DIRECTION skipDirection) {
    if (edge.getType() instanceof EdgeType edgeType && !edgeType.isBidirectional()
        && database.getTransactionIfExists() instanceof TransactionContext tx
        && tx.getUnidirectionalEdgeChangesIfAny() instanceof UnidirectionalEdgeChanges changes && changes.isRecording())
      changes.edgeDeleted(edge.getIdentity());

    checkEdgeRecordNotReplaced(edge);

    boolean changed = false;
    try {
      changed = disconnectEndpoint(edge, Vertex.DIRECTION.OUT, skipEndpoint, skipDirection);
      changed |= disconnectEndpoint(edge, Vertex.DIRECTION.IN, skipEndpoint, skipDirection);
      return deleteEdgeRecord(edge);
    } catch (final RuntimeException | Error e) {
      // a part of the delete is in the transaction: counted, for the delete of the record to see it (LocalDatabase.failedInDelete)
      if (changed)
        database.getTransaction().countCompletedRecordWrite();
      throw e;
    }
  }

  /** The record alone. @return false when it was gone already */
  private boolean deleteEdgeRecord(final Edge edge) {
    final RID edgeRID = edge.getIdentity();
    // A RECORD-LESS RID NAMES NO SLOT: THERE IS NO RECORD TO REMOVE (THE BUCKET ANSWERED IT WITH A NOT-FOUND THAT WAS IGNORED)
    if (edgeRID != null && !(edge instanceof LightEdge) && edgeRID.getPosition() >= 0)
      // DELETE EDGE RECORD TOO
      try {
        // The physical removal only: on the DELETE PATH the index cleanup has already happened. This method is
        // normally reached through LocalDatabase.deleteRecordNoLock, which cleans the record's index entries and
        // fires the delete events BEFORE dispatching an Edge here - so going back through the database would
        // repeat that work, not add it. (The comment previously here said the opposite of what the line below
        // does; verified by deleting an edge carrying an indexed property and watching the index drop from 1
        // entry to 0.)
        //
        // "Normally" is load-bearing, and it is a PRECONDITION on the caller rather than a description: a caller
        // of the public deleteEdge(Edge) must either arrive through deleteRecordNoLock or do that cleanup itself.
        // moveEdge is the one that does not arrive that way, and it discharges the obligation explicitly in
        // cleanUpBeforePhysicalDelete (#5779). It used to skip it and stay correct only by an allocation
        // coincidence - the bucket handed the just-freed slot straight back, so the stale entry landed on the new
        // record with the same key - which a second bucket, a concurrent allocation taking the slot, or a UNIQUE
        // index all break. A NEW caller inherits the same obligation.
        final LocalBucket bucket = (LocalBucket) edge.getDatabase().getSchema().getBucketById(edge.getIdentity().getBucketId());
        bucket.deleteRecord(edge.getIdentity());
      } catch (final RecordNotFoundException e) {
        // A concurrent transaction deleted the edge this one READ (#10263, as #8984 does for a document): retrying re-reads
        // the data and no longer sees it
        if (wasDeletedConcurrently(edge))
          throw concurrentEdgeDelete(edgeRID, e);
        // ALREADY GONE: deleted before this transaction read it, through a handle loaded by an earlier transaction (issue
        // #13190), or the ghost of entries that outlived it. Nothing was removed, and the caller is told: counting the delete
        // in the bucket's record counter drifts count(*) one behind the bucket for good
        return false;
      }
    return true;
  }

  /**
   * Removes {@code edge} from the edge list of its endpoint in {@code direction}, unless that list is the one the
   * caller handles itself (see {@link #deleteEdge(Edge, RID, Vertex.DIRECTION)}).
   *
   * @return whether an entry was removed
   */
  private boolean disconnectEndpoint(final Edge edge, final Vertex.DIRECTION direction, final RID skipEndpoint,
      final Vertex.DIRECTION skipDirection) {
    final boolean lightweight = edge instanceof LightEdge || edge.getIdentity().getPosition() < 0;
    if (skipEndpoint != null && (skipDirection == null || skipDirection == direction) && skipEndpoint.equals(
        direction == Vertex.DIRECTION.OUT ? edge.getOut() : edge.getIn())) {
      if (lightweight && skipDirection != null)
        // THE ITERATOR REMOVES THE ENTRY ITSELF (#9779): IT IS A REMOVAL BY THIS TRANSACTION ALL THE SAME (#10302). It walks
        // the transaction's own view, so the entry is there to remove; the one way it finds none is a delete listener or
        // trigger that took it out first, through this transaction. Counting it then over-counts by one, which can only
        // hide a stale view (the delete lost, as before #10302), never invent a conflict
        lightEdgeEntriesRemoved(skipEndpoint, direction, edge, 1);
      return false;
    }

    if (direction == Vertex.DIRECTION.IN && !lightweight && edge.getIn() != null && RID.linkOf(edge.getIn().getBucketId()) > 0
        && edge.getType() instanceof EdgeType type && type.isBidirectional()) {
      // #15819: THE LIST IS IN THE LINKED DATABASE, THE COMMIT WRITES IT
      LinkedCommit.edgeDeleted(database, edge.getIdentity(), edge.getIn());
      return true;
    }

    final VertexInternal endpoint = resolveEndpointToDisconnect(edge, direction);
    if (endpoint == null)
      return false;

    final EdgeLinkedList list;
    try {
      list = getEdgeHeadChunkForWrite(endpoint, direction);
    } catch (final VertexNotFoundException e) {
      // The SAME answer resolveEndpointToDisconnect gives for an endpoint that is gone - nothing to disconnect -
      // for the same fact discovered one frame later (#6572). Its existsRecord probe and this lazy load are two
      // reads with a gap between them, so a concurrent commit deleting the endpoint in that gap lands here
      // instead of there; and a MATERIALISED handle answers its head pointer from the buffer it already holds, so
      // the probe is what catches the common case and this is what catches the rest. Tolerating both keeps the
      // window a no-op rather than promoting it to a hard failure the probe would have absorbed.
      //
      // Narrow on purpose: ONLY the endpoint vertex being absent. A RecordNotFoundException from anywhere else in
      // the read - a chunk of a list that does exist - is the #5670 case and must keep reaching the caller as the
      // retryable conflict getEdgeHeadChunkForWrite turned it into, or the back-reference outlives its edge again.
      refuseIfEndpointWasBeingPublished(edge, direction, endpoint.getIdentity());
      LogManager.instance()
          .log(this, Level.FINE, "Cannot disconnect edge %s from its %s endpoint %s: the vertex no longer exists", e,
              edge.getIdentity(), direction, endpoint.getIdentity());
      return false;
    }
    final int removed = list == null ? 0 : list.removeEdge(edge);
    if (removed > 0) {
      if (lightweight)
        // ONE ENTRY AT MOST, STRIPED OR NOT (#10314)
        lightEdgeEntriesRemoved(endpoint.getIdentity(), direction, edge, removed);
      return true;
    }

    if (direction == Vertex.DIRECTION.IN && edge.getType() instanceof EdgeType edgeType && !edgeType.isBidirectional())
      // A UNIDIRECTIONAL EDGE IS NEVER IN THE IN LIST: NOTHING WAS MISSED
      return false;

    // #16313: THE COMMITTED LIST THE CHECKS BELOW READ CAN BE THE ONE A HALF PUBLISHED COMMIT IS ABOUT TO REPLACE, WITH THE ENTRY IN IT
    awaitOpenPublication(edge);

    if (lightweight) {
      // A LIGHTWEIGHT EDGE HAS NO RECORD TO OUTLIVE ITS ENTRY OR TO REUSE ITS RID, AND ITS TWINS (SAME TYPE, SAME NEIGHBOUR)
      // ARE INDISTINGUISHABLE: AN ENTRY IN THE COMMITTED LIST CAN BE ONE THIS TRANSACTION HAS ALREADY REMOVED, SO IT IS
      // COUNTED INSTEAD (#10302)
      checkLightEdgeListNotStale(endpoint, direction, edge);
      return false;
    }

    if (database.getTransactionIfExists() instanceof TransactionContext tx && tx.isDeletedInTransaction(edge.getIdentity()))
      // THIS TRANSACTION HAS ALREADY DELETED THE EDGE, AND REMOVED THE ENTRY WITH IT: THE COMMITTED LIST STILL HOLDS IT
      return false;

    if (committedEdgeListHolds(endpoint, direction, edge))
      // #10263: the list this transaction reads does not hold the entry, the committed one does. The transaction read
      // the vertex or a chunk of its list before a concurrent commit added the entry (READ_COMMITTED keeps what a
      // transaction read in its own cache), so nothing was removed and no page was anchored: the commit went through
      // and the edge record was deleted under an entry that survived it, which turned into an entry naming another
      // edge, or a duplicate, once the bucket handed the freed RID to a new edge. A retry reads the list again
      throw new ConcurrentModificationException(
          "Edge " + edge.getIdentity() + " is in the committed " + direction + " edge list of vertex " + endpoint.getIdentity()
              + " but not in the one this transaction read: the list changed after it was read");

    keepEdgeRecordPageOutOfSlotMerge(edge);
    return false;
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, the delete of a lightweight edge that the list
   * this transaction reads does not hold while the committed list holds more of its entries than the list held when
   * this transaction read it (#10302, the lightweight half of #10263). The transaction read the list before a concurrent commit appended the
   * entry, so nothing was removed and no page was anchored: the commit would go through and the delete would be lost,
   * one lightweight edge too many. A retry reads the list again.
   * <p>
   * The entries of a lightweight edge and of its twins (same type, same neighbour) are indistinguishable, so the two
   * sides are counted rather than matched: an entry in the committed list that this transaction has itself removed is
   * not a sign of a stale view, and deleting more twins than there are stays the no-op it always was.
   * <p>
   * Twins this transaction CREATED and then removed count as removed, though they were never in the committed list, so
   * its appends to the list are netted out (#10315): the list as this transaction read it held {@code removed - appended}
   * twins, and the view is stale when the committed list holds more, {@code committed > removed - appended}. An append
   * with an endpoint this transaction created is not counted, as no concurrent commit can add a twin of it (see
   * {@link #lightEdgeEntryAppended}), and a committed list holding no twin at all is never stale whatever the counts say.
   * The counts run for the whole transaction, up to its commit or rollback: a removal or an append undone by a part of
   * the transaction failing and being retried within it stays counted. An extra removal can only hide a stale view; an
   * extra append can raise a conflict a retry, which starts from fresh counts, clears.
   * <p>
   * Cost: only a removal that found nothing gets here, and it reads the committed vertex and walks the committed chain
   * (one stripe chain per generation on a super-node), stopping as soon as it counts more than were removed. A delete
   * of a lightweight edge that is not there at all walks the whole chain, as the regular-edge check does.
   */
  private void checkLightEdgeListNotStale(final VertexInternal endpoint, final Vertex.DIRECTION direction, final Edge edge) {
    if (!(database.getTransactionIfExists() instanceof TransactionContext tx))
      return;
    final RID neighbour = direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut();
    if (neighbour == null)
      return;
    final TransactionContext.LightEdgeEntry entry = lightEdgeEntry(endpoint.getIdentity(), direction, edge);
    // HOW MANY TWINS THE LIST HELD WHEN THIS TRANSACTION READ IT: THOSE IT REMOVED, LESS THOSE IT APPENDED ITSELF (#10315)
    final int read = Math.max(0, tx.getLightEdgeEntriesRemoved(entry) - tx.getLightEdgeEntriesAppended(entry));
    final int committed = committedLightEdgeCount(endpoint, direction, edge.getIdentity().getBucketId(), neighbour, read + 1);
    if (committed > read)
      throw new ConcurrentModificationException(
          "Lightweight edge " + edge.getOut() + "->" + edge.getIn() + " of type " + edge.getTypeName() + " is in the committed "
              + direction + " edge list of vertex " + endpoint.getIdentity() + " but not in the one this transaction read: "
              + "the list changed after it was read");
  }

  private void lightEdgeEntriesRemoved(final RID vertex, final Vertex.DIRECTION direction, final Edge edge, final int removed) {
    if (database.getTransactionIfExists() instanceof TransactionContext tx)
      tx.lightEdgeEntriesRemoved(lightEdgeEntry(vertex, direction, edge), removed);
  }

  private static TransactionContext.LightEdgeEntry lightEdgeEntry(final RID vertex, final Vertex.DIRECTION direction,
      final Edge edge) {
    final boolean out = direction == Vertex.DIRECTION.OUT;
    return new TransactionContext.LightEdgeEntry(vertex, out, edge.getIdentity().getBucketId(), out ? edge.getIn() : edge.getOut());
  }

  /**
   * How many lightweight edges of the type of {@code edgeTypeBucketId} reaching {@code neighbour} the COMMITTED edge list
   * of {@code vertex} in {@code direction} holds, read as {@link #committedEdgeListHolds} reads it, counting no further
   * than {@code limit}: the caller only needs to know whether there are more than it removed.
   */
  private int committedLightEdgeCount(final VertexInternal vertex, final Vertex.DIRECTION direction, final int edgeTypeBucketId,
      final RID neighbour, final int limit) {
    final RID headRID = committedEdgeListHead(vertex, direction);
    if (headRID == null)
      return 0;

    final Binary headContent = committedRecordContent(headRID);
    if (headContent == null)
      return 0;

    if (headContent.getByte(0) == StripeDirectory.RECORD_TYPE) {
      final StripeDirectory directory = new StripeDirectory(database, headRID, headContent);
      int count = 0;
      for (int g = 0; g < directory.getGenerationCount() && count < limit; g++)
        count += committedChainLightEdgeCount(directory.getHead(g, StripeDirectory.stripeOf(neighbour, directory.getStripes(g))),
            edgeTypeBucketId, neighbour, limit - count);
      return count;
    }
    return committedChainLightEdgeCount(headRID, edgeTypeBucketId, neighbour, limit);
  }

  private int committedChainLightEdgeCount(final RID headRID, final int edgeTypeBucketId, final RID neighbour, final int limit) {
    final ChainCycleGuard guard = new ChainCycleGuard(headRID);
    int count = 0;
    RID chunkRID = headRID;
    while (chunkRID != null && count < limit) {
      final Binary content = committedRecordContent(chunkRID);
      if (content == null || content.getByte(0) != EdgeSegment.RECORD_TYPE)
        return count;

      final EdgeSegment chunk = new MutableEdgeSegment(database, chunkRID, content);
      count += chunk.countLightEdges(edgeTypeBucketId, neighbour);

      final RID previousRID = chunk.getPreviousRID();
      chunkRID = previousRID == null || previousRID.equals(chunkRID) || guard.revisits(previousRID) ? null : previousRID;
    }
    return count;
  }

  /**
   * A removal that found no entry, in the list this transaction reads or in the committed one, leaves two readings: an
   * edge whose entries are genuinely missing (an orphan record, which the delete has to be able to clear), or an edge
   * that a concurrent transaction deleted after this one anchored its record (see {@link #checkEdgeRecordNotReplaced}).
   * The second can come back as a byte-identical edge on the same RID - same endpoints, no properties - which the
   * pre-image check of the slot merge cannot tell from the record anchored here, and the delete would take it out
   * while its entries stay (#10263). Excluding the page from the slot merge leaves the plain page-version check: the
   * commit goes through only when nothing committed on the record's page since the anchor, which is the orphan case.
   * <p>
   * The price is paid by this rare path only: a commit of an UNRELATED record on the same page in that window now fails
   * the orphan delete with a retryable conflict too, which the slot merge would have absorbed.
   */
  private void keepEdgeRecordPageOutOfSlotMerge(final Edge edge) {
    if (edge instanceof LightEdge)
      return;
    final RID edgeRID = edge.getIdentity();
    if (edgeRID == null || edgeRID.getPosition() < 0 || !(database.getTransactionIfExists() instanceof TransactionContext tx))
      return;
    try {
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(edgeRID.getBucketId());
      tx.poisonSlotRebasePage(bucket.getFileId(), (int) (edgeRID.getPosition() / bucket.getMaxRecordsInPage()));
    } catch (final SchemaException e) {
      // NO BUCKET, NO RECORD TO DELETE
    }
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, the delete of an edge whose RID a concurrent
   * commit has given to ANOTHER edge since this transaction read it (#10263). The edge is deleted by RID: once the edge
   * read here was deleted and its RID handed to a new edge between other vertices, removing the entries from the
   * endpoints this image names finds nothing, and the record delete takes out the new edge while its entries stay in
   * its own endpoints' lists.
   * <p>
   * The record's page is anchored in the transaction BEFORE it is read, and the record delete below writes through the
   * same anchored page: what is compared here is exactly what the delete removes, and a commit that changes the slot
   * after the anchor fails this transaction's commit (the page-version check, or the pre-image check of the slot merge,
   * which captures the very bytes compared here). A record that is not there at all is a concurrent delete when this
   * transaction read the edge (see {@link #wasDeletedConcurrently}), and otherwise an edge already gone, left to the
   * delete below as before.
   */
  private void checkEdgeRecordNotReplaced(final Edge edge) {
    if (edge instanceof LightEdge)
      return;
    final RID edgeRID = edge.getIdentity();
    if (edgeRID == null || edgeRID.getPosition() < 0)
      return;
    final RID out = edge.getOut();
    final RID in = edge.getIn();
    if (out == null || in == null)
      return;

    final Binary content;
    try {
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(edgeRID.getBucketId());
      bucket.fetchPageInTransaction(edgeRID);
      content = bucket.getRecord(edgeRID);
    } catch (final RecordNotFoundException e) {
      if (wasDeletedConcurrently(edge))
        throw concurrentEdgeDelete(edgeRID, e);
      return;
    } catch (final SchemaException e) {
      return;
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on loading the page of edge " + edgeRID, e);
    }
    if (content == null || content.size() == 0 || content.getByte(0) != Edge.RECORD_TYPE)
      return;

    // THE TWO ENDPOINTS ONLY, STRAIGHT FROM THE BUFFER: NO COPY OF THE CONTENT AND NO RECORD BUILT ON EVERY EDGE DELETE.
    // Moving the position is safe: getRecord hands out a view of its own over the page, never a shared one
    content.position(1); // SKIP RECORD TYPE
    final RID currentOut = ImmutableEdge.readVertexPointer(database, content, edgeRID);
    final RID currentIn = ImmutableEdge.readVertexPointer(database, content, edgeRID);
    if (!out.equals(currentOut) || !in.equals(currentIn))
      throw new ConcurrentModificationException(
          "Edge " + edgeRID + " read as " + out + "->" + in + " is now an edge " + currentOut + "->" + currentIn
              + ": the edge read was deleted and its RID reused by a concurrent transaction. Please retry the operation");
    // An edge reused with the SAME endpoints passes here. When its entries are then found and removed, the removal
    // anchors and rewrites the chunks holding them, so a concurrent delete or re-creation of those entries fails this
    // transaction's commit on the chunk pages; when nothing is found, keepEdgeRecordPageOutOfSlotMerge covers it.
  }

  /**
   * Whether the record of {@code edge}, found missing, was deleted by a concurrent transaction after this one READ it,
   * as {@code LocalDatabase} decides for a document (#8984). Only an edge loaded from its bucket in this transaction
   * proves that: a lazy handle or a RID held past a delete names an edge that may have been gone all along.
   */
  private boolean wasDeletedConcurrently(final Edge edge) {
    return edge instanceof ImmutableDocument document && database.getTransactionIfExists() instanceof TransactionContext tx
        && !tx.isDeletedInTransaction(edge.getIdentity()) && document.wasLoadedInTransaction(tx.getBeginSequence());
  }

  private static ConcurrentModificationException concurrentEdgeDelete(final RID edgeRID, final RecordNotFoundException cause) {
    return new ConcurrentModificationException(
        "Edge " + edgeRID + " was deleted by a concurrent transaction after it was read in this transaction. Please retry the operation",
        cause);
  }

  /**
   * Whether the COMMITTED edge list of {@code vertex} in {@code direction} holds an entry for {@code edge}, read from
   * the committed pages and not through the transaction, whose record caches can hold an older image of the vertex
   * and of the list's chunks (#10263). Reached only after a removal found nothing to remove, which is rare, so the
   * walk pays for reading every chunk afresh.
   * <p>
   * A striped list is walked only along the chains the edge can be in, one per generation, as
   * {@link StripedEdgeList#removeEdge} does.
   * <p>
   * A vertex whose properties outgrow its page (a placeholder, or a multi-page record) is read from the committed pages
   * too, head pointers included (#10304), see {@link LocalBucket#getRecordFromCommittedPage}.
   */
  private boolean committedEdgeListHolds(final VertexInternal vertex, final Vertex.DIRECTION direction, final Edge edge) {
    final RID headRID = committedEdgeListHead(vertex, direction);
    if (headRID == null)
      return false;

    final Binary headContent = committedRecordContent(headRID);
    if (headContent == null)
      return false;

    final RID neighbour = direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut();
    if (headContent.getByte(0) == StripeDirectory.RECORD_TYPE) {
      final StripeDirectory directory = new StripeDirectory(database, headRID, headContent);
      for (int g = 0; g < directory.getGenerationCount(); g++)
        if (committedChainHolds(directory.getHead(g, StripeDirectory.stripeOf(neighbour, directory.getStripes(g))),
            edge.getIdentity()))
          return true;
      return false;
    }
    return committedChainHolds(headRID, edge.getIdentity());
  }

  /** The head of the edge list of {@code vertex} in {@code direction} in the COMMITTED vertex record, or null. */
  private RID committedEdgeListHead(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    final RID vertexRID = vertex.getIdentity();
    final Binary vertexContent = committedRecordContent(vertexRID);
    if (vertexContent == null || vertexContent.getByte(0) != Vertex.RECORD_TYPE)
      return null;

    final ImmutableVertex committedVertex = new ImmutableVertex(database, vertex.getType(), vertexRID, vertexContent);
    return direction == Vertex.DIRECTION.OUT ? committedVertex.getOutEdgesHeadChunk() : committedVertex.getInEdgesHeadChunk();
  }

  private boolean committedChainHolds(final RID headRID, final RID edgeRID) {
    final ChainCycleGuard guard = new ChainCycleGuard(headRID);
    RID chunkRID = headRID;
    while (chunkRID != null) {
      final Binary content = committedRecordContent(chunkRID);
      if (content == null || content.getByte(0) != EdgeSegment.RECORD_TYPE)
        return false;

      final EdgeSegment chunk = new MutableEdgeSegment(database, chunkRID, content);
      if (chunk.containsEdge(edgeRID))
        return true;

      final RID previousRID = chunk.getPreviousRID();
      chunkRID = previousRID == null || previousRID.equals(chunkRID) || guard.revisits(previousRID) ? null : previousRID;
    }
    return false;
  }

  /** A private copy of the content of {@code rid} as committed, or null when no record is committed there. */
  private Binary committedRecordContent(final RID rid) {
    final Binary content;
    try {
      content = ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getRecordFromCommittedPage(rid);
    } catch (final SchemaException e) {
      return null;
    }
    return content == null || content.size() == 0 ? null : content.copyOfContent();
  }

  /**
   * The endpoint vertex of {@code edge} in {@code direction} whose edge list still has to be disconnected, or null
   * when there is nothing to disconnect because the vertex itself is gone (deleted concurrently, or never existed -
   * a dangling endpoint reference). ONLY the vertex resolution is tolerated here: every failure further in, on the
   * edge list of a vertex that does exist, must reach the caller (see {@link #deleteEdge}).
   */
  private VertexInternal resolveEndpointToDisconnect(final Edge edge, final Vertex.DIRECTION direction) {
    final RID endpointRID = direction == Vertex.DIRECTION.OUT ? edge.getOut() : edge.getIn();
    if (endpointRID == null)
      // No endpoint recorded on this side: nothing to disconnect, same answer as a vertex that is gone. An edge
      // always carries both, so this is a guard rather than a case - but existsRecord raises IllegalArgumentException
      // on a null RID, which the catch below does not cover and which is not retryable, so it would escape as a hard
      // failure from the one method whose job is to decide what is tolerable.
      return null;
    try {
      // NOT redundant with the resolution below, however much it looks it: Edge.getOutVertex/getInVertex load with
      // loadContent=false, which hands back a LAZY handle without touching the bucket, so a deleted endpoint does
      // not surface here at all. This check is what keeps the two cases apart: vertex gone = nothing to disconnect
      // (tolerated), vertex present but its list unreadable = a conflict to retry.
      //
      // Since #6572 it is no longer the ONLY thing keeping them apart - getEdgeHeadChunkForWrite names the missing
      // vertex as a VertexNotFoundException and the caller tolerates that too - but it is still load-bearing, for
      // the case that raises nothing at all: a handle already MATERIALISED earlier in this transaction answers its
      // head pointer from the buffer it holds, without going back to the bucket, so a delete committed since would
      // have this method hand back a vertex that is gone and the caller write chunks of a dead list.
      if (RID.linkOf(endpointRID.getBucketId()) > 0)
        // A VERTEX OF A LINKED DATABASE (ISSUE #15819), OF AN EDGE STORED ON THIS SIDE ONLY: disconnectEndpoint ANSWERED THE OTHERS
        return null;
      if (!edge.getDatabase().existsRecord(endpointRID)) {
        refuseIfEndpointWasBeingPublished(edge, direction, endpointRID);
        return null;
      }
      final Vertex endpoint = direction == Vertex.DIRECTION.OUT ? edge.getOutVertex() : edge.getInVertex();
      if (endpoint == null)
        return null;
      // asVertexInternal, not a direct cast: a cached vertex arrives wrapped in a SynchronizedVertex, which is a
      // Vertex but not a VertexInternal. Then getMostUpdatedVertex, because the caller is about to read this
      // vertex's edge-list HEAD and #5660 requires every such read to come from the instance the transaction holds -
      // a handle predating an append still points at the previous head. The lookup above happens to consult the same
      // cache today; going through the one method that owns the rule keeps that an invariant rather than a
      // coincidence.
      return getMostUpdatedVertex(asVertexInternal(endpoint));
    } catch (final SchemaException | RecordNotFoundException e) {
      LogManager.instance()
          .log(this, Level.FINE, "Error on loading %s vertex %s from edge %s", e, direction, endpointRID,
              edge.getIdentity());
      return null;
    }
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, the removal of an edge whose endpoint was not found only
   * because the commit that created it was half published (#16313). The pages of a commit become visible one at a time: this
   * transaction can have read the edge in the list of one endpoint before the page of the other endpoint was there. Taken for a
   * vertex that is gone, that endpoint kept its entry while the edge was deleted. Once the publication is over the vertex is there;
   * one that is still missing is gone for good (a dangling endpoint, or a vertex this transaction deleted), and is tolerated.
   */
  private void refuseIfEndpointWasBeingPublished(final Edge edge, final Vertex.DIRECTION direction, final RID endpointRID) {
    if (database.getTransactionIfExists() instanceof TransactionContext tx && tx.isDeletedInTransaction(endpointRID))
      return;
    awaitOpenPublication(edge);
    if (committedRecordContent(endpointRID) != null)
      throw new ConcurrentModificationException(
          "The " + direction + " vertex " + endpointRID + " of edge " + edge.getIdentity()
              + " was not visible yet when the edge was being removed (concurrent commit in flight)");
  }

  /**
   * Waits for the end of a commit being published, for a caller about to conclude from the committed pages that a record or an
   * entry is not there (#16313). Reached only after a removal found nothing, and it costs a volatile read when no commit is being
   * published. One that does not end in time leaves the question open, so the removal is refused with a retryable conflict.
   */
  private void awaitOpenPublication(final Edge edge) {
    if ((database.getPageManager().awaitPublicationEnd(ConsistentKeyLookup.PUBLICATION_WAIT_NANOS) & 1) != 0)
      throw new ConcurrentModificationException(
          "Edge " + edge.getIdentity() + " cannot be removed while a concurrent commit is being published");
  }

  /**
   * Re-points {@code edge} at {@code newVertexRID} on the given side by removing the edge record and creating a
   * replacement, then re-identifies the caller's instance onto it.
   * <p>
   * #5779: this is the ONE caller that reaches {@link #deleteEdge(Edge)} without coming through
   * {@code LocalDatabase.deleteRecordNoLock}, and that method performs the PHYSICAL removal only - see the note
   * there. Everything {@code deleteRecordNoLock} would have done before dispatching the edge is therefore this
   * method's obligation, and {@link #cleanUpBeforePhysicalDelete} is where it is discharged. Skipping it used to
   * look harmless because the bucket normally hands the just-freed slot straight back to the replacement, so the
   * stale index entry ended up on a new record carrying the same key - correct by allocation coincidence, not by
   * an invariant. Round-robin bucket selection breaks the coincidence as soon as the type has more than one
   * bucket: the replacement lands elsewhere and the old entry names a RID that is gone, or worse a slot an
   * unrelated edge is handed later. On a UNIQUE index the leak is not even silent - the old key stays taken and
   * the replacement is rejected as a duplicate, which made a move impossible on such a type.
   * <p>
   * The delete is not offered to the {@code beforeDelete} listeners: one that vetoed it would leave this method creating a
   * second edge on top of one that was never removed. The {@code afterDelete} listeners are told, though: the replacement
   * is saved as an ordinary record, so its creation reaches the create listeners, and hearing of a new edge without the
   * removal of the one it replaces made every listener that keeps state - a Graph Analytical View's overlay, a change
   * feed - hold both (found with issue #9572).
   */
  public void moveEdge(final MutableEdge edge, final Vertex.DIRECTION direction, final RID newVertexRID) {
    if (direction != Vertex.DIRECTION.IN && direction != Vertex.DIRECTION.OUT)
      throw new IllegalArgumentException("Unsupported direction for moveEdge: " + direction);

    final String typeName = edge.getTypeName();
    SecurityHelper.requireFullyReadable(edge, "move an edge");
    final Map<String, Object> properties = edge.propertiesAsMap();
    final RID newOut = direction == Vertex.DIRECTION.OUT ? newVertexRID : edge.getOut();
    final RID newIn = direction == Vertex.DIRECTION.IN ? newVertexRID : edge.getIn();

    final EdgeType edgeType = (EdgeType) database.getSchema().getType(typeName);
    final MutableEdge newEdge = new MutableEdge(database, edgeType, newOut, newIn);
    if (!properties.isEmpty())
      // Every property, an `@special` one included, which set(Map) would skip as metadata. Only a reserved name is
      // left behind: an edge persisted before #9799 can carry a phantom "@in"/"@out" key, which would otherwise be
      // taken for an endpoint assignment and point the replacement somewhere else
      for (final Map.Entry<String, Object> entry : properties.entrySet())
        if (!MutableDocument.isReservedName(entry.getKey()))
          newEdge.set(entry.getKey(), entry.getValue());

    // EVERYTHING THE USER'S RULES COULD REFUSE IS ASKED BEFORE THE ORIGINAL IS TOUCHED: a caller that handles the refusal inside its own
    // transaction and goes on must still have the edge, with its adjacency and its index entries. The destination is read as the user
    // reads (a vertex a read rule hides is not found), and the replacement is judged as a record the user creates
    if (SecurityHelper.hasFineGrainedReadRules(database)) {
      database.lookupByRID(newOut, true);
      database.lookupByRID(newIn, true);
    }
    SecurityHelper.checkAccessOnType(database, edgeType, SecurityDatabaseUser.ACCESS.CREATE_RECORD);
    SecurityHelper.requireCreatable(database, newEdge, null);

    final RID edgeRID = edge.getIdentity();
    final boolean recordBacked = edgeRID != null && !(edge instanceof LightEdge) && edgeRID.getPosition() >= 0;
    if (recordBacked)
      // A HANDLE TO AN EDGE ANOTHER TRANSACTION DELETED (issue #13190): refused before the cleanup writes anything, as the delete
      // of one is (LocalDatabase.storedImageForCleanup)
      refuseMoveOfMissingEdge(edgeRID);

    final long writesBefore = database.getTransaction().getCompletedRecordWrites();
    boolean written = false;
    try {
      written = cleanUpBeforePhysicalDelete(edge);
      final boolean deleted = deleteEdge(edge);
      written = true;
      if (!deleted)
        // THE BACKSTOP OF THE CHECK ABOVE: the replacement would bring the deleted edge back
        throw missingEdgeOnMove(edgeRID);

      // The replacement folds its own +1 when it is created, so without this the move inflates the cached record count of the
      // type by one for every edge ever moved. Only once the record is known to be removed: a -1 for a record that was not
      // there drifts the counter behind the bucket (issue #13190)
      if (recordBacked)
        database.getTransaction().updateBucketRecordDelta(database.getSchema().getBucketById(edgeRID.getBucketId()).getFileId(), -1);

      final VertexInternal fromVertex = (VertexInternal) database.lookupByRID(newOut, false);
      final Identifiable toVertex = database.lookupByRID(newIn, false);
      newEdge.save();

      connectOutgoingEdge(fromVertex, toVertex, newEdge);
      if (edgeType.isBidirectional())
        connectIncomingEdge(toVertex, newOut, newEdge.getIdentity());

      // Once the replacement exists, so a move that fails half-way has told no listener of a removal. Still the record being
      // replaced: its identity and endpoints change only on the next line
      ((RecordEventsRegistry) database.getEvents()).onAfterDelete(edge);
      ((LocalDocumentType) edge.getType()).fireAfterDelete(edge);

      edge.updateIdentity(newEdge.getIdentity(), newOut, newIn, newEdge.getBuffer());
    } catch (final RuntimeException | Error e) {
      // the old edge is gone, in part or whole, and the new one is not there in full
      if (written || database.getTransaction().getCompletedRecordWrites() != writesBefore)
        database.getTransaction().failedHalfway("moving edge " + edgeRID, e);
      throw e;
    }
  }

  /**
   * Refuses the move of an edge whose record is no longer there (issue #13190), before {@link #cleanUpBeforePhysicalDelete}
   * removes the index entries and the EXTERNAL values the caller's image names: a caller that catches the not-found and commits
   * keeps none of those writes. Pins the page the physical delete takes anyway.
   */
  private void refuseMoveOfMissingEdge(final RID edgeRID) {
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(edgeRID.getBucketId());
    final MutablePage page;
    try {
      page = bucket.pinRecordForDelete(edgeRID);
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on moving the edge " + edgeRID, e);
    }
    if (page != null && bucket.holdsNoRecordAt(edgeRID, page))
      throw missingEdgeOnMove(edgeRID);
  }

  private static RecordNotFoundException missingEdgeOnMove(final RID edgeRID) {
    return new RecordNotFoundException("Cannot move edge " + edgeRID + ": the edge no longer exists", edgeRID);
  }

  /**
   * The bookkeeping {@code LocalDatabase.deleteRecordNoLock} performs on a record BEFORE handing it to the
   * physical-only {@link #deleteEdge(Edge)}: its index entries and the EXTERNAL property values it owns (#5779). The
   * bucket record counter is folded by {@link #moveEdge} once the physical delete has removed the record (#13190).
   * It mirrors that method rather than calling it, because routing the move through the database would also fire
   * the delete events - and a listener that vetoes them would abort the removal while
   * {@link #moveEdge} went on to create the replacement anyway.
   * <p>
   * A LIGHTWEIGHT edge has no record to clean up after: {@link #deleteEdge(Edge)} skips the physical removal for
   * it, so there is no index entry, no external value and no counted record, and folding a {@code -1} for it would
   * drift the cached bucket count behind {@code count(*)} - persisted in {@code statistics.json}, so it would
   * survive a reopen.
   * <p>
   * Unlike {@code deleteRecordNoLock} this takes no catch around the cleanup, and needs none: by the time it runs,
   * {@link #moveEdge} has already read the whole record through {@code propertiesAsMap()} - the source of the
   * replacement's properties - so a buffer broken badly enough to throw has already failed the move there, which
   * is the right answer for a move (there is nothing to copy the edge's content from) even though it is the wrong
   * one for a delete. The remaining buffer read here, {@code findExistingExternalRids}, absorbs its own parse
   * failures and counts them for CHECK DATABASE.
   * <p>
   * That leaves one BOUNDARY, measured and pinned by
   * {@code VertexDeleteRepairTest.MoveEdgeIndexCleanup.movingAnEdgeWithAnUnreadablePropertyIsBestEffortLikeTheDeletePath}:
   * corruption the reader TOLERATES - a bad length prefix on an inline value (#4420) surfaces as the property
   * being absent, not as an exception. Nothing here can then learn the key the index holds, so that entry outlives
   * the record. It is not a leak this method can close, and not one it introduces: {@code deleteRecordNoLock}
   * degrades identically on the same record, and CHECK DATABASE does not detect a dangling LSM entry either.
   *
   * @return whether index entries were removed
   */
  private boolean cleanUpBeforePhysicalDelete(final MutableEdge edge) {
    final RID edgeRID = edge.getIdentity();
    if (edgeRID == null || edge instanceof LightEdge || edgeRID.getPosition() < 0)
      return false;

    // Cascade-delete EXTERNAL property values living in the paired external bucket, while the buffer is still
    // readable. moveEdge writes FRESH external records for the replacement, so without this the old ones are
    // orphaned. Same transaction as the removal itself. Runs BEFORE the index cleanup because it reads the
    // record's own buffer and restores its position, while the pre-image built below consumes that same buffer.
    //
    // Deliberately NOT pre-gated on hasExternalProperties() the way LocalDatabase.cascadeDeleteExternalValues is:
    // that flag reflects the CURRENT schema and flips to false the instant setExternal(false) commits, so it would
    // skip cleanup during the EXTERNAL -> inline migration window and leak the blobs of every record not yet
    // re-serialised. findExistingExternalRids gates itself on hasExternalBuckets(), which stays true for the whole
    // window and is the correct test - and it is already a couple of field reads for a type that never used the
    // feature, so there is nothing to save by guarding it again here.
    final Map<String, RID> externalRids = database.getSerializer().findExistingExternalRids(database, edge);
    for (final RID externalRID : externalRids.values()) {
      final Bucket externalBucket = database.getSchema().getBucketByIdIfExists(externalRID.getBucketId());
      if (externalBucket != null) {
        externalBucket.deleteRecord(externalRID);
        // a half when anything after it fails, see the catch of moveEdge
        database.getTransaction().countCompletedRecordWrite();
        database.getTransaction().trackExternalValueWrite(externalRID);
        database.getTransaction().updateBucketRecordDelta(externalBucket.getFileId(), -1);
      }
    }

    // THE BUCKET RECORD COUNTER IS LEFT TO moveEdge, ONCE THE PHYSICAL DELETE HAS REMOVED THE RECORD (issue #13190)
    return database.getIndexer().deleteDocument(indexedImageOf(edge));
  }

  /**
   * The image of {@code edge} that the INDEX was built from, which is NOT the instance the caller holds:
   * {@code DocumentIndexer.deleteDocument} builds the keys it removes out of the LIVE property values of whatever
   * record it is handed, and {@link #moveEdge} is entered from {@code MutableEdge.set("@in"/"@out")} - so a caller
   * that changed an indexed property in the same session ({@code edge.set("code", "new"); edge.set("@in", v)})
   * would have it remove a key the index never held, leaving the real entry dangling. Same resolution order
   * {@code LocalDatabase.updateRecord} uses for the same reason (#4935):
   * <ol>
   *   <li>the transaction's last indexed snapshot, when an earlier {@code save()} in this transaction already
   *   moved the index forward - the record's buffer stays frozen until commit, so it would describe a state the
   *   index has left behind;</li>
   *   <li>otherwise an immutable record over that frozen buffer, which is exactly the committed state the index
   *   entries were written from;</li>
   *   <li>otherwise the live instance, DEFENSIVE and not currently reachable from here. It would cover a record
   *   with no committed buffer at all - one saved with {@code discardRecordAfter} (the bulk-import path through
   *   {@code LocalBucket.createRecord}) drops the buffer although the record is persisted. Not the obvious
   *   candidate, an edge created earlier in this same transaction: {@code newEdge()} saves it, and the save
   *   serializes, so it reaches {@link #moveEdge} with a buffer like any other (verified by making this branch
   *   throw and watching the whole test class still pass). Kept because the alternative on a null buffer is what
   *   {@code LocalDatabase.getOriginalDocument} does - raise {@code IllegalStateException} - and failing a move
   *   over a missing pre-image is worse than cleaning up from the only image there is.</li>
   * </ol>
   */
  private Document indexedImageOf(final MutableEdge edge) {
    final RID edgeRID = edge.getIdentity();
    final Document snapshot = database.getTransaction().getLastIndexedSnapshot(edgeRID);
    if (snapshot != null)
      return snapshot;

    final Binary committedBuffer = ((RecordInternal) edge).getBuffer();
    if (committedBuffer == null)
      return edge;

    committedBuffer.rewind();
    return (Document) database.getRecordFactory()
        .newImmutableRecord(database, edge.getType(), edgeRID, committedBuffer, null);
  }

  public void deleteVertex(final VertexInternal vertex) {
    deleteVertex(vertex, false);
  }

  /**
   * Deletes a vertex, optionally forcing removal of its record even when its edge list - or the multi-page chunk
   * chain of its own record - is structurally broken. With {@code force=true} the final record removal uses
   * {@link Bucket#deleteRecord(RID, boolean)} so a vertex whose body cannot be assembled can still be deleted.
   * <p>
   * #5680: {@code force} is now the ONLY thing that makes edge disconnection best-effort, and it makes it
   * best-effort END TO END. An ordinary delete used to collect its edges through {@link #getEdgeHeadChunk} with the
   * whole walk wrapped in {@code catch (Exception)}, so a chunk that could not be read was taken for "nothing to
   * remove here" and the vertex record was deleted on top of that empty (or partial) view - the edges outlived
   * their endpoint. That is not a fact about the graph, it is a fact about timing: a concurrent commit publishes
   * its pages one at a time and this reader holds no commit lock, so a head RID can be visible before the chunk it
   * names, and a chunk emptied by another transaction is relinked out from under a walker. Exactly the window
   * {@link #deleteEdge} answers with a retry since #5670, and it is answered the same way here.
   * <p>
   * So:
   * <ul>
   *   <li>{@code force == false} - the removal walk is strict: an unreadable head or hop raises a retryable
   *   {@link ConcurrentModificationException}, the transaction rolls back whole and re-reads a consistent view.
   *   A GENUINELY broken chain is indistinguishable from the transient one and therefore fails the delete after
   *   the retries are spent; {@code CHECK DATABASE} is the repair path - it rebuilds an unloadable chain from the
   *   surviving edge records (see {@code GraphDatabaseCheckerChainRebuildTest}), after which the delete succeeds
   *   normally.</li>
   *   <li>{@code force == true} - every one of those conflicts is absorbed and logged, INCLUDING the one raised
   *   while disconnecting an edge from the vertex at its OTHER end. Before #5680 that last one escaped:
   *   a broken NEIGHBOUR blocked a forced delete just as it blocked an ordinary one, which is precisely what
   *   {@code force} exists to override.</li>
   * </ul>
   * Draining the chunk records at the end stays best-effort in BOTH modes on purpose: by then every edge the walk
   * saw has been disconnected from the vertex at its far end and the vertex record is about to go, so a chunk that
   * cannot be read there costs orphaned chunk records - garbage {@code CHECK DATABASE} reclaims - never a
   * surviving reference.
   * <p>
   * #5725 closes the other half of the same defect, the one #5680 could not reach: an edge that did not EXIST when
   * the removal walk ran, because a concurrent transaction appended it a moment later. Strictness in the read
   * cannot see what is not there; what makes it safe is that the delete now leaves an MVCC footprint on
   * everything the list could grow through, so an append that raced it turns the delete into a retry rather than
   * into a vertex deleted with an edge it never saw still pointing at it. That is two checks, both skipped under
   * {@code force}: {@link EdgeLinkedList#anchorForFullRemoval()} pins every page of the list at the version the
   * walk reads it at, and {@link #checkEdgeListHeadsUnchanged} re-reads the vertex's head pointers, for the append
   * that lands in a BRAND NEW chunk and so touches none of those pages.
   * <p>
   * #5764: every recovery hint this method emits names {@code CHECK DATABASE RECORD}, the scope #5710 added for
   * exactly this case - see {@link #scopedRepairAdvice} and {@link #danglingRepairAdvice} for which of the two
   * each outcome deserves.
   * <p>
   * #6572: one outcome deserves neither, and it is the only one that is not about the edge LIST. Deleting a vertex
   * whose RECORD is already gone - reached through a stale adjacency entry, or through a RID held past the delete -
   * fails with {@link VertexNotFoundException} instead of a retryable conflict, before the walk starts. Not
   * tolerated, in either mode: deleting a record that does not exist is an error on every other path in the engine
   * too ({@code bucket.deleteRecord} raises it for a document, and for this vertex a few steps further down), and
   * silently succeeding would hide the one thing the caller needs to know - that something still points at a record
   * that is not there. What changes is only that the failure says so, and names {@link #missingVertexRepairAdvice}
   * instead of a repair aimed at the missing record.
   * <p>
   * #6586 makes "before the walk starts" true of every handle rather than only of the ones that go back to the
   * bucket to answer their head pointers. A materialised handle answers them from the buffer it already holds, so
   * the absence was discovered only by the re-read at the END - after a full traversal that disconnected every edge
   * from its far endpoint, and in a frame that could not tell a stale reference from a concurrent delete. The slot
   * probe at the top decides it once, for both shapes, and costs one page-cached slot read on a path that is about
   * to write that same page.
   * <p>
   * #5760 removes the two costs this method used to pay for the walk, both of which fall out of ONE observation:
   * the vertex's own lists are dropped wholesale at the end, so nothing this method does to them is worth doing.
   * <ul>
   *   <li>Each edge is disconnected from its FAR endpoint only ({@link #deleteEdge(Edge, RID, Vertex.DIRECTION)}). The self side was
   *   a chain walk, a chunk anchor, a compaction and a write-back per edge, over a list
   *   {@link #deleteRemainingChunks} deletes entirely moments later.</li>
   *   <li>The walk STREAMS. It used to materialise every edge into an {@code ArrayList} first, and had to: the
   *   self-side removals relinked and deleted chunks underneath the iterator, so a single pass would have been a
   *   walk over a list being restructured - the shape #5155, #5670 and #5680 were all about. With the self side
   *   skipped, this method no longer writes the list it is reading AT ALL, so the iterator is stable and the list
   *   of every edge (an object per edge, retained for the whole delete) simply disappears.</li>
   * </ul>
   * The self-side READ is untouched: it is what decides which edges exist, and its strictness is the whole of
   * #5670/#5680.
   */
  public void deleteVertex(final VertexInternal vertex, final boolean force) {
    // EVERY EDGE OF THE VERTEX IS DISCONNECTED AND DELETED, THE ONES THE USER MAY NOT READ INCLUDED: SEE SecurityHelper.suspendReadPolicy
    final boolean previousPolicy = SecurityHelper.suspendReadPolicy(this.database);
    try {
      deleteVertexOnStoredGraph(vertex, force);
    } finally {
      SecurityHelper.restoreReadPolicy(this.database, previousPolicy);
    }
  }

  private void deleteVertexOnStoredGraph(final VertexInternal vertex, final boolean force) {
    // #5660: the edge-list heads are pointers INSIDE the vertex record, so they must be read from the instance this
    // transaction holds - a handle obtained before an append in the same transaction still names the previous head
    // and would hide the newest edges, which is the same "see nothing, delete anyway" defect by another route.
    final VertexInternal mostUpdatedVertex = getMostUpdatedVertex(vertex);

    // #6586: DECIDED HERE, before the walk, and by reading the BUCKET rather than by trusting a handle. #6572
    // already answers "the vertex record is gone" honestly - but only where it can see it, and the one read that
    // sees it is a read that goes back to the bucket. A MATERIALISED handle (a RID whose content was loaded
    // earlier in this transaction and used after the record went away) answers its head pointers straight out of
    // the buffer it already holds, so the whole removal walk ran on stale heads, disconnected every edge from its
    // FAR endpoint, and only the re-read in checkEdgeListHeadsUnchanged found out - which then reported a vertex
    // that this transaction had itself removed, or that never existed, as a retryable concurrent delete. A
    // one-slot probe converts a full traversal spent reaching a foregone failure into an immediate, correctly
    // typed one, and leaves that re-read with a claim it can actually prove (see checkEdgeListHeadsUnchanged).
    //
    // The BUCKET and not database.existsRecord(), deliberately: the latter answers from the transaction's record
    // caches first, which is precisely where a handle to a deleted record survives, so it would confirm the very
    // thing being questioned. The slot marker is the ground truth, read through this transaction's view of the
    // page - a record created earlier in this transaction has its slot allocated eagerly (that is why a rollback
    // has to reset identities to provisional), so it is seen as present here just as it is by the delete below.
    //
    // Not tolerated under force either, for the reason #6572 spells out: deleting a record that is not there is an
    // error on every other path in the engine too, and succeeding quietly would hide the one thing the caller
    // needs to know - that something still points at a record that is gone.
    //
    // Bucket.existsRecord checks READ_RECORD on the file, where deleteRecord below checks only DELETE_RECORD, so
    // this states a requirement the delete did not state HERE before. It does not widen what a caller must hold:
    // a probe that answers whether a record exists IS a read, resolveEndpointToDisconnect already runs one on this
    // same path for the endpoint at the far end, and every route into this method already needed READ_RECORD on
    // this very bucket - a lazy handle because the head-pointer read loads the record a few lines down, and a
    // materialised one because materialising it was itself a read. The one thing that changes is WHEN a caller
    // lacking it is told, which is now before the walk rather than during it.
    final RID vertexRID = mostUpdatedVertex.getIdentity();
    if (!vertexBucketOf(vertexRID).existsRecord(vertexRID))
      throw missingVertexOnDelete(vertexRID, notFoundOnProbe(vertexRID));

    // #8676: an edge of a unidirectional type that ENDS in this vertex is stored on its source only, so the walks
    // below never meet it. Deleted here, from the source's list, so it leaves neither a record nor a pointer to a
    // vertex that is gone. A self-loop is in the vertex's own outgoing list, which the walk below deletes.
    List<Edge> incomingEdges = Collections.emptyList();
    try {
      incomingEdges = IncomingEdgeLookup.getIncomingUnidirectionalEdges(database, vertexRID);
    } catch (final RuntimeException e) {
      // FORCE IS THE REPAIR PATH OF A DAMAGED VERTEX: A SCAN THAT CANNOT READ A RECORD MUST NOT STOP IT
      if (!force)
        throw e;
      LogManager.instance().log(this, Level.WARNING,
          "Cannot look for the unidirectional edges ending in vertex %s while force-deleting it: they survive, %s", e, vertexRID,
          danglingRepairAdvice());
    }
    for (final Edge incoming : incomingEdges)
      if (!vertexRID.equals(incoming.getOut()))
        deleteEdgeOfDeletedVertex(incoming, mostUpdatedVertex, force);

    // The heads this delete is about to walk, kept for checkEdgeListHeadsUnchanged below.
    final RID[] headsAtWalkStart = readEdgeListHeads(mostUpdatedVertex);

    // A SELF-LOOP IS IN BOTH LISTS: THE INCOMING WALK SKIPS THE ONES THE OUTGOING WALK DELETED, SO EACH IS DELETED, AND
    // REPORTED TO THE DELETE LISTENERS, ONCE (issue #10369). Exactly those, as the outgoing walk recorded them, and not every
    // self-loop entry: an outgoing list that could not be opened, was cut short, or simply does not hold the entry (an
    // asymmetric list, what the repair pass's own prune leaves) deleted nothing, and the incoming walk is then the one that
    // deletes the edge, or its record outlives the vertex at both ends (issue #10520)
    final DeletedSelfLoops deletedSelfLoops = new DeletedSelfLoops();
    final boolean hadOutList = deleteEdgesOf(mostUpdatedVertex, Vertex.DIRECTION.OUT, force, deletedSelfLoops);
    final boolean hadInList = deleteEdgesOf(mostUpdatedVertex, Vertex.DIRECTION.IN, force,
        deletedSelfLoops.isEmpty() ? null : deletedSelfLoops);

    if (hadOutList)
      deleteRemainingChunks(mostUpdatedVertex, Vertex.DIRECTION.OUT);
    if (hadInList)
      deleteRemainingChunks(mostUpdatedVertex, Vertex.DIRECTION.IN);

    if (!force && headsAtWalkStart != null)
      checkEdgeListHeadsUnchanged(mostUpdatedVertex, headsAtWalkStart[0], headsAtWalkStart[1]);

    // DELETE VERTEX RECORD, through a bucket resolved AGAIN rather than through the one the probe captured. The
    // walk between the two can be long on a super-node, so the reference taken before it is a reference that has
    // had time to go stale - and a delete written through a bucket whose file has since been closed or re-mapped
    // is the one mistake here that would not announce itself. Re-resolving costs a map lookup on a path that has
    // just walked an adjacency list; the freshness is worth more. Null-tolerantly, so a bucket dropped underneath
    // this delete answers "the RID names nothing" like the probe does, rather than getBucketById's SchemaException
    // about an internal file id.
    //
    // #6586: the probe at the top is what normally decides the not-found, so one HERE is the residual - the record
    // going away between the two. Answering it with the same type keeps the contract whole (this method reports a
    // missing vertex ONE way) instead of letting the last statement leak the bare "Record #x:y not found" the
    // append path used to.
    //
    // FUTURE-PROOFING, not a live path, and worth saying so before someone goes hunting for the case that reaches
    // it: LocalBucket.deleteRecordInternal already swallows every not-found naming a record OTHER than the one it
    // was given (placeholder content, continuation chunks), so anything escaping here can only name vertexRID -
    // and the probe a few lines up has already ruled that out for a single-threaded caller. The RID is still
    // compared rather than assumed, since the day that stops holding is exactly the day a silent mis-attribution
    // would be hardest to spot.
    try {
      vertexBucketOf(vertexRID).deleteRecord(vertexRID, force);
    } catch (final RecordNotFoundException e) {
      if (!vertexRID.equals(e.getRID()))
        throw e;
      throw missingVertexOnDelete(vertexRID, e);
    }
  }

  /**
   * The {OUT, IN} edge-list head pointers of a vertex about to be deleted, or {@code null} if they cannot be read.
   * <p>
   * Purely ADVISORY, and the blanket catch is the point rather than an oversight. This runs FIRST, before
   * {@link #deleteEdgesOf}, only to capture a value for the optional {@link #checkEdgeListHeadsUnchanged}
   * at the end - so it must not be what decides whether the delete proceeds. On a not-yet-materialised
   * {@code ImmutableVertex} the head read lazy-loads the record, which puts every way that load can fail in front
   * of a delete that used to meet them further in, where they are each already owned and answered:
   * <ul>
   *   <li>a corrupt or truncated buffer ({@link SerializationException} and the rest of the decode family) is
   *   tolerated by {@code deleteEdgesOf}, because such a vertex reaches here with {@code force == false} and
   *   failing would make it undeletable - the complaint #4420 and #4432 fixed;</li>
   *   <li>a multi-page body a concurrent commit is rewriting is a retryable conflict
   *   {@link #getEdgeHeadChunkForWrite} raises as a {@link ConcurrentModificationException} - and one that
   *   {@code force} then absorbs, which is how {@code LocalDatabase.deleteRecordNoLock} deletes a record whose own
   *   chunk chain is broken; a vertex record that has VANISHED is the one case {@code force} cannot absorb, and it
   *   is answered by {@link VertexNotFoundException} rather than by a conflict (#6572).</li>
   * </ul>
   * Re-raising any of them from here would replace a handled outcome with a raw failure the force policy never
   * gets to see. Nothing is hidden by swallowing them either: the very next thing the delete does is read the same
   * heads again through the method that owns the answer.
   */
  private static RID[] readEdgeListHeads(final VertexInternal vertex) {
    try {
      return new RID[] { vertex.getOutEdgesHeadChunk(), vertex.getInEdgesHeadChunk() };
    } catch (final RuntimeException e) {
      return null;
    }
  }

  /**
   * #5764: the repair for a vertex whose edge list cannot be walked, named as a command that can be pasted into a
   * console rather than as a category of command.
   * <p>
   * This is the outcome {@code CHECK DATABASE RECORD} (#5710) was added for: the delete was REFUSED, so the vertex
   * is still there, and the operator holds the one piece of information that makes the repair cheap - the RID -
   * while every message here used to point at a whole-database or whole-type run costing two full passes over the
   * vertex type. Stated in the same breath because the scope does not bound everything: rebuilding an adjacency
   * means finding every surviving edge that points at the vertex, and no index maps an endpoint back to its edges,
   * so the edge sweep still runs once per distinct vertex type named.
   *
   * @see #danglingRepairAdvice() for the other outcome - the delete went THROUGH and left references behind.
   * @see #missingVertexRepairAdvice() for the third - the vertex itself is gone, so there is no list to rebuild.
   */
  private static String scopedRepairAdvice(final RID vertexRID) {
    return "run `CHECK DATABASE RECORD " + vertexRID + " FIX` to rebuild its edge list from the surviving edge "
        + "records, then retry the delete (the scope saves the vertex passes, not the edge sweep the rebuild needs)";
  }

  /**
   * #5764: the repair for the OTHER outcome - the vertex record is gone and the references the delete could not
   * remove now dangle. {@code CHECK DATABASE RECORD} cannot help there: the record it would be aimed at no longer
   * exists, and the survivors are edges nobody can enumerate without a scan. So this one stays whole-database, and
   * says what the scoped form would have bought had it been run BEFORE the delete.
   */
  private static String danglingRepairAdvice() {
    return "run `CHECK DATABASE FIX` to drop the references that now dangle - rebuilding the list first with "
        + "`CHECK DATABASE RECORD <vertex> FIX` and deleting without force is what keeps the edges";
  }

  /**
   * #6572: the repair for the THIRD outcome - the vertex the caller asked to modify does not exist at all, so it
   * was reached through a reference that outlived it.
   * <p>
   * Whole-database (or whole-type) for a reason the operator would otherwise waste a run discovering: the RECORD
   * scope needs a record, and this RID has none. What must be dropped is the adjacency entry on the OTHER endpoint,
   * and nothing here can name it - a vertex handle carries no back-pointer to the list it was read from, and no
   * index maps a vertex to the lists that reference it, which is the same reason
   * {@link #scopedRepairAdvice(RID)} warns that its own scope does not save the edge sweep. Finding the referrer
   * is a scan, and {@code CHECK DATABASE FIX} is the one that does it.
   * <p>
   * The scope that does NOT apply is ruled out in words rather than rendered as a command, and the distinction is
   * not cosmetic: the RECORD form is exactly what the conflict this used to be reported as advertised, so an
   * operator who met the old message has to be told it was the wrong tool - but a message that spells the command
   * out with the RID substituted in is one a hurried reader (or a log grep) pastes into a console anyway. Same
   * line {@link #danglingRepairAdvice} draws when it names the scoped form for a vertex it cannot identify.
   */
  private static String missingVertexRepairAdvice() {
    return "run `CHECK DATABASE FIX` to drop the adjacency entries that still point at it - the RECORD scope cannot "
        + "help here, since the edge list it would rebuild belongs to the record that is gone, and the entry to drop "
        + "lives on the vertex at the other end, which only a sweep can find";
  }

  /**
   * #6586: the ONE answer to "the vertex whose edge list this write needs does not exist", shared by every path that
   * can discover it, so that both sides of the same list report the same fact the same way.
   * <p>
   * #6572 gave the REMOVAL side of an edge list ({@link #getEdgeHeadChunkForWrite}) a typed, non-retryable failure
   * carrying a repair that applies. The APPEND side ({@link #getOrCreateEdgeList}) reached the identical fact - a
   * lazy load of the vertex record finding nothing - and answered it with a bare {@code RecordNotFoundException}:
   * the right VERDICT, since it is not retryable either, but none of the diagnosis. An operator reading
   * {@code Record #4:0 not found} in a log cannot tell that the missing record is a VERTEX, that it was an ENDPOINT
   * of an edge being created rather than the vertex the caller named, which SIDE of the list was being written, or
   * what to run to repair it. Nothing about the append path makes any of that less true than on the removal path,
   * so there is no reason for the two to differ - and an application that wants to skip such an endpoint has to be
   * able to catch ONE type whichever side of the list it met it on.
   * <p>
   * Deliberately NOT parameterised on the operation: the wording is the contract these paths share, and a caller
   * that wants to say more says it around this, not inside it.
   *
   * @param vertexRID the vertex whose record is absent - always the RID the cause names, never a neighbour's
   * @param direction the side of the edge list the caller was about to write
   * @param cause     the not-found this diagnosis wraps; kept so the trace still names the read that found it
   */
  private static VertexNotFoundException missingVertexOnEdgeListWrite(final RID vertexRID,
      final Vertex.DIRECTION direction, final Exception cause) {
    return new VertexNotFoundException(
        "Vertex " + vertexRID + " does not exist, so its " + direction + " edge list cannot be modified: it was "
            + "reached through a reference to a record that is gone (a stale edge entry, or a RID held past the "
            + "delete). Retrying cannot make it exist: " + missingVertexRepairAdvice(), vertexRID, cause);
  }

  /**
   * The bucket holding {@code vertexRID}, or the same failure a missing SLOT produces when the whole BUCKET is
   * gone (#6586).
   * <p>
   * {@code getBucketByIdIfExists} and not {@code getBucketById}: a RID whose bucket has been dropped names nothing,
   * exactly as a RID whose slot is empty does (#4501), and that is what the caller has to be told. The
   * {@code SchemaException} the strict form raises talks about an internal file id instead, on a path whose whole
   * subject is a reference that outlived its target.
   * <p>
   * Called TWICE inside {@link #deleteVertex} rather than resolved once and carried, which is the point of it being
   * a method: the edge walk between the two can be long on a super-node, so the delete resolves the bucket again
   * instead of writing through a reference taken before that walk began.
   */
  private Bucket vertexBucketOf(final RID vertexRID) {
    final Bucket bucket = database.getSchema().getBucketByIdIfExists(vertexRID.getBucketId());
    if (bucket == null)
      throw missingVertexOnDelete(vertexRID, notFoundOnProbe(vertexRID));
    return bucket;
  }

  /**
   * #6586: the same answer for the operation that is not a list write at all - deleting a vertex whose record is
   * already gone.
   * <p>
   * Separate from {@link #missingVertexOnEdgeListWrite} only because there is no direction to name and because
   * "cannot be deleted" is what the caller asked for; the type, the verdict and the repair are identical, which is
   * the point - a caller sweeping a graph catches ONE type whether it met the missing vertex while reading a list,
   * while extending one, or while dropping the vertex outright.
   *
   * @param cause the not-found this diagnosis wraps: the bucket's own, or {@link #notFoundOnProbe}'s
   */
  private static VertexNotFoundException missingVertexOnDelete(final RID vertexRID, final Exception cause) {
    return new VertexNotFoundException(
        "Vertex " + vertexRID + " does not exist, so it cannot be deleted: it was reached through a reference to a "
            + "record that is gone (a stale edge entry, or a RID held past the delete). Retrying cannot make it "
            + "exist: " + missingVertexRepairAdvice(), vertexRID, cause);
  }

  /**
   * #6586: the not-found a PROBE establishes, so the diagnosis built on it still WRAPS one.
   * <p>
   * Every other path here discovers the absence by attempting a read and catching what the bucket raises, and the
   * cause chain is load-bearing rather than decorative: it is what a full trace uses to say which record was
   * missing and which read found it missing, and #6572 pins it. A slot probe answers with a boolean instead, so the
   * fact has to be given the same shape - the same class, the same RID and the same wording the bucket itself uses
   * for an empty slot, raised at the frame that found it. Not a fabrication of anything that did not happen: the
   * record really is not there, and the probe really is the read that established it.
   */
  private static RecordNotFoundException notFoundOnProbe(final RID vertexRID) {
    return new RecordNotFoundException("Record " + vertexRID + " not found", vertexRID);
  }

  /**
   * #5764: the same retryable conflict, carrying the repair command for the vertex whose list could not be read.
   * <p>
   * A conflict is normally absorbed by the transaction retry and never seen, so the one run that DOES surface this
   * message is the retry-exhausted one - which, by the design spelled out on {@link #deleteEdgesOf}, is the
   * run where the list is genuinely broken rather than transiently invisible. That is precisely the run whose
   * message has to say how to recover, and it used to arrive carrying only {@code getEdgeHeadChunkForWrite}'s
   * "concurrent commit in flight".
   * <p>
   * The class is preserved rather than re-typed: a retryable that is NOT a conflict (a lock timeout, replication
   * back-pressure) means something else entirely, and rewriting it into a {@link ConcurrentModificationException}
   * to improve a message would throw that distinction away.
   */
  private static NeedRetryException withRepairAdvice(final NeedRetryException e, final RID vertexRID) {
    if (!(e instanceof ConcurrentModificationException))
      return e;
    // toString() rather than getMessage(): every conflict raised on this path carries a message today, but a
    // message-less one would render the advice as "null. If it persists...", which reads as a bug in the advice
    // rather than as a missing diagnosis. toString() degrades to the class name instead.
    final String diagnosis = e.getMessage() != null ? e.getMessage() : e.toString();
    return new ConcurrentModificationException(
        diagnosis + ". If it persists once the retries are spent the list is genuinely broken: "
            + scopedRepairAdvice(vertexRID), e);
  }

  /**
   * The endpoint of {@code edge} that is not {@code vertexRID}, or {@code null} when it cannot be resolved.
   * <p>
   * Best-effort on purpose, and only ever used to enrich a message: this is called from the handler for an edge
   * whose disconnection just failed, so the edge record itself may well be unreadable. A failure to name the
   * neighbour must degrade the advice, never replace the original failure.
   * <p>
   * ONE case would answer {@code vertexRID} itself despite the name, and it is the right answer rather than a leak
   * to be closed: a self-loop ({@code out == in == vertexRID}) has no other end, and the list that failed to
   * disconnect it IS the vertex's own - so that is the RID whose repair the caller must name. Stated so the
   * equality is not "simplified" away, not because it can happen.
   * <p>
   * It cannot. The reason CHANGED with #5760 and the old one no longer holds, so it is worth being exact: this
   * used to be unreachable because the only caller ran after BOTH of the vertex's lists had been collected, and a
   * self-loop is read out of those same two lists - a list broken enough to fail the disconnection failed the
   * collection first. That argument died with the two-phase walk, which now streams, so an OUT edge is deleted
   * before the IN list has been read at all. What replaces it is stronger: #5760 skips the disconnection at BOTH
   * endpoints of a self-loop, since both are the vertex being deleted, so a self-loop never reads an edge list
   * here and therefore never raises the conflict that reaches this method.
   */
  private static RID otherEndOf(final Identifiable edge, final RID vertexRID) {
    try {
      final Edge resolved = edge.asEdge();
      final RID out = resolved.getOut();
      return vertexRID.equals(out) ? resolved.getIn() : out;
    } catch (final RuntimeException e) {
      return null;
    }
  }

  /**
   * #5725: the second half of "the list must not grow behind this delete", covering the growth that does NOT touch
   * any page {@link EdgeLinkedList#anchorForFullRemoval()} pinned.
   * <p>
   * An append that finds the head chunk FULL does not write that chunk at all: it creates a new one and records it
   * as the new head IN THE VERTEX RECORD (or, on a super-node promotion, replaces the head with a stripe
   * directory). The pinned chunk pages see nothing, this delete walks the chain hanging off the head it read at
   * the start, misses the whole new chunk, and then deletes the vertex - leaving the appended edge naming a record
   * that is gone. So the vertex record itself is re-read here, THROUGH its anchored page, and the delete is
   * refused as a retryable conflict if either head moved since the collection.
   * <p>
   * The anchor is what makes the check binding rather than advisory: the page it pins is the page the record
   * delete right after this writes, so a flip that commits between the two fails the commit-time version check
   * instead of slipping in behind the comparison. Doing it HERE, at the end, rather than up front keeps that
   * window to a few instructions - pinning the vertex page for the whole collection would put every unrelated
   * record sharing that bucket page in conflict with the delete for its entire duration.
   * <p>
   * A vertex this transaction has WRITTEN itself needs no check: its own copy is authoritative, and a concurrent
   * commit over it cannot pass the version check on that write.
   * <p>
   * #6586: the failures of that re-read are answered by what they are rather than by where they happen. A vertex
   * that has VANISHED is not a conflict at any point - see the catch - and one that reads back as something other
   * than a vertex no longer asserts a cause this frame cannot establish.
   */
  private void checkEdgeListHeadsUnchanged(final VertexInternal vertex, final RID walkedOutHead,
      final RID walkedInHead) {
    final RID vertexRID = vertex.getIdentity();

    final TransactionContext tx = database.getTransactionIfExists();
    if (tx == null || tx.getWrittenRecord(vertexRID) != null)
      return;

    anchorRecordPage(vertexRID);

    final VertexInternal committed;
    try {
      // Read AFTER the anchor, so the heads compared here are the ones on the pinned page. A read never POPULATES
      // the tx record cache - only createRecord/updateRecord do - so a vertex this transaction has merely read is
      // resolved through that page rather than through a copy taken before it. It can still be answered FROM the
      // cache if this transaction wrote the record earlier, which is exactly the case the guard above returns on.
      committed = (VertexInternal) database.lookupByRID(vertexRID, true);
    } catch (final RecordNotFoundException e) {
      // #6586: told apart by the RID the not-found names, the discriminator #6572 established. A record OTHER than
      // the vertex - a continuation chunk of a multi-page vertex body a concurrent commit is republishing - really
      // is the publication window this check runs inside, and stays the retryable conflict it always was.
      if (!vertexRID.equals(e.getRID()))
        throw new ConcurrentModificationException(
            "Vertex " + vertexRID + " is not fully visible while its edges are being removed (concurrent commit in "
                + "flight): " + e.getMessage(), e);

      // The VERTEX ITSELF is gone. This used to be asserted as a concurrent delete and reported as retryable, and
      // it was neither: single-threaded runs reached it too - a materialised handle used past its record's removal
      // walked the whole list off a stale buffer and arrived here - so the message named a cause that had not
      // happened, and the retry re-ran a transaction that could only fail identically.
      //
      // deleteVertex now probes the slot before the walk, so a delete that gets this far DID see the record in its
      // bucket when it started. The claim is therefore provable rather than assumed - nothing else removes it
      // between the probe and here, since this method runs before the physical delete - but it changes nothing
      // about the verdict: the record is gone for good, and a retry would only spend an attempt rediscovering that
      // at the probe. Same type as every other "the vertex is not there" this engine can raise (#6586).
      //
      // Reached only by a GENUINELY concurrent delete now, which is why no test pins this line: the single-threaded
      // shapes that used to arrive here are all decided by the probe, and racing two real transactions into a
      // window a few instructions wide is not something a test can do deterministically. Covered by reasoning, and
      // said so rather than left to look like an oversight.
      throw missingVertexOnDelete(vertexRID, e);
    } catch (final ClassCastException e) {
      // #6586: what is OBSERVED, without a cause invented to explain it. The old wording asserted a slot reused
      // after a concurrent delete, which this frame cannot establish: a bucket maps to exactly one type, so the
      // record read back through the same RID normally cannot change kind at all, and the ways it can - a type
      // re-mapped by a DDL committing underneath, a handle from a bucket that has since been reassigned - are not
      // distinguishable here. Retryable is kept for the same reason it was chosen: unlike a record that is gone,
      // this really can resolve on a re-read against a settled schema, and there is no better-typed answer to
      // promote it to.
      throw new ConcurrentModificationException(
          "Vertex " + vertexRID + " no longer reads back as a vertex record while its edges are being removed "
              + "(concurrent commit in flight)", e);
    }

    final RID[] committedHeads = readEdgeListHeads(committed);
    if (committedHeads == null)
      // The committed buffer cannot be decoded: there is nothing to compare against, and refusing here would make
      // a corrupt vertex undeletable for the reason spelled out on readEdgeListHeads.
      return;

    final RID committedOutHead = committedHeads[0];
    final RID committedInHead = committedHeads[1];

    if (!Objects.equals(walkedOutHead, committedOutHead) || !Objects.equals(walkedInHead, committedInHead))
      throw new ConcurrentModificationException(
          "Edge list head of vertex " + vertexRID + " changed while it was being deleted (OUT " + walkedOutHead
              + " -> " + committedOutHead + ", IN " + walkedInHead + " -> " + committedInHead
              + "): a concurrent transaction appended an edge this delete did not see");
  }

  /**
   * Deletes every edge reachable from {@code vertex} in {@code direction}, reading the list the way a removal must:
   * the head through {@link #getEdgeHeadChunkForWrite}, every page of it pinned by
   * {@link EdgeLinkedList#anchorForFullRemoval()} (#5725), the walk through
   * {@link EdgeLinkedList#edgeIteratorForRemoval} (which, on a promoted super-node, refuses to skip a stripe chain
   * it cannot load), and the chain hops through {@link #hasNextEdgeToDelete}. See {@link #deleteVertex} for why.
   * Only {@code force} turns a conflict into a logged warning.
   * <p>
   * #5760: the walk STREAMS - each edge is deleted as it is yielded, instead of being appended to a list of every
   * edge the vertex has and deleted in a second pass. The second pass was not a style choice: while the removals
   * still disconnected each edge from THIS vertex too, they relinked and deleted chunks underneath the iterator,
   * and a single pass would have been a walk over a list being restructured. It is
   * {@link #deleteEdge(Edge, RID, Vertex.DIRECTION)} skipping this vertex that makes one pass legal - the deletions below now write
   * the FAR endpoints' lists and the edge records, never this list - and the accumulator, one live object per edge
   * held for the whole delete, goes away with it.
   * <p>
   * A single edge whose RECORD cannot be resolved is a different matter from a list that cannot be read, and stays
   * tolerated in both modes: the walk keeps every other entry, so the cost is that one already-dangling pointer
   * rather than the whole remaining list, and {@code EdgeIteratorFilter} and {@code CHECK DATABASE} treat such an
   * entry the same way.
   * <p>
   * The per-edge deletion sits OUTSIDE the try that reads the list, deliberately. The two tolerances below are
   * about THIS vertex's list; an exception raised while disconnecting an edge from the vertex at its other end
   * carries a different meaning entirely, has its own policy in {@link #deleteEdgeOfDeletedVertex}, and must not
   * be mistaken for "this vertex's list is corrupt, delete it anyway".
   *
   * @param selfLoops on the OUTGOING walk, where the self-loops it deletes are recorded; on the INCOMING walk, the self-loops
   *                  it passes over, read off the list without touching the edge record, or null to delete every edge
   *
   * @return whether the walk opened an edge list in this direction, i.e. whether there are chunk records left to drain
   * afterwards. False for a vertex with no list in this direction, and for a list whose head could not be read at all.
   */
  private boolean deleteEdgesOf(final VertexInternal vertex, final Vertex.DIRECTION direction, final boolean force,
      final DeletedSelfLoops selfLoops) {
    final boolean outgoing = direction == Vertex.DIRECTION.OUT;
    EdgeLinkedList edges = null;
    Iterator<Edge> iterator = null;
    try {
      edges = getEdgeHeadChunkForWrite(vertex, direction);
      if (edges != null) {
        // #5725: pin every page this list can grow through BEFORE walking it, so an edge appended behind the walk
        // fails this transaction's commit-time version check instead of being deleted along with the chunk that
        // holds it. Deliberately not folded into getEdgeHeadChunkForWrite: deleteEdge calls that once per endpoint
        // per edge, and pinning a whole neighbour list there would retain a page copy per visited chunk for every
        // edge removed. Pinning earns its cost exactly where the transaction writes those pages anyway - here.
        //
        // AFTER the assignment above, not before it. A pin that fails jumps straight to the catch below, so the
        // walk is skipped either way and nothing is deleted from this direction; what the ordering buys is that
        // `edges` is non-null by then, so under force this method still reports the list as present and the chunk
        // drain still runs. Pinning before the assignment would leave it null and orphan the chunks as well.
        edges.anchorForFullRemoval();

        iterator = edges.edgeIteratorForRemoval(outgoing ? null : selfLoops);
      }
    } catch (final BrokenChunkChainException e) {
      tolerateBrokenChunkChainEdgeList(e, vertex, direction, force);
    } catch (final NeedRetryException e) {
      tolerateUnreadableEdgeList(e, vertex, direction, force);
    } catch (final SerializationException | NegativeArraySizeException | BufferUnderflowException
                   | IndexOutOfBoundsException | IllegalArgumentException | ClassCastException | SchemaException e) {
      tolerateUndecodableEdgeList(e, vertex, direction);
    }

    // Nothing to walk: no list in this direction, or a failure the block above tolerated. Returned here rather
    // than folded into the loop condition, which then read as a disguised while(true) - the reference is never
    // reassigned and every exit below is a break.
    if (iterator == null)
      return edges != null;

    while (true) {
      final Edge edge;
      try {
        if (!hasNextEdgeToDelete(iterator, vertex, direction))
          break;
        edge = iterator.next();
      } catch (final RecordNotFoundException e) {
        // DANGLING ENTRY: THE EDGE RECORD IS ALREADY GONE, KEEP WALKING
        LogManager.instance()
            .log(this, Level.FINE, "Error on deleting %s edge connected to vertex %s (record not found)", direction,
                vertex.getIdentity());
        continue;
      } catch (final BrokenChunkChainException e) {
        tolerateBrokenChunkChainEdgeList(e, vertex, direction, force);
        return true;
      } catch (final NeedRetryException e) {
        tolerateUnreadableEdgeList(e, vertex, direction, force);
        return true;
      } catch (final SerializationException | NegativeArraySizeException | BufferUnderflowException
                     | IndexOutOfBoundsException | IllegalArgumentException | ClassCastException | SchemaException e) {
        tolerateUndecodableEdgeList(e, vertex, direction);
        return true;
      }

      // A self-loop is in both of the vertex's lists, and reaches here once: the incoming walk skips the ones the outgoing
      // walk recorded as deleted (see deleteVertex). It used to arrive twice, the second time over a record the first had
      // removed, so onBeforeDelete and the after-delete listeners heard of ONE deletion twice. A record-backed edge carries
      // its RID, which lets a listener tell the replay apart; a lightweight one does not, and a Graph Analytical View
      // counted the second report as a second edge gone (issue #10369). Recorded only once the delete returned: one that a
      // tolerated failure stopped deleted nothing, and the incoming walk then tries the edge again (issue #10520)
      if (deleteEdgeOfDeletedVertex(edge, vertex, force) && outgoing && selfLoops != null
          && vertex.getIdentity().equals(edge.getIn()))
        selfLoops.add(edge.getIdentity());
    }

    return true;
  }

  /**
   * The vertex's own edge list could not be READ. Retryable, and only {@code force} absorbs it.
   * <p>
   * The split between this and {@link #tolerateUndecodableEdgeList} is NOT "transient versus permanent", and
   * reading it that way is the one mistake to avoid here. It is "what does a miss cost". A chunk that cannot be
   * FOUND is treated as retryable because that is the only answer that is safe when the alternative - deleting the
   * vertex on a short list - loses references; it is deliberately applied to a chunk that is genuinely LOST as
   * well, which no retry can bring back, so that case now fails the delete once the retries are spent instead of
   * quietly completing it. A chunk that cannot be DECODED takes the other path for the reason spelled out there,
   * not because it is less permanent.
   * <p>
   * The VERTEX RECORD being the missing one no longer reaches here at all (#6572): it is a
   * {@link VertexNotFoundException}, not a {@link NeedRetryException}, so it passes this handler and the
   * {@code force} gate below untouched. Deliberately, and it costs {@code force} nothing: tolerating the edge list
   * of a record that does not exist cannot complete the delete either. All the old force path bought was a WARNING
   * about edges surviving a vertex that was already gone, followed by the same not-found from the
   * {@code bucket.deleteRecord} at the end of {@link #deleteVertex}. Failing at the read is that outcome, reported
   * once and reported accurately.
   */
  private void tolerateUnreadableEdgeList(final NeedRetryException e, final VertexInternal vertex,
      final Vertex.DIRECTION direction, final boolean force) {
    if (!force)
      // #5764: NOT a bare rethrow. What the operator saw was getEdgeHeadChunkForWrite's "concurrent commit in
      // flight", which is the right diagnosis for the transient case that never reaches a human and says nothing
      // about the permanent one that does. See withRepairAdvice.
      throw withRepairAdvice(e, vertex.getIdentity());
    LogManager.instance()
        .log(this, Level.WARNING, """
                Cannot read the %s edge list of vertex %s while force-deleting it: its edges survive, %s""", e,
            direction, vertex.getIdentity(), danglingRepairAdvice());
  }

  /**
   * The record whose edge list this is could not be assembled because its chunk chain is structurally BROKEN
   * (#6258): a continuation pointer into nowhere, a slot that no longer holds a chunk, a chain that loops.
   * <p>
   * Force-gated exactly like {@link #tolerateUnreadableEdgeList}, which is where this landed until the loader
   * stopped reporting a broken chain as a retryable conflict, and the gate still belongs here for the same reason
   * it belongs there: the caller that meets this shape is {@code LocalDatabase.deleteRecordNoLock}, which raises
   * its force flag for a confirmed broken chain and comes straight back. What changed is only the honesty of the
   * failure when force is off - it no longer advertises a retry that cannot help, so the message is the repair.
   * Not folded into {@link #tolerateUndecodableEdgeList}: that one is tolerated WITHOUT force, and it is tolerated
   * there because a corrupt BUFFER reaches the delete with the flag down. A broken chain does not.
   */
  private void tolerateBrokenChunkChainEdgeList(final BrokenChunkChainException e, final VertexInternal vertex,
      final Vertex.DIRECTION direction, final boolean force) {
    if (!force)
      throw e;
    LogManager.instance()
        .log(this, Level.WARNING, """
                Cannot read the %s edge list of vertex %s while force-deleting it (broken chunk chain): its edges \
                survive, %s""", e, direction, vertex.getIdentity(), danglingRepairAdvice());
  }

  /**
   * The vertex's own edge list could not be DECODED. Not an oversight and not the case above: this is what is left
   * once the TRANSIENT window has been split off into the retryable branch. What reaches here is a buffer that
   * cannot be decoded - a corrupted chunk body or vertex prefix raising {@link SerializationException},
   * {@link BufferUnderflowException}, {@link NegativeArraySizeException} and friends - which no retry can fix, and
   * which is tolerated on purpose EVEN when force is false. That looks inconsistent with the strictness above
   * until you follow where such a record comes from: {@code LocalDatabase.deleteRecordNoLock} catches exactly this
   * exception family around the index cleanup and proceeds WITHOUT setting its force flag (it raises that flag
   * only for a confirmed broken chunk chain), so a vertex whose buffer is corrupt reaches the delete with
   * {@code force == false}. Failing here would therefore make it undeletable - precisely the "records that can't
   * be deleted" complaint issues #4420 and #4432 fixed. The cost is real and larger than the tolerated single
   * dangling entry (everything behind the corrupt chunk is dropped, and the vertex is still deleted), which is why
   * it is logged at WARNING: {@code CHECK DATABASE RECORD <rid> FIX} rebuilds the chain from the surviving edge
   * records and is the way to delete such a vertex without losing its edges - run BEFORE the delete, since by the
   * time this fires the vertex is on its way out (#5764).
   * <p>
   * The caught list is CLOSED, and deliberately not a blanket {@code catch (Exception)}: "tolerate and delete
   * anyway" is the behaviour the surrounding strictness exists to take away from conditions that do not deserve
   * it, so it must not be handed to an exception nobody has reasoned about. The first five are the decode family
   * {@code LocalDatabase} uses for the same purpose; {@link ClassCastException} and {@link SchemaException} are
   * the two further shapes a CORRUPT edge list adds on top of it (a head RID naming a record that is not an edge
   * segment, an edge bucket whose type is gone). {@link IllegalArgumentException} is the loosest member and the
   * one to re-examine first if this ever starts firing in the field: it earns its place because {@code Binary}
   * raises it ("Invalid position") for a content offset that decodes past the end of the buffer, which is a
   * genuine corruption shape and not a caller error. Anything else - an NPE or an IllegalStateException from a
   * future change, an I/O failure surfacing as {@link DatabaseOperationException} - is a bug or an environment
   * fault, not a broken graph, and propagates so it is seen rather than silently paid for with the vertex's edges.
   * If a genuine corruption shape ever escapes, add it to the caught list with the reason; do not widen the catch.
   */
  private void tolerateUndecodableEdgeList(final RuntimeException e, final VertexInternal vertex,
      final Vertex.DIRECTION direction) {
    LogManager.instance()
        .log(this, Level.WARNING, """
                Cannot decode the %s edge list of vertex %s (corrupted chunk): deleting it anyway, edges behind the \
                damage survive - %s""", e, direction, vertex.getIdentity(), danglingRepairAdvice());
  }

  /**
   * Deletes one edge of a vertex that is itself being deleted: the full record deletion (index cleanup, external
   * values, delete events) with the disconnection from {@code vertex} skipped - see
   * {@link #deleteEdge(Edge, RID, Vertex.DIRECTION)} for why, and {@link #deleteEdgesOf} for why this is not inside the walk's
   * {@code try}.
   * <p>
   * Routed through the edge's OWN database handle rather than this engine's, so a wrapped instance
   * (server, replicated) still sees the delete go through its own pipeline - exactly what {@code Record.delete()}
   * did when this was a plain {@code edge.delete()}.
   *
   * <p>
   * A before-delete listener that refuses the edge refuses the vertex delete as well (issue #14696): the vertex record cannot go
   * while an edge record still points to it. The edges deleted before the refused one cannot be skipped silently, so the refusal
   * is thrown, in both modes, and the transaction takes them back (see {@code LocalDatabase.deleteRecordNoLock}).
   *
   * @return false when a failure tolerated under {@code force} stopped the delete, true when the delete went through or found
   * the edge already gone
   *
   * @throws RecordVetoedException when a before-delete listener refused the delete of the edge
   */
  private boolean deleteEdgeOfDeletedVertex(final Edge edge, final VertexInternal vertex, final boolean force) {
    if (RID.linkOf(edge.getIdentity().getBucketId()) > 0) {
      // #15819: THE EDGE IS STORED IN A LINKED DATABASE, THE COMMIT DELETES IT THERE
      LinkedCommit.destinationDeleted(database, edge.getIdentity(), vertex.getIdentity());
      // THE COMMIT WOULD DELETE IT EVEN IF THE DELETE OF THE VERTEX FAILED: A PART OF THAT DELETE, LIKE THE EDGES STORED HERE (#16051)
      database.getTransaction().countCompletedRecordWrite();
      return true;
    }

    final DatabaseInternal db = (DatabaseInternal) edge.getDatabase();
    final long writesBefore = db.getTransaction().getCompletedRecordWrites();
    try {
      if (!db.deleteEdgeSkippingEndpoint(edge, vertex.getIdentity(), null))
        throw RecordVetoedException.ofDeleteVertexEdge(vertex.getIdentity(), edge.getIdentity());
      return true;
    } catch (final RecordNotFoundException e) {
      // A DELETE THAT COUNTED A WRITE FOUND THE EDGE: WHAT IS MISSING WAS LOOKED FOR LATER, BY A LISTENER OF THE DELETE SAY
      if (db.getTransaction().getCompletedRecordWrites() != writesBefore)
        throw e;
      // ALREADY DELETED, IGNORE IT
      return true;
    } catch (final BrokenChunkChainException e) {
      // The NEIGHBOUR's record (or a chunk of its list) is corrupted rather than merely busy (#6258). Same
      // force gate as the retryable arm below, which is where this landed before the loader could tell the two
      // apart; the advice names the repair rather than a retry.
      if (!force)
        throw e;
      LogManager.instance()
          .log(this, Level.WARNING, """
                  Cannot disconnect edge %s from the vertex at its other end while force-deleting vertex %s \
                  (broken chunk chain): the reference survives, %s""", e, edge.getIdentity(), vertex.getIdentity(),
              danglingRepairAdvice());
      return false;
    } catch (final NeedRetryException e) {
      // THE EDGE LIST OF THE VERTEX AT THE OTHER END IS NOT READABLE (SEE getEdgeHeadChunkForWrite). #5764: the
      // list that needs rebuilding belongs to the NEIGHBOUR, not to the vertex being deleted, so that is the RID
      // the advice names - resolved best-effort, since reading the edge is what just failed.
      final RID otherEnd = otherEndOf(edge, vertex.getIdentity());
      if (!force)
        throw otherEnd != null ? withRepairAdvice(e, otherEnd) : e;
      LogManager.instance()
          .log(this, Level.WARNING, """
                  Cannot disconnect edge %s from the vertex at its other end while force-deleting vertex %s: \
                  the reference survives, %s""", e, edge.getIdentity(), vertex.getIdentity(),
              otherEnd != null ?
                  "rebuild that vertex's list with `CHECK DATABASE RECORD " + otherEnd + " FIX`, then "
                      + danglingRepairAdvice() :
                  danglingRepairAdvice());
      return false;
    }
  }

  /**
   * {@link Iterator#hasNext()} on a removal walk, where a chunk hop that cannot be read is a retryable conflict and
   * never a reason to stop walking - the same line {@code EdgeLinkedList.readChunk} draws for the removal walks it
   * serves. Abandoning the walk there ends the collection having seen only part of the list, and the caller goes on
   * to delete the vertex record anyway, so every edge behind the hole outlives its endpoint.
   * <p>
   * Only the CHAIN HOP surfaces here: an entry whose edge record cannot be read is skipped inside {@code hasNext}
   * itself (a dangling pointer, deliberately tolerated), so a {@link RecordNotFoundException} reaching this point
   * is always a chunk that could not be loaded.
   * <p>
   * "Reaching this point" is not the whole story on a promoted super-node, and the difference is only in WHERE the
   * conflict is raised, never in whether it is: {@link StripedEdgeList#edgeIteratorForRemoval} resolves every stripe
   * head eagerly while BUILDING the iterator, so a stripe chain that cannot be loaded raises its
   * {@link ConcurrentModificationException} there rather than on a hop through here. Both sit inside the same
   * {@code try} in {@link #deleteEdgesOf} and are handled identically.
   */
  private boolean hasNextEdgeToDelete(final Iterator<Edge> iterator, final VertexInternal vertex,
      final Vertex.DIRECTION direction) {
    try {
      return iterator.hasNext();
    } catch (final RecordNotFoundException e) {
      // Interpolated AND kept as the cause, for the reason spelled out on getEdgeHeadChunkForWrite: the chunk that
      // could not be loaded is named only inside the record-not-found message, and the top-level message is what
      // reaches a log line (#5764).
      throw new ConcurrentModificationException(
          "Edge list " + direction + " of vertex " + vertex.getIdentity()
              + " is not fully readable (concurrent commit in flight): " + e.getMessage(), e);
    }
  }

  /**
   * Drains the chunk records of a list whose owner is being deleted. Best-effort by design, in both modes: nothing
   * references these chunks any more and the vertex record is about to be deleted, so failing here would abort a
   * delete that has already done everything that could dangle a reference - see {@link #deleteVertex}.
   * <p>
   * The chunks still hold their entries: since #5760 the walk does not remove them one at a time, precisely
   * because this drops all of them at once. What matters is that the far-end back-references are gone and the
   * edge records with them, which {@link #deleteEdgesOf} has already done.
   */
  private void deleteRemainingChunks(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    try {
      // RE-READ THE HEAD rather than reuse the walk's list: under force the walk may not have produced one at all.
      final EdgeLinkedList edges = getEdgeHeadChunk(vertex, direction);
      if (edges != null)
        edges.deleteAll();
    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.WARNING, "Error on deleting the %s edge list chunks of vertex %s", e, direction,
              vertex.getIdentity());
    }
  }

  public IterableGraph<Edge> getEdges(final VertexInternal vertex) {
    final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
    final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
    final MultiIterator<Edge> result = new MultiIterator<>() {
      @Override
      public long countEntries() {
        // THE EDGE LIST COUNTS ITS ENTRIES WITHOUT READING THEM: THE ONES A READ RULE HIDES WOULD BE COUNTED
        if (SecurityHelper.hasFineGrainedReadRules(database))
          return super.countEntries();
        // Efficient: count entries directly from edge segments without materializing Edge objects
        return (outEdges != null ? outEdges.count() : 0L) + (inEdges != null ? inEdges.count() : 0L);
      }
    };
    if (outEdges != null)
      result.addIterator(outEdges.edgeIterator());
    if (inEdges != null)
      result.addIterator(inEdges.edgeIterator());
    return result;
  }

  public IterableGraph<Edge> getEdges(final VertexInternal vertex, final Vertex.DIRECTION direction,
                                      final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    switch (direction) {
      case BOTH: {
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        final MultiIterator<Edge> result = new MultiIterator<>() {
          @Override
          public long countEntries() {
            // SEE getEdges(VertexInternal)
            if (SecurityHelper.hasFineGrainedReadRules(database))
              return super.countEntries();
            // Efficient: count entries directly from edge segments without materializing Edge objects
            return (outEdges != null ? outEdges.count(edgeTypes) : 0L) +
                (inEdges != null ? inEdges.count(edgeTypes) : 0L);
          }
        };
        if (outEdges != null)
          result.addIterator(outEdges.edgeIterator(edgeTypes));
        if (inEdges != null)
          result.addIterator(inEdges.edgeIterator(edgeTypes));
        return result;
      }

      case OUT:
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        if (outEdges != null) {
          return new IterableGraph<>() {
            @Override
            public Iterator<Edge> iterator() {
              return outEdges.edgeIterator(edgeTypes);
            }

            @Override
            public int size() {
              // SEE getEdges(VertexInternal): THE LIST COUNTS ITS ENTRIES WITHOUT READING THEM, THE HIDDEN ONES INCLUDED
              if (SecurityHelper.hasFineGrainedReadRules(database))
                return IterableGraph.super.size();
              // Efficient: count entries directly from edge segments without materializing Edge objects
              return (int) outEdges.count(edgeTypes);
            }

            @Override
            public Class<? extends Document> getEntryType() {
              return Edge.class;
            }
          };
        }
        break;

      case IN:
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        if (inEdges != null)
          return new IterableGraph<>() {
            @Override
            public Iterator<Edge> iterator() {
              return inEdges.edgeIterator(edgeTypes);
            }

            @Override
            public int size() {
              // SEE getEdges(VertexInternal): THE LIST COUNTS ITS ENTRIES WITHOUT READING THEM, THE HIDDEN ONES INCLUDED
              if (SecurityHelper.hasFineGrainedReadRules(database))
                return IterableGraph.super.size();
              // Efficient: count entries directly from edge segments without materializing Edge objects
              return (int) inEdges.count(edgeTypes);
            }

            @Override
            public Class<? extends Document> getEntryType() {
              return Edge.class;
            }
          };
        break;

      default:
        throw new IllegalArgumentException("Invalid direction " + direction);
    }

    return EMPTY_EDGE_LIST;
  }

  /**
   * Returns the edges between two known vertices, without materialising the ones that do not reach the target.
   * <p>
   * This is the iterating counterpart of {@link #isVertexConnectedTo(VertexInternal, Identifiable, Vertex.DIRECTION, String)}:
   * use it when the far end of the pattern is already pinned and the edges still have to be inspected - typically to
   * apply a filter on the edge's own properties. Compared to walking {@link #getEdges(VertexInternal, Vertex.DIRECTION,
   * String...)} and comparing endpoints afterwards, the rejection happens on the pointers held in the edge segment, so
   * a non-matching edge costs a pointer comparison instead of a record load and a property deserialization. The walk
   * itself is not free - the segment still yields an RID per entry, as it always did - but on a super-node dropping
   * the per-edge record load is the difference between the probe being unusable and being cheap.
   * <p>
   * Every edge joining two vertices sits in the edge list of both, so the pair is read off whichever end's list is the
   * shorter (issue #11699): the walk costs O(min(degree(vertex), degree(target))) entries in the hop's direction rather
   * than the degree of the end the caller named first, which on a super-node is the difference between a probe about
   * one edge and a scan of hundreds of thousands. No list keeps a count, so the two lists are stepped in turn and the
   * first one to run out is the shorter (see {@link #farEndIfShorter}). The edges returned are the same either way;
   * read from the target's list they come in the order that list holds them. A self-loop and a hop over an edge type
   * declared unidirectional, whose incoming side no vertex stores (issue #8625), are always read off {@code vertex}.
   * <p>
   * Under {@link Vertex.DIRECTION#BOTH} a self-loop is returned twice, once from each list, exactly as
   * {@link #getEdges(VertexInternal, Vertex.DIRECTION, String...)} does. A caller that cares must de-duplicate by
   * edge identity, as the Cypher expansion does.
   *
   * @param target the vertex the returned edges must reach; must not be null
   */
  public Iterator<Edge> getEdgesConnectedTo(final VertexInternal vertex, final Vertex.DIRECTION direction,
                                            final Identifiable target, final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");
    if (target == null)
      throw new IllegalArgumentException("Target vertex is null");

    final RID targetRID = target.getIdentity();
    // The edge-list head pointers live in the vertex record, so they have to be read from the instance the
    // running transaction has, not from whatever snapshot the caller happens to hold: a vertex loaded before
    // an edge was appended still points at the previous head and would hide the newest edges. The Vertex-level
    // accessors reach the engine already holding that instance - ImmutableVertex resolves it explicitly and a
    // MutableVertex is one - but a caller reaching this method directly hands over whatever it has, so the
    // resolution belongs here.
    final VertexInternal source = getMostUpdatedVertex(vertex);

    if (canReadOffEitherEnd(source, targetRID, edgeTypes)) {
      final MultiIterator<RID> nearEntries = probedEntriesOf(source, direction, targetRID);
      if (nearEntries != null) {
        // THE HEAD START STEPS THE VERY ENTRIES THE WALK OF source WOULD READ, SO IT LOOKS AT THEM ON THE WAY: A LIST THAT
        // ENDS INSIDE IT WITHOUT NAMING THE TARGET HOLDS NO EDGE TO RETURN AND IS NOT WALKED A SECOND TIME (ISSUE #15427)
        boolean reachesTarget = false;
        int stepped = 0;
        while (stepped < BOUND_PAIR_HEAD_START && nearEntries.hasNext()) {
          if (targetRID.equals(nearEntries.next()))
            reachesTarget = true;
          ++stepped;
        }

        if (stepped < BOUND_PAIR_HEAD_START) {
          if (!reachesTarget)
            return Collections.emptyIterator();
        } else {
          final VertexInternal farEnd = farEndIfShorter(source, direction, targetRID, nearEntries);
          if (farEnd != null)
            return edgesConnectedTo(farEnd, mirror(direction), source.getIdentity(), edgeTypes, true);
        }
      }
    }
    return edgesConnectedTo(source, direction, targetRID, edgeTypes, false);
  }

  /**
   * The edges of {@code owner}'s list(s) in {@code direction} that reach {@code neighbour}. Under
   * {@link Vertex.DIRECTION#BOTH} the outgoing list is read first, or the incoming one when {@code incomingFirst}: a
   * pair read off its far end then comes in the order its near end would have given it.
   */
  private Iterator<Edge> edgesConnectedTo(final VertexInternal owner, final Vertex.DIRECTION direction, final RID neighbour,
      final String[] edgeTypes, final boolean incomingFirst) {
    switch (direction) {
      case BOTH: {
        // No countEntries override here, unlike the BOTH branch of getEdges: that one delegates to
        // EdgeLinkedList.count, which filters by edge type only. There is no neighbour-keyed count, so an
        // override could do nothing cheaper than the walk MultiIterator already falls back to.
        final MultiIterator<Edge> result = new MultiIterator<>();
        final EdgeLinkedList firstEdges = getEdgeHeadChunk(owner, incomingFirst ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT);
        if (firstEdges != null)
          result.addIterator(firstEdges.edgeIteratorConnectedTo(neighbour, edgeTypes));
        final EdgeLinkedList secondEdges = getEdgeHeadChunk(owner, incomingFirst ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN);
        if (secondEdges != null)
          result.addIterator(secondEdges.edgeIteratorConnectedTo(neighbour, edgeTypes));
        return result;
      }

      case OUT:
      case IN: {
        final EdgeLinkedList edges = getEdgeHeadChunk(owner, direction);
        return edges != null ? edges.edgeIteratorConnectedTo(neighbour, edgeTypes) : Collections.emptyIterator();
      }

      default:
        throw new IllegalArgumentException("Invalid direction " + direction);
    }
  }

  /** Whether the edges joining {@code source} to {@code targetRID} sit in the lists of both ends, so either can answer. */
  private boolean canReadOffEitherEnd(final VertexInternal source, final RID targetRID, final String[] edgeTypes) {
    // A SELF-LOOP HAS ONE VERTEX TO READ IT OFF, AND A UNIDIRECTIONAL TYPE IS STORED ON ITS SOURCE ONLY (#8625)
    return targetRID != null && !targetRID.equals(source.getIdentity()) && !IncomingEdgeLookup.isAnyUnidirectional(
        database.getSchema(), edgeTypes);
  }

  /**
   * The far end of a hop between two bound vertices when its edge list is the shorter of the two, so the edges joining
   * them are read off it; null when they are read off {@code source}, as they always were (issue #11699).
   * <p>
   * No edge list keeps a count of its entries, and walking one to count it costs what the walk it would save costs. So
   * the lists are stepped entry by entry in turn, the far one in the mirrored direction, and the first to run out is the
   * shorter: the race costs at most twice the shorter list, plus {@link #BOUND_PAIR_HEAD_START} entries the near list
   * walks alone first so that the common short list answers without loading the far vertex or its list at all. The
   * callers step that head start themselves, because it reads the entries the walk of {@code source} would and so can
   * answer on the way (issues #14851, #15427): {@code nearEntries} arrives positioned past it. Every entry counts,
   * whatever its type: the type filter of the walk that follows reads them all the same.
   * <p>
   * Each end counts only the entries a neighbour-keyed walk of its list reads ({@link EdgeLinkedList#containsVertex},
   * {@link EdgeLinkedList#edgeIteratorConnectedTo}, both selecting through {@link EdgeLinkedList#chainsForNeighbourProbe}): on a
   * striped super-node list that is one stripe per generation, not the whole list (issue #14851). So the race compares exactly
   * what the walk that follows it reads, on either layout, and opening a striped end loads one stripe head per generation, not
   * the head of every stripe. That is what issue #13147 had to work around by not opening a striped list at first and guessing
   * the unstriped end to be the shorter: with the neighbour-keyed count there is no whole super-node to pay before the first
   * entry, and no guess to bound, so two striped ends, one or none are raced alike.
   * <p>
   * The far vertex is read again through the database rather than taken from the caller's handle: a handle loaded before
   * another transaction appended to its list would hide the newest edges, and a MERGE deciding on that would create a
   * second one (issues #6461, #7174). A far vertex that cannot be read leaves the walk on {@code source}, and so does a
   * list of either end whose head, or the head of a stripe the probe reads, is present but cannot be loaded (a concurrent
   * commit not yet fully published, see {@link #getEdgeHeadChunkForWrite}): read as empty or as short, it would win the
   * race and hide the edges the unreadable part holds. The walk that follows is strict about the same heads (a retryable
   * {@link ConcurrentModificationException}, see {@code StripedEdgeList.chainsForNeighbour}), so staying on {@code source}
   * never turns an unreadable stripe of it into a missing edge either.
   */
  private VertexInternal farEndIfShorter(final VertexInternal source, final Vertex.DIRECTION direction, final RID targetRID,
      final Iterator<RID> nearEntries) {
    final VertexInternal far;
    try {
      if (!(database.lookupByRID(targetRID, true) instanceof VertexInternal loaded))
        return null;
      far = loaded;
    } catch (final RecordNotFoundException e) {
      return null;
    }

    final Iterator<RID> farEntries = probedEntriesOf(far, mirror(direction), source.getIdentity());
    if (farEntries == null)
      return null;

    while (true) {
      if (!nearEntries.hasNext())
        return null;
      nearEntries.next();
      if (!farEntries.hasNext())
        return far;
      farEntries.next();
    }
  }

  /**
   * Whether the edge list(s) of {@code vertex} in {@code direction} hold more than {@code limit} entries, of any type. The
   * entries are stepped without reading an edge or a vertex record, and never past the one after {@code limit}, so the
   * answer costs what walking a short list would and stays bounded on a super-node: no list keeps a count to read instead.
   * <p>
   * Answers true when a list, or a stripe of one, whose head the vertex names cannot be loaded: such a list is not a short
   * one, and a vertex with no list at all answers false.
   * <p>
   * Used by the openCypher operator that decides per row between walking a vertex's relationships and seeking the far ends
   * it looks for (issue #11715), which lives outside this package.
   */
  public boolean hasMoreEdgeEntriesThan(final VertexInternal vertex, final Vertex.DIRECTION direction, final long limit) {
    final Iterator<RID> entries = entriesOf(getMostUpdatedVertex(vertex), direction);
    if (entries == null)
      return true;
    for (long i = 0; i < limit; i++) {
      if (!entries.hasNext())
        return false;
      entries.next();
    }
    return entries.hasNext();
  }

  /**
   * Every entry of the list(s) of {@code vertex} in {@code direction}, one per step, no record read; null when a list, or a
   * stripe of one, whose head the vertex names cannot be loaded, which is not the same answer as a vertex with no list.
   */
  private Iterator<RID> entriesOf(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    if (direction != Vertex.DIRECTION.BOTH) {
      // ONE LIST: NO ARRAY TO ALLOCATE, THIS RUNS PER ROW OF hasMoreEdgeEntriesThan
      final EdgeLinkedList edges = getEdgeHeadChunk(vertex, direction);
      if (edges != null)
        return edges.wholeEntryRidIterator();
      return hasNoEdgeList(vertex, direction) ? Collections.emptyIterator() : null;
    }
    final EdgeLinkedList[] lists = edgeListsOf(vertex, direction);
    return lists != null ? entriesOf(lists) : null;
  }

  /** {@link #entriesOf(VertexInternal, Vertex.DIRECTION)} of lists already read: null when a stripe of one cannot be loaded. */
  private static Iterator<RID> entriesOf(final EdgeLinkedList[] lists) {
    if (lists.length == 0)
      return Collections.emptyIterator();
    if (lists.length == 1)
      return lists[0].wholeEntryRidIterator();

    final MultiIterator<RID> both = new MultiIterator<>();
    for (final EdgeLinkedList list : lists) {
      final Iterator<RID> entries = list.wholeEntryRidIterator();
      if (entries == null)
        return null;
      both.addIterator(entries);
    }
    return both;
  }

  /**
   * The edge list(s) of {@code vertex} in {@code direction}: none for a direction in which it has no list, the outgoing one first
   * under {@link Vertex.DIRECTION#BOTH}. Null when a list, whose head the vertex names, cannot be loaded.
   */
  private EdgeLinkedList[] edgeListsOf(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    if (direction != Vertex.DIRECTION.BOTH) {
      final EdgeLinkedList edges = getEdgeHeadChunk(vertex, direction);
      if (edges != null)
        return new EdgeLinkedList[] { edges };
      return hasNoEdgeList(vertex, direction) ? NO_EDGE_LISTS : null;
    }

    final EdgeLinkedList[] out = edgeListsOf(vertex, Vertex.DIRECTION.OUT);
    if (out == null)
      return null;
    final EdgeLinkedList[] in = edgeListsOf(vertex, Vertex.DIRECTION.IN);
    if (in == null)
      return null;
    if (out.length == 0)
      return in;
    if (in.length == 0)
      return out;
    return new EdgeLinkedList[] { out[0], in[0] };
  }

  /**
   * The entries a neighbour-keyed probe for {@code neighbour} reads in the list(s) of {@code vertex} in {@code direction},
   * one per step, no record read: the chains {@link EdgeLinkedList#chainsForNeighbourProbe} selects, the outgoing list
   * first under {@link Vertex.DIRECTION#BOTH}. Each source is an {@link EdgeEntryRIDIterator}, so the edge of the entry
   * just returned is at hand ({@link #edgeOfLastEntry}). Null where {@link #entriesOf} answers null, and when a stripe head
   * the selection needs is not visible yet.
   */
  private MultiIterator<RID> probedEntriesOf(final VertexInternal vertex, final Vertex.DIRECTION direction,
      final RID neighbour) {
    final MultiIterator<RID> entries = new MultiIterator<>();
    try {
      for (final Vertex.DIRECTION d : listsOf(direction)) {
        final EdgeLinkedList edges = getEdgeHeadChunk(vertex, d);
        if (edges != null) {
          for (final EdgeLinkedList chain : edges.chainsForNeighbourProbe(neighbour))
            entries.addIterator(chain.rawEntryRidIterator());
        } else if (!hasNoEdgeList(vertex, d))
          return null;
      }
    } catch (final ConcurrentModificationException e) {
      return null;
    }
    return entries;
  }

  /** The single lists {@code direction} reads, without allocating. */
  private static Vertex.DIRECTION[] listsOf(final Vertex.DIRECTION direction) {
    return switch (direction) {
      case OUT -> ONLY_OUT;
      case IN -> ONLY_IN;
      case BOTH -> OUT_AND_IN;
    };
  }

  /** Whether the edge of the entry {@code entries} returned last sits in one of {@code bucketFilter}'s buckets; any bucket when null. */
  private static boolean isEdgeOfLastEntryIn(final MultiIterator<RID> entries, final int[] bucketFilter) {
    if (bucketFilter == null)
      return true;
    final int edgeBucketId = edgeOfLastEntry(entries).getBucketId();
    for (final int bucketId : bucketFilter)
      if (bucketId == edgeBucketId)
        return true;
    return false;
  }

  /**
   * The edge of the entry a {@link #probedEntriesOf} iterator returned last, decoded from the segment, no record read. The cast
   * holds because every source {@link #probedEntriesOf} adds is an {@link EdgeLinkedList#entryRidIterator}, whose type is
   * {@link EdgeEntryRIDIterator}: a new kind of source added there has to keep that type.
   */
  private static RID edgeOfLastEntry(final MultiIterator<RID> entries) {
    return ((EdgeEntryRIDIterator) entries.getLastReturnedSource()).getEdgeRID();
  }

  /** Whether {@code vertex} names no head chunk in {@code direction}: false too when the vertex itself cannot be read. */
  private static boolean hasNoEdgeList(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    try {
      return (direction == Vertex.DIRECTION.OUT ? vertex.getOutEdgesHeadChunk() : vertex.getInEdgesHeadChunk()) == null;
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /** The direction the far end of a hop sees it in. */
  private static Vertex.DIRECTION mirror(final Vertex.DIRECTION direction) {
    return switch (direction) {
      case OUT -> Vertex.DIRECTION.IN;
      case IN -> Vertex.DIRECTION.OUT;
      case BOTH -> Vertex.DIRECTION.BOTH;
    };
  }

  /**
   * Returns the instance of the vertex the running transaction has already loaded, or the given one.
   * <p>
   * Every read of an edge-list head has to go through this: the head is a pointer inside the vertex record, so a
   * handle obtained before an edge was appended still points at the previous head and would hide the newest edges.
   * The {@link Vertex} accessors call it before reaching the engine; a caller reaching the engine directly gets it
   * from the entry point it uses.
   * <p>
   * The cache is keyed by RID over every record shape, so the entry can legitimately be absent (the vertex was never
   * touched in this transaction) or not a vertex at all (a record loaded through a path that did not resolve its
   * type). Neither is an error: the caller's own handle is then the best available.
   */
  VertexInternal getMostUpdatedVertex(final VertexInternal vertex) {
    if (!database.isTransactionActive())
      return vertex;
    return database.getTransaction().getRecordFromCache(vertex.getIdentity()) instanceof VertexInternal cached ?
        cached :
        vertex;
  }

  /**
   * Returns all the connected vertices, both directions, any edge type.
   *
   * @return An iterator of PVertex instances
   */
  public IterableGraph<Vertex> getVertices(final VertexInternal vertex) {
    final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
    final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
    final MultiIterator<Vertex> result = new MultiIterator<>() {
      @Override
      public long countEntries() {
        // SEE getEdges(VertexInternal)
        if (SecurityHelper.hasFineGrainedReadRules(database))
          return super.countEntries();
        return (outEdges != null ? outEdges.count() : 0L) + (inEdges != null ? inEdges.count() : 0L);
      }
    };
    if (outEdges != null)
      result.addIterator(outEdges.vertexIterator());
    if (inEdges != null)
      result.addIterator(inEdges.vertexIterator());
    return result;
  }

  /**
   * Returns the connected vertices.
   *
   * @param direction Direction between OUT, IN or BOTH
   * @param edgeTypes Edge type names to filter
   * @return An iterator of PVertex instances
   */
  public IterableGraph<Vertex> getVertices(final VertexInternal vertex, final Vertex.DIRECTION direction,
                                           final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    switch (direction) {
      case BOTH: {
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        final MultiIterator<Vertex> result = new MultiIterator<>() {
          @Override
          public long countEntries() {
            // SEE getEdges(VertexInternal)
            if (SecurityHelper.hasFineGrainedReadRules(database))
              return super.countEntries();
            return (outEdges != null ? outEdges.count(edgeTypes) : 0L) +
                (inEdges != null ? inEdges.count(edgeTypes) : 0L);
          }
        };
        if (outEdges != null)
          result.addIterator(outEdges.vertexIterator(edgeTypes));
        if (inEdges != null)
          result.addIterator(inEdges.vertexIterator(edgeTypes));
        return result;
      }

      case OUT:
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        if (outEdges != null) {
          return new IterableGraph<>() {
            @Override
            public Iterator<Vertex> iterator() {
              return outEdges.vertexIterator(edgeTypes);
            }

            @Override
            public int size() {
              // SEE getEdges(VertexInternal): THE LIST COUNTS ITS ENTRIES WITHOUT READING THEM, THE HIDDEN ONES INCLUDED
              if (SecurityHelper.hasFineGrainedReadRules(database))
                return IterableGraph.super.size();
              return (int) outEdges.count(edgeTypes);
            }

            @Override
            public Class<? extends Document> getEntryType() {
              return Vertex.class;
            }
          };
        }
        break;

      case IN:
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        if (inEdges != null)
          return new IterableGraph<>() {
            @Override
            public Iterator<Vertex> iterator() {
              return inEdges.vertexIterator(edgeTypes);
            }

            @Override
            public int size() {
              // SEE getEdges(VertexInternal): THE LIST COUNTS ITS ENTRIES WITHOUT READING THEM, THE HIDDEN ONES INCLUDED
              if (SecurityHelper.hasFineGrainedReadRules(database))
                return IterableGraph.super.size();
              return (int) inEdges.count(edgeTypes);
            }

            @Override
            public Class<? extends Document> getEntryType() {
              return Vertex.class;
            }
          };
        break;

      default:
        throw new IllegalArgumentException("Invalid direction " + direction);
    }
    return EMPTY_VERTEX_LIST;
  }

  /**
   * {@link #getEdges(VertexInternal, Vertex.DIRECTION, String...)} for a caller that follows the edges without reading
   * them: every edge returned answers its endpoints from the edge list it was read from, without loading its record
   * (issue #8537). See {@link EdgeLinkedList#edgeIteratorKnowingEndpoints} for what that costs in ghost detection.
   * <p>
   * Under {@link Vertex.DIRECTION#BOTH} a self-loop is returned twice, once from each list, as
   * {@link #getEdges(VertexInternal, Vertex.DIRECTION, String...)} does. The lists are read from the instance of the
   * vertex the running transaction holds.
   */
  public Iterator<Edge> getEdgesKnowingEndpoints(final VertexInternal vertex, final Vertex.DIRECTION direction,
                                                 final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    final VertexInternal source = getMostUpdatedVertex(vertex);
    if (direction == Vertex.DIRECTION.BOTH) {
      final MultiIterator<Edge> result = new MultiIterator<>();
      final EdgeLinkedList outEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.OUT);
      if (outEdges != null)
        result.addIterator(outEdges.edgeIteratorKnowingEndpoints(edgeTypes));
      final EdgeLinkedList inEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.IN);
      if (inEdges != null)
        result.addIterator(inEdges.edgeIteratorKnowingEndpoints(edgeTypes));
      return result;
    }

    final EdgeLinkedList edges = getEdgeHeadChunk(source, direction);
    return edges != null ? edges.edgeIteratorKnowingEndpoints(edgeTypes) : Collections.emptyIterator();
  }

  /**
   * The edge list of a vertex for a caller that reads every edge of it, deletes the vertex and re-creates the edges on another one
   * (a label write, issue #15729), or null when the vertex has no list in this direction. Every page of the list is in the
   * transaction before the caller reads the first entry, as in {@link #deleteVertex}, which reads the list again: a commit that
   * changes it after this point refuses the transaction, so what the caller read is what the delete removes.
   */
  public EdgeLinkedList getEdgeListForRewrite(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    final EdgeLinkedList edges = getEdgeHeadChunkForWrite(vertex, direction);
    if (edges != null)
      edges.anchorForFullRemoval();
    return edges;
  }

  /**
   * Reads the record of an edge the transaction is about to delete and re-create, from a page that is in the transaction first
   * (issue #15729): a commit that changes the record after this read refuses the transaction. A record the transaction wrote is
   * left as it is.
   *
   * @throws RecordNotFoundException when the record is not there
   */
  public void readEdgeForRewrite(final Edge edge) {
    // A lightweight edge has no record, and one the transaction wrote has its page in the transaction already
    if (!(edge instanceof ImmutableEdge stored) || edge.getIdentity().getPosition() < 0)
      return;
    anchorRecordPage(edge.getIdentity());
    if (stored.getBuffer() == null)
      stored.loadContent();
    else
      stored.reload();
  }

  /**
   * Returns connected vertex RIDs without loading vertex records from disk.
   * This is significantly faster than {@link #getVertices} when only RIDs are needed
   * (e.g., for hash-join neighbor maps, anti-join set construction, connectivity checks).
   */
  public Iterable<RID> getConnectedVertexRIDs(final VertexInternal vertex, final Vertex.DIRECTION direction,
                                               final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    switch (direction) {
      case BOTH: {
        final MultiIterator<RID> result = new MultiIterator<>();
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        if (outEdges != null)
          result.addIterator(outEdges.ridIterator(edgeTypes));
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        if (inEdges != null)
          result.addIterator(inEdges.ridIterator(edgeTypes));
        return result;
      }

      case OUT: {
        final EdgeLinkedList outEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.OUT);
        if (outEdges != null)
          return () -> outEdges.ridIterator(edgeTypes);
        break;
      }

      case IN: {
        final EdgeLinkedList inEdges = getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
        if (inEdges != null)
          return () -> inEdges.ridIterator(edgeTypes);
        break;
      }

      default:
        throw new IllegalArgumentException("Invalid direction " + direction);
    }
    return Collections.emptyList();
  }

  /**
   * {@link #getConnectedVertexRIDs} for one direction, as an iterator that can also name the edge of the entry it last returned
   * (issue #10148): the vertex RIDs and the edge RIDs sit inline in the edge list, so no record is read for either, and a caller
   * that follows the entries without reading their edges can still tell the entry of an edge whose record is gone - a ghost -
   * from a live one, by asking the bucket about the edge RID of the entries it is about to follow.
   *
   * @param direction {@link Vertex.DIRECTION#OUT} or {@link Vertex.DIRECTION#IN}: a walk of both reads one list after the other
   */
  public EdgeEntryRIDIterator getConnectedVertexEntries(final VertexInternal vertex, final Vertex.DIRECTION direction,
                                                        final String... edgeTypes) {
    if (direction != Vertex.DIRECTION.OUT && direction != Vertex.DIRECTION.IN)
      throw new IllegalArgumentException("Invalid direction " + direction);

    final EdgeLinkedList edges = getEdgeHeadChunk(getMostUpdatedVertex(vertex), direction);
    return edges != null ? edges.entryRidIterator(edgeTypes) : NO_ENTRIES;
  }

  public RID getFirstEdgeConnectedToVertex(final VertexInternal vertex, final Identifiable toVertex,
                                           final int[] edgeBucketFilter) {
    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    // Read the edge-list head from the instance this transaction holds; see getMostUpdatedVertex.
    final VertexInternal source = getMostUpdatedVertex(vertex);

    final EdgeLinkedList outEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.OUT);
    if (outEdges != null) {
      final RID edgeRID = outEdges.getFirstEdgeConnectedToVertex(toVertex.getIdentity(), edgeBucketFilter);
      if (edgeRID != null)
        return edgeRID;
    }

    final EdgeLinkedList inEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.IN);
    if (inEdges != null)
      return inEdges.getFirstEdgeConnectedToVertex(toVertex.getIdentity(), edgeBucketFilter);

    return null;
  }

  public RID getFirstEdgeConnectedToVertex(final VertexInternal vertex, final Identifiable toVertex,
                                           final Vertex.DIRECTION direction, final int[] edgeBucketFilter) {
    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    // Read the edge-list head from the instance this transaction holds; see getMostUpdatedVertex.
    final VertexInternal source = getMostUpdatedVertex(vertex);

    if (direction == Vertex.DIRECTION.OUT || direction == Vertex.DIRECTION.BOTH) {
      final EdgeLinkedList outEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.OUT);
      if (outEdges != null) {
        final RID edgeRID = outEdges.getFirstEdgeConnectedToVertex(toVertex.getIdentity(), edgeBucketFilter);
        if (edgeRID != null)
          return edgeRID;
      }
    }

    if (direction == Vertex.DIRECTION.IN || direction == Vertex.DIRECTION.BOTH) {
      final EdgeLinkedList inEdges = getEdgeHeadChunk(source, Vertex.DIRECTION.IN);
      if (inEdges != null)
        return inEdges.getFirstEdgeConnectedToVertex(toVertex.getIdentity(), edgeBucketFilter);
    }

    return null;
  }

  /**
   * Tells whether the two vertices are joined, rejecting on the neighbour pointer held in the edge segment so no
   * edge record is loaded. {@link #getEdgesConnectedTo(VertexInternal, Vertex.DIRECTION, Identifiable, String...)}
   * is the iterating counterpart, for when the matching edges themselves have to be inspected.
   * <p>
   * Like that method, and like every other probe here that walks an edge list, it resolves the vertex to the instance
   * the running transaction holds before reading the head pointer - see {@link #getMostUpdatedVertex}.
   */
  public boolean isVertexConnectedTo(final VertexInternal vertex, final Identifiable toVertex) {
    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    return isConnectedOnShorterEnd(vertex, toVertex, Vertex.DIRECTION.BOTH, ANY_EDGE_TYPE, null);
  }

  public boolean isVertexConnectedTo(final VertexInternal vertex, final Identifiable toVertex,
                                     final Vertex.DIRECTION direction) {
    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    return isConnectedOnShorterEnd(vertex, toVertex, direction, ANY_EDGE_TYPE, null);
  }

  public boolean isVertexConnectedTo(final VertexInternal vertex, final Identifiable toVertex,
                                     final Vertex.DIRECTION direction,
                                     final String edgeType) {
    if (toVertex == null)
      throw new IllegalArgumentException("Destination vertex is null");

    if (direction == null)
      throw new IllegalArgumentException("Direction is null");

    if (edgeType == null)
      throw new IllegalArgumentException("Edge type is null");

    final List<Bucket> buckets = database.getSchema().getType(edgeType).getBuckets(true);
    final int[] bucketFilter = new int[buckets.size()];
    for (int i = 0; i < bucketFilter.length; i++)
      bucketFilter[i] = buckets.get(i).getFileId();

    return isConnectedOnShorterEnd(vertex, toVertex, direction, new String[] { edgeType }, bucketFilter);
  }

  /**
   * Every edge joining two vertices sits in the edge list of both, so the probe reads whichever end's list is the
   * shorter (issue #14851), as {@link #getEdgesConnectedTo} does (issue #11699): {@code a} OUT to {@code b} is
   * {@code b} IN to {@code a}. A Cypher pattern predicate {@code WHERE (hub)-[:R]->(leaf)} used to walk the hub's list
   * once per row. The head pointers are read from the instances the running transaction holds, see
   * {@link #getMostUpdatedVertex}.
   * <p>
   * The head start of the race reads the very entries the walk of {@code source} would, so it answers on the way: a
   * matching entry is a hit, and a list that ends inside it holds none. The common short list is therefore read once,
   * as it was before the race, and only a list longer than {@link #BOUND_PAIR_HEAD_START} pays for the race.
   */
  private boolean isConnectedOnShorterEnd(final VertexInternal vertex, final Identifiable toVertex,
      final Vertex.DIRECTION direction, final String[] edgeTypes, final int[] bucketFilter) {
    // THE PROBE ANSWERS FROM THE POINTERS OF THE EDGE SEGMENTS, WITHOUT READING A RECORD: A USER WITH A READ RULE WOULD LEARN OF
    // THE EDGES AND NEIGHBOURS IT HIDES. THE EDGES THE USER MAY READ BETWEEN THE TWO ANSWER, THROUGH THE READ PATH
    if (SecurityHelper.hasFineGrainedReadRules(database))
      return getEdgesConnectedTo(vertex, direction, toVertex, edgeTypes).hasNext();

    final VertexInternal source = getMostUpdatedVertex(vertex);
    final RID targetRID = toVertex.getIdentity();
    if (canReadOffEitherEnd(source, targetRID, edgeTypes)) {
      final MultiIterator<RID> nearEntries = probedEntriesOf(source, direction, targetRID);
      if (nearEntries != null) {
        for (int i = 0; i < BOUND_PAIR_HEAD_START; i++) {
          if (!nearEntries.hasNext())
            return false;
          if (targetRID.equals(nearEntries.next()) && isEdgeOfLastEntryIn(nearEntries, bucketFilter))
            return true;
        }

        final VertexInternal far = farEndIfShorter(source, direction, targetRID, nearEntries);
        if (far != null)
          return listsContainVertex(far, mirror(direction), source.getIdentity(), bucketFilter);
      }
    }
    return listsContainVertex(source, direction, targetRID, bucketFilter);
  }

  private boolean listsContainVertex(final VertexInternal owner, final Vertex.DIRECTION direction, final RID neighbour,
      final int[] bucketFilter) {
    if (direction != Vertex.DIRECTION.IN) {
      final EdgeLinkedList outEdges = getEdgeHeadChunk(owner, Vertex.DIRECTION.OUT);
      if (outEdges != null && outEdges.containsVertex(neighbour, bucketFilter))
        return true;
    }

    if (direction != Vertex.DIRECTION.OUT) {
      final EdgeLinkedList inEdges = getEdgeHeadChunk(owner, Vertex.DIRECTION.IN);
      return inEdges != null && inEdges.containsVertex(neighbour, bucketFilter);
    }

    return false;
  }

  public String getEdgesBucketName(final int bucketId, final Vertex.DIRECTION direction) {
    final Bucket vertexBucket = database.getSchema().getBucketById(bucketId);

    if (direction == Vertex.DIRECTION.OUT)
      return InternalBucketNaming.outEdgesBucketName(vertexBucket.getName());
    else if (direction == Vertex.DIRECTION.IN)
      return InternalBucketNaming.inEdgesBucketName(vertexBucket.getName());

    throw new IllegalArgumentException("Invalid direction");
  }

  /**
   * The refusal of a property on an edge of a type declared LIGHTWEIGHT, whatever path writes it: the edge is stored inside
   * its two vertices and has nowhere to keep one. An {@link IllegalArgumentException}, because the statement asks for something
   * the type rules out, which is a caller mistake (400 over HTTP) on every path alike (issue #12871).
   */
  public static IllegalArgumentException lightweightEdgeCannotHaveProperties(final String edgeTypeName) {
    return new IllegalArgumentException("Edge type '" + edgeTypeName
        + "' is declared LIGHTWEIGHT, so its edges cannot have properties. Use a regular edge type if the edge needs to carry data");
  }

  /**
   * The refusal of a unidirectional edge on an edge type declared bidirectional. The type is what the caller has to
   * change or pick differently, so the message names what it is rather than what it is not (issue #8625).
   */
  public static String unidirectionalEdgeOnBidirectionalTypeMessage(final String edgeTypeName) {
    return "Edge type '" + edgeTypeName + "' is bidirectional; it cannot hold a unidirectional edge";
  }

  /**
   * Whether the varargs describe at least one property. A single {@link Map} argument is how a caller hands over a
   * property map, so an EMPTY map means "no properties" exactly like no arguments at all (issue #8056).
   */
  static boolean describesProperties(final Object[] properties) {
    if (properties == null || properties.length == 0)
      return false;
    return !(properties.length == 1 && properties[0] instanceof Map<?, ?> map && map.isEmpty());
  }

  public static void setProperties(final MutableEdge edge, final Object[] properties) {
    if (properties != null)
      if (properties.length == 1 && properties[0] instanceof Map) {
        // GET PROPERTIES FROM THE MAP
        final Map<String, Object> map = (Map<String, Object>) properties[0];
        for (final Map.Entry<String, Object> entry : map.entrySet())
          edge.set(entry.getKey(), entry.getValue());
      } else {
        if (properties.length % 2 != 0)
          throw new IllegalArgumentException("Properties must be an even number as pairs of name, value");
        for (int i = 0; i < properties.length; i += 2)
          edge.set((String) properties[i], properties[i + 1]);
      }
  }

  /**
   * READ-side edge list of a vertex: best-effort, so a head chunk that cannot be loaded costs the caller the list
   * (null) rather than an exception. Callers that are about to MUTATE the list must use
   * {@link #getEdgeHeadChunkForWrite} instead - see the contract stated there.
   */
  public EdgeLinkedList getEdgeHeadChunk(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    if (direction != Vertex.DIRECTION.OUT && direction != Vertex.DIRECTION.IN)
      return null;

    RID rid = null;
    try {
      rid = direction == Vertex.DIRECTION.OUT ? vertex.getOutEdgesHeadChunk() : vertex.getInEdgesHeadChunk();
      if (rid != null)
        return buildEdgeList(vertex, direction, rid);
    } catch (final RecordNotFoundException e) {
      // rid == null: the vertex itself was deleted concurrently (stale reference from a
      //   prior traversal step). Expected under concurrent writes — log at FINE.
      // rid != null: the edge chunk segment is orphaned — possible corruption, keep WARNING.
      final Level level = rid == null ? Level.FINE : Level.WARNING;
      LogManager.instance()
          .log(this, level, "Cannot load %s edge list chunk (%s) for vertex %s", e, direction, rid,
              vertex.getIdentity());
    }

    return null;
  }

  /**
   * WRITE-side edge list of a vertex, for a caller about to remove entries from it (#5670). Identical to
   * {@link #getEdgeHeadChunk} except that a head RID which is present but cannot be READ raises a retryable
   * {@link ConcurrentModificationException} instead of answering null.
   * <p>
   * Null means one thing only here: the vertex has NO edge list in this direction, so there is genuinely nothing
   * to remove. Anything else is not a fact about the graph, it is a fact about timing - a concurrent commit
   * publishes its pages one at a time and this reader holds no commit lock, so the vertex page can expose a head
   * RID a moment before that head's own page becomes visible. Answering null there let the caller "successfully"
   * skip a removal it had to perform. {@link #getOrCreateEdgeList} draws the same line on the append path, and
   * {@link StripedEdgeList#addChain} on the per-stripe chains.
   * <p>
   * The price, taken deliberately: a chunk that is not transiently invisible but GENUINELY lost is indistinguishable
   * from one here, so it now fails the removal on every attempt instead of completing it best-effort and leaving the
   * back-reference. Repair belongs to {@code CHECK DATABASE}, which rebuilds an unloadable chain from the surviving
   * edge records and drops the references into it, after which the removal goes through normally.
   * <p>
   * ONE record inside that window is not indistinguishable, and since #6572 it is not treated as though it were:
   * the VERTEX. The head-RID read below lazy-loads the vertex record, so a caller that arrived through a stale
   * reference - an adjacency entry whose target was removed without the entry being disconnected, the documented
   * legacy of a pre-#5670 best-effort edge delete - fails here naming the vertex's own RID rather than a chunk's.
   * That is a fact about the graph, not about timing: it gets {@link VertexNotFoundException}, which is not
   * retryable and whose advice points at a repair that exists. See the catch for the discriminator.
   * <p>
   * That price reaches {@link #deleteVertex} too, from both sides. Disconnecting an edge touches the vertex at the
   * OTHER end, so deleting a healthy vertex whose NEIGHBOUR's list cannot be read reports a conflict; and #5680
   * routes the collection of the vertex's OWN edges through here as well, so a delete can no longer remove the
   * record while its edges stay behind. Both are deliberate - succeeding in either case leaves a reference to a
   * record that is gone - and {@code force} is the single documented escape hatch from both. Pinned by
   * {@code EdgeDeleteRepairRegressionTest.EdgeDeleteDanglingBackRef.deletingAVertexWhoseNeighbourListIsUnreadableReportsAConflictRatherThanDanglingTheReference}
   * and by {@code EdgeDeleteRepairRegressionTest.VertexDeleteEdgeCollection}.
   */
  public EdgeLinkedList getEdgeHeadChunkForWrite(final VertexInternal vertex, final Vertex.DIRECTION direction) {
    if (direction != Vertex.DIRECTION.OUT && direction != Vertex.DIRECTION.IN)
      return null;

    final RID vertexRID = vertex.getIdentity();

    // The head-RID read stays INSIDE the try: on a not-yet-materialised ImmutableVertex it lazy-loads the record,
    // so a vertex whose record cannot be read raises RecordNotFoundException here rather than at the chunk lookup.
    // Which of the two answers below it gets depends on WHICH record was missing - see the catch.
    try {
      final RID rid = direction == Vertex.DIRECTION.OUT ? vertex.getOutEdgesHeadChunk() : vertex.getInEdgesHeadChunk();
      if (rid == null)
        return null;
      return buildEdgeList(vertex, direction, rid);
    } catch (final RecordNotFoundException e) {
      // #6572: the two cases are told apart by the ONE piece of evidence that separates them, and it is already
      // on the exception - the RID it names. Anything else (a head chunk, a chunk one hop in, a stripe head) is a
      // record whose absence really can be the publication window this method exists to convert; the VERTEX ITSELF
      // cannot. It is not invisible, it is gone, so a retry re-runs the whole transaction to fail identically, and
      // the repair the conflict advertises is aimed at rebuilding the edge list of the record that no longer
      // exists. Reported honestly it is a plain not-found: no retry budget spent, and the advice names a command
      // that can actually be run. RID.equals(null) is false, so a cause carrying no RID takes the conflict arm.
      if (vertexRID != null && vertexRID.equals(e.getRID()))
        throw missingVertexOnEdgeListWrite(vertexRID, direction, e);

      // The cause and the interpolated e.getMessage() are NOT redundant, though they read that way (#5764). This
      // message is the only place the missing CHUNK's RID appears - the text above names the vertex, not the chunk,
      // which is inside the record-not-found message - and the top-level message is what a log line and an HTTP
      // error body carry, while the cause chain surfaces only in a full trace or a development-mode detail field.
      // Pinned by EdgeDeleteRepairRegressionTest.EdgeDeleteDanglingBackRef, which asserts the head chunk's RID is in this message.
      throw new ConcurrentModificationException(
          "Edge list " + direction + " of vertex " + vertexRID
              + " is not fully visible yet (concurrent commit in flight): " + e.getMessage(), e);
    }
  }

  /** Wraps the head record of an edge list in the view matching its layout: striped (#5156) or classic. */
  private EdgeLinkedList buildEdgeList(final VertexInternal vertex, final Vertex.DIRECTION direction, final RID headRID) {
    final Record head = vertex.getDatabase().lookupByRID(headRID, true);
    if (head instanceof StripeDirectory directory)
      // SUPER-NODE PROMOTED VERTEX (#5156): THE EDGE LIST IS STRIPED OVER MULTIPLE CHAINS
      return new StripedEdgeList(vertex, direction, directory);
    return new EdgeLinkedList(vertex, direction, (EdgeSegment) head);
  }

  // -------------------------------------------------------------------------
  // Graph algorithm utilities (used by algo procedures and SQL functions)
  // -------------------------------------------------------------------------

  /**
   * Returns a lazy iterator over all vertices in the database, optionally filtered by node labels.
   * Uses a MultiIterator to compose per-type iterators without loading all vertices into RAM.
   *
   * @param db         the database to query
   * @param nodeLabels optional array of vertex type names to filter (null or empty means all)
   * @return lazy iterator over all matching vertices
   */
  @SuppressWarnings("unchecked")
  public static Iterator<Vertex> getAllVertices(final Database db, final String[] nodeLabels) {
    final MultiIterator<Vertex> multiIter = new MultiIterator<>();
    for (final DocumentType type : db.getSchema().getTypes()) {
      if (!(type instanceof VertexType))
        continue;
      if (nodeLabels != null && nodeLabels.length > 0 && !Arrays.asList(nodeLabels).contains(type.getName()))
        continue;
      multiIter.addIterator((Iterator<Vertex>) (Iterator<?>) db.iterateType(type.getName(), false));
    }
    return multiIter;
  }

  /**
   * Builds a mapping from vertex RID to array index for O(1) lookups.
   */
  public static Map<RID, Integer> buildRidIndex(final List<Vertex> vertices) {
    final int n = vertices.size();
    final Map<RID, Integer> map = new HashMap<>(n * 2);
    for (int i = 0; i < n; i++)
      map.put(vertices.get(i).getIdentity(), i);
    return map;
  }

  /**
   * Returns the neighbor RID for an edge given source RID and traversal direction.
   */
  public static RID neighborRid(final Edge edge, final RID sourceRid, final Vertex.DIRECTION dir) {
    return switch (dir) {
      case OUT -> edge.getIn();
      case IN -> edge.getOut();
      default -> edge.getOut().equals(sourceRid) ? edge.getIn() : edge.getOut();
    };
  }

  /**
   * Parses a direction string ("OUT", "IN", "BOTH") into a {@link Vertex.DIRECTION} enum value.
   * A {@code null} argument means "use the default" and returns {@code BOTH}, but a present, unrecognised
   * value is rejected rather than coerced: OUT, IN and BOTH answer genuinely different questions, so silently
   * falling back to BOTH would answer a question the caller did not ask (issue #6976).
   */
  public static Vertex.DIRECTION parseDirection(final String dir) {
    if (dir == null)
      return Vertex.DIRECTION.BOTH;
    return switch (dir.toUpperCase(Locale.ROOT)) {
      case "OUT" -> Vertex.DIRECTION.OUT;
      case "IN" -> Vertex.DIRECTION.IN;
      case "BOTH" -> Vertex.DIRECTION.BOTH;
      default -> throw new IllegalArgumentException("unknown direction '" + dir + "', expected one of OUT, IN or BOTH");
    };
  }

  /**
   * Builds an unweighted adjacency list as {@code int[][]} (GC-friendly, no boxing).
   * Two-pass approach: first counts neighbors per vertex, then fills — no reallocation.
   *
   * @param vertices  ordered list of vertices
   * @param ridToIdx  RID → index mapping (from {@link #buildRidIndex})
   * @param dir       traversal direction
   * @param relTypes  optional edge type filter (null or empty means all)
   * @return adj[i] = array of neighbor indices for vertex i
   */
  public static int[][] buildAdjacencyList(final List<Vertex> vertices, final Map<RID, Integer> ridToIdx,
      final Vertex.DIRECTION dir, final String[] relTypes) {
    return buildAdjacencyList(vertices, ridToIdx, dir, relTypes, null);
  }

  /**
   * As {@link #buildAdjacencyList(List, Map, Vertex.DIRECTION, String[])}, with a hook fired between the counting
   * pass and the allocation.
   * <p>
   * The counting pass already establishes the exact number of neighbour entries, and it does so at the one moment
   * the result is still free: nothing has been allocated yet. That is where a caller bounding its heap wants to
   * decide, so the total is handed over there rather than after a structure it may refuse has already been built
   * (issue #6317). A hook that throws aborts the build.
   * <p>
   * The entries are read from the edge lists without loading an edge record, and a ghost entry is followed as the Graph
   * Analytical View build follows it: see {@link AdjacencyListBuilder} (issue #11104).
   *
   * @param entryCount notified with the total number of neighbour entries about to be allocated; may be null
   */
  public static int[][] buildAdjacencyList(final List<Vertex> vertices, final Map<RID, Integer> ridToIdx,
      final Vertex.DIRECTION dir, final String[] relTypes, final LongConsumer entryCount) {
    return AdjacencyListBuilder.build(vertices, ridToIdx, dir, relTypes, entryCount);
  }

  /**
   * As {@link #buildAdjacencyList(List, Map, Vertex.DIRECTION, String[], LongConsumer)}, for vertices held as the {@link NodeIdMapping}
   * that numbers them: the row of a vertex is its id in the mapping, and the edge lists are scanned by the position of the vertex, so no
   * vertex is loaded and no map from RID to row is built. What an algorithm over a large graph passes (issue #12554).
   * <p>
   * A vertex deleted since the mapping was made has an empty row, and is no neighbour of any.
   *
   * @param vertices      the vertices, numbered by the mapping
   * @param database      the database the vertices are in
   * @param entryCount    notified with the total number of neighbour entries about to be allocated; may be null
   * @param checkpoint    called with a counter that advances by one for every row about to be walked and every entry read, in each of the
   *                      two passes, so that the caller can abort a long build, a supernode's list included (an exception it throws
   *                      aborts the build): {@code WorkGuard::checkPeriodically} fits it; may be null
   */
  public static int[][] buildAdjacencyList(final NodeIdMapping vertices, final Database database, final Vertex.DIRECTION dir,
      final String[] relTypes, final LongConsumer entryCount, final IntConsumer checkpoint) {
    return AdjacencyListBuilder.build(vertices, (DatabaseInternal) database, dir, relTypes, entryCount, checkpoint);
  }

  protected RID moveToType(final Vertex vertex, final String typeName) {
    return moveTo(vertex, typeName, null);
  }

  /**
   * A bucket another type owns makes the vertex a vertex of that type, as INSERT INTO BUCKET types a record by the bucket's
   * owner: a record of the old type there would be read back as the owner while the old type's indexes answered for it, which
   * the create refuses (issue #11206).
   */
  protected RID moveToBucket(final Vertex vertex, final String bucketName) {
    return moveTo(vertex, typeOfMoveToBucket(vertex, bucketName), bucketName);
  }

  /** The type a vertex becomes when it is moved to the bucket: the type that owns the bucket, its own when no type does (#11206). */
  public String typeOfMoveToBucket(final Vertex vertex, final String bucketName) {
    final DocumentType owner = vertex.getDatabase().getSchema().getTypeByBucketName(bucketName);
    return owner != null ? owner.getName() : vertex.getTypeName();
  }

  /**
   * As {@link Vertex#moveToType} and {@link Vertex#moveToBucket}, for a vertex that becomes {@code replacement}: the record of the
   * target type, not saved yet, that the caller built from the vertex and gave the values of the statement (#14552). The vertex is
   * deleted and the replacement saved in its place, in {@code bucketName} or in a bucket the type picks when it is null, and the
   * edges follow it. The values were converted and are validated by the target type alone, as an insert of them is.
   *
   * @return the identity of the moved vertex
   */
  public RID moveTo(final Vertex vertex, final MutableVertex replacement, final String bucketName) {
    return moveTo(vertex, replacement, replacement.getTypeName(), bucketName);
  }

  protected RID moveTo(final Vertex vertex, final String typeName, final String bucketName) {
    return moveTo(vertex, null, typeName, bucketName);
  }

  // newLightEdge() is deprecated in favour of declaring LIGHTWEIGHT on the edge type, but this method must
  // reproduce each edge with the shape it ALREADY has, which is not necessarily the shape its type declares:
  // a database written before the flag existed can hold lightweight edges on a type that declares nothing.
  // Routing those through newEdge() would silently materialise a record and change the storage of edges the
  // caller only asked to move. Do not "fix" this warning by switching to newEdge().
  /**
   * A delete or a create a listener or a trigger refuses raises {@link RecordVetoedException} (issue #14975). The move rolls back the
   * transaction it opened itself; in the caller's transaction the delete already applied stays, so the commit of a caller that catches the
   * refusal is refused (see {@link TransactionContext#failedHalfway}). For MOVE VERTEX the savepoint of the statement takes it back.
   *
   * @param replacement the record the vertex becomes, or null to build it from the properties the vertex holds
   */
  @SuppressWarnings("deprecation")
  private RID moveTo(final Vertex vertex, final MutableVertex replacement, final String typeName, final String bucketName) {
    final Database db = vertex.getDatabase();
    final boolean moveTx = !db.isTransactionActive();
    // A vertex this transaction deleted before cannot be moved, and that refusal writes nothing
    final boolean deletedBefore = !moveTx && isDeletedInTransaction((DatabaseInternal) db, vertex.getIdentity());
    try {
      if (moveTx)
        db.begin();

      // SAVE OLD VERTEX PROPERTIES AND EDGES
      final RID oldIdentity = vertex.getIdentity();
      SecurityHelper.requireFullyReadable(vertex, "move a vertex");
      // THE DELETE OF THE ORIGINAL TAKES EVERY RELATIONSHIP WITH IT, THE ONES THE USER MAY NOT READ INCLUDED
      requireEveryEdgeReadable(vertex, "move a vertex");
      final Map<String, Object> properties = replacement == null ? vertex.propertiesAsMap() : null;
      final List<Edge> outEdges = new ArrayList<>();
      for (Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT))
        outEdges.add(edge.asEdge(true));
      final List<Edge> inEdges = new ArrayList<>();
      for (Edge edge : vertex.getEdges(Vertex.DIRECTION.IN)) {
        if (RID.linkOf(edge.getIdentity().getBucketId()) > 0)
          // #15819: IT WOULD HAVE TO BE CREATED AGAIN THERE, FROM ITS SOURCE
          throw new UnsupportedOperationException(
              "Cannot move vertex " + oldIdentity + ": the edge " + edge.getIdentity() + ", stored in a linked database, ends in it");
        inEdges.add(edge.asEdge(true));
      }
      // THE EDGES OF A UNIDIRECTIONAL TYPE THAT END IN THE VERTEX ARE NOT IN ITS IN LIST, AND DELETING THE VERTEX DELETES THEM
      // (ISSUE #8676): RECREATED TOWARDS THE NEW RECORD LIKE THE OTHERS. A SELF-LOOP IS IN outEdges ALREADY.
      for (final Edge edge : IncomingEdgeLookup.getIncomingUnidirectionalEdges((DatabaseInternal) db, oldIdentity))
        if (!oldIdentity.equals(edge.getOut()))
          inEdges.add(edge.asEdge(true));
      // EVERY COPIED RELATIONSHIP IS CHECKED BEFORE THE ORIGINAL IS DELETED: IN A TRANSACTION OF THE CALLER A LATER REFUSAL ROLLS
      // NOTHING BACK, AND A CALLER THAT CATCHES IT AND COMMITS WOULD LOSE THE VERTEX AND ITS EDGES
      for (final Edge edge : outEdges)
        if (!(edge instanceof LightEdge))
          SecurityHelper.requireFullyReadable(edge, "move an edge");
      for (final Edge edge : inEdges)
        if (!(edge instanceof LightEdge))
          SecurityHelper.requireFullyReadable(edge, "move an edge");

      final MutableVertex newVertex = replacement != null ? replacement : (MutableVertex) db.newVertex(typeName).set(properties);
      if (bucketName != null) {
        final DocumentType owner = db.getSchema().getTypeByBucketName(bucketName);
        if (owner != null && owner.getName().equals(newVertex.getTypeName())) {
          // A BUCKET OF A PARTITIONED TYPE THE KEY DOES NOT MAP TO IS REFUSED BEFORE THE VERTEX IS DELETED (issue #14697): IN A
          // TRANSACTION OF THE CALLER THE CATCH BELOW ROLLS NOTHING BACK, SO A CALLER THAT CATCHES THE REFUSAL AND COMMITS WOULD LOSE
          // THE VERTEX AND ITS EDGES. THE DEFAULTS ARE APPLIED FIRST, AS THE CREATE APPLIES THEM, SINCE ONE CAN SET THE KEY. A BUCKET
          // OF ANOTHER TYPE, OR OF NONE, IS LEFT TO THE CREATE, WHICH REFUSES IT WITH ITS OWN MESSAGE
          newVertex.getType().applyDefaultValues(newVertex);
          PartitionedBucketSelectionStrategy.checkNamedBucket(newVertex, db.getSchema().getBucketByName(bucketName));
        }
      }

      // DELETE THE OLD RECORD FIRST TO AVOID ISSUES WITH UNIQUE CONSTRAINTS. A STEP A LISTENER OR A TRIGGER REFUSES FAILS THE MOVE
      // (ISSUE #14975): A REFUSED DELETE WOULD OTHERWISE LEAVE THE ORIGINAL BESIDE ITS COPY, A REFUSED CREATE WOULD LOSE THE VERTEX
      if (!((DatabaseInternal) db).deleteRecordReportingVeto(vertex))
        throw RecordVetoedException.ofDelete(oldIdentity);

      if (!newVertex.saveReportingVeto(bucketName))
        throw RecordVetoedException.ofCreate(typeName);
      final RID newIdentity = newVertex.getIdentity();

      // EACH EDGE IS CREATED ONCE, WITH ITS PROPERTIES (ISSUE #15443): A CREATE WITHOUT THEM FOLLOWED BY AN UPDATE CHANGED THE KEY OF A
      // PARTITIONED EDGE TYPE ON A STORED RECORD, WHICH IS REFUSED, FAILED A MANDATORY PROPERTY AT THE FIRST SAVE, AND RAN THE UPDATE
      // LISTENERS AND TRIGGERS ON AN EDGE THAT IS BEING CREATED
      for (Edge oe : outEdges) {
        // A SELF-LOOP NAMES THE OLD RID AS ITS DESTINATION TOO: RE-POINT IT AT THE NEW RECORD, WHICH IS THE ONLY
        // ENDPOINT LEFT. THE MATCHING ENTRY IN inEdges IS SKIPPED BELOW SO THE LOOP IS NOT RECREATED TWICE.
        final RID inV = oe.getIn().equals(oldIdentity) ? newIdentity : oe.getIn();
        if (oe instanceof LightEdge)
          newVertex.newLightEdge(oe.getTypeName(), inV);
        else
          newVertex.newEdge(oe.getTypeName(), inV, oe.propertiesAsMap());
      }

      // AN INCOMING EDGE MUST BE RECREATED FROM ITS ORIGINAL SOURCE VERTEX, NOT FROM newVertex: BUILDING IT FROM
      // newVertex WOULD SWAP @out AND @in AND SILENTLY REVERSE THE EDGE (ISSUE #7148). THE SOURCE HAS TO BE LOADED
      // TO REACH ITS OUTGOING EDGE LIST, SO CACHE IT PER RID - A SUPER-NODE CAN HOLD THOUSANDS OF INCOMING EDGES
      // FROM THE SAME FEW VERTICES, AND ON A UNIQUE LIGHTWEIGHT TYPE EACH newLightEdge() ALSO WALKS THAT LIST.
      final Map<RID, Vertex> sourceVertices = inEdges.isEmpty() ? Collections.emptyMap() : new HashMap<>();
      for (Edge ie : inEdges) {
        final RID outV = ie.getOut();
        // A self-loop is present in both collections and was already recreated from newVertex above.
        if (outV.equals(oldIdentity))
          continue;

        // THIS DEREFERENCES THE SOURCE, SO A DANGLING INCOMING EDGE NOW FAILS THE WHOLE MOVE WITH
        // RecordNotFoundException INSTEAD OF SILENTLY RECREATING AN EDGE THAT POINTS AT NOTHING.
        final Vertex outVertex = sourceVertices.computeIfAbsent(outV, rid -> rid.asVertex(true));
        if (ie instanceof LightEdge)
          outVertex.newLightEdge(ie.getTypeName(), newIdentity);
        else
          outVertex.newEdge(ie.getTypeName(), newIdentity, ie.propertiesAsMap());
      }

      if (moveTx)
        db.commit();

      return newIdentity;

    } catch (final RuntimeException | Error ex) {
      if (moveTx)
        db.rollback();
      else if (!deletedBefore && isDeletedInTransaction((DatabaseInternal) db, vertex.getIdentity()))
        // Asked to the transaction and not noted after the delete returned: an after-delete listener that throws fails it once it is applied
        failedHalfway((DatabaseInternal) db, "moving a vertex to type '" + typeName + "'", ex);

      throw ex;
    }
  }
}
