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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.utility.InterleavedIterator;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntPredicate;
import java.util.logging.Level;

/**
 * Striped edge list of a "super-node" (hot vertex): the logical edge list is spread over multiple chains
 * (stripes) hosted in different files, listed by a {@link StripeDirectory}. Concurrent appends hash to
 * different stripes and therefore take different per-file commit locks, removing the single-page/single-file
 * serialisation of the classic layout. Placement is by the NEIGHBOUR vertex RID
 * ({@link StripeDirectory#stripeOf}), so the connectivity operations that key on the neighbour
 * ({@code isConnectedTo}, {@code containsVertex}, {@code removeVertex}) visit one stripe per generation instead
 * of the whole list.
 * <p>
 * Each stripe chain is itself a classic {@link EdgeLinkedList}, so all per-chain behaviour (iteration,
 * filtering, removal relinking, the commutative append merge) is reused as-is; this class only routes
 * operations to the right chain(s) and maintains the directory.
 * <h2>Iteration order (#6044)</h2>
 * Promotion is a transparent write-throughput optimisation, so the read walks aim to keep the classic layout's
 * newest-first order rather than expose the physical split. What they actually guarantee is:
 * <ul>
 * <li><b>EXACTLY</b> newest-first within a stripe chain, and within a generation - generations are walked
 *     newest first and hold disjoint entries, so every edge of a newer era precedes every edge of an older one;</li>
 * <li>the <b>NEWEST</b> edge of the list is always inside the first {@code stripes} entries: it is the head of
 *     its own chain and the rotation emits every chain's head in the first turn;</li>
 * <li><b>APPROXIMATELY</b> newest-first globally, with the deviation of an edge's returned position from its true
 *     recency rank {@code r} bounded by a small multiple of {@code r} - independent of the vertex degree - for
 *     the WHOLE walk. The first {@link com.arcadedb.GlobalConfiguration#GRAPH_SUPERNODE_INTERLEAVE_ROUNDS}
 *     rounds of a generation's rotation take one entry per chain per turn; past that the rotation WIDENS (#6048,
 *     #6064), taking a geometrically growing batch from each chain per turn instead, which recovers the locality
 *     of a full walk without giving the rank up.</li>
 * </ul>
 * It is NOT an ordering guarantee: an application that needs an exact order must sort, or read through an index
 * on a timestamp property. That was true of the classic layout too - reverse-insertion order was never part of
 * the contract - but the classic layout happened to be exact, so this is written down rather than left to be
 * inferred. The maintenance walks (removal, counting, the integrity checker, export) deliberately keep plain
 * concatenation: order means nothing to them and one cursor beats {@code stripes} of them.
 * <p>
 * This guarantee is specific to these OLTP read walks. A {@link com.arcadedb.graph.olap.GraphAnalyticalView}
 * (GAV) answering the same query goes through none of it: {@code CSRBuilder} sorts every vertex's neighbors
 * ascending by dense node ID at build time regardless of how they were consumed from the OLTP list - promoted
 * or not - so a GAV-backed read carries no relationship to this newest-first approximation. See
 * {@link com.arcadedb.graph.olap.GraphAnalyticalView}'s class Javadoc.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class StripedEdgeList extends EdgeLinkedList {
  /** Guards against stampeding pool creations: one in-flight creation per database+type (value = start ms). */
  private static final ConcurrentHashMap<String, Long> POOLS_IN_CREATION = new ConcurrentHashMap<>();
  /** One-shot diagnostic latch: warn ONCE per type if a pool creation looks stuck (see ensureStripePool). */
  private static final Set<String>                     POOLS_STUCK_WARNED = ConcurrentHashMap.newKeySet();
  private static final long                            POOL_CREATION_STUCK_MS = 60_000;
  /** After this long in flight the creation is presumed dead (hung thread) and a later chunk-full re-attempts. */
  private static final long                            POOL_CREATION_RETRY_MS = 5 * 60_000;
  /** Millis of the last skipped-chain WARNING (see addChain): a hot super-node under the transient cross-file
   * publication window could otherwise flood the log with one line per read. Reads are deliberately
   * BEST-EFFORT - unlike the write path (which surfaces the same condition as a retryable conflict, see
   * EdgeLinkedList.loadChunkForWrite), a read skips the momentarily unresolvable chain, so counts/iterations
   * during a concurrent commit can transiently under-report instead of failing. */
  private static final AtomicLong                      LAST_SKIPPED_CHAIN_WARN = new AtomicLong();
  // Zero-length, so sharing it is safe: there is no element to write
  private static final Bucket[]                        EMPTY_POOL              = new Bucket[0];

  private final DatabaseInternal database;
  private       StripeDirectory  directory;

  public StripedEdgeList(final Vertex vertex, final Vertex.DIRECTION direction, final StripeDirectory directory) {
    super(vertex, direction, null);
    this.database = (DatabaseInternal) vertex.getDatabase();
    this.directory = directory;
  }

  /**
   * Name of the {@code slot}-th stripe bucket of the per-type pool. DELIBERATELY direction-agnostic: OUT and
   * IN chains of promoted vertices share the same pool to cap the file count per type (chunks are only ever
   * reached by pointer, never by scanning a file, so mixing directions in one bucket is harmless). The cost is
   * that concurrent OUT and IN appends hashing to the same slot contend on one file lock - acceptable, because
   * real hubs are typically hot in a single direction and the pool size is the tuning lever.
   */
  public static String stripeBucketName(final String typeName, final int slot) {
    return InternalBucketNaming.superNodeStripeBucketName(typeName, slot);
  }

  /**
   * The slot of {@code bucketName} in the stripe pool of {@code typeName}, or -1 when it is not one of that pool's names. A
   * stripe name is the pool prefix followed by the bare slot number: an edge-list bucket whose name happens to start the same
   * way ends in '_out_edges'/'_in_edges' instead, so it is never misread as one.
   */
  public static int stripeSlotOf(final String typeName, final String bucketName) {
    final String prefix = InternalBucketNaming.Convention.SUPER_NODE_STRIPE.compose(typeName);
    final int digits = bucketName.length() - prefix.length();
    // At most 9 digits: a slot is an int, and a longer suffix is not a name this pool ever composed
    if (digits < 1 || digits > 9 || !bucketName.startsWith(prefix))
      return -1;
    // A slot is composed without leading zeros: '_sn_stripe_01' is not a name this pool ever had
    if (digits > 1 && bucketName.charAt(prefix.length()) == '0')
      return -1;
    int slot = 0;
    for (int i = prefix.length(); i < bucketName.length(); i++) {
      final char c = bucketName.charAt(i);
      if (c < '0' || c > '9')
        return -1;
      slot = slot * 10 + (c - '0');
    }
    return slot;
  }

  /**
   * The existing buckets of the stripe pool of {@code typeName}, indexed by slot ({@code null} for a slot with no bucket),
   * or an empty array when the type never promoted a vertex. Pools are created contiguously from slot 0
   * ({@link #createStripePool}), so the walk stops at the first gap AT OR PAST {@code configuredStripes} and covers a pool
   * of any size, past or present; gaps below it (a partially created pool) are stepped over.
   * <p>
   * The one answer to "which files hold this type's stripe chains?": the type's involved buckets (per-file permission map
   * and explicit type lock, issue #9780), its rename and its drop all read it.
   * <p>
   * A bucket a TYPE owns is never a stripe, whatever its name: the promotion refuses to adopt one ({@link #ensureStripePool}),
   * so it holds that type's records and its slot reads as a gap. Taken for a stripe, the type named in it locked another
   * type's data, moved it on a rename and dropped it with itself. Ownership is the schema's current answer
   * ({@link LocalSchema#isBucketOwnedByAType}), the one the per-file maps are rebuilt to.
   */
  public static Bucket[] getStripePool(final Schema schema, final String typeName, final int configuredStripes) {
    final LocalSchema localSchema = schema.getEmbedded();
    return getStripePool(schema, typeName, configuredStripes, localSchema::isBucketOwnedByAType);
  }

  /**
   * {@link #getStripePool(Schema, String, int)} under the ownership {@code ownedByAType} answers: the rebuild of the per-file maps
   * passes the bucket-to-type map it is computing, so the pool it records is the one every later walk finds.
   */
  public static Bucket[] getStripePool(final Schema schema, final String typeName, final int configuredStripes,
      final IntPredicate ownedByAType) {
    // POOLS ARE CREATED FROM SLOT 0: no slot 0 = this type never promoted. The common case, one lookup.
    final Bucket first = schema.getBucketByNameIfExists(stripeBucketName(typeName, 0));
    if (first == null)
      return EMPTY_POOL;

    final List<Bucket> pool = new ArrayList<>(Math.max(configuredStripes, 1));
    pool.add(ownedByAType.test(first.getFileId()) ? null : first);
    for (int i = 1; ; i++) {
      final Bucket bucket = schema.getBucketByNameIfExists(stripeBucketName(typeName, i));
      if (bucket == null && i >= configuredStripes)
        break;
      pool.add(bucket != null && !ownedByAType.test(bucket.getFileId()) ? bucket : null);
    }
    // Trailing gaps below the configured count carry no bucket, nor does a slot a type owns
    int size = pool.size();
    while (size > 0 && pool.get(size - 1) == null)
      --size;
    return size == 0 ? EMPTY_POOL : pool.subList(0, size).toArray(new Bucket[size]);
  }

  /**
   * Makes sure the per-type stripe bucket pool exists, returning true only when EVERY bucket is ready.
   * <p>
   * Bucket creation is a SCHEMA operation: on an embedded database it is safe (and immediate) to run inline,
   * but on a wrapped database (server/HA) a schema change must NOT ride inside the promoting user transaction -
   * under Raft the SCHEMA_ENTRY has to replicate before any TX_ENTRY that references the new files (see issue
   * #4083), or followers diverge. In that case the creation is handed to a one-shot helper thread that runs it
   * outside any transaction, this promotion attempt is skipped, and the vertex simply promotes at a later
   * chunk-full once the pool is ready.
   */
  static boolean ensureStripePool(final DatabaseInternal database, final String typeName, final int stripes) {
    final Schema schema = database.getSchema();

    boolean ready = true;
    for (int i = 0; i < stripes; i++) {
      final String bucketName = stripeBucketName(typeName, i);
      if (!schema.existsBucket(bucketName)) {
        ready = false;
        break;
      }
      if (schema.getTypeByBucketId(schema.getBucketByName(bucketName).getFileId()) != null) {
        // NAME COLLISION: a USER bucket owned by a type happens to match the pool naming scheme. Adopting it
        // would write edge segments into another type's data (cross-type corruption): never promote this type.
        LogManager.instance()
            .log(StripedEdgeList.class, Level.WARNING,
                "Super-node promotion disabled for type '%s': bucket '%s' matches the stripe pool naming scheme but belongs to type '%s'",
                typeName, bucketName, schema.getTypeNameByBucketId(schema.getBucketByName(bucketName).getFileId()));
        return false;
      }
    }
    if (ready)
      return true;

    // The commit of a linked database writes here holding the read lock (#15819): deferred, as in a wrapped database
    final boolean linkedCommit = database.getTransactionIfExists() instanceof TransactionContext tx && tx.isApplyingLinkedChanges();
    if (database.getEmbedded() == database && !linkedCommit) {
      // EMBEDDED: SCHEMA OPS ARE LOCAL AND NON-TRANSACTIONAL, SAFE TO CREATE INLINE. Why this is safe mid-user-
      // transaction: bucket creation applies immediately to the local schema (its durability is independent of
      // the open data transaction), there is no replication ordering to violate (the HA hazard the deferred
      // branch below avoids, #4083), and if the user transaction later rolls back the only residue is empty
      // pool buckets - which the next promotion attempt reuses.
      try {
        createStripePool(database, typeName, stripes);
        return true;
      } catch (final Exception e) {
        LogManager.instance()
            .log(StripedEdgeList.class, Level.WARNING, "Cannot create super-node stripe buckets for type '%s': promotion skipped", e,
                typeName);
        return false;
      }
    }

    // WRAPPED (SERVER/HA) DATABASE, OR THE COMMIT OF A LINKED ONE: DEFER THE DDL OUTSIDE THE CURRENT TRANSACTION. The guard key is released
    // in the helper thread's finally: if that thread ever HUNG inside the schema call (rather than throwing),
    // the key would stay pinned and the type could not promote until restart - acceptable, because a hung
    // schema operation means the database has bigger problems than a deferred promotion, and promotion is a
    // pure optimisation (the classic layout keeps working).
    final String key = database.getDatabasePath() + '|' + typeName;
    final Long inFlightSince = POOLS_IN_CREATION.putIfAbsent(key, System.currentTimeMillis());
    if (inFlightSince == null) {
      // NOTE (concurrency): not engine data-path parallelism but a once-per-type lifecycle action, hence a
      // short-lived dedicated thread instead of a shared pool (see the QueryEngineManager rule in CLAUDE.md).
      final Thread creator = new Thread(() -> {
        try {
          createStripePool(database, typeName, stripes);
        } catch (final Exception e) {
          LogManager.instance()
              .log(StripedEdgeList.class, Level.WARNING, "Error creating super-node stripe buckets for type '%s': promotion deferred", e,
                  typeName);
        } finally {
          POOLS_IN_CREATION.remove(key);
          POOLS_STUCK_WARNED.remove(key);
        }
      }, "arcadedb-supernode-pool-" + typeName);
      creator.setDaemon(true);
      creator.start();
    } else {
      final long inFlightMs = System.currentTimeMillis() - inFlightSince;
      if (inFlightMs > POOL_CREATION_RETRY_MS && POOLS_IN_CREATION.replace(key, inFlightSince, System.currentTimeMillis())) {
        // The previous creation is presumed dead (hung thread that never reached its finally): re-attempt.
        // createStripePool tolerates buckets the old attempt may still create concurrently (exists-check +
        // lost-race tolerance), so a duplicate run is safe.
        LogManager.instance()
            .log(StripedEdgeList.class, Level.WARNING,
                "Super-node stripe pool creation for type '%s' was in flight for %d ms: presuming it dead and re-attempting", typeName,
                inFlightMs);
        final Thread retry = new Thread(() -> {
          try {
            createStripePool(database, typeName, stripes);
          } catch (final Exception e) {
            LogManager.instance()
                .log(StripedEdgeList.class, Level.WARNING, "Error re-attempting super-node stripe bucket creation for type '%s'", e,
                    typeName);
          } finally {
            POOLS_IN_CREATION.remove(key);
            POOLS_STUCK_WARNED.remove(key);
          }
        }, "arcadedb-supernode-pool-" + typeName);
        retry.setDaemon(true);
        retry.start();
      } else if (inFlightMs > POOL_CREATION_STUCK_MS && POOLS_STUCK_WARNED.add(key))
        // In flight for over a minute: warn ONCE so an operator can tell a stuck promotion from a merely
        // deferred one (a re-attempt fires automatically past POOL_CREATION_RETRY_MS).
        LogManager.instance()
            .log(StripedEdgeList.class, Level.WARNING,
                "Super-node stripe pool creation for type '%s' has been in flight for over %d ms: promotions for this type are deferred until it completes",
                typeName, POOL_CREATION_STUCK_MS);
    }
    return false;
  }

  private static void createStripePool(final DatabaseInternal database, final String typeName, final int stripes) {
    final Schema schema = database.getSchema();
    for (int i = 0; i < stripes; i++) {
      final String bucketName = stripeBucketName(typeName, i);
      if (!schema.existsBucket(bucketName)) {
        try {
          schema.createBucket(bucketName);
        } catch (final Exception e) {
          if (!schema.existsBucket(bucketName))
            // NOT A LOST RACE WITH A CONCURRENT CREATION: GIVE UP
            throw e;
        }
      } else if (schema.getTypeByBucketId(schema.getBucketByName(bucketName).getFileId()) != null)
        // NAME COLLISION with a type-owned user bucket (see ensureStripePool): adopting it would corrupt that
        // type's data. Fail the creation - the readiness check keeps promotion off for this type.
        throw new IllegalStateException(
            "Bucket '" + bucketName + "' matches the super-node stripe pool naming scheme of type '" + typeName
                + "' but belongs to type '" + schema.getTypeNameByBucketId(schema.getBucketByName(bucketName).getFileId()) + "'");
    }
  }

  @Override
  public void add(final RID edgeRID, final RID vertexRID) {
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      // #15840: whichever way this append is committed, the vertex must not have been deleted meanwhile
      tx.noteEdgeListOwner(vertex.getIdentity());

    // FAST PATH: use the read-only directory view. A possibly stale stripe head is SAFE - an in-place append
    // into an older chunk lands mid-chain, which is valid for the unordered edge list - and crucially the
    // directory page is neither anchored nor modified, so a plain append never takes the directory file's
    // commit lock (which is held across the whole replication round under HA and would re-serialise the very
    // writers striping parallelises).
    final int generation = directory.getNewestGeneration();
    final int slot = StripeDirectory.stripeOf(vertexRID, directory.getStripes(generation));

    EdgeSegment head = null;
    final RID headRID = directory.getHead(generation, slot);
    if (headRID != null) {
      // loadChunkForWrite maps a head that is not visible yet - the directory and chunk pages of a concurrent
      // commit are published one at a time - to a retryable conflict rather than a spurious "record not found".
      head = loadChunkForWrite(headRID);
      if (append(head, edgeRID, vertexRID))
        return;
    }

    // SLOT-WRITE PATH (stripe's first chunk, or head full): work on a FRESH, page-anchored view of the
    // directory - the anchored-at-read page closes the deferred-update MVCC gap (#5147) and bypassing the tx
    // record cache avoids writing a stale copy over a concurrent slot change. This is the rare path
    // (~once per ~1000 appends per stripe).
    final StripeDirectory fresh = loadDirectoryForWrite();
    final RID freshHeadRID = fresh.getHead(generation, slot);

    if (freshHeadRID == null) {
      // FIRST EDGE OF THIS STRIPE: ALLOCATE ITS CHAIN LAZILY IN THE POOL BUCKET
      final MutableEdgeSegment firstChunk = new MutableEdgeSegment(database, LocalDatabase.getNewEdgeListSize(0));
      firstChunk.add(edgeRID, vertexRID);
      database.createRecord(firstChunk, stripeBucketName(vertex.getTypeName(), slot));
      updateSlot(fresh, generation, slot, firstChunk.getIdentity());
      return;
    }

    if (!freshHeadRID.equals(headRID)) {
      // A CONCURRENT TRANSACTION ALREADY REPLACED THE HEAD: APPEND INTO THE CURRENT ONE
      head = loadChunkForWrite(freshHeadRID);
      if (append(head, edgeRID, vertexRID))
        return;
    }

    // STRIPE HEAD FULL: the new chunk becomes this stripe's head, recorded in the DIRECTORY (the vertex
    // record is not touched - only promotion rewrites it).
    final MutableEdgeSegment newChunk = new MutableEdgeSegment(database,
        LocalDatabase.getNewEdgeListSize(head.getRecordSize()));
    newChunk.add(edgeRID, vertexRID);
    newChunk.setPrevious(head);
    database.createRecord(newChunk, database.getSchema().getBucketById(head.getIdentity().getBucketId()).getName());
    updateSlot(fresh, generation, slot, newChunk.getIdentity());
  }

  /** In-place append + merge tracking; false if the chunk is full. */
  private boolean append(final EdgeSegment chunk, final RID edgeRID, final RID vertexRID) {
    if (!chunk.add(edgeRID, vertexRID))
      return false;
    database.updateRecord(chunk);
    // Commutative in-chunk append: track it so a commit-time page conflict rebases instead of retrying. With the vertex and the
    // direction of the list, so the rebase can check the chunk is still in it (#11591).
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      tx.trackEdgeAppend(chunk.getIdentity(), edgeRID, vertexRID, vertex.getIdentity(), direction == Vertex.DIRECTION.OUT);
    return true;
  }

  @Override
  public void addAll(final List<Pair<Identifiable, Identifiable>> entries) {
    for (int i = 0; i < entries.size(); ++i) {
      final Pair<Identifiable, Identifiable> entry = entries.get(i);
      add(entry.getFirst() != null ? entry.getFirst().getIdentity() : null, entry.getSecond().getIdentity());
    }
  }

  @Override
  public Iterator<Pair<RID, RID>> entryIterator(final String... edgeTypes) {
    final MultiIterator<Pair<RID, RID>> iterator = new MultiIterator<>();
    for (final EdgeLinkedList chain : allChains(false))
      iterator.addIterator(chain.entryIterator(edgeTypes));
    return iterator;
  }

  /** Interleaved, so a caller that looks for recent entries finds them without walking whole stripes first. */
  @Override
  public Iterator<Pair<RID, RID>> wholeEntryIterator() {
    return interleaved(EdgeLinkedList::wholeEntryIterator, true);
  }

  @Override
  public Iterator<Edge> edgeIterator(final String... edgeTypes) {
    return interleaved(chain -> chain.edgeIterator(edgeTypes));
  }

  @Override
  public Iterator<Edge> edgeIteratorKnowingEndpoints(final String... edgeTypes) {
    return interleaved(chain -> chain.edgeIteratorKnowingEndpoints(edgeTypes));
  }

  /**
   * #5680: unlike {@link #edgeIterator}, a stripe chain whose head cannot be read is NOT skipped here. The caller
   * removes every edge this yields and then deletes the vertex record, so a skipped chain would leave a whole
   * stripe's worth of edges pointing at a record that is gone - the same reasoning as {@code chainsForNeighbour}.
   */
  @Override
  Iterator<Edge> edgeIteratorForRemoval(final DeletedSelfLoops deletedSelfLoops) {
    final MultiIterator<Edge> iterator = new MultiIterator<>();
    for (final EdgeLinkedList chain : allChains(true))
      iterator.addIterator(chain.edgeIteratorForRemoval(deletedSelfLoops));
    return iterator;
  }

  /**
   * #5725: the striped counterpart of {@link EdgeLinkedList#anchorForFullRemoval()}. An append to a promoted
   * super-node lands either IN a stripe head chunk or in a NEW chunk whose RID is written into a directory slot,
   * so pinning the whole list means the directory plus every chain of every generation. All of them are deleted
   * by {@link #deleteAll} moments later, so - as on the classic layout - this only moves their pages into the
   * transaction early enough for the commit-time version check to catch an append that raced the walk.
   */
  @Override
  public void anchorForFullRemoval() {
    // The DIRECTORY first, through its own anchored page: a stripe head flip rewrites a slot here, and reading
    // the slots from the pinned version is what makes "every chain" mean the chains this transaction commits with.
    directory = loadDirectoryForWrite();
    for (int g = directory.getGenerationCount() - 1; g >= 0; g--)
      for (int s = 0; s < directory.getStripes(g); s++) {
        final RID headRID = directory.getHead(g, s);
        if (headRID != null)
          anchorChain(headRID);
      }
  }

  /**
   * Only the stripe of each generation that can hold {@code neighbor} ({@link #chainsForNeighbour}): the other stripes
   * hold no entry for it, and loading their heads cost a page each on every probe of a bound pair (issue #14851). Newest
   * generation first, the order of the read walks and of {@link #removeEdge}.
   * <p>
   * STRICT, like {@link #containsVertex}: this walk answers the same question for {@code GraphEngine.getEdgesConnectedTo},
   * which feeds MERGE dedup and the bound-pair expand, so a stripe head that is not visible yet is a retryable conflict and
   * not a missing edge. Before, it walked every stripe best-effort and skipped such a head silently.
   */
  @Override
  public Iterator<Edge> edgeIteratorConnectedTo(final RID neighbor, final String... edgeTypes) {
    final List<EdgeLinkedList> chains = chainsForNeighbour(neighbor);
    final int size = chains.size();
    if (size == 1)
      return chains.getFirst().edgeIteratorConnectedTo(neighbor, edgeTypes);
    final MultiIterator<Edge> iterator = new MultiIterator<>();
    for (int i = size - 1; i >= 0; i--)
      iterator.addIterator(chains.get(i).edgeIteratorConnectedTo(neighbor, edgeTypes));
    return iterator;
  }

  @Override
  public Iterator<Vertex> vertexIterator(final String... edgeTypes) {
    return interleaved(chain -> chain.vertexIterator(edgeTypes));
  }

  @Override
  public Iterator<RID> ridIterator(final String... edgeTypes) {
    // Interleaved like vertexIterator: this is the same walk with the vertex records left unloaded
    // (GraphEngine.getConnectedVertexRIDs), so swapping one for the other must not change the order.
    return interleaved(chain -> chain.ridIterator(edgeTypes));
  }

  @Override
  public EdgeEntryRIDIterator entryRidIterator(final String... edgeTypes) {
    // The same walk as ridIterator, in the same order, and the edge of an entry is asked of the chain that returned it
    final MultiIterator<RID> entries = interleaved(chain -> chain.entryRidIterator(edgeTypes));
    return new EdgeEntryRIDIterator() {
      @Override
      public boolean hasNext() {
        return entries.hasNext();
      }

      @Override
      public RID next() {
        return entries.next();
      }

      @Override
      public RID getEdgeRID() {
        Iterator<RID> source = entries.getLastSource();
        while (source instanceof InterleavedIterator<RID> interleaved)
          source = interleaved.getLastSource();
        if (source instanceof EdgeEntryRIDIterator entry)
          return entry.getEdgeRID();
        throw new IllegalStateException("No entry: next() has not returned one yet");
      }
    };
  }

  /**
   * Unlike {@link #entryRidIterator}, a stripe chain whose head cannot be loaded is not skipped: the list is answered null,
   * not as the shorter list the other chains make. The chains are concatenated, one live cursor at a time, since a caller
   * counting the entries has no use for the interleaved order.
   */
  @Override
  Iterator<RID> wholeEntryRidIterator() {
    final List<EdgeLinkedList> chains;
    try {
      chains = allChains(true);
    } catch (final ConcurrentModificationException e) {
      return null;
    }
    final MultiIterator<RID> entries = new MultiIterator<>();
    for (final EdgeLinkedList chain : chains)
      entries.addIterator(chain.rawEntryRidIterator());
    return entries;
  }

  @Override
  public boolean containsEdge(final RID rid) {
    for (final EdgeLinkedList chain : allChains(false))
      if (chain.containsEdge(rid))
        return true;
    return false;
  }

  @Override
  public RID getFirstEdgeConnectedToVertex(final RID ridVertex, final int[] edgeBucketFilter) {
    for (final EdgeLinkedList chain : chainsForNeighbour(ridVertex)) {
      final RID edge = chain.getFirstEdgeConnectedToVertex(ridVertex, edgeBucketFilter);
      if (edge != null)
        return edge;
    }
    return null;
  }

  @Override
  public boolean containsLightEdge(final int edgeTypeBucketId, final RID vertexRID) {
    // Only the stripes that can hold this neighbour, same narrowing removeEdge uses: a lightweight edge is located
    // by its far endpoint, and the stripe is chosen from that endpoint.
    for (final EdgeLinkedList chain : chainsForNeighbour(vertexRID))
      if (chain.containsLightEdge(edgeTypeBucketId, vertexRID))
        return true;
    return false;
  }

  @Override
  public boolean containsVertex(final RID rid, final int[] edgeBucketFilter) {
    for (final EdgeLinkedList chain : chainsForNeighbour(rid))
      if (chain.containsVertex(rid, edgeBucketFilter))
        return true;
    return false;
  }

  /**
   * The same chains {@link #containsVertex} reads, handed out so {@link AdjacencyProbeCache} can memoise the walk of
   * each one without taking over the selection (issue #6062). STRICT, like every neighbour-keyed read here: a stripe
   * head that cannot be resolved becomes a retryable conflict rather than a chain silently missing from the answer.
   */
  @Override
  List<EdgeLinkedList> chainsForNeighbourProbe(final RID neighbour) {
    return chainsForNeighbour(neighbour);
  }

  @Override
  public long count(final String... edgeTypes) {
    long total = 0;
    for (final EdgeLinkedList chain : allChains(false))
      total += chain.count(edgeTypes);
    return total;
  }

  @Override
  public void countInto(final EdgeBucketMask[] edgeMasks, final EdgeBucketMask[] neighborMasks, final boolean[] skipSelfLoops,
      final long[] counts) {
    for (final EdgeLinkedList chain : allChains(false))
      chain.countInto(edgeMasks, neighborMasks, skipSelfLoops, counts);
  }

  @Override
  public JSONArray toJSON() {
    final JSONArray array = new JSONArray();
    for (final EdgeLinkedList chain : allChains(false)) {
      final JSONArray chainArray = chain.toJSON();
      for (int i = 0; i < chainArray.length(); ++i)
        array.put(chainArray.getJSONObject(i));
    }
    return array;
  }

  @Override
  public int removeEdge(final Edge edge) {
    // The edge lives in the stripe of its neighbour (per generation); the non-owning candidate chains no-op. Stop at the
    // first chain that removed an entry: a regular edge's RID is in one chain only, and a lightweight edge is located by
    // (edge type bucket, neighbour), which every generation holding a twin matches - walking on would remove one twin per
    // generation instead of the single entry the classic layout removes (#10314).
    // NEWEST generation first, the order of the read walks (#14685): a twin has no identity of its own, so the entry removed is
    // the first match in this order. A delete during a walk of this list then removes the twin the walk gave, as the classic
    // layout does from its newest segment. Oldest first removed a twin the walk had not reached yet, and the walk then missed
    // the twin it gave.
    final List<EdgeLinkedList> chains = chainsForNeighbour(direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut());
    for (int i = chains.size() - 1; i >= 0; i--) {
      final int removed = chains.get(i).removeEdge(edge);
      if (removed > 0)
        return removed;
    }
    return 0;
  }

  @Override
  public void removeEdgeRID(final RID edge) {
    // No neighbour information: check every chain (uncommon path).
    for (final EdgeLinkedList chain : allChains(true))
      chain.removeEdgeRID(edge);
  }

  @Override
  public void removeVertex(final RID vertexRID) {
    for (final EdgeLinkedList chain : chainsForNeighbour(vertexRID))
      chain.removeVertex(vertexRID);
  }

  @Override
  public void deleteAll() {
    for (final EdgeLinkedList chain : allChains(true))
      chain.deleteAll();

    // The directory delete does not commute with concurrent appends on its page: exclude it from the merge.
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      tx.poisonEdgeAppendPage(directory.getIdentity());
    database.getGraphEngine().deleteEdgeListRecord(directory);
  }

  /**
   * The READ walks ({@link #edgeIterator}, {@link #vertexIterator}, {@link #ridIterator}): one ROUND-ROBIN group
   * per generation, the groups concatenated newest-generation-first.
   * <p>
   * #6044: concatenating the stripe chains made the global order a function of {@code hash(neighbour RID)} - the
   * whole of stripe 0, then the whole of stripe 1 - so the distance between an edge's true recency rank and the
   * position it is returned at grew with the vertex DEGREE, i.e. it was worst on exactly the vertices promotion
   * targets. Interleaving fixes the rank instead: each chain is newest-first and the hash spreads entries
   * uniformly, so depth {@code k} in a chain is global rank {@code ~k x stripes}, and taking one entry per chain
   * per turn puts an edge of rank {@code r} back at a position of order {@code r}, independently of the degree.
   * See {@link InterleavedIterator}.
   * <p>
   * The rotation is PER GENERATION, not across all of them: generation 0 is the pre-promotion chain and holds the
   * OLDEST edges, so folding it into the same rotation would hand out ancient entries in the first positions -
   * strictly worse than what it replaces. Generations hold disjoint entries and are walked newest first, so
   * concatenating the groups keeps the eras in order.
   * <p>
   * A generation contributing a single chain is passed through unwrapped: the rotation would be a no-op and the
   * plain chain iterator keeps its identity (e.g. {@code ResettableIterator} specialisations) and its locality.
   * <h2>Widening the rotation on a long walk (#6048, #6064)</h2>
   * Taking one entry per chain per turn keeps {@code size} chunk pages resident and hops between {@code size}
   * files every {@code size} entries - a locality cost that a paged read (small LIMIT) never notices but a full
   * walk pays for the whole degree, for an ordering it never consults.
   * {@link GlobalConfiguration#GRAPH_SUPERNODE_INTERLEAVE_ROUNDS} bounds that cost: past {@code rounds x size}
   * entries of a generation, {@link InterleavedIterator} keeps rotating but takes {@code rounds} entries per
   * chain per turn and doubles that on every completed round, so the chain switches over a walk of {@code D}
   * entries fall from {@code D} to {@code O(size x log D)} and every visit becomes a sequential run once the
   * batch outgrows a chunk.
   * <p>
   * #6064: the batch WIDENS rather than the rotation stopping, because stopping it made the threshold a cliff
   * for a caller whose LIMIT was bounded but larger than {@code rounds x size} - past the cliff an edge came
   * back at a position with no relation to its recency at all, and the only lever was raising the threshold for
   * every unbounded read in the database too. Doubling the batch instead keeps an entry at depth {@code d}
   * emitted no later than the end of the batch that reaches depth {@code d}, i.e. at a position of order
   * {@code d x size}, for the whole walk: every bounded read gets rank fidelity in proportion to what it asked
   * for, without anyone having to tell the edge list what the query's LIMIT was.
   */
  private <T> MultiIterator<T> interleaved(final ChainIteratorFactory<T> factory) {
    // NOT strict: a read tolerates a chain whose head is not visible yet, see addChain.
    return interleaved(factory, false);
  }

  private <T> MultiIterator<T> interleaved(final ChainIteratorFactory<T> factory, final boolean strict) {
    final MultiIterator<T> iterator = new MultiIterator<>();
    final List<EdgeLinkedList> chains = new ArrayList<>();
    final long rounds = database.getConfiguration().getValueAsInteger(GlobalConfiguration.GRAPH_SUPERNODE_INTERLEAVE_ROUNDS);
    for (int g = directory.getGenerationCount() - 1; g >= 0; g--) {
      chains.clear();
      for (int s = 0; s < directory.getStripes(g); s++)
        addChain(chains, directory.getHead(g, s), strict);

      final int size = chains.size();
      if (size == 0)
        continue;
      if (size == 1) {
        iterator.addIterator(factory.create(chains.getFirst()));
        continue;
      }

      @SuppressWarnings("unchecked") final Iterator<T>[] cursors = new Iterator[size];
      for (int i = 0; i < size; i++)
        cursors[i] = factory.create(chains.get(i));
      // 'rounds' is a long so the product cannot overflow (both factors are Integer-config-sized, size in
      // particular bounded by GRAPH_SUPERNODE_STRIPES): no need to special-case a "never degrade" sentinel.
      // Past the threshold the rotation WIDENS rather than stopping (#6064): the first wide visit takes as many
      // entries per chain as the rotation already took rounds - a continuous step up from one per turn - and
      // doubles per round from there. 'rounds' <= 0 keeps its documented meaning of "interleaving off": the
      // Long.MAX_VALUE batch never rotates again, which is plain concatenation from the very first entry.
      iterator.addIterator(new InterleavedIterator<>(cursors, rounds * size, rounds > 0 ? rounds : Long.MAX_VALUE));
    }
    return iterator;
  }

  /** Builds the per-chain iterator a read walk composes; lets {@link #interleaved} be written once. */
  @FunctionalInterface
  private interface ChainIteratorFactory<T> {
    Iterator<T> create(EdgeLinkedList chain);
  }

  /**
   * Every non-null chain across all generations, NEWEST generation first. Generations hold disjoint entries: no
   * deduplication needed. Used by the walks whose ORDER IS IRRELEVANT - counting, removal, the integrity checker,
   * export - which are better off with plain concatenation: one live cursor and one resident chunk page at a
   * time instead of one per stripe. The ordered read walks go through {@link #interleaved} instead.
   */
  private List<EdgeLinkedList> allChains(final boolean strict) {
    final List<EdgeLinkedList> chains = new ArrayList<>(directory.getChainCount());
    for (int g = directory.getGenerationCount() - 1; g >= 0; g--)
      for (int s = 0; s < directory.getStripes(g); s++)
        addChain(chains, directory.getHead(g, s), strict);
    return chains;
  }

  /**
   * The (at most one per generation) chains that can contain entries for the given neighbour vertex:
   * generation 0 is the pre-promotion chain (all neighbours), later generations localise by hash.
   */
  private List<EdgeLinkedList> chainsForNeighbour(final RID neighbour) {
    final List<EdgeLinkedList> chains = new ArrayList<>(directory.getGenerationCount());
    for (int g = 0; g < directory.getGenerationCount(); g++)
      // ALWAYS STRICT: these chains feed removals (a silently skipped chain would leave a stale back-reference
      // in a "successfully" committed transaction) and the neighbour-keyed lookups (isConnectedTo,
      // containsVertex, getFirstEdgeConnectedToVertex) that MERGE-style dedup decisions rely on - a transient
      // false-negative there could let a duplicate through. The transient miss becomes a retryable conflict.
      addChain(chains, directory.getHead(g, StripeDirectory.stripeOf(neighbour, directory.getStripes(g))), true);
    return chains;
  }

  private void addChain(final List<EdgeLinkedList> chains, final RID headRID, final boolean strict) {
    if (headRID == null)
      return;
    try {
      final EdgeLinkedList chain = new EdgeLinkedList(vertex, direction, (EdgeSegment) database.lookupByRID(headRID, true));
      chain.shareCensusWith(this);
      chains.add(chain);
    } catch (final RecordNotFoundException e) {
      if (strict)
        // MUTATING (or dedup-feeding) caller: skipping the chain would silently commit an incomplete operation
        // (e.g. a removal leaving a stale back-reference). The miss is transient by construction (cross-file
        // commit publication) - surface it as a retryable conflict, symmetric with loadChunkForWrite.
        throw new ConcurrentModificationException(
            "Stripe chain " + headRID + " of vertex " + vertex.getIdentity() + " not visible yet (concurrent commit in flight)",
            e);
      final long now = System.currentTimeMillis();
      final long last = LAST_SKIPPED_CHAIN_WARN.get();
      if (now - last > 60_000 && LAST_SKIPPED_CHAIN_WARN.compareAndSet(last, now))
        LogManager.instance()
            .log(this, Level.WARNING, "Cannot load stripe chain %s for vertex %s: skipped from this read (throttled warning)", e,
                headRID, vertex.getIdentity());
    }
  }

  /**
   * Loads a fresh copy of the directory from its page ANCHORED in the current transaction: the anchor makes a
   * concurrent directory rewrite fail the commit-time MVCC check (no lost update, #5147), and reading straight
   * from the bucket bypasses a possibly stale tx-cached instance.
   */
  private StripeDirectory loadDirectoryForWrite() {
    final RID dirRID = directory.getIdentity();
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(dirRID.getBucketId());
    try {
      bucket.fetchPageInTransaction(dirRID);
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on loading stripe directory page " + dirRID, e);
    }
    // Prefer the transaction's own WRITTEN copy of the directory: slot updates are DEFERRED (updated-records),
    // so a raw page read here would resurrect the pre-update state and each subsequent updateRecord would
    // silently ERASE the slot updates made earlier in this same transaction (orphaning their chunks - lost
    // edges). Only the WRITTEN copy qualifies: a read-only cached copy (factory load) may be STALE relative to
    // the page just anchored above, and trusting it would re-flip a slot over a concurrently committed head
    // with no MVCC conflict (the page was anchored at the current version) - orphaning that chunk instead.
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.getWrittenRecord(dirRID) instanceof StripeDirectory inTx)
      return inTx;
    return new StripeDirectory(database, dirRID, bucket.getRecord(dirRID).copyOfContent());
  }

  private void updateSlot(final StripeDirectory dir, final int generation, final int slot, final RID head) {
    dir.setHead(generation, slot, head);
    database.updateRecord(dir);
    // Keep the instance view current: within a multi-append transaction (addAll, promotion) the next append to
    // this stripe reads the instance directory on the FAST path - without the refresh it would see the stale
    // pre-flip head and detour through the slot-write path on every subsequent append.
    this.directory = dir;
    // The slot rewrite does not commute with concurrent appends on the directory's page: poison it so the
    // commit-time merge can never rebase over it.
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null)
      tx.poisonEdgeAppendPage(dir.getIdentity());
  }
}
