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
package com.arcadedb.database.async;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeLinkedList;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RetryBackoff;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.logging.Level;

/**
 * The second half of the bidirectional edges whose vertices belong to two workers: appends the edges that one committed batch of the
 * source's worker created to the IN lists of their destinations, on the worker that owns those vertices, then tells their callbacks.
 * <p>
 * It is scheduled only after that batch has committed, so an IN entry never names an edge that a rollback took away (issue #15856). The
 * edges are durable by then, so the entries go in a transaction of their own, retried on a conflict: neither the other tasks of this
 * worker nor a callback can roll them back. An edge that cannot be wired costs the others nothing.
 */
class CreateIncomingEdgesAsyncTask extends DatabaseAsyncAbstractTask {
  /** Failures in a row, other than a destination that is gone, after which the next edges get one attempt each: the database is refusing. */
  private static final int MAX_FAILURES_IN_A_ROW = 3;

  /**
   * All that identifies a lightweight edge, which has no record and a RID with a negative position: twins share it. One instance stands
   * for all the twins that wait for their IN side, see {@link LightweightTwins}.
   */
  static final class LightweightKey {
    private final    RID     source;
    private final    RID     destination;
    private final    int     bucketId;
    /** Whether a twin was created while another one was waiting. Never goes back to false. */
    private volatile boolean twins;

    private LightweightKey(final RID source, final RID destination, final int bucketId) {
      this.source = source;
      this.destination = destination;
      this.bucketId = bucketId;
    }

    @Override
    public boolean equals(final Object o) {
      return o instanceof LightweightKey other && bucketId == other.bucketId && source.equals(other.source)
          && destination.equals(other.destination);
    }

    @Override
    public int hashCode() {
      return 31 * (31 * source.hashCode() + destination.hashCode()) + bucketId;
    }
  }

  /**
   * Finds out which of the lightweight edges that wait for their IN side have a twin that waits too. Those can be wired by different
   * tasks, and then an entry in the list of the source does not tell whose it is once one of them was deleted. Held weakly: a key goes
   * with its last edge, also when that was rolled back or its task never ran.
   */
  static final class LightweightTwins {
    private final Map<LightweightKey, WeakReference<LightweightKey>> waiting = new WeakHashMap<>();

    /** To be called before the edge is committed, so that whoever finds its entry in the list of the source finds the key marked. */
    LightweightKey add(final Edge edge) {
      final LightweightKey key = new LightweightKey(edge.getOut(), edge.getIn(), edge.getIdentity().getBucketId());
      synchronized (waiting) {
        final WeakReference<LightweightKey> reference = waiting.get(key);
        final LightweightKey twin = reference != null ? reference.get() : null;
        if (twin != null) {
          twin.twins = true;
          return twin;
        }
        waiting.put(key, new WeakReference<>(key));
        return key;
      }
    }
  }

  /**
   * @param rootEpoch the one of the task that created the edge, for what its callback schedules
   * @param submitter who asked for the edge, null when no user was bound: its wiring and its callback are the work of that user. Kept by
   *                  edge, as a group can hold those of several users
   * @param lightweight null for an edge that has a record
   */
  record IncomingEdge(Edge edge, NewEdgeCallback callback, long rootEpoch, SecurityDatabaseUser submitter, LightweightKey lightweight) {
  }

  private final List<IncomingEdge> edges;

  /** @param edges all of one user, whom the task runs as: it is not scheduled as the others are, which would take the user from the thread */
  CreateIncomingEdgesAsyncTask(final List<IncomingEdge> edges) {
    this.edges = edges;
    setSubmitter(edges.getFirst().submitter);
    // OWED TO EVERY WAIT THAT IS OWED ANY OF THESE EDGES (#11201)
    long rootEpoch = Long.MAX_VALUE;
    for (final IncomingEdge incoming : edges)
      rootEpoch = Math.min(rootEpoch, incoming.rootEpoch);
    setRootEpoch(rootEpoch);
  }

  @Override
  public boolean requiresActiveTx() {
    return false;
  }

  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    async.flushBatchBeforeTask();

    final boolean[] skipped = new boolean[edges.size()];
    // NO USER BOUND, WHOEVER THE WORKER HAS: ONLY THE WRITE TO THE DESTINATION AND THE CALLBACK ARE THE SUBMITTER'S, THE REST IS THE ENGINE'S.
    // A USER MAY BE ALLOWED TO CREATE AN EDGE AND NOT TO READ IT
    CallerUser.runAs(database, null, () -> {
      if (connect(database, 0, edges.size(), skipped, true) != null)
        connectOneByOne(async, database, skipped);
    });

    // AFTER ALL OF THEM ARE WIRED: WHAT A CALLBACK WRITES STAYS IN THE OPEN BATCH, WHICH THE WIRING MUST NOT RUN INSIDE
    for (int i = 0; i < skipped.length; ++i)
      if (!skipped[i])
        report(async, database, edges.get(i));
  }

  int size() {
    return edges.size();
  }

  /** Flags in {@code skipped} the edges that could not be wired, too. */
  private void connectOneByOne(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database,
      final boolean[] skipped) {
    int unlisted = 0;
    int failuresInARow = 0;
    Exception last = null;
    for (int i = 0; i < skipped.length; ++i) {
      final Edge edge = edges.get(i).edge;
      final Exception failure = connect(database, i, i + 1, skipped, failuresInARow < MAX_FAILURES_IN_A_ROW);
      if (failure == null) {
        failuresInARow = 0;
        continue;
      }

      skipped[i] = true;
      async.onError(failure);
      // A USER WHO MAY NOT WRITE THE DESTINATION MAY NOT CREATE THE EDGE EITHER, AS WHEN ONE WORKER WIRES BOTH SIDES
      if ((failure instanceof SecurityException || failure instanceof RecordNotFoundException && !database.existsRecord(edge.getIn()))
          && delete(database, edge))
        continue;

      last = failure;
      ++unlisted;
      ++failuresInARow;
    }

    if (unlisted > 0)
      LogManager.instance().log(this, Level.WARNING,
          "%d of %d asynchronously created edges are stored but missing from the incoming edges of their vertices: run CHECK DATABASE", last,
          unlisted, skipped.length);
  }

  /**
   * Deletes an edge whose destination was deleted before the edge was in its list, as the delete of the vertex takes its edges with it and
   * could not find this one, or whose submitter may not write the destination.
   */
  private boolean delete(final DatabaseInternal database, final Edge edge) {
    try {
      // A LISTENER CAN REFUSE THE DELETE, WHICH THROWS NOTHING
      final boolean[] deleted = new boolean[1];
      database.transaction(() -> deleted[0] = database.deleteRecordReportingVeto(edge), false);
      return deleted[0];
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error on deleting the edge %s, which could not be added to its destination %s", e,
          edge.getIdentity(), edge.getIn());
      return false;
    }
  }

  /**
   * Wires the edges in {@code [from, to)} in one transaction, and flags in {@code skipped} those deleted since their commit. Answers why
   * it could not, {@code null} once they are committed.
   */
  private Exception connect(final DatabaseInternal database, final int from, final int to, final boolean[] skipped, final boolean retries) {
    final ContextConfiguration configuration = database.getConfiguration();
    final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.onThisNode();
    final int lastRetry = retries ? Math.max(0, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES)) : 0;

    for (int retry = 0; ; ++retry) {
      try {
        database.begin();
        findDeleted(database, from, to, skipped);
        for (int i = from; i < to; ++i)
          if (!skipped[i]) {
            final IncomingEdge incoming = edges.get(i);
            final Edge edge = incoming.edge;
            CallerUser.runAs(database, incoming.submitter,
                () -> database.getGraphEngine().connectIncomingEdge(edge.getIn(), edge.getOut(), edge.getIdentity()));
          }
        database.commit();
        return null;
      } catch (final Exception e) {
        if (database.isTransactionActive())
          database.rollback();
        if (retry >= lastRetry || !TransactionRetryPolicy.isRetryable(e) || !retryPolicy.mayRetry(e))
          return e;
        RetryBackoff.sleep(retry, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
            configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY));
      }
    }
  }

  /** The edges are committed, so anybody may have deleted one since. */
  private void findDeleted(final DatabaseInternal database, final int from, final int to, final boolean[] skipped) {
    // LIGHTWEIGHT EDGES BY SOURCE: THEIR POSITIONS IN THE GROUP
    Map<RID, Map<LightweightKey, List<Integer>>> lightweight = null;
    Map<LightweightKey, Twins> twins = null;
    for (int i = from; i < to; ++i) {
      final IncomingEdge incoming = edges.get(i);
      if (incoming.lightweight == null)
        skipped[i] = !isStored(database, incoming.edge);
      else {
        skipped[i] = true;
        if (incoming.lightweight.twins) {
          if (twins == null)
            twins = new HashMap<>();
          twins.computeIfAbsent(incoming.lightweight, k -> new Twins()).positions.add(i);
        }
        if (lightweight == null)
          lightweight = new HashMap<>();
        lightweight.computeIfAbsent(incoming.lightweight.source, k -> new HashMap<>())
            .computeIfAbsent(incoming.lightweight, k -> new ArrayList<>()).add(i);
      }
    }

    if (lightweight == null)
      return;

    if (twins != null)
      countIncoming(database, twins, false);
    for (final Map.Entry<RID, Map<LightweightKey, List<Integer>>> entry : lightweight.entrySet())
      findStoredLightweight(database, entry.getKey(), entry.getValue(), twins, skipped);
    if (twins != null)
      findStoredTwins(database, twins, skipped);
  }

  /** Read from the bucket and not with a lookup, which calls the read listeners: one that hides the edge would pass for a delete. */
  private static boolean isStored(final DatabaseInternal database, final Edge edge) {
    final RID rid = edge.getIdentity();
    try {
      final Binary content = database.getSchema().getBucketById(rid.getBucketId()).getRecord(rid);
      // THE RID MAY BE ANOTHER EDGE'S BY NOW
      return database.getRecordFactory().newImmutableRecord(database, edge.getType(), rid, content, null) instanceof Edge stored
          && stored.getOut().equals(edge.getOut()) && stored.getIn().equals(edge.getIn());
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /**
   * A lightweight edge has no record: it is there as long as its source lists it. One walk for all the edges of a source, from the newest
   * entry until the last of them is found, so it does not depend on the degree of the vertex unless one was deleted or has a twin that
   * waits: those are only counted here, which takes the whole walk.
   */
  private static void findStoredLightweight(final DatabaseInternal database, final RID source,
      final Map<LightweightKey, List<Integer>> pending, final Map<LightweightKey, Twins> twins, final boolean[] skipped) {
    final EdgeLinkedList outgoing = edgeListOf(database, source, Vertex.DIRECTION.OUT);
    if (outgoing == null)
      return;

    int left = 0;
    boolean whole = false;
    for (final Map.Entry<LightweightKey, List<Integer>> entry : pending.entrySet())
      // ASKED OF THE MAP AND NOT OF THE KEY, WHICH MAY HAVE GOT A TWIN SINCE
      if (twins != null && twins.containsKey(entry.getKey()))
        whole = true;
      else
        left += entry.getValue().size();

    final Iterator<Pair<RID, RID>> entries = outgoing.wholeEntryIterator();
    while ((whole || left > 0) && entries.hasNext()) {
      final Pair<RID, RID> entry = entries.next();
      if (entry.getFirst().getPosition() >= 0)
        continue;
      final LightweightKey key = new LightweightKey(source, entry.getSecond(), entry.getFirst().getBucketId());
      final Twins twin = whole ? twins.get(key) : null;
      if (twin != null) {
        ++twin.outgoing;
        continue;
      }
      final List<Integer> positions = pending.get(key);
      if (positions != null && !positions.isEmpty()) {
        // ONE ENTRY STANDS FOR ONE EDGE: TWINS ARE STORED ONCE EACH
        skipped[positions.removeLast()] = false;
        --left;
      }
    }
  }

  /** The edges of the group that share one {@link LightweightKey}, and how many of it each side lists. */
  private static final class Twins {
    private final List<Integer> positions = new ArrayList<>();
    private       int           outgoing;
    private       int           incoming;
    private       int           incomingAgain;
  }

  /**
   * With twins that wait in other tasks, or in this one when it wires one edge at a time, an entry of the source can be the one another
   * task has already wired: as many are owed as the source lists and the destination does not. The destination is counted before and after
   * the source, as a commit that changes both between the two walks would make an edge look wired, or one too many look owed.
   */
  private static void findStoredTwins(final DatabaseInternal database, final Map<LightweightKey, Twins> twins, final boolean[] skipped) {
    countIncoming(database, twins, true);
    for (final Map.Entry<LightweightKey, Twins> entry : twins.entrySet()) {
      final Twins twin = entry.getValue();
      if (twin.incoming != twin.incomingAgain)
        throw new ConcurrentModificationException(
            "The lightweight edges " + entry.getKey().source + "->" + entry.getKey().destination + " changed while they were counted");
      for (int i = Math.min(twin.positions.size(), twin.outgoing - twin.incoming); i > 0; --i)
        skipped[twin.positions.removeLast()] = false;
    }
  }

  /** One walk per destination, however many of its edges have twins. */
  private static void countIncoming(final DatabaseInternal database, final Map<LightweightKey, Twins> twins, final boolean again) {
    final Set<RID> destinations = new HashSet<>();
    for (final LightweightKey twin : twins.keySet())
      if (destinations.add(twin.destination)) {
        // A DESTINATION THAT IS GONE LISTS NOTHING: THE WIRING FINDS OUT
        final EdgeLinkedList incoming = edgeListOf(database, twin.destination, Vertex.DIRECTION.IN);
        if (incoming == null)
          continue;
        for (final Iterator<Pair<RID, RID>> entries = incoming.wholeEntryIterator(); entries.hasNext(); ) {
          final Pair<RID, RID> entry = entries.next();
          if (entry.getFirst().getPosition() >= 0)
            continue;
          final Twins listed = twins.get(new LightweightKey(entry.getSecond(), twin.destination, entry.getFirst().getBucketId()));
          if (listed != null)
            if (again)
              ++listed.incomingAgain;
            else
              ++listed.incoming;
        }
      }
  }

  /** Null when there is none. The vertex is read from the bucket for the same reason as in {@link #isStored}. */
  private static EdgeLinkedList edgeListOf(final DatabaseInternal database, final RID rid, final Vertex.DIRECTION direction) {
    try {
      final Binary content = database.getSchema().getBucketById(rid.getBucketId()).getRecord(rid);
      if (!(database.getRecordFactory().newImmutableRecord(database, database.getSchema().getTypeByBucketId(rid.getBucketId()), rid,
          content, null) instanceof VertexInternal vertex))
        return null;
      // THE STRICT READERS, HERE AND FOR THE ENTRIES: A LIST THAT CANNOT BE READ RIGHT NOW IS A CONFLICT TO RETRY, NOT A LIST WITHOUT THESE EDGES
      return database.getGraphEngine().getEdgeHeadChunkForWrite(vertex, direction);
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /** Runs the callback inside the open batch of this worker, as every callback is. One that fails takes the open batch with it. */
  private void report(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database, final IncomingEdge incoming) {
    if (incoming.callback == null)
      return;
    if (!database.isTransactionActive())
      database.begin();
    try {
      async.runAsDescendantOf(incoming.rootEpoch,
          () -> CallerUser.runAs(database, incoming.submitter, () -> incoming.callback.call(incoming.edge, false, false)));
    } catch (final Throwable e) {
      // AN ERROR TOO: THE EDGES AFTER THIS ONE ARE STILL TO BE REPORTED
      async.onError(e);
      if (database.isTransactionActive())
        database.rollback();
    }
  }

  @Override
  public String toString() {
    return "CreateIncomingEdgesAsyncTask(" + edges.size() + " edges)";
  }
}
