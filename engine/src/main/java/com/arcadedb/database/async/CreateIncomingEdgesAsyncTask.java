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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.RetryBackoff;

import java.util.Arrays;
import java.util.List;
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
  /** Failures in a row, other than a destination that is gone, after which the rest of the group is given up: the database is refusing. */
  private static final int MAX_FAILURES_IN_A_ROW = 3;

  /** @param rootEpoch the one of the task that created the edge, for what its callback schedules */
  record IncomingEdge(Edge edge, NewEdgeCallback callback, long rootEpoch) {
  }

  private final List<IncomingEdge> edges;

  CreateIncomingEdgesAsyncTask(final List<IncomingEdge> edges) {
    this.edges = edges;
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

    final boolean[] missing = connect(database, 0, edges.size()) == null ? null : connectOneByOne(async, database);

    // AFTER ALL OF THEM ARE WIRED: WHAT A CALLBACK WRITES STAYS IN THE OPEN BATCH, WHICH THE WIRING MUST NOT RUN INSIDE
    for (int i = 0; i < edges.size(); ++i)
      if (missing == null || !missing[i])
        report(async, database, edges.get(i));
  }

  /** Answers which edges could not be wired. */
  private boolean[] connectOneByOne(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    final boolean[] missing = new boolean[edges.size()];
    int unlisted = 0;
    int failuresInARow = 0;
    Exception last = null;
    for (int i = 0; i < edges.size(); ++i) {
      final Edge edge = edges.get(i).edge;
      final Exception failure = connect(database, i, i + 1);
      if (failure == null) {
        failuresInARow = 0;
        continue;
      }

      missing[i] = true;
      async.onError(failure);
      if (failure instanceof RecordNotFoundException && !database.existsRecord(edge.getIn()) && delete(database, edge))
        continue;

      last = failure;
      ++unlisted;
      final int left = edges.size() - i - 1;
      if (++failuresInARow >= MAX_FAILURES_IN_A_ROW && left > 0) {
        unlisted += left;
        Arrays.fill(missing, i + 1, missing.length, true);
        async.onError(new DatabaseOperationException("Error on adding " + left + " edges to the incoming edges of their vertices", failure));
        break;
      }
    }

    if (unlisted > 0)
      LogManager.instance().log(this, Level.WARNING,
          "%d of %d asynchronously created edges are stored but missing from the incoming edges of their vertices: run CHECK DATABASE", last,
          unlisted, edges.size());
    return missing;
  }

  /**
   * Deletes an edge whose destination was deleted before the edge was in its list: the delete of the vertex takes its edges with it and
   * could not find this one.
   */
  private boolean delete(final DatabaseInternal database, final Edge edge) {
    try {
      database.transaction(edge::delete, false);
      return true;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error on deleting the edge %s, whose destination %s was deleted", e,
          edge.getIdentity(), edge.getIn());
      return false;
    }
  }

  /** Wires the edges in {@code [from, to)} in one transaction. Answers why it could not, {@code null} once they are committed. */
  private Exception connect(final DatabaseInternal database, final int from, final int to) {
    final ContextConfiguration configuration = database.getConfiguration();
    final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.onThisNode();
    final int lastRetry = Math.max(0, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES));

    for (int retry = 0; ; ++retry) {
      try {
        database.begin();
        for (int i = from; i < to; ++i)
          connect(database, edges.get(i).edge);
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

  private static void connect(final DatabaseInternal database, final Edge edge) {
    if (isStillThere(database, edge))
      database.getGraphEngine().connectIncomingEdge(edge.getIn(), edge.getOut(), edge.getIdentity());
  }

  /** The edge is committed, so anybody may have deleted it since, and its RID may be another edge's by now. */
  private static boolean isStillThere(final DatabaseInternal database, final Edge edge) {
    final RID rid = edge.getIdentity();
    if (rid.getPosition() < 0)
      // A LIGHTWEIGHT EDGE HAS NO RECORD TO ASK
      return true;
    try {
      final Edge stored = database.lookupByRID(rid, true).asEdge();
      return stored.getOut().equals(edge.getOut()) && stored.getIn().equals(edge.getIn());
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /** Runs the callback inside the open batch of this worker, as every callback is. One that fails takes the open batch with it. */
  private void report(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database, final IncomingEdge incoming) {
    if (incoming.callback == null)
      return;
    if (!database.isTransactionActive())
      database.begin();
    try {
      async.runAsDescendantOf(incoming.rootEpoch, () -> incoming.callback.call(incoming.edge, false, false));
    } catch (final Exception e) {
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
