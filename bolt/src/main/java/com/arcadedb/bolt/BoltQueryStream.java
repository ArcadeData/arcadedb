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
package com.arcadedb.bolt;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SuspendedCursor;

import java.util.List;
import java.util.Map;
import java.util.logging.Level;

/**
 * One open BOLT result stream, i.e. everything a single RUN produced that a later PULL/DISCARD needs.
 * <p>
 * BOLT 4.0 introduced the {@code qid} field precisely so a client can hold several result streams open at once
 * inside one explicit transaction: RUN is valid from TX_STREAMING, and PULL/DISCARD name the stream they act on.
 * Before issue #6804 this state lived in a single set of fields on {@code BoltNetworkExecutor}, which made more
 * than one open stream unrepresentable - so a second RUN in a transaction whose first stream still had rows was
 * rejected as a protocol error and the session was lost.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class BoltQueryStream {
  /**
   * Identifier returned in the RUN SUCCESS metadata and accepted back on PULL/DISCARD. Numbered per explicit
   * transaction, starting at 0, matching what a Neo4j server returns.
   */
  final long qid;

  /** Null for a synthetic (system-query) stream, which serves its rows from {@link #syntheticResults}. */
  ResultSet resultSet;

  /** Column names of this query, as sent in the RUN SUCCESS "fields" metadata. */
  List<String> fields;

  /**
   * First row, consumed by {@code extractFieldNames} to derive {@link #fields} and therefore already off the
   * result set: PULL must emit it before pulling anything else.
   */
  Result firstResult;

  /** Rows of a system query (SHOW DATABASES, CALL dbms.components(), ...) answered without the engine. */
  List<List<Object>> syntheticResults;

  /**
   * The columns of {@link #syntheticResults} that a {@code WHERE} with no {@code YIELD} answers: the ones the bare command does, a
   * subset of {@link #fields} when the command has more columns than those (issue #13924). Null when {@link #fields} are all of them.
   */
  List<String> syntheticDefaultFields;

  /** The statement writes, or could not be analyzed (which counts as a write): what the summary's query type is read from. */
  boolean writeOperation;
  /** An index or constraint statement, reported with the query type {@code s} (issue #11972). */
  boolean schemaOperation;

  long queryStartTime;  // System.nanoTime() when execution started, for the t_first/t_last metadata
  long firstRecordTime; // System.nanoTime() when the first row became available, 0 if there was none

  /** EXPLAIN/PROFILE plan surfaced in the PULL/DISCARD SUCCESS metadata, and the key it goes under. */
  Map<String, Object> planMetadata;
  String              planMetadataKey;

  /**
   * True when RUN ran the statement to its end and holds every row it answers, as it does for a write. PULL and DISCARD then
   * only hand those rows out, and do it without a query admission slot (issue #9518).
   */
  boolean materialized;

  /** The statement commits batches of its own (CALL { ... } IN TRANSACTIONS): what they wrote stays, whatever its transaction does. */
  boolean commitsBatches;

  /**
   * The registry entry of the statement (issue #9689): listed by {@code list queries} / {@code SHOW TRANSACTIONS} and
   * terminated through them from RUN to the last PULL, and bound to the connection's thread only while RUN, PULL or
   * DISCARD do its work. Closed by {@link #close}, last. Null for a synthetic stream.
   */
  RunningQuery runningQuery;

  /** What the stream is to the other queries while it waits for its next PULL or DISCARD, null until it first does. */
  private Suspension suspension;

  /** The engine resources of the stream while no message is using them, see {@link SuspendedCursor}. */
  private final class Suspension extends SuspendedCursor {
    private final RunningQuery statement = runningQuery;

    @Override
    protected long getReservedBytes() {
      return statement.getReservedHeap();
    }

    @Override
    protected void closeResources(final boolean terminated) {
      if (terminated)
        try {
          // The statement ends here for the request to stop: said to whoever asked
          statement.checkNotTerminated("the stream");
        } catch (final QueryTerminatedException e) {
          // What the next PULL is answered, see closedFailure()
        }
      release(BoltQueryStream.this, terminated ? "termination" : "reclaim");
    }
  }

  BoltQueryStream(final long qid) {
    this.qid = qid;
  }

  /**
   * True while this stream still owes the client rows. A synthetic stream is done when its buffered rows run
   * out; an engine-backed one when neither the peeked first row nor the result set has anything left.
   */
  boolean hasMore() {
    if (syntheticResults != null)
      return !syntheticResults.isEmpty();
    return firstResult != null || (resultSet != null && resultSet.hasNext());
  }

  /** The message that used the stream is answered: what it holds may be closed until {@link #resume()} takes it back. */
  void suspend() {
    if (resultSet == null || runningQuery == null)
      return;
    if (suspension == null) {
      suspension = new Suspension();
      runningQuery.onTerminate(suspension::terminate);
    }
    // Read before the resources can change hands
    final RunningQuery statement = runningQuery;
    suspension.suspend(Thread.currentThread());
    if (statement.isTerminated())
      // Asked to stop while the stream was in use: nobody told the suspension
      suspension.terminate();
  }

  /** Takes the stream back for a message, or answers false when it was closed meanwhile and must not be touched. */
  boolean resume() {
    return suspension == null || suspension.resume();
  }

  /** Whether another thread closed the stream because its statement was asked to stop. */
  boolean wasTerminated() {
    return suspension != null && suspension.isTerminated();
  }

  /**
   * What a PULL or a DISCARD of a stream {@link #resume()} did not take back is answered.
   *
   * @param committed whether what the statement wrote, if it did, is committed already: a driver must not run it again
   */
  RuntimeException closedFailure(final boolean committed) {
    if (wasTerminated())
      return new QueryTerminatedException("the stream has been terminated (query " + suspension.statement.getId() + ", terminated by "
          + suspension.statement.getTerminatedBy() + ")");
    final String message = "The result stream was closed while it waited for its next PULL, as the queries running then needed the heap its "
        + "rows held. " + (committed ? "What its statement wrote is committed" : "Run its statement again") + ". Set "
        + GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey() + " to increase the budget the queries share";
    return committed ? new QueryTerminatedException(message) : new QueryHeapBudgetExceededException(message);
  }

  /**
   * Releases the engine resources behind this stream. Never throws for a failure to close the result set: it runs on the
   * teardown paths (PULL completion, DISCARD, RESET, ROLLBACK, LOGOFF, connection close) where a failure to close one stream
   * must not stop the others from being released. The entry of the statement goes whatever the result set did when it was
   * closed, an {@link Error} included, and closing a stream twice is harmless.
   */
  void close(final Object requester, final String phase) {
    // Closed by another thread while it was suspended: nothing is left to release here
    if (resume())
      release(requester, phase);
  }

  private void release(final Object requester, final String phase) {
    final ResultSet toClose = resultSet;
    final RunningQuery entry = runningQuery;
    resultSet = null;
    fields = null;
    firstResult = null;
    syntheticResults = null;
    syntheticDefaultFields = null;
    planMetadata = null;
    planMetadataKey = null;
    runningQuery = null;

    try {
      if (toClose != null) {
        try {
          toClose.close();
        } catch (final Exception e) {
          LogManager.instance().log(requester, Level.WARNING, "Failed to close ResultSet during " + phase, e);
        }
      }
    } finally {
      // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER (issue #9689)
      if (entry != null)
        entry.close();
    }
  }

  /** Publishes the statement's entry on the calling thread while its work runs there; null when it has none. */
  RunningQuery.Binding bind() {
    return runningQuery != null ? runningQuery.bind() : null;
  }
}
