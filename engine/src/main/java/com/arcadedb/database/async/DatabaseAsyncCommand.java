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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.QueryTracer;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.Map;
import java.util.logging.Level;

public class DatabaseAsyncCommand extends DatabaseAsyncAbstractTask {
  public final boolean                idempotent;
  public final String                 language;
  public final String                 command;
  public final Object[]               parameters;
  public final Map<String, Object>    parametersMap;
  public final AsyncResultsetCallback userCallback;
  public final ContextConfiguration   configuration;
  // The principal that submitted the command, captured on the calling (e.g. HTTP) thread. It is bound onto the worker
  // thread's DatabaseContext before execution so the engine per-user permission gates enforce on the async path too
  // (GHSA-5j4x-3jfw-8xv3). Null in embedded/internal use, where no user is bound and the gates are a no-op.
  public final SecurityDatabaseUser   requestUser;
  // How deep inside functions and triggers the command was submitted, continued on the thread that runs it
  private final int                   nesting = UserCodeNesting.current();
  // The wire protocol and the tracing context of the thread that submitted the command (the HTTP worker of a POST /command with
  // awaitResponse=false, for one), captured with the principal above. Both live in thread-locals the worker does not have: without
  // them the command was timed under protocol "internal" instead of the one it came in on, and its span started a trace of its own
  // instead of continuing the request's (and was sampled on its own, whatever the request's trace had decided)
  private final String                requestProtocol;
  private final QueryTracer.Handoff   requestTracing;
  // The entry the command is listed and terminated by, when the statement that submitted it had one: that one ends with the
  // request, which does not wait for the command. Null for an embedded caller. Written before the task reaches a queue, read by
  // the thread that polled it: the hand-off orders the two
  private       RunningQuery          runningQuery;
  // Whether the command was terminated while it was queued, so it never ran. Only the thread that runs the task touches it
  private       boolean               skipped;

  public DatabaseAsyncCommand(final ContextConfiguration configuration, final boolean idempotent, final String language,
      final String command, final Object[] parameters,
      final AsyncResultsetCallback userCallback) {
    this(configuration, idempotent, language, command, parameters, null, userCallback, null);
  }

  public DatabaseAsyncCommand(final ContextConfiguration configuration, final boolean idempotent, final String language,
      final String command, final Map<String, Object> parametersMap,
      final AsyncResultsetCallback userCallback) {
    this(configuration, idempotent, language, command, null, parametersMap, userCallback, null);
  }

  public DatabaseAsyncCommand(final ContextConfiguration configuration, final boolean idempotent, final String language,
      final String command, final Object[] parameters,
      final AsyncResultsetCallback userCallback, final SecurityDatabaseUser requestUser) {
    this(configuration, idempotent, language, command, parameters, null, userCallback, requestUser);
  }

  public DatabaseAsyncCommand(final ContextConfiguration configuration, final boolean idempotent, final String language,
      final String command, final Map<String, Object> parametersMap,
      final AsyncResultsetCallback userCallback, final SecurityDatabaseUser requestUser) {
    this(configuration, idempotent, language, command, null, parametersMap, userCallback, requestUser);
  }

  private DatabaseAsyncCommand(final ContextConfiguration configuration, final boolean idempotent, final String language,
      final String command, final Object[] parameters, final Map<String, Object> parametersMap,
      final AsyncResultsetCallback userCallback, final SecurityDatabaseUser requestUser) {
    this.configuration = configuration;
    this.idempotent = idempotent;
    this.language = language;
    this.command = command;
    this.parameters = parameters;
    this.parametersMap = parametersMap;
    this.userCallback = userCallback;
    this.requestUser = requestUser;
    this.requestProtocol = ProtocolContext.get();
    this.requestTracing = QueryTracer.Holder.capture();
  }

  /**
   * Runs the command and notifies {@code onComplete}. What happens to a FAILURE depends on which of this task's two
   * homes it is running in, and {@code async} is what says which (issue #6303).
   * <p>
   * <b>On a worker</b> ({@code async != null}) the failure is contained here: rolled back and reported to this
   * command's own {@code onError}. It has to be, and this is not merely where it has always been - the worker's run
   * loop catch reports to the EXECUTOR-wide callback and never to this command's, so letting the exception out would
   * silently stop delivering {@code onError} to the submitter of every non-DDL command. The rollback is right there
   * too: the active transaction is the worker's SHARED batch, and a failed write must not contaminate the tasks
   * batched with it. An idempotent query dirties nothing and must not roll back a batch it merely read from.
   * <p>
   * <b>On {@link AsyncCommandPool}</b> ({@code async == null}) it PROPAGATES, because here this task does not know
   * whose transaction is active. Under the pool's caller-runs fallback the command executes on the submitting
   * thread, which for {@code POST /command} is an HTTP worker already inside its request's own transaction - and
   * rolling that back would end the request's transaction from underneath the handler that owns it, after a 202 has
   * very likely already gone out. {@code DatabaseAsyncExecutorImpl.runCommand} is the one place that knows whether
   * the transaction is its own, so it is the one place that may discard it; it reports through the same
   * {@link #notifyError} either way, so nothing changes for the submitter.
   */
  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    try {
      checkNotTerminated();
    } catch (final QueryTerminatedException e) {
      if (async == null)
        // ON THE POOL: reported by the runner, like any other failure
        throw e;
      // Terminated while it was queued. Nothing of it ran, so there is nothing to take back: the open batch holds only the
      // writes of the commands before it, which stay
      skipped = true;
      notifyError(e);
      return;
    }

    // Bind the submitting principal onto this thread's DatabaseContext so the engine permission gates
    // (LocalDatabase.checkPermissionsOnDatabase/checkPermissionsOnFile, and the polyglot scripting gate) enforce
    // exactly as on the synchronous transports. Restore the previous binding afterwards, since the thread and its
    // DatabaseContext are reused across tasks submitted by different users (GHSA-5j4x-3jfw-8xv3).
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser previousUser = dbContext != null ? dbContext.getCurrentUser() : null;
    if (dbContext != null)
      dbContext.setCurrentUser(requestUser);
    final int previousNesting = UserCodeNesting.resume(nesting);

    // The protocol and the trace of the request that submitted the command are bound the same way, and put back afterwards: the
    // worker thread runs the commands of every protocol
    final String previousProtocol = ProtocolContext.get();
    ProtocolContext.set(requestProtocol);
    final QueryTracer.Scope tracingScope = QueryTracer.Holder.attach(requestTracing);

    // A query takes no configuration: Database has no query(..., ContextConfiguration, ...) twin of command(), so
    // passing it here bound the configuration as the first query parameter (issue #9941).
    // The entry is bound around the statement only: what the worker does next, its batch commit included, is not this command's.
    // A replay of a command that completed finds its entry closed, and a closed entry is nobody's current one
    try (final RunningQuery.Binding ignored = runningQuery != null ? runningQuery.bind() : null;
        final ResultSet resultset = idempotent ?
        parametersMap != null ?
            database.query(language, command, parametersMap) :
            database.query(language, command, parameters) :
        parametersMap != null ?
            database.command(language, command, configuration, parametersMap) :
            database.command(language, command, configuration, parameters)) {

      // #7615: a replay (DatabaseAsyncExecutorImpl.AsyncThread#commitBatch, after a rolled-back periodic
      // commit) re-runs this exact command to rebuild a batch that already told this callback onComplete
      // once, on the now-discarded first attempt - firing it again would double-notify the submitter.
      if (userCallback != null && (async == null || !async.isReplayingBatch()))
        userCallback.onComplete(resultset);

    } catch (final Exception e) {
      if (async == null)
        // ON THE POOL: the transaction may not be ours - see the method javadoc. Hand it to the runner, which knows.
        throw e;

      if (async.isReplayingBatch())
        // #7615: this command is one of possibly several commitBatch() is replaying together under one
        // transaction - rolling back and reporting onError here would be correct only if this command
        // were the sole cause of the batch failing, which cannot be known mid-replay. Propagate instead
        // and let commitBatch() decide (retry again, or abandon and notify every buffered command alike).
        throw e;

      if (!idempotent) {
        if (database.isTransactionActive()) {
          try {
            database.rollback();
          } catch (final Exception re) {
            LogManager.instance().log(this, Level.WARNING, "Error on rolling back active transaction", re);
          }
        }
        // #7615 (code review): unconditional on isTransactionActive(), matching
        // commitBatch()/closeTransactionBoundaryIfDurabilityPolicyChanged() - guarded only by !idempotent
        // (an idempotent query's own failure is unrelated to the shared batch, nothing to abandon), not
        // nested in the rollback branch above, so a hypothetical failure that already left the transaction
        // inactive before this catch runs still notifies every sibling command buffered earlier in this
        // same batch, each of which already fired its own onComplete and is about to have that write
        // silently discarded too (unlike this command's own failure, reported right below via
        // notifyError() - a per-command callback only, this local-failure path never reaches the
        // executor-wide onError() either, unchanged). A no-op when both lists are already empty.
        async.notifyPendingBatchCommandsAndAbandon(e);
      }

      notifyError(e);
    } finally {
      // The nesting, the principal and the protocol first, and the tracing scope last and on its own: nothing that fails while the
      // optional tracing context is detached may leave the submitter's principal or protocol on a thread the next task reuses
      // (GHSA-5j4x-3jfw-8xv3)
      try {
        UserCodeNesting.exit(previousNesting);
        if (dbContext != null)
          dbContext.setCurrentUser(previousUser);
        ProtocolContext.set(previousProtocol);
      } finally {
        tracingScope.close();
      }
    }
  }

  /** Called by the executor on the submitting thread, before the command reaches a queue. */
  void setRunningQuery(final RunningQuery runningQuery) {
    this.runningQuery = runningQuery;
  }

  /** Fails if the command was asked to stop. */
  void checkNotTerminated() {
    if (runningQuery != null)
      runningQuery.checkNotTerminated("the asynchronous command");
  }

  /** Whether the command was terminated before it started: it wrote nothing, so there is nothing to replay. */
  boolean isSkipped() {
    return skipped;
  }

  /** The command ran, or was dropped without running: either way it is over, and it leaves the list of the running statements. */
  @Override
  public void completed() {
    if (runningQuery != null)
      runningQuery.close();
  }

  /**
   * Routed to this command's own {@code onError}, so a command that ended up in the executor's
   * {@code pendingUnreplayableTasks} list - which happens when a statement committed the shared batch mid-execution
   * and this command therefore straddles that commit (issue #7667) - still reports when the batch it left its
   * remaining writes in is abandoned. Without the override this would be the interface's no-op default, and the
   * submitter would be left holding only the {@code onComplete} it already received.
   *
   * @param cause the failure that closed the batch
   */
  @Override
  public void notifyBatchAbandoned(final Throwable cause) {
    notifyError(cause);
  }

  /**
   * Reports a failure to the submitter's callback. Called by {@link #execute} for anything the command itself raised,
   * and by the pool runner for the few failures raised around it (the transaction it opens and commits).
   *
   * @return whether anybody received it. {@code false} means the failure has nowhere to go but the log, which is what
   *     decides whether the executor logs it - a command whose submitter asked to be told is its own reporter, and
   *     duplicating that at SEVERE is how one failure becomes two entries in an operator's console.
   */
  boolean notifyError(final Throwable e) {
    if (userCallback == null)
      return false;
    try {
      userCallback.onError(e instanceof final Exception exception ? exception : new Exception(e));
    } catch (final Throwable callbackError) {
      // Never let the callback's own failure escape onto the pool thread: it would kill the worker and, worse, skip
      // the bookkeeping that releases anything waiting on this command.
      LogManager.instance().log(this, Level.WARNING, "Error on invoking the error callback of %s", callbackError, this);
    }
    return true;
  }

  @Override
  public String toString() {
    return (idempotent ? "Query" : "Command") + "(" + language + "," + command + ")";
  }
}
