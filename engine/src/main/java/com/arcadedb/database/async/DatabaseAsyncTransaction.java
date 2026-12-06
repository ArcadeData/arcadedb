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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.RetryBackoff;

import java.util.logging.Level;

public class DatabaseAsyncTransaction extends DatabaseAsyncAbstractTask {
  public final Database.TransactionScope tx;
  public final  int           retries;
  private final OkCallback    onOkCallback;
  private final ErrorCallback onErrorCallback;
  // The principal that submitted the transaction, captured on the calling thread. It is bound onto the worker
  // thread's DatabaseContext before execution so the engine per-user permission gates enforce on this async path
  // too, the same as DatabaseAsyncCommand. Null in embedded/internal use, where no user is bound and the gates
  // are a no-op.
  public final SecurityDatabaseUser requestUser;

  public DatabaseAsyncTransaction(final Database.TransactionScope tx, final int retries, final OkCallback okCallback, final ErrorCallback errorCallback) {
    this(tx, retries, okCallback, errorCallback, null);
  }

  public DatabaseAsyncTransaction(final Database.TransactionScope tx, final int retries, final OkCallback okCallback,
      final ErrorCallback errorCallback, final SecurityDatabaseUser requestUser) {
    this.tx = tx;
    this.retries = retries;
    this.onOkCallback = okCallback;
    this.onErrorCallback = errorCallback;
    this.requestUser = requestUser;
  }

  @Override
  public boolean requiresActiveTx() {
    return false;
  }

  @Override
  public boolean writesToSharedBatch() {
    // #7615 (code review): functionally unreachable either way - executeTransaction() always leaves the
    // transaction inactive before returning (its own commit succeeded, or the final rollback on exhausted
    // retries), so executeTask()'s own !isTransactionActive() branch always wins first and this task is
    // never classified via writesToSharedBatch() at all. Made explicit rather than left incidental: this
    // task manages and commits its OWN transaction, never the shared batch commitBatch() replays.
    return false;
  }

  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    // Bind the submitting principal onto this thread's DatabaseContext so the engine permission gates
    // (LocalDatabase.checkPermissionsOnFile) enforce exactly as on the synchronous transports. Restore the
    // previous binding afterwards, since the thread and its DatabaseContext are reused across tasks submitted
    // by different users.
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser previousUser = dbContext != null ? dbContext.getCurrentUser() : null;
    if (dbContext != null)
      dbContext.setCurrentUser(requestUser);

    try {
      executeTransaction(async, database);
    } finally {
      if (dbContext != null)
        dbContext.setCurrentUser(previousUser);
    }
  }

  private void executeTransaction(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    ArcadeDBException lastException = null;

    if (database.isTransactionActive()) {
      try {
        // #7615: this flushes out whatever tasks this worker had already run against its shared batch transaction before
        // this transaction() task arrived. It is the same commit as the periodic boundary and the flush of waitCompletion()
        // (DatabaseAsyncCompletion), so it goes through the same commitBatch(): the executor-wide durability signal
        // (#6470/#7673), the buffered tasks dropped once durable, a retryable conflict retried by replaying them, and every
        // one of them told when the batch is given up on. Under the flags runTask() just stamped on it, which are the ones
        // its tasks ran under
        final TransactionContext batch = database.getTransaction();
        async.commitBatch(batch.isUseWAL(), batch.getWALFlush(), false);
      } catch (final Exception e) {
        // #14450: none of those tasks is this task's own doing, so their failure must neither become an implicit retry of
        // THIS task's tx.execute() below, nor drop this task: rethrowing here ended it without ever reaching tx.execute(),
        // and without telling its ok or error callback anything, so a submitter waiting for either was never told. Reported
        // to the executor-wide callback here instead, and the block runs in a transaction of its own right after, exactly
        // as closeTransactionBoundaryIfDurabilityPolicyChanged() does for the same failure on the next task.
        // commitBatch() told the buffered tasks and rolled back already: both are repeated in case its rollback threw first
        // (the notification is a no-op on an empty batch)
        async.notifyPendingBatchCommandsAndAbandon(e);
        async.onError(e);
        try {
          if (database.isTransactionActive())
            database.rollback();
        } catch (final Exception rollbackError) {
          LogManager.instance().log(this, Level.WARNING,
              "Error rolling back the shared batch after its commit failed, before an async transaction", rollbackError);
        }
      } catch (final Error e) {
        async.notifyPendingBatchCommandsAndAbandon(e);
        // An Error ends this task, which the rethrow below hands to the worker loop (it rolls back and tells the executor-wide
        // callback): its own callback is told here, as the retry loop does for an Error of the block (#9575), or its submitter
        // takes a transaction that never ran for one that committed. A callback that fails must not replace the Error
        if (onErrorCallback != null)
          try {
            onErrorCallback.call(e);
          } catch (final Throwable callbackError) {
            LogManager.instance().log(this, Level.WARNING, "Error on invoking the error callback of %s", callbackError, this);
          }
        throw e;
      }
    }

    final ContextConfiguration configuration = database.getConfiguration();
    final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.onThisNode();
    for (int retry = 0; retry < retries + 1; ++retry) {
      // Declared OUTSIDE the try so the catch can read them; sampled just after begin(), so they refer to the
      // transaction this attempt's block actually runs in. See the guard in the catch below (#7916).
      TransactionContext txAtStart = null;
      long commitCountAtStart = 0;

      try {
        database.begin();

        txAtStart = database.getTransactionIfExists();
        commitCountAtStart = txAtStart != null ? txAtStart.getCommitCount() : 0;

        tx.execute();
        database.commit();

        lastException = null;

        if (onOkCallback != null)
          onOkCallback.call();

        // OK
        break;

      } catch (final NeedRetryException | DuplicatedKeyException e) {
        // RETRY: THE WHOLE FAMILY THE JAVADOC PROMISES, NOT ONLY A ConcurrentModificationException. A LockTimeoutException
        // FROM THE COMMIT'S OWN FILE LOCKS IS WHAT N WORKERS COMMITTING INTO THE SAME BUCKETS PRODUCE (#10759)
        lastException = e;
        if (database.isTransactionActive())
          database.rollback();

        // #7916: the same guard LocalDatabase.transaction takes, and for the same reason - this loop is the
        // precedent commitBatch()'s javadoc cites for the async retry contract. A statement with an explicit batch
        // boundary (UPDATE/DELETE/MOVE VERTEX ... BATCH n) publishes everything up to the last boundary and
        // re-begins, so the rollback above took back only the remainder and a replay would apply the durable half
        // twice. Breaking out here hands the conflict to onErrorCallback and the caller through the tail below,
        // exactly as an exhausted retry budget does.
        if (TransactionContext.isPartiallyCommitted(txAtStart, commitCountAtStart)) {
          LogManager.instance().log(this, Level.WARNING,
              "Async transaction on database '%s' committed part of its work before failing (a statement with a BATCH "
                  + "boundary, or a write forwarded to the leader): NOT retrying, because replaying it would apply the "
                  + "already durable half a second time. Propagating the conflict to the caller",
              null, database.getName());
          // Not as the retryable conflict it is, which the caller would retry anyway (#13251)
          lastException = TransactionContext.notReplayable(e, "Async transaction", txAtStart, commitCountAtStart);
          break;
        }

        // THE SAME RULES AS LocalDatabase.transaction: ONE RETRY FOR A DUPLICATED KEY (#4959), NONE FOR A REFUSAL THAT HOLDS ON
        // THIS NODE (#9995). THE CONFLICT GOES TO THE CALLER THROUGH THE TAIL BELOW, AS AN EXHAUSTED BUDGET DOES
        if (!retryPolicy.mayRetry(e))
          break;

        // AND THE SAME JITTERED BACKOFF: RETRYING AT ONCE RACES THE WORKERS THAT HAVE JUST CAUSED THE CONFLICT (#9529). IT IS
        // SLEPT ON THIS WORKER, SO THE TASKS QUEUED BEHIND THIS ONE WAIT TOO, AT MOST arcadedb.txRetryDelay PER RETRY, AS THEY
        // ALREADY WAIT OUT THE BATCH COMMIT'S REPLAY BACKOFF
        if (retry < retries)
          RetryBackoff.sleep(retry, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
              configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY));

      } catch (final Exception | Error e) {
        // An Error too (#9575): the worker loop catches it and rolls back, but only this callback tells the submitter, and
        // a caller that waits for completion and then asks the callback what failed - the parallel GraphBatch flush -
        // otherwise takes a task that never committed for one that did
        if (database.getTransaction().isActive())
          database.rollback();

        async.onError(e);

        if (onErrorCallback != null)
          onErrorCallback.call(e);

        throw e;
      }
    }

    if (lastException != null) {
      if (database.isTransactionActive())
        database.rollback();
      if (onErrorCallback != null)
        onErrorCallback.call(lastException);
      throw lastException;
    }
  }

  @Override
  public String toString() {
    return "Transaction(" + tx + ")";
  }
}
