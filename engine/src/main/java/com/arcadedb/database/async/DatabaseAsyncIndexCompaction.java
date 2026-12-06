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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.log.LogManager;

import java.util.logging.Level;

public class DatabaseAsyncIndexCompaction extends DatabaseAsyncAbstractTask {
  public final IndexInternal index;

  public DatabaseAsyncIndexCompaction(final IndexInternal index) {
    this.index = index;
  }

  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    if (database.isTransactionActive()) {
      try {
        // This task runs with requiresActiveTx() == false, so it can land mid-batch on a worker whose shared batch
        // transaction still holds the tasks it ran before. That commit is the periodic boundary's, so it goes through the
        // same commitBatch(): the executor-wide durability signal (#6470/#7673), the buffered tasks dropped once durable
        // (#7615), a retryable conflict retried by replaying them, and every one of them told when the batch is given up on
        final TransactionContext batch = database.getTransaction();
        async.commitBatch(batch.isUseWAL(), batch.getWALFlush(), false);
      } catch (final Exception e) {
        // #14450: the failure belongs to the earlier tasks of the batch, not to this compaction, which must still run.
        // Rethrowing here skipped it, and since only the compaction itself hands back the COMPACTION_SCHEDULED reservation
        // DatabaseAsyncExecutorImpl.compact() took, the index then never compacted again until the database was reopened.
        // commitBatch() told the buffered tasks and rolled back already: both are repeated in case its rollback threw first
        async.notifyPendingBatchCommandsAndAbandon(e);
        async.onError(e);
        try {
          if (database.isTransactionActive())
            database.rollback();
        } catch (final Exception rollbackError) {
          LogManager.instance().log(this, Level.WARNING,
              "Error rolling back the shared batch after its commit failed, before compacting index '%s'", rollbackError,
              index.getName());
        }
      } catch (final Error e) {
        async.notifyPendingBatchCommandsAndAbandon(e);
        // An Error ends this task before the compaction: the reservation is handed back, or the index stops compacting
        index.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
            IndexInternal.INDEX_STATUS.AVAILABLE);
        throw e;
      }
    }

    try {
      ((LocalDatabase) database.getEmbedded()).indexCompactions.incrementAndGet();
      index.compact();
    } catch (final Exception e) {
      if (e instanceof IllegalArgumentException && e.getMessage().contains("File with id ") && e.getMessage().contains("was not found"))
        LogManager.instance().log(this, Level.SEVERE, "Error on executing compaction of index '%s' (%s)", index.getName(), e.getMessage());
      else if (e instanceof IndexException && e.getMessage().contains("not valid"))
        LogManager.instance().log(this, Level.SEVERE, "Error on executing compaction of index '%s' (%s)", index.getName(), e.getMessage());
      else
        LogManager.instance().log(this, Level.SEVERE, "Error on executing compaction of index '%s'", e, index.getName());
    }
  }

  @Override
  public boolean requiresActiveTx() {
    return false;
  }

  @Override
  public String toString() {
    return "IndexCompaction(" + index.getName() + ")";
  }

}
