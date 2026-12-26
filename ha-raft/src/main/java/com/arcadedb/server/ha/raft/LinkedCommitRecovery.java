/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;

import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

/**
 * Completes, on the leader, the commits over linked databases that were interrupted between one database and the next (issue #15819), by a
 * leader that failed or by an entry the cluster refused.
 * <p>
 * When: once this node is the ready leader, so it applied every entry of the previous one, and then every {@link #PERIOD_MS}. The first pass
 * of a leadership looks at every note, the next ones at the notes a commit under way cannot have left. The period is what finds an entry of
 * the previous leader that the cluster accepts late, and it costs the count of an empty type per database that has links.
 * <p>
 * Where: one daemon thread of its own, since a pass commits and waits for the quorum: neither the Raft callbacks nor the executor the
 * snapshot downloads are queued on can wait for that.
 */
final class LinkedCommitRecovery {
  static final String THREAD_NAME = "arcadedb-linked-commit-recovery";
  static final long   PERIOD_MS   = 5_000L;
  /** Longer than a commit that is under way takes, as a rule: one that takes more is waited for, not disturbed. */
  static final long   MIN_AGE_MS  = 5_000L;

  private final    ArcadeStateMachine       sm;
  private volatile ScheduledExecutorService executor;
  private volatile Thread                   worker;
  private          boolean                  closed;
  // OF THE WORKER ONLY
  private          long                     completeInTerm = -1L;

  LinkedCommitRecovery(final ArcadeStateMachine sm) {
    this.sm = sm;
  }

  /** Called on the leader change that made this node the leader. Returns at once. */
  synchronized void recoverAsNewLeader() {
    if (closed)
      return;
    if (executor == null) {
      executor = Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, THREAD_NAME);
        t.setDaemon(true);
        worker = t;
        return t;
      });
      executor.scheduleWithFixedDelay(this::pass, PERIOD_MS, PERIOD_MS, TimeUnit.MILLISECONDS);
    }
    try {
      executor.execute(() -> {
        final RaftHAServer raftHA = sm.raftHAServer;
        // NOT READY IN TIME: THE NEXT PERIOD FINDS IT READY
        if (raftHA != null && raftHA.isLeader() && PendingIndexRebuildRecovery.awaitLeaderReady(raftHA))
          pass();
      });
    } catch (final RejectedExecutionException e) {
      // SHUTTING DOWN
    }
  }

  private void pass() {
    try {
      final RaftHAServer raftHA = sm.raftHAServer;
      final ArcadeDBServer server = sm.server;
      if (raftHA == null || server == null || !raftHA.isLeaderReady())
        return;
      final long term = raftHA.getCurrentTerm();
      boolean complete = true;
      for (final String name : MaterializedViewRecovery.openDatabaseNames(server)) {
        if (sm.isNodeShuttingDown() || Thread.currentThread().isInterrupted())
          return;
        if (!ArcadeDBServer.isReservedDatabaseName(name) && !sm.replacement.databasesBeingReplaced.containsKey(name))
          complete &= settle(server, name, completeInTerm == term ? MIN_AGE_MS : 0L);
      }
      if (complete)
        completeInTerm = term;
    } catch (final Throwable t) {
      // AN EXCEPTION WOULD END THE SCHEDULE
      LogManager.instance().log(sm, Level.WARNING, "Error on completing the interrupted commits over linked databases", t);
    }
  }

  private boolean settle(final ArcadeDBServer server, final String name, final long minAgeMs) {
    String installedContext = null;
    try {
      final ServerDatabase database = server.getDatabase(name, false, false);
      if (database == null || !database.isOpen() || !DatabaseLinks.hasLinks(database))
        return true;
      final DatabaseInternal local = database.getEmbedded();
      if (DatabaseContext.INSTANCE.getContextIfExists(local.getDatabasePath()) == null)
        installedContext = local.getDatabasePath();
      return LinkedCommit.settleInterrupted(local, minAgeMs);
    } catch (final RuntimeException e) {
      LogManager.instance().log(sm, Level.WARNING,
          "Cannot complete the interrupted commits between database '%s' and the ones linked to it yet: %s", e, name, e.getMessage());
      return false;
    } finally {
      if (installedContext != null)
        DatabaseContext.INSTANCE.removeContext(installedContext);
    }
  }

  synchronized void shutdown() {
    closed = true;
    if (executor != null)
      executor.shutdownNow();
  }

  /** @return false if the caller was interrupted while waiting, see {@link ExecutorTermination#await} */
  boolean awaitTermination(final long deadlineNanos) {
    final ScheduledExecutorService pool = executor;
    return pool == null || ExecutorTermination.await(sm, pool, worker, THREAD_NAME, deadlineNanos, "commit over linked databases");
  }
}
