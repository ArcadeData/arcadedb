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
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.monitor.PoolMetrics;
import com.arcadedb.utility.DedicatedThreadPool.PoolStats;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * The leader creates again the indexes a {@code TRUNCATE TYPE} dropped and did not create again (issue #14339): its node died, or it
 * stepped down, between the save that dropped them and the ones that create them. Their definitions are in the schema extension
 * {@link LocalSchema#PENDING_INDEX_REBUILD} of every node, and only the leader acts on them, through the replicated schema, so the
 * creation reaches every node as any other. The open of a database on a node of a cluster leaves them to the leader
 * ({@link LocalSchema#rebuildPendingIndexesAfterOpen}).
 * <p>
 * When: once this node is the READY leader (it applied every entry of the previous terms, so it reads the definitions the previous
 * leader published), for the databases open then ({@link #recoverAsNewLeader}), and for a database opened later on the leader, or
 * whose truncate ended leaving definitions on it ({@link #recoverOpenedDatabase}). The wait for READY lasts as long as this node leads
 * in the term it leads in when the run starts: a leader that applies a long backlog of the previous terms is not ready within one
 * quorum timeout, and no later event would run it again. Before each index the run checks that this node still leads in the term the run started in, and
 * that the database is open and not being replaced with a peer's copy: a run that lost any of them builds no more, and the next
 * leader, or the next open, takes over. A definition a truncate running on this node claimed is left to that truncate.
 * <p>
 * Never on a node that is shutting down (issue #15797): it hands its leadership off, and an index built meanwhile is a schema change
 * applied here whose entry the cluster refuses, which quarantines the database and costs a full resync. The definitions stay for the
 * next leader. An index already being built when the shutdown is requested is waited for, for a short while, before the hand-off
 * ({@link #awaitRunningBuild}), and never interrupted for it: an interrupt in the middle of its commit leaves the same unpublished change.
 * <p>
 * Where: one daemon thread of its own, created when there is work and ended after {@link #IDLE_SECONDS} without. Not the state
 * machine's {@code lifecycleExecutor}: a build is as long as the type is large, and the snapshot downloads queued there would wait
 * for it. Not a {@code DedicatedThreadPool} either, whose caller-runs saturation would run a build on the Ratis callback thread or on
 * the thread opening the database. One thread is also what makes it one run per database at a time. The queue is unbounded and
 * coalesced instead: an open asks for a run of its database only when none is queued already ({@code tasks.coalesced}), and a
 * leadership asks for one run over the open databases, so the queue holds at most one task per open and one per election.
 */
final class PendingIndexRebuildRecovery {
  static final String THREAD_NAME  = "arcadedb-pending-index-rebuild";
  static final long   IDLE_SECONDS = 30L;
  /** The shortest wait for readiness: a quorum timeout set to zero or less would make the wait loop spin without a pause. */
  static final long   MIN_READY_WAIT_MS = 1_000L;

  private final ArcadeStateMachine sm;

  /**
   * The databases whose run for an open is queued and not started yet, each with the instance of its latest open: a second open finds
   * it there and queues nothing, but replaces the instance, so a database closed and opened again meanwhile is built on the instance
   * open now rather than on the closed one.
   */
  private final ConcurrentHashMap<String, DatabaseInternal> queued = new ConcurrentHashMap<>();
  private final AtomicLong  coalesced = new AtomicLong();
  private final AtomicLong  runs      = new AtomicLong();
  private volatile Thread   worker;

  /** Open while a run is creating indexes, null otherwise: what the shutdown hand-off waits for. */
  private volatile CountDownLatch building;

  /**
   * A stand-in for a peer of the previous release, which keeps the definitions and passes them on but does not act on them: set by
   * the mixed-version tests only.
   */
  volatile boolean disabledForTests;

  /** The wait for this node to be the READY leader, one quorum timeout at most: replaced by the tests that withhold the readiness. */
  volatile Predicate<RaftHAServer> readinessWait = PendingIndexRebuildRecovery::awaitLeaderReady;

  /** The term of the last run for a leader change that ended, -1 before any: what a test waits on. */
  private volatile long leaderRunEndedTerm = -1L;

  private final ThreadPoolExecutor executor = createExecutor();

  PendingIndexRebuildRecovery(final ArcadeStateMachine sm) {
    this.sm = sm;
  }

  private ThreadPoolExecutor createExecutor() {
    final ThreadPoolExecutor pool = new ThreadPoolExecutor(1, 1, IDLE_SECONDS, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), r -> {
      final Thread t = new Thread(r, THREAD_NAME);
      worker = t;
      t.setDaemon(true);
      return t;
    });
    pool.allowCoreThreadTimeOut(true);
    return pool;
  }

  /**
   * Called on the leader change that made this node the leader: once it is ready, creates again the indexes a truncate dropped in
   * every database open on it. Returns at once, the wait and the builds run on this class's thread.
   */
  void recoverAsNewLeader(final RaftHAServer raftHA) {
    if (disabledForTests)
      return;
    submit(() -> {
      final long term = leadingTerm(raftHA);
      try {
        if (!awaitReadyWhileLeading(raftHA, term, "the databases open on it"))
          return;
        final ArcadeDBServer server = sm.server;
        if (server == null)
          return;
        for (final String dbName : MaterializedViewRecovery.openDatabaseNames(server)) {
          if (sm.isNodeShuttingDown())
            return;
          if (ArcadeDBServer.isReservedDatabaseName(dbName))
            continue;
          try {
            // Never loads one: a database not open now is recovered by its open
            final ServerDatabase db = server.getDatabase(dbName, false, false);
            if (db != null && db.isOpen())
              rebuildAsLeader(dbName, db);
          } catch (final Exception e) {
            logFailure(dbName, e);
          }
        }
      } finally {
        leaderRunEndedTerm = term;
      }
    }, "the leader change");
  }

  /**
   * Called by the HA wrapper on every open of a database: on the leader, a database the leadership hook did not find open is
   * recovered here. Nothing on a node that does not lead (the leadership hook covers the database if this node is elected while it
   * is open), nor for a database without definitions.
   */
  void recoverOpenedDatabase(final String dbName, final DatabaseInternal db) {
    final RaftHAServer raftHA = sm.raftHAServer;
    if (disabledForTests || raftHA == null || dbName == null || ArcadeDBServer.isReservedDatabaseName(dbName) || !raftHA.isLeader())
      return;
    if (db.getSchema().getEmbedded().getPendingIndexRebuilds().isEmpty())
      return;
    if (queued.put(dbName, db) != null) {
      coalesced.incrementAndGet();
      return;
    }
    if (!submit(() -> {
      // the instance of the latest open: none when the database was dropped meanwhile
      final DatabaseInternal latest = queued.remove(dbName);
      if (latest != null && awaitReadyWhileLeading(raftHA, leadingTerm(raftHA), "database '" + dbName + "'"))
        try {
          rebuildAsLeader(dbName, latest);
        } catch (final Exception e) {
          logFailure(dbName, e);
        }
    }, "the open of database '" + dbName + "'"))
      queued.remove(dbName);
  }

  /** A dropped database: a database created later under the same name is not taken for one whose run is still queued. */
  void forget(final String dbName) {
    queued.remove(dbName);
  }

  /**
   * Waits for the indexes being created now, at most {@code timeoutMs} (issue #15797). Called once the shutdown is requested, so no
   * other index is started: a run that has not read the request yet has opened {@link #building} already, and is waited for here.
   *
   * @return false when a build is still running, or the caller was interrupted
   */
  boolean awaitRunningBuild(final long timeoutMs) {
    final CountDownLatch running = building;
    if (running == null)
      return true;
    try {
      if (running.await(timeoutMs, TimeUnit.MILLISECONDS))
        return true;
      LogManager.instance().log(sm, Level.WARNING,
          "An index a truncate dropped is still being created again after %d ms: the leadership is handed off without waiting for it. "
              + "If its creation cannot be published any more, the database is resynced from the new leader", timeoutMs);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    return false;
  }

  /** Interrupts the run in progress and drops the queued ones; {@link #awaitTermination} waits for the run. */
  void shutdown() {
    executor.shutdownNow();
  }

  /** @return false if the caller was interrupted while waiting, see {@link ExecutorTermination#await} */
  boolean awaitTermination(final long deadlineNanos) {
    return ExecutorTermination.await(sm, executor, worker, THREAD_NAME, deadlineNanos, "create an index through the replicated schema");
  }

  /** The {@code pool=pending_index_rebuild} executor row. Unbounded and coalesced: queue depth and coalesced opens are the signals. */
  PoolStats getPoolStats() {
    return PoolMetrics.statsOf(executor);
  }

  long getCoalescedRequests() {
    return coalesced.get();
  }

  /** The runs ended so far, whatever they did: what a test waits on. */
  long getRunsEnded() {
    return runs.get();
  }

  /** The term of the last run for a leader change that ended (it waited for READY in it), -1 before any: what a test waits on. */
  long getLeaderRunEndedTerm() {
    return leaderRunEndedTerm;
  }

  /** Test barrier: returns once every task queued before this call has ended, false when that took longer than the timeout. */
  boolean awaitQueuedRuns(final long timeout, final TimeUnit unit) throws InterruptedException {
    final CountDownLatch drained = new CountDownLatch(1);
    try {
      executor.execute(drained::countDown);
    } catch (final RejectedExecutionException e) {
      return true;
    }
    return drained.await(timeout, unit);
  }

  private boolean submit(final Runnable run, final String cause) {
    try {
      executor.execute(() -> {
        try {
          run.run();
        } finally {
          runs.incrementAndGet();
        }
      });
      return true;
    } catch (final RejectedExecutionException e) {
      HALog.log(sm, HALog.BASIC, "Cannot schedule the rebuild of the indexes a truncate dropped on %s: the state machine is closed",
          cause);
      return false;
    }
  }

  /**
   * Creates the indexes of the definitions held in {@code db}, while this node leads in the term read here, the database is open and
   * it is not being replaced. Through the HA wrapper, which the schema of the database commits through, so each creation replicates.
   */
  private void rebuildAsLeader(final String dbName, final DatabaseInternal db) {
    if (disabledForTests || sm.replacement.databasesBeingReplaced.containsKey(dbName) || !db.isOpen())
      return;
    final DatabaseInternal local = db.getEmbedded();
    final DatabaseInternal served = local.getWrappedDatabaseInstance();
    final long term = served.getLeadershipTerm();
    if (term < 0)
      return;
    final LocalSchema schema = local.getSchema().getEmbedded();
    if (schema.getPendingIndexRebuilds().isEmpty())
      return;

    final String path = local.getDatabasePath();
    final boolean contextInstalledHere = DatabaseContext.INSTANCE.getContextIfExists(path) == null;
    final CountDownLatch ended = new CountDownLatch(1);
    // Before the shutdown is asked about in the predicate, so a shutdown requested in between finds the build to wait for
    building = ended;
    try {
      schema.rebuildPendingIndexesAsLeader(definition -> !Thread.currentThread().isInterrupted() && !sm.isNodeShuttingDown()
          && local.isOpen() && !sm.replacement.databasesBeingReplaced.containsKey(dbName) && served.getLeadershipTerm() == term);
    } finally {
      building = null;
      ended.countDown();
      if (contextInstalledHere)
        DatabaseContext.INSTANCE.removeContext(path);
    }
  }

  /**
   * Waits for this node to be the READY leader, one quorum timeout after the other, as long as it leads in {@code term} (issue
   * #14339). False when it no longer does, and the run of the next leadership takes over, or when the node is shutting down or the
   * wait is interrupted (the state machine closes) while it still leads: then nothing would run it again, and a WARNING says what to
   * run.
   */
  private boolean awaitReadyWhileLeading(final RaftHAServer raftHA, final long term, final String what) {
    if (term < 0)
      return false;
    while (true) {
      if (!sm.isNodeShuttingDown() && readinessWait.test(raftHA) && !sm.isNodeShuttingDown())
        return true;
      if (Thread.currentThread().isInterrupted() || executor.isShutdown() || sm.isNodeShuttingDown()) {
        if (leadingTerm(raftHA) == term)
          LogManager.instance().log(sm, Level.WARNING,
              "The indexes a truncate dropped in %s are not created again: this leader stopped waiting to be ready (it is "
                  + "shutting down, or its state machine closes). The next leader creates them, REBUILD INDEX creates one now", null, what);
        return false;
      }
      if (leadingTerm(raftHA) != term)
        return false;
      HALog.log(sm, HALog.BASIC, "The leader of term %d is not ready after %d ms: the creation of the indexes a truncate dropped in %s "
          + "waits again", term, readyWaitMillis(raftHA.getQuorumTimeout()), what);
    }
  }

  /**
   * Waits for this node to be the READY leader, for one quorum timeout ({@link #readyWaitMillis}). False when it is not ready by then,
   * or as soon as its shutdown is requested.
   */
  static boolean awaitLeaderReady(final RaftHAServer raftHA) {
    try {
      return raftHA.awaitApplied(() -> raftHA.isShutdownRequested() || raftHA.isLeaderReady(),
          readyWaitMillis(raftHA.getQuorumTimeout())) && !raftHA.isShutdownRequested();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * How long one wait for readiness lasts: the quorum timeout, and at least {@link #MIN_READY_WAIT_MS}. The loop of
   * {@link #awaitReadyWhileLeading} waits again after each one while this node leads, so with a quorum timeout of zero or less each
   * wait would end at once and the loop would spin on the CPU for as long as the leader is not ready.
   */
  static long readyWaitMillis(final long quorumTimeoutMs) {
    return Math.max(quorumTimeoutMs, MIN_READY_WAIT_MS);
  }

  /** The Raft term this node leads in, read on both sides of the role so it is one it led in; -1 when it does not lead. */
  private static long leadingTerm(final RaftHAServer raftHA) {
    final long term = raftHA.getCurrentTerm();
    if (term < 0 || !raftHA.isLeader() || raftHA.getCurrentTerm() != term)
      return -1L;
    return term;
  }

  private void logFailure(final String dbName, final Exception e) {
    LogManager.instance().log(sm, Level.WARNING,
        "The leader could not create again the indexes a truncate dropped in database '%s': the next leader tries again, REBUILD "
            + "INDEX creates one now: %s", e, dbName, e.getMessage());
  }
}
