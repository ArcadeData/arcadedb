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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.LocalDatabase;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.ha.raft.ArcadeStateMachine.InstallApplyGate;
import io.micrometer.core.instrument.Metrics;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

/**
 * Closes a replicated database nobody uses on this node (issue #15621), for the server's {@code DatabaseIdleCloser}, and
 * measures what its reopen costs the apply thread.
 * <p>
 * <b>Local.</b> Nothing is written to the Raft log and no peer is told: each node closes its own copy on its own clock, and the
 * apply of the next entry for the database reopens it here ({@link ArcadeStateMachine#databaseFor}). The applied position, the
 * lag and the readiness of the node do not depend on which databases are open.
 * <p>
 * <b>Never under an apply.</b> The close runs holding the lock the apply thread takes for every entry of the database and an
 * install takes for as long as it runs ({@link DatabaseReplacement#installApplyGates}). It is only tried, never waited for: the
 * check runs again. An entry that arrives during the close waits for it and then reopens the database. The order is the one the
 * apply thread takes: the gate first, the registry lock inside it.
 * <p>
 * <b>Never at the cost of what memory alone holds.</b> See {@link #mustStayOpen}. The pages are forced to the data files before the
 * close and off every lock: a follower writes no WAL, so a close that could not force them would leave them to a replay of the
 * Raft log and hold the checkpoint back meanwhile (issue #12025).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class IdleDatabaseClose {
  /** How long the apply thread, and with it every database of the node, waited for a closed database to open. */
  static final String REOPEN_ON_APPLY_METER = "arcadedb.ha.apply.database_reopen";

  /** What an idle database has left to flush is nothing or a page or two: past this it is not idle, and the next check looks again. */
  private static final long FLUSH_WAIT_MS = 5_000L;

  private final ArcadeStateMachine sm;

  IdleDatabaseClose(final ArcadeStateMachine sm) {
    this.sm = sm;
  }

  /**
   * Runs {@code close}, which closes {@code database} and answers whether it did, unless this node needs the database open.
   *
   * @return whether the database was closed
   */
  boolean close(final String databaseName, final ServerDatabase database, final BooleanSupplier close) {
    if (!(database.getEmbedded() instanceof LocalDatabase local) || mustStayOpen(databaseName, local))
      return false;
    if (!local.getPageManager().flushAndSyncDatabase(local, FLUSH_WAIT_MS))
      return false;

    final InstallApplyGate gate = sm.replacement.installApplyGate(databaseName);
    if (!gate.tryLock())
      return false;
    try {
      return !mustStayOpen(databaseName, local) && close.getAsBoolean();
    } finally {
      gate.unlock();
    }
  }

  /**
   * Whether closing {@code databaseName} now would lose or disturb something:
   * <ul>
   *   <li>a commit, a schema change or a compaction of this node is between its proposal and its apply, or the leader has given
   *   page versions to an entry not applied yet;</li>
   *   <li>an operation of the leader excludes the entries of other nodes from it;</li>
   *   <li>a schema change was delivered in part, or a configuration or a compaction is in memory and could not be written;</li>
   *   <li>its copy is quarantined, being replaced or waiting to be: a resync and the checks that lift those marks look at the open
   *   databases, and a closed copy the leader does not hold is locked out of a follower (issue #8589).</li>
   * </ul>
   */
  private boolean mustStayOpen(final String databaseName, final LocalDatabase local) {
    if (sm.isNodeShuttingDown())
      return true;

    if (sm.hasLocalCommitInFlight(databaseName) || sm.pageVersions.liveReservations(databaseName) > 0
        || sm.isPublicationPending(databaseName) || sm.exclusiveWindows.refusesEntriesOfOtherNodes(databaseName))
      return true;
    if (local.getFileManager().getRecordedChanges() != null
        || local.getWrappedDatabaseInstance() instanceof RaftReplicatedDatabase replicated && replicated.isSchemaSessionInFlight())
      return true;

    if (sm.schemaEntries.hasUnpublishedChange(databaseName)
        || sm.configurationEntries.heldConfigurations.containsKey(databaseName)
        || sm.applyRetry.heldEntryFloors.containsKey(ArcadeStateMachine.unpersistedPublicationKey(databaseName)))
      return true;

    return sm.staleSnapshotAppliedFloor.get() >= 0 || sm.needsSnapshotDownload.get() || sm.snapshotDownloadInProgress.get()
        || sm.divergedDatabases.containsKey(databaseName) || sm.staleDatabaseAppliedFloors.containsKey(databaseName)
        || sm.replacement.databasesBeingReplaced.containsKey(databaseName)
        || sm.bootstrapReplacementsPending.contains(databaseName)
        || sm.baselines.bootstrapUnreconciledDatabases.contains(databaseName);
  }

  /** Records that the apply thread opened {@code databaseName}, which was closed, to apply an entry to it. */
  void reopenedOnApply(final String databaseName, final long nanos) {
    Metrics.timer(REOPEN_ON_APPLY_METER).record(nanos, TimeUnit.NANOSECONDS);
    LogManager.instance().log(sm, Level.FINE, "Database '%s' was closed and was opened again to apply a Raft entry, in %d ms",
        databaseName, TimeUnit.NANOSECONDS.toMillis(nanos));
  }
}
