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
package com.arcadedb.server;

import com.arcadedb.engine.MaintenanceCoordinator.Operation;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.server.ServerControlPlane.OperationInProgressException;
import com.arcadedb.server.backup.BackupCoordinator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15060: {@code open database} met a {@code close database} still unwinding on the same database and answered 500 "Found
 * active instance of database ... already in use" about one time in three. The close closes the instance outside the registry
 * lock and deregisters it afterwards; an open in between found the registered instance closed and opened the directory a second
 * time. The open now waits for the close to end, and is refused with the 409 of every other whole-database operation only when the
 * close outlasts the wait.
 */
class OpenDatabaseWhileClosingIT extends BaseGraphServerTest {
  private static final int ROUNDS = 100;

  @Test
  void anOpenRacingACloseWaitsForItInsteadOfFailing() throws Exception {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final String name = "openclose";
    controlPlane.createDatabase(name);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final ArcadeDBServer server = getServer(0);
      final List<Throwable> failures = new ArrayList<>();
      for (int round = 0; round < ROUNDS; round++) {
        controlPlane.openDatabase(name);
        final ServerDatabase closing = server.getRegisteredDatabase(name);

        final Future<?> close = executor.submit(() -> {
          controlPlane.closeDatabase(name);
          return null;
        });
        // Aimed at the window of the defect: the instance reports itself closed and is still registered, the close unwinding
        final Future<?> open = executor.submit(() -> {
          while (closing.isOpen() && !close.isDone())
            Thread.onSpinWait();
          controlPlane.openDatabase(name);
          // Returned: the database is open and served, not deregistered behind the open by the close it waited for
          final ServerDatabase registered = server.getRegisteredDatabase(name);
          if (registered == null || !registered.isOpen())
            throw new AssertionError("'open database' returned, and the database is not open");
          return null;
        });

        try {
          close.get(30, TimeUnit.SECONDS);
        } catch (final ExecutionException e) {
          failures.add(e.getCause());
        }
        // Never refused: the close of a small database ends well inside the wait of the open, and the open never fails on the files
        try {
          open.get(30, TimeUnit.SECONDS);
        } catch (final ExecutionException e) {
          failures.add(e.getCause());
        }
      }

      assertThat(failures).as("an open racing a close is never answered with an error").isEmpty();
    } finally {
      executor.shutdownNow();
      controlPlane.dropDatabase(name);
    }
  }

  @Test
  void anOpenIsRefusedOnlyOnceTheCloseOutlastsTheWait() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final BackupCoordinator coordinator = getServer(0).getBackupCoordinator();
    final String name = "openclosewait";
    controlPlane.createDatabase(name);
    try {
      controlPlane.closeDatabase(name);

      assertThat(coordinator.begin(name, Operation.CLOSE)).as("the slot was free").isNull();
      try {
        assertThatThrownBy(() -> controlPlane.openDatabase(name)).isInstanceOf(OperationInProgressException.class)
            .hasMessageContaining("a close of it is already in progress");
      } finally {
        coordinator.end(name, Operation.CLOSE);
      }
      assertThat(coordinator.isInProgress(name)).as("the refused open took nothing").isFalse();

      controlPlane.openDatabase(name);
      assertThat(getServer(0).getRegisteredDatabase(name).isOpen()).isTrue();
      controlPlane.openDatabase(name);
      assertThat(coordinator.isInProgress(name)).as("the open of an open database takes no slot").isFalse();
    } finally {
      controlPlane.dropDatabase(name);
    }
  }

  @Test
  void anOpenWaitingForOneDatabaseDoesNotHoldUpTheOpenOfAnother() throws Exception {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final BackupCoordinator coordinator = getServer(0).getBackupCoordinator();
    final String waiting = "openclosea";
    final String other = "opencloseb";
    controlPlane.createDatabase(waiting);
    controlPlane.createDatabase(other);
    try {
      controlPlane.closeDatabase(waiting);
      controlPlane.closeDatabase(other);

      assertThat(coordinator.begin(waiting, Operation.CLOSE)).isNull();
      final AtomicReference<Throwable> waitingFailure = new AtomicReference<>();
      final Thread waitingOpen = new Thread(() -> {
        try {
          controlPlane.openDatabase(waiting);
        } catch (final Throwable t) {
          waitingFailure.set(t);
        }
      });
      try {
        waitingOpen.start();
        while (waitingOpen.getState() != Thread.State.TIMED_WAITING && waitingOpen.isAlive())
          Thread.onSpinWait();

        // While the first open waits for its slot, the open of another database goes through: no lock is shared between them
        controlPlane.openDatabase(other);
        assertThat(getServer(0).getRegisteredDatabase(other).isOpen()).isTrue();
      } finally {
        coordinator.end(waiting, Operation.CLOSE);
      }

      waitingOpen.join(30_000);
      assertThat(waitingOpen.isAlive()).isFalse();
      assertThat(waitingFailure.get()).as("the waiting open took the slot once it was released").isNull();
      assertThat(getServer(0).getRegisteredDatabase(waiting).isOpen()).isTrue();
    } finally {
      controlPlane.dropDatabase(waiting);
      controlPlane.dropDatabase(other);
    }
  }

  /**
   * A backup takes its slot first and opens the database afterwards, and an import, an export and another open work through the
   * instance or bring it up as well: none of them takes the database away, so none of them may refuse or delay an open.
   */
  @Test
  void anOpenIsNotRefusedByAnOperationThatDoesNotTakeTheDatabaseAway() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final BackupCoordinator coordinator = getServer(0).getBackupCoordinator();
    final String name = "openclosebackup";
    controlPlane.createDatabase(name);
    try {
      for (final Operation running : List.of(Operation.BACKUP, Operation.IMPORT, Operation.EXPORT, Operation.OPEN)) {
        controlPlane.closeDatabase(name);

        assertThat(coordinator.begin(name, running)).as("the slot was free").isNull();
        try {
          controlPlane.openDatabase(name);
          assertThat(getServer(0).getRegisteredDatabase(name).isOpen()).as("opened beside %s", running.phrase()).isTrue();
          assertThat(coordinator.isInProgress(name, running)).as("%s kept its slot", running.phrase()).isTrue();
        } finally {
          coordinator.end(name, running);
        }
        assertThat(coordinator.isInProgress(name)).as("the open released its own slot").isFalse();
      }
    } finally {
      controlPlane.dropDatabase(name);
    }
  }

  /** An operation refused because an open is running is told so, not that a close is. */
  @Test
  void anOperationRefusedByAnOpenNamesTheOpen() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final BackupCoordinator coordinator = getServer(0).getBackupCoordinator();
    final String name = "openclosenamed";
    controlPlane.createDatabase(name);
    try {
      assertThat(coordinator.begin(name, Operation.OPEN)).isNull();
      try {
        assertThatThrownBy(() -> controlPlane.closeDatabase(name)).isInstanceOf(OperationInProgressException.class)
            .hasMessageContaining("an open of it is already in progress");
      } finally {
        coordinator.end(name, Operation.OPEN);
      }
    } finally {
      controlPlane.dropDatabase(name);
    }
  }

  /**
   * The HA plugin replaces the handle of every registered database with one over the same instance: a close that races it finds
   * another handle registered, whose instance is the one it closed, and must deregister it all the same.
   */
  @Test
  void theCloseDeregistersAnotherHandleOfTheInstanceItClosed() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final ArcadeDBServer server = getServer(0);
    final String name = "openclosewrapped";
    controlPlane.createDatabase(name);
    try {
      final ServerDatabase closed = server.getDatabaseForOperator(name);
      server.markClosedByCommand(name);
      server.setDatabaseWrapper(db -> db);
      try {
        server.rewrapDatabases();
      } finally {
        server.setDatabaseWrapper(null);
      }
      assertThat(server.getRegisteredDatabase(name)).isNotSameAs(closed);
      closed.getEmbedded().close();

      server.removeClosedDatabase(name, closed);

      assertThat(server.getRegisteredDatabase(name)).as("no closed instance is left registered").isNull();
      assertThatThrownBy(() -> server.getDatabaseForClient(name)).as("and the name stays closed to the clients")
          .isInstanceOf(DatabaseNotAvailableException.class);
    } finally {
      controlPlane.dropDatabase(name);
    }
  }

  /**
   * The same window, met by an operator's step other than {@code open database}: one that resolved the name once the close had
   * released the files opened them again and registered its instance, and the close then deregistered that one, which stayed open
   * holding the files while the name answered every client as closed.
   */
  @Test
  void theCloseDeregistersOnlyTheInstanceItClosed() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final ArcadeDBServer server = getServer(0);
    final String name = "openclosereopened";
    controlPlane.createDatabase(name);
    try {
      final ServerDatabase closed = server.getDatabaseForOperator(name);
      server.markClosedByCommand(name);
      closed.getEmbedded().close();

      final ServerDatabase reopened = server.getDatabaseForOperator(name);
      assertThat(reopened).isNotSameAs(closed);

      server.removeClosedDatabase(name, closed);

      assertThat(server.getRegisteredDatabase(name)).as("the instance opened since stays registered").isSameAs(reopened);
      assertThat(reopened.isOpen()).isTrue();
      assertThat(server.getDatabaseForClient(name)).as("and serves the clients").isSameAs(reopened);
    } finally {
      controlPlane.dropDatabase(name);
    }
  }
}
