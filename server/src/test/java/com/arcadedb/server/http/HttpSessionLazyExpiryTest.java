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
package com.arcadedb.server.http;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An HTTP session idle for longer than {@code arcadedb.server.httpSessionExpireTimeout} is over, whatever the phase of the sweep that
 * ends it. The sweep runs once per timeout, so a session idle for 1.5 timeouts was still served by the request that found it before
 * the next tick, and that request refreshed the clock: the session, and the locks of its transaction, outlived the timeout by up to
 * 100% and could be kept for good. The sweep never fires here (a timeout of ten minutes) and the sessions are made to look idle by
 * backdating their clock, as {@link HttpSessionTimeoutRaceTest} does, so the lookup is the only thing that can end them.
 */
class HttpSessionLazyExpiryTest {
  private static final long TIMEOUT_MS   = 600_000L;
  // A hang detector for the latches, not a latency bound: nothing is asserted about how long anything takes
  private static final long WAIT_SECONDS = 120L;

  private DatabaseInternal   database;
  private File               databaseDirectory;
  private HttpSessionManager sessionManager;

  @AfterEach
  void tearDown() {
    if (sessionManager != null)
      sessionManager.close();
    if (database != null && database.isOpen())
      database.close();
    if (databaseDirectory != null)
      FileUtils.deleteRecursively(databaseDirectory);
  }

  private HttpSession newSession(final ServerSecurityUser user, final TransactionContext[] txHolder) {
    databaseDirectory = new File("./target/databases/HttpSessionLazyExpiryTest-" + UUID.randomUUID());
    try (final Database db = new DatabaseFactory(databaseDirectory.getPath()).create()) {
      db.getSchema().createDocumentType("Doc");
    }
    database = (DatabaseInternal) new DatabaseFactory(databaseDirectory.getPath()).open();
    sessionManager = new HttpSessionManager(TIMEOUT_MS);
    final TransactionContext tx = new TransactionContext(database);
    tx.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    txHolder[0] = tx;
    return sessionManager.createSession(user, tx);
  }

  private static ServerSecurityUser user(final String name) {
    return new ServerSecurityUser(null, new JSONObject().put("name", name));
  }

  private static void idleFor(final HttpSession session, final long ms) throws ReflectiveOperationException {
    final Field lastUpdate = HttpSession.class.getDeclaredField("lastUpdate");
    lastUpdate.setAccessible(true);
    lastUpdate.setLong(session, System.currentTimeMillis() - ms);
  }

  @Test
  void aSessionIdleBeyondTheTimeoutDoesNotResolveBeforeTheSweepRuns() throws Exception {
    final ServerSecurityUser owner = user("owner");
    final TransactionContext[] tx = new TransactionContext[1];
    final HttpSession session = newSession(owner, tx);
    idleFor(session, TIMEOUT_MS + 1_000);

    assertThat(sessionManager.getSessionById(owner, session.id)).as("a session idle for more than the timeout").isNull();
    // ended as the sweep ends it: rolled back and unregistered
    assertThat(tx[0].isActive()).isFalse();
    assertThat(sessionManager.getActiveSessions()).isZero();
  }

  @Test
  void aSessionWithinTheTimeoutStillResolves() throws Exception {
    final ServerSecurityUser owner = user("owner");
    final TransactionContext[] tx = new TransactionContext[1];
    final HttpSession session = newSession(owner, tx);
    idleFor(session, TIMEOUT_MS / 2);

    assertThat(sessionManager.getSessionById(owner, session.id)).isSameAs(session);
    assertThat(tx[0].isActive()).isTrue();
  }

  @Test
  void aRequestOfAnotherPrincipalDoesNotEndTheSession() throws Exception {
    final ServerSecurityUser owner = user("owner");
    final TransactionContext[] tx = new TransactionContext[1];
    final HttpSession session = newSession(owner, tx);
    idleFor(session, TIMEOUT_MS + 1_000);

    assertThat(sessionManager.getSessionById(user("stranger"), session.id)).isNull();
    assertThat(tx[0].isActive()).as("the stranger did not roll the owner's transaction back").isTrue();
    assertThat(sessionManager.getActiveSessions()).isEqualTo(1);
  }

  @Test
  void aSessionWithACommandRunningIsNotEnded() throws Exception {
    final ServerSecurityUser owner = user("owner");
    final TransactionContext[] tx = new TransactionContext[1];
    final HttpSession session = newSession(owner, tx);

    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    final AtomicBoolean releasedInTime = new AtomicBoolean();
    final Thread worker = new Thread(() -> {
      try {
        session.execute(owner, () -> {
          started.countDown();
          // generous on purpose: a command that gave up waiting would leave a session that really is idle, and the lookup below
          // would end it for a reason that has nothing to do with what is tested
          releasedInTime.set(release.await(WAIT_SECONDS, TimeUnit.SECONDS));
          return null;
        });
      } catch (final Throwable e) {
        workerFailure.set(e);
      }
    });
    worker.start();
    try {
      assertThat(started.await(WAIT_SECONDS, TimeUnit.SECONDS)).as("the command started").isTrue();

      // a command that runs for longer than the timeout is not an idle session: the sweep leaves it alone, and so does the lookup
      idleFor(session, TIMEOUT_MS + 1_000);
      assertThat(sessionManager.getSessionById(owner, session.id)).isSameAs(session);
      assertThat(tx[0].isActive()).isTrue();
    } finally {
      release.countDown();
      worker.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    }

    assertThat(worker.isAlive()).as("the command ended").isFalse();
    assertThat(workerFailure.get()).as("the command the lookup left alone ran to its end").isNull();
    assertThat(releasedInTime.get()).as("the command was still running when the session was looked up").isTrue();
    assertThat(tx[0].isActive()).as("the transaction of the command that ended").isTrue();
    assertThat(sessionManager.getActiveSessions()).isEqualTo(1);
  }

  @Test
  void aSessionRefreshedAfterTheCallerSawItIdleIsNotRolledBack() throws Exception {
    final ServerSecurityUser owner = user("owner");
    final TransactionContext[] tx = new TransactionContext[1];
    final HttpSession session = newSession(owner, tx);

    // What a request that used the session between the caller's expiry test and its lock leaves: the clock is fresh again
    assertThat(session.cancelIfIdle()).isEqualTo(HttpSession.IdleCancelOutcome.NOT_EXPIRED);
    assertThat(tx[0].isActive()).as("the refreshed session keeps its transaction").isTrue();
    assertThat(sessionManager.getActiveSessions()).isEqualTo(1);
    assertThat(sessionManager.getSessionById(owner, session.id)).isSameAs(session);
  }

  /**
   * The session lock is reentrant, so the worker that runs a command on the session takes it again without waiting. A lookup that
   * worker makes once its command has outlasted the timeout (a commit that took longer than the timeout and then unregisters its
   * session, a load that waited for the admission gate inside the session lock) is not a lookup of an idle session: ending it
   * there would roll back the transaction the worker is in the middle of.
   */
  @Test
  void aLookupByTheWorkerRunningACommandOnTheSessionDoesNotEndIt() throws Exception {
    final ServerSecurityUser owner = user("owner");
    final TransactionContext[] tx = new TransactionContext[1];
    final HttpSession session = newSession(owner, tx);

    final HttpSession[] resolved = new HttpSession[1];
    final boolean[] activeAfterLookup = new boolean[1];
    session.execute(owner, () -> {
      // the command has been running for longer than the timeout
      idleFor(session, TIMEOUT_MS + 1_000);
      resolved[0] = sessionManager.getSessionById(owner, session.id);
      activeAfterLookup[0] = tx[0].isActive();
      return null;
    });

    assertThat(resolved[0]).as("the session its own worker looks up while it runs a command on it").isSameAs(session);
    assertThat(activeAfterLookup[0]).as("the transaction of the command in flight").isTrue();
    assertThat(sessionManager.getActiveSessions()).isEqualTo(1);
    assertThat(session.cancelIfIdle()).as("the command refreshed the clock on its way out").isEqualTo(HttpSession.IdleCancelOutcome.NOT_EXPIRED);
  }
}
