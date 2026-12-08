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
package com.arcadedb.remote;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14223: {@code RemoteDatabase.acquireLock()} against a real server. The lock is the server's {@code LOCK} statement, so
 * a name that is no bare SQL word has to reach it quoted, and a call that cannot hold a lock has to say so. Each lock is proved
 * held by a second session that waits for the same files and times out, and released by the same session getting it afterwards.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class RemoteExplicitLockIT extends BaseGraphServerTest {
  private static final String DATABASE_NAME = "remote-explicit-lock-14223";

  private RemoteDatabase holder;
  private RemoteDatabase contender;

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  @ParameterizedTest
  @ValueSource(strings = { "my type", "select", "type-1", "1abc" })
  void aTypeWhoseNameIsNoBareWordIsLocked(final String typeName) {
    holder.begin();
    holder.acquireLock().type(typeName).lock();

    assertHeldByTheHolder(() -> contender.acquireLock().type(typeName).lock());

    holder.rollback();

    contender.begin();
    contender.acquireLock().type(typeName).lock();
    contender.rollback();
  }

  @Test
  void aBucketWhoseNameIsNoBareWordIsLocked() {
    // THE BUCKET OF THE TYPE `my type`: THE ENGINE NAMES IT `my+type_0`, WHICH IS NO BARE WORD EITHER
    final String bucketName = holder.getSchema().getType("my type").getBuckets(false).getFirst().getName();
    assertThat(bucketName).doesNotMatch("[A-Za-z_][A-Za-z0-9_]*");

    holder.begin();
    holder.acquireLock().bucket(bucketName).lock();

    assertHeldByTheHolder(() -> contender.acquireLock().bucket(bucketName).lock());

    holder.rollback();
  }

  @Test
  void severalTypesAreLockedByOneCall() {
    holder.begin();
    holder.acquireLock().type("my type").type("select").lock();

    assertHeldByTheHolder(() -> contender.acquireLock().type("my type").lock());
    assertHeldByTheHolder(() -> contender.acquireLock().type("select").lock());

    holder.rollback();
  }

  @Test
  void aLockWithNoTransactionOpenIsRefused() {
    // The statement used to auto-commit, releasing its lock before it answered: the caller was told it held a lock it did not.
    // The embedded acquireLock() refuses with the same exception
    assertThat(holder.isTransactionActive()).isFalse();
    assertThatThrownBy(() -> holder.acquireLock().type("my type").lock())
        .isInstanceOf(TransactionException.class)
        .hasMessageContaining("Transaction not begun");
    assertThat(holder.isTransactionActive()).isFalse();

    // THE NAME OF THE REFUSED CALL IS NOT LOCKED BY THE NEXT TRANSACTION THAT ASKS FOR ANOTHER
    holder.begin();
    holder.acquireLock().type("select").lock();

    contender.begin();
    contender.acquireLock().type("my type").lock();
    contender.rollback();

    holder.rollback();
  }

  @Test
  void aTypeAndABucketTogetherAreRefusedByTheClient() {
    final String bucketName = holder.getSchema().getType("select").getBuckets(false).getFirst().getName();

    holder.begin();
    // The server's LOCK statement takes either types or buckets: the statement naming both was a syntax error from the server
    assertThatThrownBy(() -> holder.acquireLock().type("my type").bucket(bucketName).lock())
        .isInstanceOf(UnsupportedOperationException.class);

    // NOTHING WAS SENT: THE TRANSACTION IS STILL OPEN, HOLDS NO LOCK AND CAN TAKE ONE
    assertThat(holder.isTransactionActive()).isTrue();
    contender.begin();
    contender.acquireLock().type("my type").lock();
    contender.rollback();

    holder.acquireLock().type("my type").lock();
    assertHeldByTheHolder(() -> contender.acquireLock().type("my type").lock());
    holder.rollback();
  }

  /** The contender asks, in its own transaction, for what the holder locked: it waits the explicit lock timeout and gives up. */
  private void assertHeldByTheHolder(final Runnable lock) {
    contender.begin();
    try {
      assertThatThrownBy(lock::run).hasMessageContaining("Timeout on locking file");
    } finally {
      if (contender.isTransactionActive())
        contender.rollback();
    }
  }

  @BeforeEach
  public void beginTest() {
    super.beginTest();
    final RemoteServer server = new RemoteServer("127.0.0.1", getServerHttpPort(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    if (!server.exists(DATABASE_NAME))
      server.create(DATABASE_NAME);

    // A CONTENDER WAITS THIS LONG FOR A LOCK THAT IS HELD: SHORT, THE WAIT IS EXPECTED TO TIME OUT
    getServer(0).getDatabaseForOperator(DATABASE_NAME).getConfiguration().setValue(GlobalConfiguration.EXPLICIT_LOCK_TIMEOUT, 300L);

    holder = new RemoteDatabase("127.0.0.1", getServerHttpPort(), DATABASE_NAME, "root", DEFAULT_PASSWORD_FOR_TESTS);
    contender = new RemoteDatabase("127.0.0.1", getServerHttpPort(), DATABASE_NAME, "root", DEFAULT_PASSWORD_FOR_TESTS);
    for (final String typeName : new String[] { "my type", "select", "type-1", "1abc" })
      holder.command("sql", "CREATE DOCUMENT TYPE `" + typeName + "`");
  }

  @AfterEach
  public void endTest() {
    for (final RemoteDatabase database : new RemoteDatabase[] { holder, contender })
      if (database != null) {
        if (database.isTransactionActive())
          database.rollback();
        database.close();
      }
    final RemoteServer server = new RemoteServer("127.0.0.1", getServerHttpPort(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    if (server.exists(DATABASE_NAME))
      server.drop(DATABASE_NAME);
    super.endTest();
  }
}
