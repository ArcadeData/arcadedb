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
package com.arcadedb.remote.grpc;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.TransactionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14223 over gRPC: the explicit lock of {@link RemoteGrpcDatabase} carried a copy of the HTTP client's {@code LOCK}
 * statement builder, with the same three defects - a name that is no bare SQL word was a syntax error, a lock with no transaction
 * open answered success and held nothing, a type and a bucket together never parsed. Each lock is proved held by a second
 * connection that waits for the same files and times out.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue14223GrpcExplicitLockIT extends BaseGrpcClientServerTest {

  private RemoteGrpcServer   grpcServer;
  private RemoteGrpcDatabase holder;
  private RemoteGrpcDatabase contender;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GRPC:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void open() {
    // A CONTENDER WAITS THIS LONG FOR A LOCK THAT IS HELD: SHORT, THE WAIT IS EXPECTED TO TIME OUT
    getServer(0).getDatabaseForOperator(getDatabaseName()).getConfiguration().setValue(GlobalConfiguration.EXPLICIT_LOCK_TIMEOUT, 300L);

    grpcServer = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, true, List.of());
    holder = new RemoteGrpcDatabase(grpcServer, "localhost", getServerGrpcPort(), getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS);
    contender = new RemoteGrpcDatabase(grpcServer, "localhost", getServerGrpcPort(), getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS);
    holder.command("sql", "CREATE DOCUMENT TYPE `my type`");
    holder.command("sql", "CREATE DOCUMENT TYPE `select`");
  }

  @AfterEach
  @Override
  public void endTest() {
    for (final RemoteGrpcDatabase database : new RemoteGrpcDatabase[] { holder, contender })
      if (database != null) {
        if (database.isTransactionActive())
          database.rollback();
        database.close();
      }
    if (grpcServer != null)
      grpcServer.close();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aTypeWhoseNameIsNoBareWordIsLocked() {
    for (final String typeName : new String[] { "my type", "select" }) {
      holder.begin();
      holder.acquireLock().type(typeName).lock();

      assertHeldByTheHolder(() -> contender.acquireLock().type(typeName).lock());

      holder.rollback();

      contender.begin();
      contender.acquireLock().type(typeName).lock();
      contender.rollback();
    }
  }

  @Test
  void aLockWithNoTransactionOpenIsRefused() {
    assertThat(holder.isTransactionActive()).isFalse();
    assertThatThrownBy(() -> holder.acquireLock().type("my type").lock())
        .isInstanceOf(TransactionException.class)
        .hasMessageContaining("Transaction not begun");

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
    holder.begin();
    assertThatThrownBy(() -> holder.acquireLock().type("my type").bucket("select_0").lock())
        .isInstanceOf(UnsupportedOperationException.class);

    // NOTHING WAS SENT: THE TRANSACTION IS STILL OPEN AND CAN TAKE A LOCK
    assertThat(holder.isTransactionActive()).isTrue();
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
}
