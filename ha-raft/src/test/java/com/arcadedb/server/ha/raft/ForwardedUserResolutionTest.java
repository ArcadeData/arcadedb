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

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The user a follower forwards a command to the leader as. The user bound to the request is forwarded as it is; the root user
 * stands only for an in-process caller of an open database, which runs with no user. A command that finds no user on a closed
 * database (a close removes the context of every thread, the user a request bound included) or on a thread serving a client is
 * not forwarded at all: it is refused as retryable, since nothing was executed.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ForwardedUserResolutionTest {
  private static final String PATH = "target/databases/ForwardedUserResolutionTest";

  private DatabaseFactory        factory;
  private LocalDatabase          local;
  private RaftReplicatedDatabase replicated;

  @BeforeEach
  void createDatabase() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    local = (LocalDatabase) factory.create();
    replicated = new RaftReplicatedDatabase(null, local, FakeRaftHAServer.detached());
  }

  @AfterEach
  void dropDatabase() {
    ProtocolContext.clear();
    if (local.isOpen()) {
      DatabaseContext.INSTANCE.getContext(local.getDatabasePath()).setCurrentUser(null);
      local.close();
    }
    // Dropped through a fresh instance, which no replicated wrapper holds
    factory.open().drop();
    factory.close();
  }

  @Test
  void theBoundUserIsForwardedAsItIs() {
    bindUser("reader");
    assertThat(replicated.resolveForwardedUser()).isEqualTo("reader");

    // A client thread with its user bound is forwarded as that user too
    ProtocolContext.set("http");
    assertThat(replicated.resolveForwardedUser()).isEqualTo("reader");
  }

  @Test
  void anInProcessCallerOfAnOpenDatabaseIsForwardedAsRoot() {
    assertThat(ProtocolContext.get()).isEqualTo(ProtocolContext.INTERNAL);
    assertThat(replicated.resolveForwardedUser()).isEqualTo(RaftHAServer.FORWARDED_ROOT_USER);
  }

  @Test
  void aClientThreadWithNoUserIsNotForwarded() {
    ProtocolContext.set("http");
    assertThatThrownBy(() -> replicated.resolveForwardedUser()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not executed");
  }

  @Test
  void aRequestWhoseUserWasRemovedByACloseIsNotForwarded() throws Exception {
    bindUser("reader");
    closeOnAnotherThread();

    assertThat(local.isOpen()).isFalse();
    assertThatThrownBy(() -> replicated.resolveForwardedUser()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not executed");

    // The same on a thread serving a client
    ProtocolContext.set("http");
    assertThatThrownBy(() -> replicated.resolveForwardedUser()).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void anInProcessCallerOfAClosedDatabaseIsNotForwarded() throws Exception {
    closeOnAnotherThread();

    assertThatThrownBy(() -> replicated.resolveForwardedUser()).isInstanceOf(NeedRetryException.class);
  }

  private void closeOnAnotherThread() throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread closer = new Thread(() -> {
      try {
        local.close();
      } catch (final Throwable t) {
        failure.set(t);
      }
    }, "database-closer");
    closer.start();
    closer.join(60_000);
    assertThat(closer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
  }

  private void bindUser(final String name) {
    final SecurityDatabaseUser user = new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return name;
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return false;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return false;
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    };
    DatabaseContext.INSTANCE.getContext(local.getDatabasePath()).setCurrentUser(user);
  }
}
