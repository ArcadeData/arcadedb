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
package com.arcadedb.gremlin;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Gremlin capabilities reserved to the server administrator let a thread with no bound user through (embedded use) only while
 * the database is open: closing a database removes the context of every thread, the user a request bound included, so a thread
 * still holding the closed instance is refused instead of passing for an embedded caller.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinHostAccessGuardClosedDatabaseTest {
  private static final String PATH       = "./target/test-gremlin-guard-closed-database";
  private static final String CAPABILITY = "use the io() step";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void createDatabase() {
    factory = new DatabaseFactory(PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
  }

  @AfterEach
  void dropDatabase() {
    if (database.isOpen())
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    else
      database = factory.open();
    database.drop();
    factory.close();
  }

  @Test
  void aUserNotAdministratorIsRefusedWhileTheDatabaseIsOpen() {
    bindUserNotAdministrator();
    assertThatThrownBy(() -> GremlinHostAccessGuard.checkServerAdministrator(database, CAPABILITY))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void noBoundUserPassesWhileTheDatabaseIsOpen() {
    GremlinHostAccessGuard.checkServerAdministrator(database, CAPABILITY);
  }

  @Test
  void aThreadWhoseUserWasRemovedByACloseOnAnotherThreadIsRefused() throws Exception {
    bindUserNotAdministrator();

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread closer = new Thread(() -> {
      try {
        database.close();
      } catch (final Throwable t) {
        failure.set(t);
      }
    }, "database-closer");
    closer.start();
    closer.join(60_000);
    assertThat(closer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
    assertThat(database.isOpen()).isFalse();

    assertThatThrownBy(() -> GremlinHostAccessGuard.checkServerAdministrator(database, CAPABILITY))
        .isInstanceOf(DatabaseIsClosedException.class);
  }

  private void bindUserNotAdministrator() {
    final SecurityDatabaseUser user = new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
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
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }
}
