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
package com.arcadedb.database;

import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The permission checks of a database with a security manager let a thread with no bound user through as the engine's own work
 * only while the database is open. Closing a database removes the context of every thread, the user a request bound on it
 * included: a thread still holding the closed instance then finds no user, and the checks refuse it as they refuse any other
 * operation on a closed database instead of letting it through.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ClosedDatabasePermissionCheckTest {
  private static final String PATH = "target/databases/ClosedDatabasePermissionCheckTest";

  private DatabaseFactory factory;
  private LocalDatabase   database;
  private int             bucketId;

  @BeforeEach
  void createDatabase() {
    // Without a security manager the engine asks no permission at all, whatever user is bound
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = (LocalDatabase) factory.create();
    database.command("sql", "CREATE DOCUMENT TYPE Note");
    bucketId = database.getSchema().getType("Note").getBucketIds(false).getFirst();
  }

  @AfterEach
  void dropDatabase() {
    if (database.isOpen())
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    else
      database = (LocalDatabase) factory.open();
    database.drop();
    factory.close();
  }

  @Test
  void aUserWithNoRightsIsRefusedWhileTheDatabaseIsOpen() {
    bindUserWithNoRights();

    assertThatThrownBy(() -> database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnType("Note", SecurityDatabaseUser.ACCESS.READ_RECORD))
        .isInstanceOf(SecurityException.class);
    assertThat(SecurityHelper.canAccessFile(database, bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD)).isFalse();
  }

  @Test
  void noBoundUserPassesTheChecksWhileTheDatabaseIsOpen() {
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);
    database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD);
    database.checkPermissionsOnType("Note", SecurityDatabaseUser.ACCESS.READ_RECORD);
    assertThat(SecurityHelper.canAccessFile(database, bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD)).isTrue();
  }

  @Test
  void aThreadWhoseUserWasRemovedByACloseOnAnotherThreadIsRefused() throws Exception {
    bindUserWithNoRights();

    closeOnAnotherThread(false);

    assertThat(database.isOpen()).isFalse();
    assertThatThrownBy(() -> database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY))
        .isInstanceOf(DatabaseIsClosedException.class).isNotInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA))
        .isInstanceOf(DatabaseIsClosedException.class).isNotInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
        .isInstanceOf(DatabaseIsClosedException.class).isNotInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnType("Note", SecurityDatabaseUser.ACCESS.UPDATE_RECORD))
        .isInstanceOf(DatabaseIsClosedException.class).isNotInstanceOf(DatabaseIsReopeningException.class);
    assertThat(SecurityHelper.canAccessFile(database, bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD)).isFalse();
  }

  @Test
  void aThreadWhoseUserWasRemovedByACloseForReopenIsRefusedAsRetryable() throws Exception {
    bindUserWithNoRights();

    closeOnAnotherThread(true);

    assertThat(database.isOpen()).isFalse();
    assertThatThrownBy(() -> database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY))
        .isInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
        .isInstanceOf(DatabaseIsReopeningException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnType("Note", SecurityDatabaseUser.ACCESS.UPDATE_RECORD))
        .isInstanceOf(DatabaseIsReopeningException.class);
  }

  @Test
  void aThreadThatNeverHadAUserIsRefusedOnceTheDatabaseIsClosed() throws Exception {
    closeOnAnotherThread(false);

    assertThatThrownBy(() -> database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY))
        .isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
        .isInstanceOf(DatabaseIsClosedException.class);
  }

  private void closeOnAnotherThread(final boolean forReopen) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread closer = new Thread(() -> {
      try {
        if (forReopen)
          database.closeForReopen();
        else
          database.close();
      } catch (final Throwable t) {
        failure.set(t);
      }
    }, "database-closer");
    closer.start();
    closer.join(60_000);
    assertThat(closer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
  }

  private void bindUserWithNoRights() {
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
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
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
