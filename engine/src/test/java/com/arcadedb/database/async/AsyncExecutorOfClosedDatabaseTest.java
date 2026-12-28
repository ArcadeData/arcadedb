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
package com.arcadedb.database.async;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code database.async()} on a database that is already closed used to create an executor and start its whole worker pool:
 * nothing is left to stop those daemon threads, so every such database leaked one worker per core. It is refused, as every
 * other operation on a closed database is (issue #14460, fixed by the closing gate of {@code LocalDatabase.getAsyncUnlessClosing()}
 * added for #14191). These tests guard the fully closed state, after the close has returned.
 */
class AsyncExecutorOfClosedDatabaseTest {

  @Test
  void asyncOfAClosedDatabaseThatNeverUsedItIsRefusedAndStartsNoWorker() {
    final String name = "async-closed-" + UUID.randomUUID();
    final String path = "./target/databases/" + name;
    FileUtils.deleteRecursively(new File(path));

    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      final Database database = factory.create();
      database.getSchema().createDocumentType("T");
      database.close();

      assertThatThrownBy(database::async).isInstanceOf(DatabaseIsClosedException.class);
      assertThat(embedded(database).getAsyncIfExists()).isNull();
      assertThat(workersOf(name)).isZero();
    } finally {
      FileUtils.deleteRecursively(new File(path));
    }
  }

  @Test
  void asyncOfADatabaseClosedForAReopenIsRefusedAsRetryableAndStartsNoWorker() {
    final String name = "async-reopen-" + UUID.randomUUID();
    final String path = "./target/databases/" + name;
    FileUtils.deleteRecursively(new File(path));

    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      final Database database = factory.create();
      database.getSchema().createDocumentType("T");
      ((DatabaseInternal) database).closeForReopen();

      assertThatThrownBy(database::async).isInstanceOf(DatabaseIsReopeningException.class);
      assertThat(embedded(database).getAsyncIfExists()).isNull();
      assertThat(workersOf(name)).isZero();
    } finally {
      FileUtils.deleteRecursively(new File(path));
    }
  }

  /**
   * The background-work entry point (the index compaction hook, which runs after the WAL point of no return where an exception
   * fences the database) must get {@code null} on a closed database, never an exception, and must start no worker either.
   */
  @Test
  void getAsyncUnlessClosingOfAClosedDatabaseAnswersNullWithoutThrowing() {
    final String name = "async-unless-closing-" + UUID.randomUUID();
    final String path = "./target/databases/" + name;
    FileUtils.deleteRecursively(new File(path));

    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      final Database database = factory.create();
      database.getSchema().createDocumentType("T");
      final LocalDatabase local = embedded(database);
      database.close();

      assertThat(local.getAsyncUnlessClosing()).isNull();
      assertThat(local.getAsyncIfExists()).isNull();
      assertThat(workersOf(name)).isZero();
    } finally {
      FileUtils.deleteRecursively(new File(path));
    }
  }

  /**
   * Keeps the {@code isZero()} checks above from passing vacuously: the prefix {@link #workersOf} matches is the name the
   * workers really carry ({@code DatabaseAsyncExecutorImpl.AsyncThread}), since it counts them here. The count after the close
   * needs no polling: the close of the executor joins every worker before it returns.
   */
  @Test
  void asyncOfAnOpenDatabaseStillStartsItsWorkers() {
    final String name = "async-open-" + UUID.randomUUID();
    final String path = "./target/databases/" + name;
    FileUtils.deleteRecursively(new File(path));

    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      final Database database = factory.create();
      try {
        database.async().setParallelLevel(2);
        assertThat(workersOf(name)).isEqualTo(2);
      } finally {
        database.close();
      }
      assertThat(workersOf(name)).isZero();
    } finally {
      FileUtils.deleteRecursively(new File(path));
    }
  }

  private static LocalDatabase embedded(final Database database) {
    return (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
  }

  private static long workersOf(final String databaseName) {
    final String prefix = "AsyncExecutor-" + databaseName + "-";
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.isAlive() && t.getName().startsWith(prefix))
        .count();
  }
}
