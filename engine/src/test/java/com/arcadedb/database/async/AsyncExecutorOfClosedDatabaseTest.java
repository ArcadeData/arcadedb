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
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code database.async()} on a database that is already closed used to create an executor and start its whole worker pool:
 * nothing is left to stop those daemon threads, so every such database leaked one worker per core. It is refused, as every
 * other operation on a closed database is.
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
      assertThat(workersOf(name)).isZero();
    } finally {
      FileUtils.deleteRecursively(new File(path));
    }
  }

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

  private static long workersOf(final String databaseName) {
    return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("AsyncExecutor-" + databaseName + "-"))
        .filter(Thread::isAlive).count();
  }
}
