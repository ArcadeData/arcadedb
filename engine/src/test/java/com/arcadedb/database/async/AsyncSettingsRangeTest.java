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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The number of asynchronous worker threads and the size of their operation queues have a maximum: the administrative writers
 * refuse a larger value, and one already stored or set programmatically is capped instead of being allocated.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class AsyncSettingsRangeTest {
  @TempDir
  Path dir;

  @Test
  void theMaximumIsAcceptedAndAnythingAboveItIsRefused() {
    try (final DatabaseFactory factory = new DatabaseFactory(dir.resolve("db1").toString())) {
      final Database db = factory.create();
      try {
        for (final GlobalConfiguration setting : new GlobalConfiguration[] { GlobalConfiguration.ASYNC_WORKER_THREADS,
            GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE }) {
          final int maximum = setting.getMaximum();
          db.command("sql", "ALTER DATABASE `" + setting.getKey() + "` " + maximum).close();
          assertThat(db.getConfiguration().getValueAsInteger(setting)).isEqualTo(maximum);

          assertThatThrownBy(() -> db.command("sql", "ALTER DATABASE `" + setting.getKey() + "` " + (maximum + 1)).close())
              .hasMessageContaining(setting.getKey()).hasMessageContaining("Maximum is " + maximum);
          assertThat(db.getConfiguration().getValueAsInteger(setting)).isEqualTo(maximum);
        }
      } finally {
        db.drop();
      }
    }
  }

  @Test
  void aStoredValueAboveTheMaximumIsCappedOnOpen() throws IOException {
    final String path = dir.resolve("db2").toString();
    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      factory.create().close();

      final JSONObject settings = new JSONObject()//
          .put("asyncWorkerThreads", Integer.MAX_VALUE)//
          .put("asyncOperationsQueueSize", Integer.MAX_VALUE);
      Files.writeString(Path.of(path, LocalDatabase.CONFIGURATION_FILE_NAME), new JSONObject().put("configuration", settings).toString(),
          StandardCharsets.UTF_8);

      final Database db = factory.open();
      try {
        assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_WORKER_THREADS))
            .isEqualTo(DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS);
        assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE))
            .isEqualTo(DatabaseAsyncExecutorImpl.MAX_OPERATIONS_QUEUE_SIZE);
        assertThat(db.async().getParallelLevel()).isEqualTo(DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS);
        db.async().waitCompletion();
      } finally {
        db.drop();
      }
    }
  }

  @Test
  void theExecutorCapsAValueThatSkippedTheCheck() {
    try (final DatabaseFactory factory = new DatabaseFactory(dir.resolve("db3").toString())) {
      final Database db = factory.create();
      try {
        // a programmatic write to the database configuration does not check the maximum
        db.getConfiguration().setValue(GlobalConfiguration.ASYNC_WORKER_THREADS, 1);
        db.getConfiguration().setValue(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE, Integer.MAX_VALUE);
        assertThat(db.async().getParallelLevel()).isEqualTo(1);

        db.async().setParallelLevel(DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS + 1);
        assertThat(db.async().getParallelLevel()).isEqualTo(DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS);
        db.async().waitCompletion();
      } finally {
        db.drop();
      }
    }
  }
}
