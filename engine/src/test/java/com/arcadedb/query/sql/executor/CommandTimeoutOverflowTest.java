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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code arcadedb.command.timeout} of {@code Long.MAX_VALUE} is a deadline too far away to ever matter. The clock plus it
 * overflowed to a negative instant, and every statement that checks its deadline in a loop (DELETE, CREATE EDGE) failed with a
 * TimeoutException at once.
 */
class CommandTimeoutOverflowTest {
  @TempDir
  Path dir;

  @Test
  void aTimeoutOfLongMaxValueNeverExpires() {
    try (final DatabaseFactory factory = new DatabaseFactory(dir.resolve("db").toString()); final Database db = factory.create()) {
      db.getSchema().createVertexType("A");
      db.transaction(() -> {
        for (int i = 0; i < 3; i++)
          db.newVertex("A").set("k", i).save();
      });

      db.command("sql", "ALTER DATABASE `arcadedb.command.timeout` 9223372036854775807").close();
      assertThat(db.getConfiguration().getValueAsLong(GlobalConfiguration.COMMAND_TIMEOUT)).isEqualTo(Long.MAX_VALUE);

      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(db);
      assertThat(context.getCommandDeadline()).as("a deadline that cannot be reached").isGreaterThan(System.currentTimeMillis());

      db.transaction(() -> db.command("sql", "delete from A").close());
      assertThat(db.countType("A", true)).isZero();
    }
  }
}
