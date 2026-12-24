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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

  private DatabaseFactory factory;
  private Database        db;

  @BeforeEach
  void createDatabase() {
    factory = new DatabaseFactory(dir.resolve("db").toString());
    db = factory.create();
    db.getSchema().createVertexType("A");
    db.getSchema().createEdgeType("E");
    db.transaction(() -> {
      for (int i = 0; i < 3; i++)
        db.newVertex("A").set("k", i).save();
    });
  }

  @AfterEach
  void dropDatabase() {
    if (db != null)
      db.drop();
    factory.close();
  }

  // The second value is just below the largest one: it overflows as well, without being a special value
  @ParameterizedTest
  @ValueSource(longs = { Long.MAX_VALUE, Long.MAX_VALUE - 1 })
  void aHugeTimeoutNeverExpires(final long timeout) {
    setTimeout(timeout);

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(db);
    assertThat(context.getCommandDeadline()).as("a deadline that cannot be reached").isGreaterThan(System.currentTimeMillis());

    db.transaction(() -> db.command("sql", "create edge E from (select from A where k = 0) to (select from A where k = 1)").close());
    assertThat(db.countType("E", true)).isEqualTo(1);

    db.transaction(() -> db.command("sql", "delete from A").close());
    assertThat(db.countType("A", true)).isZero();
  }

  /** The other place that starts the clock: a context that has a database under a root that was never given one. */
  @ParameterizedTest
  @ValueSource(longs = { Long.MAX_VALUE, Long.MAX_VALUE - 1 })
  void aHugeTimeoutNeverExpiresInAChildThatReadsItsOwnDatabase(final long timeout) {
    setTimeout(timeout);

    final BasicCommandContext child = new BasicCommandContext();
    child.setDatabase(db);
    child.setParent(new BasicCommandContext());

    assertThat(child.getCommandDeadline()).as("a deadline that cannot be reached").isGreaterThan(System.currentTimeMillis());
    assertThat(child.getCommandDeadlineDescription()).as("the child resolved the bound itself").contains(timeout + "ms");
  }

  private void setTimeout(final long timeout) {
    db.command("sql", "ALTER DATABASE `arcadedb.command.timeout` " + timeout).close();
    assertThat(db.getConfiguration().getValueAsLong(GlobalConfiguration.COMMAND_TIMEOUT)).isEqualTo(timeout);
  }
}
