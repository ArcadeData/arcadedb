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
package com.arcadedb.server;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12830: a gRPC or Bolt client naming a database that does not exist was answered with the engine's own message, which
 * carries the server's absolute database directory. HTTP and the other protocols name the database only. The message is built by
 * the lookup every wire protocol shares, so it is asserted there.
 */
class DatabaseNotFoundHidesPathTest extends BaseGraphServerTest {
  private static final String MISSING        = "Issue12830Missing";
  private static final String NOT_A_DATABASE = "Issue14365NotADatabase";

  @Test
  void aClientNamingNoDatabaseLearnsTheNameAndNotTheDirectory() {
    final ArcadeDBServer server = getServer(0);
    final String databaseDirectory = server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY);

    assertThatThrownBy(() -> server.getDatabaseForClient(MISSING)).isInstanceOf(DatabaseNotFoundException.class)
        .hasMessage("Database '" + MISSING + "' does not exist")
        .satisfies(e -> assertThat(String.valueOf(e.getMessage())).doesNotContain(databaseDirectory));

    assertThat(server.existsDatabase(MISSING)).as("a refused request creates nothing").isFalse();
  }

  /**
   * Issue #14365: the engine refuses to open a directory that holds no database instead of creating one in it. The operator's
   * entry point reaches that refusal for a directory under the database directory that is not a database, and answers it with
   * the name alone, as it answers a name with no directory, and leaves the directory as it was.
   */
  @Test
  void anOperatorOpeningADirectoryThatHoldsNoDatabaseLearnsTheNameAndNothingIsWritten() throws IOException {
    final ArcadeDBServer server = getServer(0);
    final String databaseDirectory = server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY);
    final Path notADatabase = Path.of(databaseDirectory, NOT_A_DATABASE);
    Files.createDirectories(notADatabase);
    try {
      Files.writeString(notADatabase.resolve("notes.txt"), "hello");

      assertThatThrownBy(() -> server.getDatabaseForOperator(NOT_A_DATABASE)).isInstanceOf(DatabaseNotFoundException.class)
          .hasMessage("Database '" + NOT_A_DATABASE + "' does not exist")
          .satisfies(e -> assertThat(String.valueOf(e.getMessage())).doesNotContain(databaseDirectory));

      try (final Stream<Path> entries = Files.list(notADatabase)) {
        assertThat(entries.map(p -> p.getFileName().toString()).toList()).as("a refused open writes nothing").containsExactly("notes.txt");
      }
      assertThat(server.existsDatabase(NOT_A_DATABASE)).isFalse();
    } finally {
      FileUtils.deleteRecursively(notADatabase.toFile());
    }
  }
}
