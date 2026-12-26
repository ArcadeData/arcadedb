/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.ArcadeDBServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The database name rule of the HA endpoints that read a name from their path (verify, resync, accept-copy): the server's own.
 * <p>
 * Issue #15643: they matched the name against a pattern of their own ({@code [A-Za-z0-9][A-Za-z0-9_\-.]*}), stricter than
 * {@code ArcadeDBServer.checkDatabaseNameIsValid}, so a database the server had let a user create and replicated to every node
 * could not be verified, resynced on a follower or accepted.
 */
class PostVerifyDatabaseHandlerTest {
  @TempDir
  Path root;

  private ArcadeDBServer server;

  @BeforeEach
  void newServer() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, root.resolve("databases").toString());
    // Never started: only its name rule is asked
    server = new ArcadeDBServer(config);
  }

  @ParameterizedTest
  @ValueSource(strings = { "mydb", "MyDatabase", "test_db", "db-name", "db.v2", "A", "db123", "my-db.test_v2" })
  void plainDatabaseNamesAreServed(final String name) {
    assertThat(PostVerifyDatabaseHandler.isServedDatabaseName(server, name)).isTrue();
  }

  // Regression: #15643 the HA endpoints refused names the server accepts
  @ParameterizedTest
  @ValueSource(strings = { "name with spaces", "a b", "a#b", "a;b", "x%20y", "a+b", "caff\u00e8", "\u65e5\u672c", "db&cmd=1", "db?q=1",
      "db%00null", ".hidden", "-startsWithDash", "it's", "say \"hi\"", " a", "a " })
  void everyNameTheServerAcceptsIsServed(final String name) {
    // The authority: what the server itself accepts as the name of a database it opens, backs up and drops
    assertThatCode(() -> server.checkDatabaseNameIsValid(name)).as(name).doesNotThrowAnyException();
    assertThat(PostVerifyDatabaseHandler.isServedDatabaseName(server, name)).as(name).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = { "../etc/passwd", "db/../secret", "db/../../admin", "..", "../..", "foo/../bar", ".", "a..b", "a/b",
      "a\\b", "db\u0000x", "a*b", "", "   " })
  void whatTheServerRefusesIsRefused(final String name) {
    assertThatThrownBy(() -> server.checkDatabaseNameIsValid(name)).as(name).isInstanceOf(IllegalArgumentException.class);
    assertThat(PostVerifyDatabaseHandler.isServedDatabaseName(server, name)).as(name).isFalse();
  }

  @Test
  void noNameIsRefused() {
    assertThat(PostVerifyDatabaseHandler.isServedDatabaseName(server, null)).isFalse();
  }
}
