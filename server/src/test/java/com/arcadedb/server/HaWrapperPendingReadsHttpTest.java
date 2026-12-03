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
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14419: while the HTTP server of a node answers before its HA plugin has wrapped the databases, a read that needs the Raft
 * log to be answered correctly must be refused (503, retryable) instead of being served from the plain instance, which holds what the
 * crash recovery left on disk and misses the acknowledged writes the log has not replayed yet.
 * <p>
 * The window is entered the way the HA plugin enters it: {@code setDatabaseWrapper} installs the wrapper, and the databases opened
 * before it stay plain until {@code rewrapDatabases}. The wrapper used here is the identity, so the database stays a plain instance
 * after the rewrap too: what is under test is the gate of the handler and the lifetime of the window, not the replicated database.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class HaWrapperPendingReadsHttpTest extends BaseGraphServerTest {
  private static final String CONSISTENCY = "X-ArcadeDB-Read-Consistency";
  private static final String READ_AFTER  = "X-ArcadeDB-Read-After";

  private int query(final String... headers) throws Exception {
    final HttpURLConnection connection = send(headers);
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  /** The Retry-After header of the answer, null when it carries none. */
  private String retryAfterOf(final String... headers) throws Exception {
    final HttpURLConnection connection = send(headers);
    try {
      return connection.getHeaderField("Retry-After");
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection send(final String... headers) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName()))
        .toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    for (int i = 0; i < headers.length; i += 2)
      connection.setRequestProperty(headers[i], headers[i + 1]);
    connection.setDoOutput(true);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(new JSONObject().put("language", "sql").put("command", "select count(*) as total from " + VERTEX1_TYPE_NAME)
          .toString().getBytes(StandardCharsets.UTF_8));
    }
    return connection;
  }

  @Test
  void nothingIsRefusedWhileNoWrapperIsPending() throws Exception {
    assertThat(getServer(0).isAwaitingHAWrapper()).isFalse();

    assertThat(query(CONSISTENCY, "linearizable")).isEqualTo(200);
    assertThat(query(CONSISTENCY, "read_your_writes", READ_AFTER, "5")).isEqualTo(200);
    assertThat(query()).isEqualTo(200);
  }

  @Test
  void aReadThatNeedsTheRaftLogIsRefusedUntilTheDatabasesAreRewrapped() throws Exception {
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> db);
    try {
      assertThat(server.isAwaitingHAWrapper()).isTrue();

      assertThat(query(CONSISTENCY, "linearizable")).as("LINEARIZABLE").isEqualTo(503);
      assertThat(query(CONSISTENCY, "LINEARIZABLE")).as("LINEARIZABLE, upper case").isEqualTo(503);
      assertThat(query(CONSISTENCY, "read_your_writes", READ_AFTER, "5")).as("READ_YOUR_WRITES with a bookmark").isEqualTo(503);
      assertThat(query(READ_AFTER, "5")).as("the default (READ_YOUR_WRITES) with a bookmark").isEqualTo(503);
      assertThat(query("X-ArcadeDB-Commit-Index", "5")).as("the legacy bookmark header").isEqualTo(503);

      // What promises nothing about recency is served from the plain instance, as before
      assertThat(query(CONSISTENCY, "eventual")).as("EVENTUAL").isEqualTo(200);
      assertThat(query(CONSISTENCY, "eventual", READ_AFTER, "5")).as("EVENTUAL ignores the bookmark").isEqualTo(200);
      assertThat(query(CONSISTENCY, "read_your_writes")).as("READ_YOUR_WRITES, no bookmark to wait for").isEqualTo(200);
      assertThat(query()).as("no header, the default").isEqualTo(200);

      server.rewrapDatabases();
      assertThat(server.isAwaitingHAWrapper()).isFalse();

      assertThat(query(CONSISTENCY, "linearizable")).as("LINEARIZABLE once every database is wrapped").isEqualTo(200);
      assertThat(query(READ_AFTER, "5")).as("a bookmark once every database is wrapped").isEqualTo(200);
    } finally {
      server.setDatabaseWrapper(null);
    }
  }

  /** The window lasts until the HA plugin has started Raft: the 503 asks the client to wait, not to retry at once (Retry-After: 0). */
  @Test
  void theRefusalAsksTheClientToWaitASecond() throws Exception {
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> db);
    try {
      assertThat(query(CONSISTENCY, "linearizable")).isEqualTo(503);
      assertThat(retryAfterOf(CONSISTENCY, "linearizable")).isEqualTo("1");
    } finally {
      server.setDatabaseWrapper(null);
    }
  }

  /**
   * A cluster configured with {@code arcadedb.ha.readConsistency=linearizable} reads LINEARIZABLE with no header at all: the gate
   * has to resolve the level the way the HA branch does, not from the headers alone. The setting is SCOPE.SERVER, so an operator
   * puts it in the server configuration (the file, or {@code SET SERVER SETTING}); {@code ALTER DATABASE} refuses it. The
   * database's own configuration never holds it.
   */
  @Test
  void aLinearizableServerDefaultIsRefusedWithNoHeader() throws Exception {
    final ArcadeDBServer server = getServer(0);
    try {
      server.getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, "linearizable");
      server.setDatabaseWrapper(db -> db);

      assertThat(query()).as("no header, the configured default is LINEARIZABLE").isEqualTo(503);
      assertThat(query(CONSISTENCY, "eventual")).as("an explicit EVENTUAL overrides the default").isEqualTo(200);

      server.rewrapDatabases();

      assertThat(query()).isEqualTo(200);
    } finally {
      server.setDatabaseWrapper(null);
      // Removes the value from the configuration of the server: it falls back to the process-wide one again
      server.getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, null);
    }
  }

  /** The same default given as a system property or an environment variable, which reaches the process-wide setting. */
  @Test
  void aLinearizableProcessDefaultIsRefusedWithNoHeader() throws Exception {
    final ArcadeDBServer server = getServer(0);
    try {
      GlobalConfiguration.HA_READ_CONSISTENCY.setValue("linearizable");
      server.setDatabaseWrapper(db -> db);

      assertThat(query()).as("no header, the process-wide default is LINEARIZABLE").isEqualTo(503);
      assertThat(query(CONSISTENCY, "eventual")).as("an explicit EVENTUAL overrides the default").isEqualTo(200);
    } finally {
      server.setDatabaseWrapper(null);
      // The process-wide value reaches every later test of the JVM
      GlobalConfiguration.HA_READ_CONSISTENCY.reset();
    }
  }

  /**
   * A rewrap that fails part way leaves plain instances behind: the window must stay open for them instead of ending in a
   * {@code finally}, which would serve LINEARIZABLE reads from a copy no Raft log was replayed over.
   */
  @Test
  void aRewrapThatFailsKeepsTheWindowOpen() throws Exception {
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> {
      throw new IllegalStateException("the HA wrapper cannot wrap this database");
    });
    try {
      assertThatThrownBy(server::rewrapDatabases).isInstanceOf(IllegalStateException.class);

      assertThat(server.isAwaitingHAWrapper()).isTrue();
      assertThat(query(CONSISTENCY, "linearizable")).isEqualTo(503);
      assertThat(query(CONSISTENCY, "eventual")).isEqualTo(200);
    } finally {
      server.setDatabaseWrapper(null);
    }
  }
}
