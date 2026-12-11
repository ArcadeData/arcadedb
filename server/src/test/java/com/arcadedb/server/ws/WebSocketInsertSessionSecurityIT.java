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
package com.arcadedb.server.ws;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.concurrent.Callable;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a {@code /ws} insert session lets through about its caller and about the database: the principal is
 * re-validated on every frame, the engine's error text is concealed in production mode, and a database that is
 * missing or held is answered as such and not as a server fault. Each fixture creates its own types or users, so
 * each is kept as a nested class.
 */
class WebSocketInsertSessionSecurityIT {

  /**
   * Issue #9311: the {@code /ws} insert session kept the principal captured at the handshake for the life of the
   * connection, so a user dropped, re-passworded or stripped of the database kept inserting. The principal is now
   * re-resolved on every frame.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class PrincipalRevalidation extends BaseGraphServerTest {
    private static final String TYPE = "Doc9311";
    private static final String USER = "ws9311";
    private static final String PWD  = "ws9311-password";

    private Database database;

    @BeforeEach
    void setUp() {
      database = getServerDatabase(0, getDatabaseName());
      database.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
      final ServerSecurity security = getServer(0).getSecurity();
      if (security.existsUser(USER))
        security.dropUser(USER);
      security.createUser(userConfiguration(security.encodePassword(PWD), new JSONArray().put("admin")));
    }

    @AfterEach
    void tearDown() {
      final ServerSecurity security = getServer(0).getSecurity();
      if (security.existsUser(USER))
        security.dropUser(USER);
      database.command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
    }

    @Test
    void aDroppedUserCannotKeepInserting() throws Throwable {
      try (final var client = newClient()) {
        final String sessionId = open(client);
        assertThat(ack(client, sessionId, 1).getString("action", "")).isEqualTo("batchAck");

        getServer(0).getSecurity().dropUser(USER);

        assertRefused(new JSONObject(client.send(chunk(sessionId, 2))));
      }
      // Chunk 1 was committed before the revocation (per_batch), chunk 2 must not be
      assertThat(database.countType(TYPE, false)).isEqualTo(1);
    }

    @Test
    void aRevokedGrantCannotKeepInsertingNorStartANewSession() throws Throwable {
      try (final var client = newClient()) {
        final String sessionId = open(client);
        assertThat(ack(client, sessionId, 1).getString("action", "")).isEqualTo("batchAck");

        final ServerSecurity security = getServer(0).getSecurity();
        security.updateUser(userConfiguration(security.getUser(USER).getPassword(), new JSONArray()));

        assertRefused(new JSONObject(client.send(chunk(sessionId, 2))));
      }
      // Chunk 1 was committed before the revocation (per_batch), chunk 2 must not be
      assertThat(database.countType(TYPE, false)).isEqualTo(1);
    }

    @Test
    void aRevokedGrantRefusesANewStartOnTheSameChannel() throws Throwable {
      try (final var client = newClient()) {
        final ServerSecurity security = getServer(0).getSecurity();
        security.updateUser(userConfiguration(security.getUser(USER).getPassword(), new JSONArray()));

        assertRefused(new JSONObject(client.send(start())));
      }
    }

    @Test
    void aChangedPasswordCannotKeepInserting() throws Throwable {
      try (final var client = newClient()) {
        final String sessionId = open(client);

        final ServerSecurity security = getServer(0).getSecurity();
        security.updateUser(userConfiguration(security.encodePassword("another-password-1"), new JSONArray().put("admin")));

        assertRefused(new JSONObject(client.send(chunk(sessionId, 1))));
      }
      assertThat(database.countType(TYPE, false)).isZero();
    }

    @Test
    void anUnchangedUserKeepsWorkingAcrossAnUnrelatedUpdate() throws Throwable {
      try (final var client = newClient()) {
        final String sessionId = open(client);
        assertThat(ack(client, sessionId, 1).getString("action", "")).isEqualTo("batchAck");

        // A metadata-only update replaces the principal object but keeps the credentials: the connection must carry on
        final ServerSecurity security = getServer(0).getSecurity();
        security.updateUser(userConfiguration(security.getUser(USER).getPassword(), new JSONArray().put("admin")));

        assertThat(ack(client, sessionId, 2).getString("action", "")).isEqualTo("batchAck");
        assertThat(new JSONObject(client.send(control("commit", sessionId))).getString("action", "")).isEqualTo("committed");
      }
      assertThat(database.countType(TYPE, false)).isEqualTo(2);
    }

    private static void assertRefused(final JSONObject answer) {
      assertThat(answer.getString("result", "")).isEqualTo("error");
      assertThat(answer.getString("error", "")).isEqualTo("Security error");
    }

    private JSONObject userConfiguration(final String password, final JSONArray groups) {
      final JSONObject databases = new JSONObject();
      if (groups.length() > 0)
        databases.put(getDatabaseName(), groups);
      return new JSONObject().put("name", USER).put("password", password).put("databases", databases);
    }

    private WebSocketClientHelper newClient() throws Exception {
      return new WebSocketClientHelper("ws://localhost:" + getServer(0).getHttpServer().getPort() + "/ws", USER, PWD);
    }

    private String open(final WebSocketClientHelper client) throws Exception {
      return new JSONObject(client.send(start())).getString("sessionId");
    }

    private JSONObject ack(final WebSocketClientHelper client, final String sessionId, final long seq) throws Exception {
      return new JSONObject(client.send(chunk(sessionId, seq)));
    }

    private String start() {
      final JSONObject message = new JSONObject();
      message.put("action", "start");
      message.put("database", getDatabaseName());
      message.put("options", new JSONObject().put("targetType", TYPE).put("transactionMode", "per_batch"));
      return message.toString();
    }

    private static String chunk(final String sessionId, final long chunkSeq) {
      final JSONObject message = new JSONObject();
      message.put("action", "chunk");
      message.put("sessionId", sessionId);
      message.put("chunkSeq", chunkSeq);
      message.put("records", new JSONArray().put(new JSONObject().put("name", "n" + chunkSeq)));
      return message.toString();
    }

    private static String control(final String action, final String sessionId) {
      return new JSONObject().put("action", action).put("sessionId", sessionId).toString();
    }
  }

  /**
   * Issue #8749: production mode conceals the engine's error text on HTTP, gRPC, PostgreSQL, MongoDB and Gremlin, but the
   * {@code /ws} insert session sent it in every mode - in the error frame of a {@code per_stream} commit refused on a
   * duplicated key and in the per-row {@code errors} entries of a {@code batchAck}, both of which carry the stored key
   * VALUES. The code ({@code CONFLICT}) and the exception class are what a client branches on and stay; the text the
   * protocol words about the request itself stays too.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ErrorConcealment extends BaseGraphServerTest {
    private static final String TYPE   = "Keyed8749";
    private static final String SECRET = "stored-secret-8749";

    private Database database;

    @BeforeEach
    void createKeyedType() {
      database = getServerDatabase(0, getDatabaseName());
      database.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
      database.command("sql", "CREATE PROPERTY " + TYPE + ".name STRING");
      database.command("sql", "CREATE INDEX ON " + TYPE + " (name) UNIQUE");
      database.transaction(() -> database.newDocument(TYPE).set("name", SECRET).save());
    }

    @AfterEach
    void dropKeyedType() {
      database.command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
    }

    @Test
    void perRowConflictIsConcealedInProductionMode() throws Exception {
      final JSONObject error = withMode("production", this::perRowConflict);

      assertThat(error.getString("code", "")).isEqualTo("CONFLICT");
      assertThat(error.getString("exception", "")).endsWith("DuplicatedKeyException");
      assertThat(error.getString("message", "")).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
      assertThat(error.toString()).doesNotContain(SECRET);
    }

    @Test
    void perRowConflictKeepsItsTextInDevelopmentMode() throws Exception {
      final JSONObject error = withMode("development", this::perRowConflict);

      assertThat(error.getString("code", "")).isEqualTo("CONFLICT");
      assertThat(error.getString("message", "")).contains(SECRET);
    }

    @Test
    void refusedCommitIsConcealedInProductionMode() throws Exception {
      final JSONObject refused = withMode("production", this::refusedCommit);

      assertThat(refused.getString("result", "")).isEqualTo("error");
      assertThat(refused.getString("error", "")).isEqualTo("Insert session error");
      assertThat(refused.getString("exception", "")).endsWith("DuplicatedKeyException");
      assertThat(refused.getString("detail", "")).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
      assertThat(refused.toString()).doesNotContain(SECRET);
    }

    @Test
    void refusedCommitKeepsItsTextInDevelopmentMode() throws Exception {
      final JSONObject refused = withMode("development", this::refusedCommit);

      assertThat(refused.getString("exception", "")).endsWith("DuplicatedKeyException");
      assertThat(refused.getString("detail", "")).contains(SECRET);
    }

    /** The text the protocol words about the request is what the client needs to fix it, and stays in production. */
    @Test
    void requestValidationTextIsKeptInProductionMode() throws Exception {
      final JSONObject refused = withMode("production", () -> {
        try (final WebSocketClientHelper client = newClient()) {
          return new JSONObject(client.send(chunkOf("no-such-session-8749", 1, new JSONArray().put(new JSONObject().put("name", "x")))));
        }
      });

      assertThat(refused.getString("result", "")).isEqualTo("error");
      assertThat(refused.getString("detail", "")).contains("not found or expired");
    }

    /** The default conflict mode with key columns reports a duplicate as a failed row: its errors entry. */
    private JSONObject perRowConflict() throws Exception {
      try (final WebSocketClientHelper client = newClient()) {
        final JSONObject options = new JSONObject().put("targetType", TYPE).put("keyColumns", new JSONArray().put("name"));
        final String sessionId = new JSONObject(client.send(start(options))).getString("sessionId");
        final JSONObject ack = new JSONObject(client.send(chunkOf(sessionId, 1, new JSONArray()
            .put(new JSONObject().put("name", SECRET)).put(new JSONObject().put("name", "fresh-8749")))));
        assertThat(ack.getLong("failed", -1)).isEqualTo(1);
        client.send(control("rollback", sessionId));
        return ack.getJSONArray("errors").getJSONObject(0);
      }
    }

    /** {@code per_stream} without key columns finds the duplicate at the session's commit: the error frame. */
    private JSONObject refusedCommit() throws Exception {
      try (final WebSocketClientHelper client = newClient()) {
        final String sessionId = new JSONObject(client.send(start(new JSONObject().put("targetType", TYPE)))).getString("sessionId");
        final JSONObject ack = new JSONObject(client.send(chunkOf(sessionId, 1, new JSONArray().put(new JSONObject().put("name", SECRET)))));
        assertThat(ack.getLong("inserted", -1)).isEqualTo(1);
        return new JSONObject(client.send(control("commit", sessionId)));
      }
    }

    private <T> T withMode(final String mode, final Callable<T> work) throws Exception {
      final Object previous = getServer(0).getConfiguration().getValue(GlobalConfiguration.SERVER_MODE);
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, mode);
      try {
        return work.call();
      } finally {
        getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, previous);
      }
    }

    private WebSocketClientHelper newClient() throws Exception {
      return new WebSocketClientHelper("ws://localhost:" + getServer(0).getHttpServer().getPort() + "/ws", "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    }

    private String start(final JSONObject options) {
      return new JSONObject().put("action", "start").put("database", getDatabaseName()).put("options", options).toString();
    }

    private static String chunkOf(final String sessionId, final long chunkSeq, final JSONArray records) {
      return new JSONObject().put("action", "chunk").put("sessionId", sessionId).put("chunkSeq", chunkSeq).put("records", records)
          .toString();
    }

    private static String control(final String action, final String sessionId) {
      return new JSONObject().put("action", action).put("sessionId", sessionId).toString();
    }
  }

  /**
   * Issue #14120: a {@code start} frame naming a database the server does not have, or one it cannot serve now, reached the
   * catch-all of the protocol and was answered "Internal error", so the client was told the server broke. The SUBSCRIBE frame
   * of the same connection answers the same database as a "Database error", and HTTP as a 404 or a 503. Production mode
   * conceals the engine's text and names the state in its place, as the label of the HTTP answer does.
   */
  @Nested
  class DatabaseNotAvailable extends BaseGraphServerTest {
    private static final String UNKNOWN = "nosuchdb_14120";

    @Test
    void aStartOnAnUnknownDatabaseIsADatabaseErrorNotAnInternalOne() throws Exception {
      final JSONObject refused = withMode("development", () -> {
        try (final WebSocketClientHelper client = newClient()) {
          final JSONObject answer = new JSONObject(client.send(start(UNKNOWN)));

          // The refusal released the connection's claim: the same connection opens a session on a database that exists
          final JSONObject started = new JSONObject(client.send(start(getDatabaseName())));
          assertThat(started.getString("result", "")).isEqualTo("ok");
          client.send(new JSONObject().put("action", "rollback").put("sessionId", started.getString("sessionId")).toString());
          return answer;
        }
      });

      assertThat(refused.getString("result", "")).isEqualTo("error");
      assertThat(refused.getString("error", "")).as("the name is the caller's to correct, the server did not break")
          .isEqualTo("Database error");
      assertThat(refused.getString("exception", "")).endsWith("DatabaseNotFoundException");
      assertThat(refused.getString("detail", "")).contains(UNKNOWN).contains("does not exist");
    }

    @Test
    void anUnknownDatabaseIsNamedAsSuchInProductionMode() throws Exception {
      final JSONObject refused = withMode("production", () -> {
        try (final WebSocketClientHelper client = newClient()) {
          return new JSONObject(client.send(start(UNKNOWN)));
        }
      });

      assertThat(refused.getString("error", "")).isEqualTo("Database error");
      assertThat(refused.getString("exception", "")).endsWith("DatabaseNotFoundException");
      assertThat(refused.getString("detail", "")).isEqualTo("Database not found");
    }

    @Test
    void aDatabaseClosedByCommandIsADatabaseErrorThatNamesTheState() throws Exception {
      final ArcadeDBServer server = getServer(0);
      // What 'close database' leaves: on disk, not open, and marked so that no request reopens it
      server.getDatabaseForOperator(getDatabaseName()).getEmbedded().close();
      server.removeDatabase(getDatabaseName());
      server.markClosedByCommand(getDatabaseName());
      final JSONObject concealed;
      final JSONObject plain;
      try {
        concealed = withMode("production", this::startOnTheFixtureDatabase);
        plain = withMode("development", this::startOnTheFixtureDatabase);
      } finally {
        server.unmarkClosedByCommand(getDatabaseName());
        // Open again for the teardown of the fixture
        server.getDatabaseForRequest(getDatabaseName());
      }

      for (final JSONObject refused : new JSONObject[] { concealed, plain }) {
        assertThat(refused.getString("result", "")).isEqualTo("error");
        assertThat(refused.getString("error", "")).as("closed by an operator, the server did not break").isEqualTo("Database error");
        assertThat(refused.getString("exception", "")).endsWith("DatabaseNotAvailableException");
      }
      assertThat(concealed.getString("detail", "")).as("the state, which a missing database must not be mistaken for")
          .isEqualTo(DatabaseNotAvailableException.Reason.CLOSED.label());
      assertThat(plain.getString("detail", "")).contains("close database");
    }

    private JSONObject startOnTheFixtureDatabase() throws Exception {
      try (final WebSocketClientHelper client = newClient()) {
        return new JSONObject(client.send(start(getDatabaseName())));
      }
    }

    private <T> T withMode(final String mode, final Callable<T> work) throws Exception {
      final Object previous = getServer(0).getConfiguration().getValue(GlobalConfiguration.SERVER_MODE);
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, mode);
      try {
        return work.call();
      } finally {
        getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, previous);
      }
    }

    private WebSocketClientHelper newClient() throws Exception {
      return new WebSocketClientHelper(getServerWsUrl("/ws"), "root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    }

    private static String start(final String database) {
      return new JSONObject().put("action", "start").put("database", database).toString();
    }
  }
}
